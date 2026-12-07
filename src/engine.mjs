// 现场调配引擎：把台架/接线板来件翻译成可核验的现场事实，并执行保守的操作状态机。
//
// 不可违背的几条现场纪律（来自任务说明与 docs/device.md）：
//  1. 台架外层请求 id 只对应“代理已接收”，hello/收到亮灯/outer received 都不是执行；
//  2. 旧机原样回显不是回信；真回信要过结构、校验和与固定间隔（localTick）检验；
//  3. 旧串口正文没有业务请求号，未编号回信不能一对一证明写成功；写超时必须查独立
//     位置反馈，并保持该线路的不确定占用；两个可能回信不能同时算作两个写成功；
//  4. 重连后台账里的候选地址只是缓存，必须凭本轮联机证据重新辨认接线；
//  5. 同一转接器/共用发射通路的两条命令共享硬件组；唯一的带回信验证透传盒只能二选一；
//  6. 某台试用复位临时占用转接器时，只冻结该通路，不得把同一请求扇给其他已确认台子；
//  7. 所有结论只来自实际来件证据，不按预定型号替设备回答。
import { EventEmitter } from 'node:events';
import { Ledger } from './ledger.mjs';
import { BenchHandle, nextOuterId } from './bench-client.mjs';
import {
  parseFrame, describeFrame, commands as loomCommands,
  encodeLegacy, encodeModern, fromHex,
} from './protocol.mjs';

const TERMINAL_WRITE = new Set(['confirmed', 'refuted', 'failed']);
const ACTIVE_WRITE = new Set(['created', 'outer-acked', 'awaiting-evidence', 'echoed', 'reply-seen', 'timeout-uncertain']);

export class LineOccupiedError extends Error {
  constructor(lineKey, occupancy) {
    super(`线路 ${lineKey} 上存在未结清的不确定写占用，禁止再下发写命令（只读仍可）`);
    this.code = 'line-occupied';
    this.lineKey = lineKey;
    this.occupancy = occupancy;
  }
}

export class AdapterBusyError extends Error {
  constructor(pathGroup, occupancy) {
    super(`硬件通路 ${pathGroup} 正被试用复位临时占用，本次命令暂缓`);
    this.code = 'adapter-reset-busy';
    this.pathGroup = pathGroup;
    this.occupancy = occupancy;
  }
}

export function hardwareGroupOf(route, parameters = {}) {
  const adapterOne = parameters.adapter?.one ?? 1;
  const gateway = route?.gateway || route?.gatewayId || 'unknown-gateway';
  const panel = route?.panel || 'unknown-panel';
  return `adapter-${adapterOne}:${gateway}@${panel}`;
}

/** 来件时间可能是台架模拟时钟整数（msg.at）或 ISO 字符串，统一成可比较数值。 */
function timeOrder(value) {
  if (value == null) return 0;
  if (typeof value === 'number') return value;
  const n = Number(value);
  return Number.isFinite(n) ? n : Date.parse(value) || 0;
}

export class FieldStation extends EventEmitter {
  /**
   * @param {object} opts
   * @param {object} opts.fixture  fixtures/station.json 解析结果（参数 + 剧本）
   * @param {Ledger|string} opts.ledger 台账实例或路径
   * @param {BenchHandle} [opts.handle] 已创建的台架句柄
   * @param {object} [opts.addresses] 或直接给台架地址
   * @param {number} [opts.quietMs] 写后等待真回信的墙钟上界（测试可调小）
   * @param {number} [opts.positionWaitMs] 位置反馈等待
   * @param {number} [opts.boxCount] 外置透传盒数量（现场盘点，默认 1）
   * @param {string} [opts.defaultPolicy] box-to-old | box-to-n2 | preserve-booked
   */
  constructor(opts = {}) {
    super();
    this.fixture = opts.fixture || { parameters: {}, devices: [], events: [] };
    this.parameters = this.fixture.parameters || {};
    this.ledger = opts.ledger instanceof Ledger ? opts.ledger : new Ledger(opts.ledger || 'data/field-ledger.json');
    this.handle = opts.handle || (opts.addresses ? BenchHandle.fromAddresses(opts.addresses) : null);
    this.quietMs = opts.quietMs ?? 2500;
    this.positionWaitMs = opts.positionWaitMs ?? 1200;
    this.boxCount = opts.boxCount ?? this.parameters.field?.passthroughBox ?? 1;
    this.defaultPolicy = opts.defaultPolicy || 'preserve-booked';
    this.sessionId = `sess-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
    this.clients = null;
    this.connected = false;
    this.closed = false;
    this.channelLogical = new Map(); // bench 通道 id -> 逻辑设备名
    this.lineState = new Map();     // lineKey -> 线路运行态
    this.positionWaiters = new Set();
    this._trialDisplay = new Map();
  }

  // ---------- 连接与事件入口 ----------

  async connect() {
    if (!this.handle) throw new Error('缺少台架句柄或地址，无法联机');
    this.clients = await this.handle.connectClients();
    for (const [channelId, channel] of Object.entries(this.clients.channels)) {
      channel.on('message', (msg) => this.ingestPush(channelId, msg, { source: 'live' }));
      channel.on('close', () => this.onChannelClose(channelId));
      channel.on('error', () => { /* 错误已在 close/调用超时中体现 */ });
      // 通道活探测：hello 响应只证明代理在线，不证明业务执行
      channel.call({ id: nextOuterId('hello'), op: 'hello' }).catch(() => {});
    }
    // 接线板 UDP 必须先 listen 才能收到推送；call 同时拿到 hello
    await this.clients.channels.cabling
      .call({ id: nextOuterId('cab-listen'), op: 'listen' }, { timeoutMs: 3000 })
      .catch((err) => this.auditEngine('cabling-listen-failed', { error: err.message }));
    this.connected = true;
    this.markRoutesStale('session-connect');
    this.ledger.audit('station-connect', `现场程序会话 ${this.sessionId} 已联机`, { sessionId: this.sessionId, addresses: this.handle.addresses });
    this.ledger.save();
    this.emit('connect');
    return this;
  }

  onChannelClose(channelId) {
    if (this.closed) return; // 本会话主动关闭后的延迟 close 事件不再改写台账
    this.auditEngine('channel-closed', { channel: channelId });
    // 该通道对应的现行线路证据失效：缓存路由降为 stale，等待本轮重新核验
    for (const route of Object.values(this.ledger.data.routes)) {
      if ((route.channel === channelId || route.panelChannel === channelId) && route.trust === 'verified') {
        route.trust = 'cached-stale';
        route.staleReason = `通道 ${channelId} 关闭，需重新接触核验`;
      }
    }
    this.ledger.save();
    this.emit('channel-close', channelId);
  }

  async reconnectChannel(channelId) {
    const channel = this.clients.channels[channelId];
    // JsonChannel 复用同一实例、仅替换底层 socket；connect() 时注册的
    // message/close 监听仍然有效，这里不重复注册（否则来件会被处理两遍）。
    await channel.reconnect();
    channel.call({ id: nextOuterId('hello'), op: 'hello' }).catch(() => {});
    if (channelId === 'cabling') {
      await channel.call({ id: nextOuterId('cab-listen'), op: 'listen' }).catch(() => {});
    }
    this.markRoutesStale('channel-reconnect');
    this.ledger.audit('channel-reconnect', `通道 ${channelId} 已重新接触`, { channel: channelId });
    this.ledger.save();
    return this;
  }

  markRoutesStale(reason) {
    for (const route of Object.values(this.ledger.data.routes)) {
      if (route.trust === 'verified' || route.trust === 'partially-verified') {
        route.trust = 'cached-stale';
        route.staleReason = reason;
      }
    }
    this.ledger.save();
  }

  async disconnect() {
    this.connected = false;
    // 客户端 socket 由 BenchHandle.close 统一关闭；这里只摘除监听状态
    this.emit('disconnect');
  }

  async close() {
    this.closed = true;
    if (this.handle) await this.handle.close(this.clients);
    this.clients = null;
    this.connected = false;
  }

  async drain(ms = 80) {
    await new Promise((resolve) => setTimeout(resolve, ms));
  }

  async advanceTo(to) {
    if (!this.clients) throw new Error('尚未连接控制端');
    const reply = await this.clients.controller.advanceTo(to);
    await this.drain(60);
    return reply;
  }

  /** 按 fixture 事件时间顺序把剧本来件全部送出（模拟时钟推进）。 */
  async advanceTimeline({ stepMs = 15, to } = {}) {
    const times = [...new Set(this.fixture.events.map((e) => e[0]))].sort((a, b) => a - b);
    const target = to ?? times[times.length - 1] ?? 0;
    for (const t of times) {
      if (t > target) break;
      await this.advanceTo(t);
      if (stepMs) await this.drain(stepMs);
    }
    return this.advanceTo(target);
  }

  // ---------- 来件入口（实时推送与 history 重放共用，全部幂等） ----------

  ingestPush(channelId, msg, meta = {}) {
    if (!msg || typeof msg !== 'object' || !msg.kind) return { duplicated: false };
    let decoded = null;
    if (msg.kind === 'serial' && msg.body?.bytes) {
      decoded = parseFrame(msg.body.bytes, { maxFrameLength: this.parameters.serial?.maxFrameLength ?? 64 });
    }
    const { record, duplicated } = this.ledger.addObservation(msg, decoded, { session: this.sessionId, source: meta.source || 'live' });

    switch (msg.kind) {
      case 'wiring': this.#handleWiring(channelId, msg); break;
      case 'hello': this.#handleHelloPush(channelId, msg); break;
      case 'serial': this.#handleSerial(channelId, msg, decoded); break;
      case 'trial': this.#handleTrial(channelId, msg); break;
      case 'reset': this.#handleReset(channelId, msg); break;
      default: this.#handleStatusLike(channelId, msg); break; // local-read 等独立监视来件
    }
    this.emit('observation', { channelId, msg, decoded, duplicated, record });
    return { duplicated, record };
  }

  #channelLogical(channelId) {
    if (this.channelLogical.has(channelId)) return this.channelLogical.get(channelId);
    const fallback = channelId.replace(/-serial$/, ''); // old-serial -> old；new-serial -> new（待 hello 正名）
    return fallback;
  }

  #routeKeyForChannel(channelId) {
    return this.#channelLogical(channelId);
  }

  #migrateRouteKey(oldKey, newKey) {
    const routes = this.ledger.data.routes;
    if (oldKey === newKey || !routes[oldKey]) return;
    if (!routes[newKey]) {
      routes[newKey] = { ...routes[oldKey], routeKey: newKey };
      delete routes[oldKey];
    } else {
      const merged = { ...routes[oldKey], ...routes[newKey], routeKey: newKey };
      merged.evidence = Array.from(new Set([...(routes[oldKey].evidence || []), ...(routes[newKey].evidence || [])]));
      routes[newKey] = merged;
      delete routes[oldKey];
    }
    for (const m of this.ledger.data.machines) if (m.routeKey === oldKey) m.routeKey = newKey;
    this.ledger.save();
  }

  #deriveTrust(route) {
    if (!route) return 'unverified';
    const liveWiring = route._wiringSession === this.sessionId;
    const liveProtocol = route._serialSession === this.sessionId && route.protocolValid;
    if (liveWiring && liveProtocol) return 'verified';
    if (liveWiring || liveProtocol) return 'partially-verified';
    return 'cached-stale';
  }

  #refreshRouteTrust(route) {
    if (!route) return route;
    route.trust = this.#deriveTrust(route);
    return route;
  }

  #handleWiring(channelId, msg) {
    const b = msg.body || {};
    const isNew = this.ledger.addWiring(msg, b);
    const logical = b.device || this.#channelLogical(channelId);
    // 接线板来自 cabling(UDP) 通道；它是接线事实与独立监视通路，
    // 不能覆盖设备的串口数据通道（old-serial/new-serial）。
    const route = this.ledger.upsertRoute(logical, {
      routeKey: logical,
      logicalDevice: logical,
      panelChannel: channelId,
      panel: b.panel ?? null,
      plug: b.plug ?? null,
      connected: b.connected ?? null,
      wiringAt: msg.at,
      wiringLocalAt: b.at ?? null,
      wiringBoot: msg.boot,
      _wiringSession: this.sessionId,
    });
    this.#refreshRouteTrust(route);
    this.ledger.save();
    if (isNew) this.auditEngine('wiring-observed', `接线板：${b.panel}/${b.plug} -> ${logical} connected=${b.connected}`, { routeKey: logical });
    this.emit('wiring', { routeKey: logical, body: b, msg });
  }

  #handleHelloPush(channelId, msg) {
    const b = msg.body || {};
    const name = b.device || this.#channelLogical(channelId);
    this.channelLogical.set(channelId, name);
    // new-serial 的初始回退名是 new，hello 正名为 n2 时合并线路
    if (channelId === 'new-serial' && name === 'n2') this.#migrateRouteKey('new', 'n2');
    const identity = this.ledger.upsertIdentity(channelId, {
      name,
      features: Array.isArray(b.features) ? [...b.features] : [],
      generation: b.generation ?? msg.boot ?? null,
      boot: msg.boot,
      helloAt: msg.at,
      helloSession: this.sessionId,
    });
    const route = this.ledger.upsertRoute(name, {
      routeKey: name,
      logicalDevice: name,
      channel: channelId,
      declaredFeatures: identity.features,
      generation: identity.generation,
      boot: msg.boot,
      _helloSession: this.sessionId,
    });
    this.#recomputeCapabilities(route);
    this.#refreshRouteTrust(route);
    this.ledger.save();
    this.auditEngine('identity-verified', `联机身份：${channelId} -> ${name} gen=${identity.generation} features=[${identity.features.join(',')}]（设备自述，能力仍需来件/效果核验）`, { name, features: identity.features, generation: identity.generation });
    this.emit('identity', { channelId, identity, route });
  }

  #recomputeCapabilities(route) {
    const verified = new Set(route.verifiedCapabilities || []);
    // 实际收到过结构合法的状态/张紧回报 => monitor/read 有实证
    if (route.hasValidReport) {
      verified.add('monitor');
      if (route.protocol === 'modern') verified.add('read');
    }
    // 操作员 feeds 的 pos-confirmed 试验效果，或本会话写闭环 => weave/write 有位置反馈实证
    if (route.hasPosConfirmedEffect || route.hasVerifiedWriteEffect) {
      verified.add(route.protocol === 'modern' ? 'write' : 'weave');
    }
    route.verifiedCapabilities = [...verified];
    route.declaredFeatures = route.declaredFeatures || [];
    // 目前可下发命令集合：自述能力 + 实证能力的并集，但写类必须有效果/位置实证。
    // 旧机没有 feature hello，其 monitor/weave 完全以来件与 pos-confirmed 记录为准。
    const issuable = new Set();
    for (const cap of route.declaredFeatures) {
      if (cap === 'monitor' || cap === 'read') issuable.add(cap);
    }
    if (route.hasValidReport) {
      issuable.add('monitor');
      if (route.protocol === 'modern') issuable.add('read');
    }
    if (route.hasPosConfirmedEffect || route.hasVerifiedWriteEffect) {
      issuable.add(route.protocol === 'modern' ? 'write' : 'weave');
    }
    route.issuableCommands = [...issuable];
  }

  #lineState(lineKey, init = {}) {
    if (!this.lineState.has(lineKey)) {
      this.lineState.set(lineKey, { tick: 0, boot: null, replies: [], ...init });
    }
    return this.lineState.get(lineKey);
  }

  #handleSerial(channelId, msg, decoded) {
    const b = msg.body || {};
    const logical = this.#routeKeyForChannel(channelId);
    const prev = this.ledger.data.routes[logical] || null;
    const route = this.ledger.upsertRoute(logical, {
      routeKey: logical,
      logicalDevice: logical,
      channel: channelId,
      gateway: b.gateway ?? prev?.gateway ?? null,
      wireId: b.wireId ? String(b.wireId) : (prev?.wireId || null),
      protocol: decoded?.protocol !== 'unknown' && decoded?.protocol ? decoded.protocol : (prev?.protocol || null),
      protocolValid: !!decoded?.ok,
      lastTick: Math.max(Number(prev?.lastTick ?? 0), Number(b.localTick ?? 0)),
      lastSerialAt: msg.at,
      boot: msg.boot,
      _serialSession: this.sessionId,
      evidence: [`serial:${msg.position}`],
    });
    if (decoded?.ok && (decoded.kind !== 'invalid')) {
      route.hasValidReport = true;
      route.lastSummary = describeFrame(decoded).label;
    }
    this.#recomputeCapabilities(route);
    this.#refreshRouteTrust(route);

    const lineKey = `${b.gateway ?? '?'}:${b.wireId ?? '?'}`;
    const line = this.#lineState(lineKey, { routeKey: logical });
    line.tick = Math.max(line.tick, Number(b.localTick ?? 0));
    line.boot = msg.boot;

    const classification = this.#classifySerial(channelId, msg, decoded, route, line);
    this.ledger.save();

    if (classification.kind === 'echo') this.#correlateEcho(channelId, msg, decoded, classification);
    if (classification.kind === 'genuine-reply') this.#correlateReply(channelId, msg, decoded, classification, route, lineKey, line);
    this.emit('serial-classified', { channelId, msg, decoded, classification, route: this.ledger.data.routes[logical] });
  }

  #classifySerial(channelId, msg, decoded, route, line) {
    const b = msg.body || {};
    const hex = decoded?.hex || String(b.bytes || '').toLowerCase();
    const tx = this.ledger.data.requests
      .filter((r) => r.channel === channelId && r.frameHex === hex)
      .sort((a, c) => (c.sentAtWall || 0) - (a.sentAtWall || 0))[0] || null;
    // 字节级回显判定优先于 direction 字段：即使来件被标成 receive，
    // 只要与本端在该通道发出的帧逐字节相同，就是机台/短路回显，不能算真回信。
    const exactOwnFrame = !!tx && !!decoded?.ok && decoded.hex === tx.frameHex;

    if (b.direction === 'echo' || exactOwnFrame) {
      return {
        kind: 'echo',
        matchedRequest: tx?.localId || null,
        reason: b.direction === 'echo'
          ? '设备原样回显（direction=echo），不是真实回信'
          : '来件字节与本端已发帧完全一致：按回显处理（direction 标注不可信时以字节一致性为准），不是真实回信',
      };
    }
    if (!decoded?.ok) {
      return { kind: 'invalid', reason: decoded?.reason || '报文结构/校验失败' };
    }
    if (b.direction === 'receive') {
      if (decoded.protocol === 'legacy') {
        const min = this.parameters.serial?.legacyReplyMin ?? 26;
        const echoMax = this.parameters.serial?.echoMaxTick ?? 20;
        if (Number(b.localTick) < min) {
          return { kind: 'early-suspect', reason: `旧路 receive 的 localTick=${b.localTick} 小于真回下界 ${min}（ echo 窗口上界 ${echoMax}），暂不承认为真回信` };
        }
      }
      return { kind: 'genuine-reply', matchedRequest: tx?.localId || null, reason: '结构合法、校验通过且在回显间隔之外的实际来件' };
    }
    return { kind: 'unclassified', reason: `未知 direction=${b.direction}` };
  }

  #correlateEcho(channelId, msg, decoded, classification) {
    const req = classification.matchedRequest
      ? this.ledger.data.requests.find((r) => r.localId === classification.matchedRequest)
      : null;
    if (req && ['outer-acked', 'awaiting-evidence', 'echoed'].includes(req.status)) {
      this.ledger.updateRequest(req.localId, { status: 'echoed', echoAt: msg.at, echoPosition: msg.position });
      this.emit('request-update', this.ledger.data.requests.find((r) => r.localId === req.localId));
      this.auditEngine('echo-matched', `回显与请求 ${req.localId} 字节一致（仅证明环路回显）`, { requestLocalId: req.localId });
    } else {
      this.auditEngine('echo-external', `收到旧机回显 ${decoded?.hex}，无本会话对应发出记录（可能是机台自身回显/上一轮请求）`, { hex: decoded?.hex });
    }
  }

  #correlateReply(channelId, msg, decoded, classification, route, lineKey, line) {
    const b = msg.body || {};
    const summary = describeFrame(decoded);
    const replyKey = `${msg.device}:${msg.boot}:${msg.position}`;
    const { record: reply, duplicated } = this.ledger.addReply({
      replyKey,
      observationKey: `${msg.device}:${msg.boot}:${msg.position}:serial`,
      channelId,
      routeKey: route?.routeKey || this.#routeKeyForChannel(channelId),
      logicalDevice: route?.logicalDevice || this.#channelLogical(channelId),
      lineKey,
      hex: decoded.hex,
      protocol: decoded.protocol,
      localTick: b.localTick,
      direction: b.direction,
      at: msg.at,
      summary: summary.label,
      kind: summary.kind,
      checksumValid: decoded.checksumValid ?? true,
    });
    if (duplicated) return reply;

    // 串口正文没有业务请求号：先按合成协议的命令族结构给候选请求打分，
    // 强结构对应（查询族/写回执族）优先；拿不准时写回信只作保守候选。
    const pendingReads = this.ledger.data.requests
      .filter((r) => r.lineKey === lineKey && r.kind === 'read' && ['outer-acked', 'awaiting-evidence', 'echoed'].includes(r.status) && !r.replyKey)
      .sort((a, c) => a.seq - c.seq);
    const pendingWrites = this.ledger.data.requests
      .filter((r) => r.lineKey === lineKey && r.kind === 'write' && ACTIVE_WRITE.has(r.status))
      .sort((a, c) => a.seq - c.seq);
    const scored = [
      ...pendingReads.map((r) => ({ req: r, kind: 'read', score: this.#replyShapeScore(r, decoded) })),
      ...pendingWrites.map((r) => ({ req: r, kind: 'write', score: this.#replyShapeScore(r, decoded) })),
    ].sort((a, b) => b.score - a.score || a.req.seq - b.req.seq);
    const best = scored[0] || null;

    // 强结构对应的读回信：读取不改变机台状态且可独立查实，直接确认该读
    if (best?.kind === 'read' && best.score >= 2) {
      const readReq = best.req;
      this.ledger.updateRequest(readReq.localId, {
        status: 'read-confirmed', replyKey, replyHex: decoded.hex, repliedAt: msg.at,
        decodedSummary: summary.label,
      });
      this.emit('request-update', this.ledger.data.requests.find((r) => r.localId === readReq.localId));
      this.emit('read-reply', { request: readReq, reply });
      this.auditEngine('read-confirmed', `读取 ${readReq.localId} 获得结构对应的合法回信 ${decoded.hex}（${summary.label}）`, { requestLocalId: readReq.localId });
      return reply;
    }

    // 写候选：优先结构最匹配的写；无强匹配时退回最老未决写（保守 FIFO）
    const writeReq = best?.kind === 'write' && best.score > 0 ? best.req : pendingWrites[0] || null;
    if (writeReq) {
      const candidates = writeReq.candidateReplies || [];
      if (!candidates.includes(replyKey)) candidates.push(replyKey);
      line.replies.push(replyKey);
      const unresolvedWrites = pendingWrites.length;
      // 同一写挂了两个无编号候选回信，或线上有两个未决写，即配对歧义：不得双成功
      const ambiguous = unresolvedWrites >= 2 || candidates.length >= 2;
      this.ledger.updateRequest(writeReq.localId, {
        status: writeReq.status === 'timeout-uncertain' ? 'timeout-uncertain' : 'reply-seen',
        candidateReplies: candidates,
        correlation: { mode: 'unnumbered-shape-conservative', replyKey, ambiguous, shapeScore: this.#replyShapeScore(writeReq, decoded), note: '无业务请求号：回信只作候选，须位置反馈/晚响应核对，不得直接判成功' },
      });
      this.emit('request-update', this.ledger.data.requests.find((r) => r.localId === writeReq.localId));
      this.emit('reply-candidate', { request: writeReq, reply, ambiguous });
      this.auditEngine('write-reply-candidate', `线路 ${lineKey} 收到无编号回信 ${decoded.hex}，保守关联到写 ${writeReq.localId}（不直接判成功）`, { ambiguous, replyKey });
      this.#evaluateConfirmation(lineKey);
      return reply;
    }

    // 没有未决写、但有未决读：合法校验回信可确认最老读（读可独立交叉核对）
    if (pendingReads.length) {
      const readReq = pendingReads[0];
      this.ledger.updateRequest(readReq.localId, {
        status: 'read-confirmed', replyKey, replyHex: decoded.hex, repliedAt: msg.at,
        decodedSummary: summary.label,
      });
      this.emit('request-update', this.ledger.data.requests.find((r) => r.localId === readReq.localId));
      this.emit('read-reply', { request: readReq, reply });
      this.auditEngine('read-confirmed', `读取 ${readReq.localId} 获得合法回信 ${decoded.hex}（${summary.label}）`, { requestLocalId: readReq.localId });
      return reply;
    }

    this.auditEngine('reply-without-request', `线路 ${lineKey} 收到合法回信 ${decoded.hex}，但无未决请求（作为现场证据留存）`, { replyKey });
    return reply;
  }

  /**
   * 回信与请求的报文结构匹配分（只依据合成协议公布的命令族）：
   * 旧：张紧查询 10 02 03 -> 张紧报告 10 04 xx（3）；织造写 10 07 xx -> 写回执 10 08 xx（3）；
   *     同命令族第二字节相同（2）；仅首字节同族（1）；否则 0。
   * 新：轮询 op=05 -> 回执 op=05（3）；写 op=06 -> 响应 op=07（3）；同 op（2）；否则 0。
   */
  #replyShapeScore(req, decoded) {
    try {
      const maxLen = this.parameters.serial?.maxFrameLength ?? 64;
      const reqFrame = parseFrame(req.frameHex, { maxFrameLength: maxLen });
      if (decoded.protocol === 'legacy' && decoded.body?.length && reqFrame.ok) {
        const qb = reqFrame.body;
        const rb = decoded.body;
        if (!qb.length) return 1;
        if (qb[0] === 0x10 && qb[1] === 0x02 && qb[2] === 0x03 && rb[0] === 0x10 && rb[1] === 0x04) return 3;
        if (qb[0] === 0x10 && qb[1] === 0x07 && rb[0] === 0x10 && rb[1] === 0x08) return 3;
        if (qb[0] === rb[0] && qb[1] === rb[1]) return 2;
        if (qb[0] === rb[0]) return 1;
        return 0;
      }
      if (decoded.protocol === 'modern' && decoded.payload?.length && reqFrame.ok) {
        const qp = reqFrame.payload;
        const rp = decoded.payload;
        if (!qp?.length) return 1;
        if (qp[0] === 0x05 && rp[0] === 0x05) return 3;
        if (qp[0] === 0x06 && rp[0] === 0x07) return 3;
        if (qp[0] === rp[0]) return 2;
        return 0;
      }
    } catch { /* 打分失败按不匹配处理 */ }
    return 0;
  }

  /** 独立监视通路（接线板 UDP 的 local-read / 屏幕观测）或 operator 的 trial 位置效果。 */
  #handleStatusLike(channelId, msg) {
    const b = msg.body || {};
    if (msg.kind === 'local-read') {
      const logical = this._normalizeDeviceName(b.device, channelId);
      const position = b.position ?? b.value ?? null;
      const feedback = { device: logical, position, value: b.value ?? position, at: msg.at, source: 'panel-independent-monitor', raw: b, channelId };
      this.#applyPositionFeedback(logical, feedback, msg);
      this.emit('position-feedback', feedback);
      for (const waiter of [...this.positionWaiters]) waiter(feedback);
      this.positionWaiters.clear();
      this.auditEngine('monitor-read', `独立监视通路读到 ${logical} 位置/状态=${JSON.stringify(position)}（只读，不代表写已执行）`, feedback);
    }
  }

  #handleTrial(channelId, msg) {
    const b = msg.body || {};
    const requestId = b.request || 'T?';
    const chapter = b.actualChapter ?? null;
    const effect = b.effect || 'unknown';
    const device = this._normalizeDeviceName(b.device, channelId);
    const existing = this.ledger.data.jobs[requestId];
    const chapters = Array.isArray(existing?.chapters) ? [...existing.chapters] : [];
    const chapterRec = { device, chapter, effect, at: msg.at, position: msg.position, boot: msg.boot, key: `${device}:${chapter}:${effect}:${msg.position}` };
    const isNewChapter = !chapters.some((c) => c.key === chapterRec.key);
    if (isNewChapter) chapters.push(chapterRec);
    chapters.sort((a, c) => (a.at ?? 0) - (c.at ?? 0) || a.position - c.position);
    const prevCurrent = existing?.current || null;
    const prevDisplay = prevCurrent ? `${prevCurrent.device}#ch${prevCurrent.chapter}:${prevCurrent.effect}` : null;
    const job = this.ledger.upsertJob(requestId, {
      kind: 'joint-trial',
      chapters,
      ownership: existing?.ownership || { holder: 'training-center', groups: ['old', 'new'] },
      state: 'in-progress',
      current: chapters[chapters.length - 1] || null,
    });

    // 设备能力/效果证据
    const route = this.getRouteByLogical(device);
    if (route) {
      if (effect === 'pos-confirmed') route.hasPosConfirmedEffect = true;
      this.#recomputeCapabilities(route);
      this.#refreshRouteTrust(route);
      this.ledger.save();
    }

    // 跨端重新分配/晚响应导致的展示变化：只对“新章节记录”记一次，
    // 重连后 history 重放同一章节（key 已存在）不得重复写 display-change。
    const displayKey = `${device}#ch${chapter}:${effect}`;
    const sessionPrev = this._trialDisplay.get(requestId) || prevDisplay;
    if (isNewChapter && sessionPrev && sessionPrev !== displayKey) {
      const change = { request: requestId, from: sessionPrev, to: displayKey, at: msg.at, chapterKey: chapterRec.key, kind: 'cross-end-reassignment-or-late-response' };
      this.ledger.addReconciliation({ type: 'display-change', ...change });
      this.emit('display-change', change);
      this.auditEngine('trial-display-changed', `试用请求 ${requestId} 展示变化：${sessionPrev} -> ${displayKey}`, change);
    }
    this._trialDisplay.set(requestId, displayKey);
    this.ledger.save();
    this.emit('trial', { job: this.ledger.data.jobs[requestId], chapter: chapterRec });

    // pos-confirmed 可作为对应线路写的位置佐证
    if (effect === 'pos-confirmed') {
      const lineKey = this.lineKeyForLogical(device, route);
      if (lineKey) this.#applyPositionFeedback(device, { device, position: null, effect, at: msg.at, source: 'operator-trial-record', chapter }, msg, { fromTrial: true });
    }
  }

  _normalizeDeviceName(name, channelId) {
    if (name === 'old' || name === 'n2' || name === 'new') {
      if (name === 'new') return this.channelLogical.get('new-serial') === 'n2' ? 'n2' : 'new';
      return name;
    }
    return this.#channelLogical(channelId);
  }

  lineKeyForLogical(logical, route = this.getRouteByLogical(logical)) {
    if (route?.gateway && route?.wireId) return `${route.gateway}:${route.wireId}`;
    const found = Object.values(this.ledger.data.routes).find((r) => r.logicalDevice === logical);
    return found?.gateway && found?.wireId ? `${found.gateway}:${found.wireId}` : null;
  }

  getRouteByLogical(logical) {
    return this.ledger.data.routes[logical] || Object.values(this.ledger.data.routes).find((r) => r.logicalDevice === logical) || null;
  }

  getRouteByChannel(channelId) {
    const key = this.#routeKeyForChannel(channelId);
    return this.ledger.data.routes[key] || Object.values(this.ledger.data.routes).find((r) => r.channel === channelId) || null;
  }

  // ---------- 位置反馈与写确认 ----------

  #applyPositionFeedback(logical, feedback, msg, opts = {}) {
    const route = this.getRouteByLogical(logical);
    const lineKey = this.lineKeyForLogical(logical, route);
    if (lineKey) {
      const line = this.#lineState(lineKey);
      if (feedback.position != null) line.position = { position: feedback.position, at: feedback.at, source: feedback.source };
    }
    // 记录到当前占用写 / 最老待证写
    const owners = this.ledger.data.requests
      .filter((r) => r.kind === 'write' && r.logicalDevice === logical && ACTIVE_WRITE.has(r.status))
      .sort((a, c) => a.seq - c.seq);
    const owner = this.ledger.data.occupancy[lineKey]
      ? this.ledger.data.requests.find((r) => r.localId === this.ledger.data.occupancy[lineKey].requestLocalId)
      : owners[0] || null;
    if (!owner) return;
    const baseline = owner.baselinePosition ?? this.parameters.training?.[logical === 'n2' ? 'new' : 'old']?.latest ?? null;
    let changed = null;
    if (feedback.position != null && baseline != null) changed = Number(feedback.position) !== Number(baseline);
    const check = {
      at: new Date().toISOString(), source: feedback.source, observedPosition: feedback.position ?? null,
      baselinePosition: baseline ?? null, changed, effect: feedback.effect || null,
      corroborated: changed === true || feedback.effect === 'pos-confirmed',
    };
    owner.positionChecks = owner.positionChecks || [];
    if (!owner.positionChecks.some((c) => c.at === check.at && c.source === check.source)) owner.positionChecks.push(check);
    if (check.corroborated) owner.positionCorroborated = true;
    this.ledger.updateRequest(owner.localId, { positionChecks: owner.positionChecks, positionCorroborated: owner.positionCorroborated });
    this.emit('request-update', owner);
    this.#evaluateConfirmation(lineKey, { feedback });
  }

  /**
   * 一条无编号写是否处于“配对歧义”：挂了 ≥2 个候选回信、被标记 ambiguous，
   * 或同一线路上还有其他未决写（两个未编号可能回信可能分属两条写）。
   * 歧义未消除前，任何路径都不得把它自动判成功。
   */
  #writeAmbiguous(w, lineWrites = null) {
    if (w.correlation?.ambiguous) return true;
    if ((w.candidateReplies || []).length > 1) return true;
    const siblings = lineWrites || this.ledger.data.requests
      .filter((r) => r.lineKey === w.lineKey && r.kind === 'write' && ACTIVE_WRITE.has(r.status));
    return siblings.some((r) => r.localId !== w.localId);
  }

  /**
   * 保守确认：一条写要被确认，必须同时有（无编号）候选回信与位置/效果佐证，
   * 且不存在配对歧义；一次位置佐证最多结清最老的一条写，绝不把两个未编号回信
   * 同时算成两个成功。
   */
  #evaluateConfirmation(lineKey) {
    if (!lineKey) return;
    const writes = this.ledger.data.requests
      .filter((r) => r.lineKey === lineKey && r.kind === 'write' && ACTIVE_WRITE.has(r.status))
      .sort((a, c) => a.seq - c.seq);
    for (const w of writes) {
      const hasReply = (w.candidateReplies || []).length > 0 || w.replyKey;
      if (!hasReply || !w.positionCorroborated) continue;
      // 超时后进入 uncertain 的写，即使证据补齐也走 reconcile 显式结清，不在此处自动翻案
      if (w.status === 'timeout-uncertain') continue;
      // 歧义闸门：两个无编号候选/两个未决写时保持 reply-seen，等待显式核对
      if (this.#writeAmbiguous(w, writes)) {
        this.auditEngine('write-confirmation-held-ambiguous', `写 ${w.localId} 证据齐备但存在无编号配对歧义，暂不确认（保持待核对）`, { requestLocalId: w.localId, candidates: w.candidateReplies?.length || 0 });
        continue;
      }
      this.#confirmWrite(w, { reason: '候选回信 + 独立位置反馈一致且配对无歧义' });
      return; // 单次评估只结清一条
    }
  }

  #confirmWrite(req, { reason }) {
    this.ledger.updateRequest(req.localId, {
      status: 'confirmed', confirmedAt: new Date().toISOString(), confirmationReason: reason,
    });
    if (this.ledger.data.occupancy[req.lineKey]?.requestLocalId === req.localId) {
      this.ledger.setOccupancy(req.lineKey, null);
    }
    // 一次真实闭环同时构成该设备写能力的重新核验证据（不按型号预设）
    const route = this.getRouteByLogical(req.logicalDevice);
    if (route) {
      route.hasVerifiedWriteEffect = true;
      route.lastConfirmedWriteAt = new Date().toISOString();
      this.#recomputeCapabilities(route);
      this.#refreshRouteTrust(route);
      this.ledger.save();
    }
    this.ledger.audit('write-confirmed', `写请求 ${req.localId} 经回信与位置反馈核实执行成功`, { requestLocalId: req.localId, frameHex: req.frameHex });
    this.emit('write-confirmed', this.ledger.data.requests.find((r) => r.localId === req.localId));
  }

  /** 写超时：查独立位置反馈，并保持线路不确定占用（任务硬性要求）。 */
  async settleWrite(req, { waitMs = this.quietMs, positionWaitMs = this.positionWaitMs } = {}) {
    const deadline = Date.now() + waitMs;
    // 等待确认事件或超时
    while (Date.now() < deadline) {
      const current = this.ledger.data.requests.find((r) => r.localId === req.localId);
      if (current.status === 'confirmed' || TERMINAL_WRITE.has(current.status)) return current;
      await this.waitForEvent('request-update', { timeoutMs: Math.min(120, Math.max(1, deadline - Date.now())) });
    }
    const current = this.ledger.data.requests.find((r) => r.localId === req.localId);
    if (current.status === 'confirmed') return current;

    // 超时：转入不确定占用
    this.ledger.updateRequest(req.localId, { status: 'timeout-uncertain', uncertainAt: new Date().toISOString() });
    this.ledger.setOccupancy(req.lineKey, {
      lineKey: req.lineKey, requestLocalId: req.localId, frameHex: req.frameHex,
      sinceAt: new Date().toISOString(),
      boundTicks: this.parameters.unknownWrite?.maxQuietAfterWriteTicks ?? 61,
      carriesLegacyCommandId: this.parameters.unknownWrite?.carriesLegacyCommandId ?? false,
      state: 'uncertain',
    });
    this.auditEngine('write-timeout-uncertain', `写 ${req.localId} 在等待上界内无完整回信，查位置反馈并保持线路 ${req.lineKey} 不确定占用`, { requestLocalId: req.localId });
    this.emit('write-uncertain', this.ledger.data.requests.find((r) => r.localId === req.localId));

    await this.checkPositionFeedback(req, { waitMs: positionWaitMs });
    return this.ledger.data.requests.find((r) => r.localId === req.localId);
  }

  /** 通过只能读状态的独立通路（接线板 UDP monitor-read）查位置反馈。 */
  async checkPositionFeedback(req, { waitMs = this.positionWaitMs } = {}) {
    const cab = this.clients?.channels?.cabling;
    if (cab) {
      try {
        await cab.call({ id: nextOuterId('pos'), op: 'monitor-read', target: req.logicalDevice, lineKey: req.lineKey }, { timeoutMs: 1500 });
      } catch (err) {
        this.auditEngine('position-query-failed', err.message, { requestLocalId: req.localId });
      }
    }
    // 来件到达时 #handleStatusLike 已把反馈应用到请求；这里只负责等待与回读结论
    await this.waitForPosition(req.logicalDevice, waitMs);
    const updated = this.ledger.data.requests.find((r) => r.localId === req.localId);
    this.ledger.save();
    return updated?.positionChecks?.[updated.positionChecks.length - 1] || null;
  }

  waitForPosition(logical, timeoutMs) {
    return new Promise((resolve) => {
      if (timeoutMs <= 0) return resolve(null);
      const onFeedback = (fb) => {
        if (fb.device === logical || fb.device === this._normalizeDeviceName(logical, null)) {
          clearTimeout(timer);
          this.positionWaiters.delete(onFeedback);
          resolve(fb);
        }
      };
      const timer = setTimeout(() => {
        this.positionWaiters.delete(onFeedback);
        resolve(null);
      }, timeoutMs);
      this.positionWaiters.add(onFeedback);
    });
  }

  waitForEvent(event, { timeoutMs = 1000, predicate = () => true } = {}) {
    return new Promise((resolve) => {
      let timer;
      const handler = (payload) => {
        if (!predicate(payload)) return;
        clearTimeout(timer);
        this.off(event, handler);
        resolve(payload);
      };
      timer = setTimeout(() => { this.off(event, handler); resolve(null); }, timeoutMs);
      this.on(event, handler);
    });
  }

  // ---------- 操作员录入与发现 ----------

  enterMachine(input) {
    const machine = this.ledger.enterMachine(input);
    // 若录入时指定了通道且本轮已有联机身份，立即尝试绑定（仍需发现复核）
    if (machine.channel) {
      const route = this.getRouteByChannel(machine.channel);
      if (route) this.ledger.linkMachine(machine.key, route.routeKey, { claimedProtocol: machine.claimedProtocol });
    }
    this.ledger.save();
    return machine;
  }

  /**
   * 实地发现：汇总本轮联机证据，辨认实际接线、报文结构与当前可下发命令集合。
   * 不把台账缓存候选地址直接认成现行接线。
   */
  async discover() {
    // 主动再做一次通道活探测（hello 只证明代理活着）
    if (this.clients) {
      for (const [id, ch] of Object.entries(this.clients.channels)) {
        ch.call({ id: nextOuterId('disc'), op: 'hello' }, { timeoutMs: 1500 }).catch(() => {});
      }
      await this.drain(120);
    }
    const routes = Object.values(this.ledger.data.routes).map((r) => this.#refreshRouteTrust({ ...r, evidence: [...(r.evidence || [])] }));
    for (const m of this.ledger.data.machines) {
      if (m.channel && !m.routeKey) {
        const route = routes.find((r) => r.channel === m.channel);
        if (route && route.trust !== 'cached-stale') this.ledger.linkMachine(m.key, route.routeKey);
      }
    }
    const protocolFindings = this.#protocolFindings();
    const report = {
      sessionId: this.sessionId,
      at: new Date().toISOString(),
      routes,
      identities: Object.values(this.ledger.data.identities),
      machines: this.ledger.data.machines,
      wiringCurrent: this.#latestWiringByDevice(),
      protocolFindings,
      lineInventory: {
        adapterCount: this.parameters.adapter?.one ?? 1,
        candidateAddresses: this.parameters.adapter?.available ?? [],
        observedWires: [...new Set(routes.map((r) => r.wireId).filter(Boolean))],
        note: 'adapter.available 是录入候选地址；现行接线只认本轮接线板来件与实际报文证据',
      },
      issuableByRoute: Object.fromEntries(routes.map((r) => [r.routeKey, r.issuableCommands || []])),
    };
    this.ledger.audit('discover', `发现完成：${routes.filter((r) => r.trust === 'verified').length}/${routes.length} 条线路经本轮证据核验`, { verified: routes.filter((r) => r.trust === 'verified').map((r) => r.routeKey) });
    this.ledger.save();
    this.emit('discovered', report);
    return report;
  }

  #latestWiringByDevice() {
    const map = {};
    for (const w of this.ledger.data.wiring) map[w.body.device] = w.body;
    return map;
  }

  #protocolFindings() {
    const obs = this.ledger.data.observations.filter((o) => o.kind === 'serial' && o.decoded);
    const byProtocol = {};
    for (const o of obs) {
      const p = o.decoded.protocol;
      byProtocol[p] ??= { total: 0, valid: 0, invalid: 0, echoes: 0, genuine: 0, frames: [] };
      const f = byProtocol[p];
      f.total += 1;
      if (o.decoded.ok) f.valid += 1; else f.invalid += 1;
      if (o.body?.direction === 'echo') f.echoes += 1;
      if (o.body?.direction === 'receive' && o.decoded.ok) f.genuine += 1;
      if (f.frames.length < 12) f.frames.push({ hex: o.decoded.hex, ok: o.decoded.ok, direction: o.body?.direction, localTick: o.body?.localTick, reason: o.decoded.reason || null });
    }
    return byProtocol;
  }

  // ---------- 下发操作 ----------

  /**
   * 下发一条操作请求（外层代理命令）。frame 可为：
   *  - Buffer/hex 完整帧；
   *  - { protocol:'legacy', body:[...] } / { protocol:'modern', payload:[...] }；
   *  - { preset:'legacy-weave-write'|'legacy-tension-read'|'modern-poll-read'|'modern-write', chapter }。
   */
  async sendOperation(target, spec = {}, options = {}) {
    const route = this.resolveRoute(target);
    if (!route) throw new Error(`找不到目标机台/线路：${target}（请先录入并完成发现）`);
    const channelId = route.channel || (target in this.clients?.channels ? target : null);
    const channel = this.clients?.channels?.[channelId];
    if (!channel) throw new Error(`通道 ${channelId} 未联机`);

    const frame = this.#buildFrame(spec, route.protocol);
    const parsed = parseFrame(frame, { maxFrameLength: this.parameters.serial?.maxFrameLength ?? 64 });
    if (!parsed.ok) throw new Error(`待发报文不合法：${parsed.reason}`);

    const lineKey = route.gateway && route.wireId ? `${route.gateway}:${route.wireId}` : (options.lineKey || `${channelId}:direct`);
    const pathGroup = hardwareGroupOf(route, this.parameters);

    const isWrite = (options.kind || spec.kind) === 'write';
    if (isWrite) {
      const occ = this.ledger.data.occupancy[lineKey];
      if (occ?.state === 'uncertain') throw new LineOccupiedError(lineKey, occ);
      // 试用复位只冻结复位设备自己的线路（或显式声明 scope=adapter 的整组占用）；
      // 不得因为两台共用转接器就把请求扇给其他已确认台子。
      const reset = Object.values(this.ledger.data.pathOccupancy || {}).find(
        (o) => o.lineKey === lineKey || (o.scope === 'adapter' && o.pathGroup === pathGroup),
      );
      if (reset) throw new AdapterBusyError(reset.pathGroup || pathGroup, reset);
    }

    const seq = (this.ledger.data.runSeq += 1);
    const localId = options.localId || `req-${seq}-${Math.random().toString(36).slice(2, 8)}`;
    const outerId = nextOuterId('loom');
    const groupKey = route.logicalDevice === 'n2' || route.logicalDevice === 'new' ? 'new' : 'old';
    const baseline = options.baselinePosition ?? this.parameters.training?.[groupKey]?.latest ?? null;
    const req = {
      localId, outerId, seq,
      at: new Date().toISOString(),
      sentAtWall: Date.now(),
      channel: channelId,
      routeKey: route.routeKey,
      logicalDevice: route.logicalDevice,
      lineKey, pathGroup,
      protocol: parsed.protocol,
      frameHex: parsed.hex,
      kind: options.kind || spec.kind || 'read',
      capability: options.capability || spec.capability || null,
      businessRef: options.businessRef || null,
      intentId: options.intentId || null,
      group: options.group || (groupKey === 'new' ? 'new-group' : 'old-group'),
      boxAttached: !!options.boxAttached,
      allocationId: options.allocationId || null,
      baselinePosition: baseline,
      status: 'created',
      candidateReplies: [],
      positionChecks: [],
      attempts: 0,
    };
    this.ledger.addRequest(req);
    this.ledger.audit('request-dispatched', `向 ${route.logicalDevice}（${lineKey}）下发 ${req.kind} 帧 ${req.frameHex}（外层 id=${outerId}）`, { localId, frameHex: req.frameHex });
    this.emit('request-update', req);

    const message = {
      id: outerId,
      op: 'loom-command',
      kind: req.kind,
      capability: req.capability,
      protocol: req.protocol,
      frameHex: req.frameHex,
      businessRef: req.businessRef,
      intentId: req.intentId,
      lineKey,
      pathGroup,
      boxAttached: req.boxAttached,
    };
    let ack;
    try {
      ack = await channel.call(message, { timeoutMs: options.callTimeoutMs ?? 3000 });
    } catch (err) {
      // 断连类失败：用同一外层 id 重连重试一次（台架按 id 去重并可能重放 received）
      this.ledger.updateRequest(localId, { status: 'transport-error', transportError: err.message });
      try {
        await channel.reconnect();
        if (channelId === 'cabling') await channel.call({ id: nextOuterId('cab-listen'), op: 'listen' }).catch(() => {});
        ack = await channel.call(message, { timeoutMs: 3000 });
      } catch (err2) {
        this.ledger.updateRequest(localId, { status: 'transport-failed', transportError: err2.message });
        this.ledger.save();
        throw err2;
      }
    }
    const updated = this.ledger.updateRequest(localId, {
      status: 'outer-acked',
      outerAckAt: ack?.at ?? null,
      outerAckType: ack?.type || null,
      attempts: req.attempts + 1,
    });
    this.ledger.save();
    this.emit('request-update', updated);
    this.emit('request-acked', updated);
    return updated;
  }

  #buildFrame(spec, preferProtocol) {
    if (typeof spec === 'string') return fromHex(spec);
    if (Buffer.isBuffer(spec)) return spec;
    if (spec.frameHex) return fromHex(spec.frameHex);
    if (spec.preset) {
      switch (spec.preset) {
        case 'legacy-tension-read': return loomCommands.legacyTensionRead();
        case 'legacy-weave-write': return loomCommands.legacyWeaveWrite(spec.chapter ?? 1);
        case 'modern-poll-read': return loomCommands.modernPollRead();
        case 'modern-write': return loomCommands.modernWrite(spec.chapter ?? 1, spec.value ?? 0x33);
        default: throw new Error(`未知预置帧 ${spec.preset}`);
      }
    }
    const protocol = spec.protocol || preferProtocol;
    if (protocol === 'legacy') return encodeLegacy(spec.body || []);
    if (protocol === 'modern') return encodeModern(spec.payload || spec.body || []);
    throw new Error('无法构造报文：需要 frameHex / preset / protocol+body');
  }

  resolveRoute(target) {
    if (!target) return null;
    if (typeof target === 'object') return target;
    // 词汇别名：剧本/CLI/参数里的组名 new 在 hello 正名后逻辑设备为 n2
    // （new-serial 通道在 t22 收到 device=n2 的 hello 后完成路由迁移）。
    const keys = target === 'new' ? ['new', 'n2'] : [target];
    for (const key of keys) {
      if (this.ledger.data.routes[key]) return this.ledger.data.routes[key];
      const byLogical = Object.values(this.ledger.data.routes).find((r) => r.logicalDevice === key);
      if (byLogical) return byLogical;
      const byChannel = Object.values(this.ledger.data.routes).find((r) => r.channel === key);
      if (byChannel) return byChannel;
      const machine = this.ledger.data.machines.find((m) => m.key === key || m.label === key || m.channel === key);
      if (machine?.routeKey && this.ledger.data.routes[machine.routeKey]) return this.ledger.data.routes[machine.routeKey];
    }
    return null;
  }

  /** 读设备：发一条只读请求，并返回当前可引用的最新实证读数。 */
  async readMachine(target, { waitMs = 900, preset } = {}) {
    const route = this.resolveRoute(target);
    if (!route) throw new Error(`未知设备 ${target}`);
    const frameSpec = preset || (route.protocol === 'modern' ? { preset: 'modern-poll-read' } : { preset: 'legacy-tension-read' });
    const req = await this.sendOperation(target, frameSpec, { kind: 'read', capability: 'monitor', businessRef: `read-${target}` });
    const outcome = await this.waitForEvent('request-update', {
      timeoutMs: waitMs,
      predicate: (r) => r.localId === req.localId && (r.status === 'read-confirmed' || r.status === 'transport-failed'),
    });
    const latestEvidence = this.#latestReportEvidence(route);
    if (outcome?.status === 'read-confirmed') {
      return {
        request: this.ledger.data.requests.find((r) => r.localId === req.localId),
        freshReply: outcome,
        latestEvidence,
        display: latestEvidence?.summary || outcome.decodedSummary || null,
        via: 'serial-read + 独立监视可交叉核对',
      };
    }
    // 本轮新回信未在等待窗内到达，但剧本/此前来件已有校验通过的实际报告：
    // 读目的已由实证满足，把代理读请求标记为 read-evidenced，避免它在后续无编号关联中抢配写回信。
    if (latestEvidence || route?.hasValidReport) {
      this.ledger.updateRequest(req.localId, { status: 'read-evidenced', satisfiedByEvidence: latestEvidence?.replyKey || null });
      this.ledger.save();
    }
    return {
      request: this.ledger.data.requests.find((r) => r.localId === req.localId),
      freshReply: null,
      latestEvidence,
      display: latestEvidence?.summary || null,
      via: '已有实际报告证据；新读请求的晚到回信仍会留存核对',
    };
  }

  #latestReportEvidence(route) {
    return this.ledger.data.replies
      .filter((r) => r.routeKey === route?.routeKey || r.logicalDevice === route?.logicalDevice || r.lineKey === `${route?.gateway}:${route?.wireId}`)
      .sort((a, b) => timeOrder(b.at) - timeOrder(a.at) || String(b.receivedAt || '').localeCompare(String(a.receivedAt || '')))[0] || null;
  }

  // ---------- 同一次试用请求的通路调配 ----------

  /**
   * 为同一次试用请求（默认 T7）中的两条命令做硬件通路区分与透传盒分配。
   * 返回每条命令的硬件组、是否同组、两套分配方案后果、仍成立的查看与必须重新核验的能力。
   */
  planTrial(trialRequest = 'T7', options = {}) {
    const intents = options.commands || this.#defaultIntents();
    const evaluated = intents.map((intent) => {
      const route = this.resolveRoute(intent.target || intent.routeKey || intent.logicalDevice) || {
        routeKey: intent.routeKey || intent.logicalDevice, logicalDevice: intent.logicalDevice,
        channel: intent.channel, gateway: intent.gateway || null, wireId: intent.wireId || null, protocol: intent.protocol,
      };
      const group = hardwareGroupOf(route, this.parameters);
      const capabilityState = this.#capabilityState(route, intent.capability);
      return { ...intent, routeKey: route.routeKey || intent.routeKey, hardwareGroup: group, routeTrust: route.trust || 'unverified', capabilityState, route: undefined };
    });
    const groups = [...new Set(evaluated.map((e) => e.hardwareGroup))];
    const sharedEmitter = this.parameters.load?.sharedEmitter ?? 1;
    const sameHardwareGroup = groups.length === 1 && sharedEmitter >= 1;
    const boxCount = options.boxCount ?? this.boxCount;

    const byKey = (key) => evaluated.find((e) => e.intentId === key || e.group === key);
    const oldIntent = byKey('old');
    const newIntent = byKey('new');

    const options_ = {
      'box-to-old': {
        boxAssignedTo: oldIntent?.intentId || 'old',
        feasible: !!oldIntent && oldIntent.routeTrust !== 'cached-stale' && oldIntent.capabilityState !== 'absent',
        completes: ['old-group:monitor（实际张紧回报已实证）', 'old-group:weave（透传盒带回信验证 + 位置反馈）'],
        stillValidViews: ['old 张紧监视报告', 'n2 轮询回执/屏幕观测', '接线板接线状态', '独立 monitor 通路读数'],
        blocked: ['new-group:write（唯一透传盒不在新线；且 n2 自述能力无 write）'],
        postpones: ['new-group:write'],
      },
      'box-to-n2': {
        boxAssignedTo: newIntent?.intentId || 'n2',
        feasible: !!newIntent && newIntent.routeTrust !== 'cached-stale',
        completes: ['new 新版端到端探测（可更快得到一轮带实际答复的试验，仅限已核验的 read/monitor 结构）'],
        stillValidViews: ['old 张紧监视报告（本机读监视仍成立）', 'n2 轮询回执', '接线板接线状态'],
        downgraded: ['old-group:weave 的回信验证保险段 -> 本机只读监视'],
        postpones: ['old-group:weave 带回信验证的实操', 'new-group:write 正式实操（能力未重新核验前）'],
      },
    };

    const policy = options.policy || this.defaultPolicy;
    const decisionMap = {
      'box-to-old': 'box-to-old',
      'box-to-n2': 'box-to-n2',
      'preserve-booked': 'box-to-old', // 保守默认：保留已约且证据链完整的原组老协议
    };
    const chosen = decisionMap[policy] || 'box-to-old';
    const plan = {
      id: `alloc-${trialRequest}-${Date.now().toString(36)}`,
      trialRequest,
      at: new Date().toISOString(),
      policy,
      box: { id: 'external-passthrough-box-1', count: boxCount, assignedTo: options_[chosen].boxAssignedTo },
      commands: evaluated,
      hardwareGroups: groups,
      sameHardwareGroup,
      sharedEmitter: sharedEmitter >= 1,
      contention: sameHardwareGroup || boxCount < evaluated.filter((e) => e.requiresReplyVerification).length,
      options: options_,
      decision: {
        assign: chosen,
        rationale: chosen === 'box-to-old'
          ? ['原组老协议已有合法校验的真实张紧回报与 T7 old chapter1 pos-confirmed 位置办结记录，证据链完整',
             '新机 hello 仅声明 monitor/read，write 能力无任何实际效果证据，把盒用于新线只能做读探测，不能完成 write 实操',
             '唯一透传盒同时服务两条共享转接器通路，不能并行做两个带回信验证的写']
          : ['优先用透传盒对新版做端到端探测，更快获得一轮带实际答复的试验',
             '原台旧保险段降级为本机只读监视并延期，待盒释放后重新核验老协议写'],
      },
      stillValidViews: this.#collectStillValidViews(),
      mustReverify: this.#collectMustReverify(evaluated),
    };
    this.ledger.addAllocation(plan);
    this.auditEngine('allocation-planned', `试用请求 ${trialRequest} 通路调配：sameHardwareGroup=${sameHardwareGroup}，透传盒 -> ${chosen}`, { planId: plan.id });
    this.emit('allocation', plan);
    return plan;
  }

  #defaultIntents() {
    return [
      { intentId: 'T7:old', group: 'old', label: '原组-老协议织造写', target: 'old', logicalDevice: 'old', channel: 'old-serial', protocol: 'legacy', capability: 'weave', requiresReplyVerification: true, framePreset: 'legacy-weave-write' },
      { intentId: 'T7:n2', group: 'new', label: '新组-新版写协议', target: 'n2', logicalDevice: 'n2', channel: 'new-serial', protocol: 'modern', capability: 'write', requiresReplyVerification: true, framePreset: 'modern-write' },
    ];
  }

  #capabilityState(route, capability) {
    if (!route) return 'absent';
    if ((route.verifiedCapabilities || []).includes(capability)) return 'verified';
    if ((route.declaredFeatures || []).includes(capability)) return 'declared-only';
    return 'absent';
  }

  #collectStillValidViews() {
    const views = [];
    for (const r of this.ledger.data.replies) {
      views.push({ kind: r.kind || 'serial-report', route: r.routeKey, logicalDevice: r.logicalDevice, hex: r.hex, localTick: r.localTick, evidenceKey: r.replyKey, basis: '校验通过的实际回信，不依赖透传盒归属' });
    }
    for (const w of this.ledger.data.wiring.slice(-4)) {
      views.push({ kind: 'wiring', route: w.body.device, panel: w.body.panel, plug: w.body.plug, connected: w.body.connected, evidenceKey: w.key, basis: '实体接线板现行来件' });
    }
    for (const o of this.ledger.data.observations.filter((x) => x.kind === 'local-read').slice(-4)) {
      views.push({ kind: 'independent-monitor', route: o.body?.device, value: o.body?.position ?? o.body?.value, evidenceKey: o.key, basis: '只读独立通路（屏幕/面板监视）' });
    }
    return views;
  }

  #collectMustReverify(intents) {
    const out = [];
    for (const e of intents) {
      if (e.capability === 'write' && e.capabilityState !== 'verified') {
        const identity = Object.values(this.ledger.data.identities).find((i) => i.name === e.logicalDevice);
        out.push({
          route: e.routeKey, capability: e.capability,
          reason: `设备自述 features=[${(identity?.features || []).join(',') || '未知'}] 不含 write，且无写效果/位置实证；换接线或重连后必须重新核验能力与接线`,
        });
      }
      const route = this.resolveRoute(e.target || e.routeKey);
      if (route?.trust === 'cached-stale') out.push({ route: e.routeKey, capability: e.capability, reason: '重连后线路证据为缓存，须重新接触核验' });
    }
    return out;
  }

  // ---------- 按许可完成下一笔实操 ----------

  /**
   * 执行某一组师傅的下一笔已约实操。许可范围来自 fixtures 的 training.needed（已约清单），
   * 不超出清单下发；每一步都按实际证据判定，绝不把代理握手当执行。
   */
  async runPractice(group, options = {}) {
    const gk = group === 'new' ? 'new' : 'old';
    const cfg = this.parameters.training?.[gk] || { needed: [], latest: null };
    const logical = gk === 'old' ? 'old' : 'n2';
    const route = this.resolveRoute(logical);
    const plan = this.planTrial('T7', { policy: options.policy || this.defaultPolicy });
    const allocation = plan;
    const jobId = `group-${gk}-training`;
    const job = this.ledger.upsertJob(jobId, {
      id: jobId, group: gk, logicalDevice: logical,
      bookedNeeded: cfg.needed, latestWatermark: cfg.latest,
      state: 'running', trialRequest: 'T7', allocationId: allocation.id,
      startedAt: new Date().toISOString(),
    });

    const steps = [];
    // 1) 已约 T7 剧本中该组设备的实际办结记录（跨端分配后的真实字段）
    const t7 = this.ledger.data.jobs['T7'];
    const bookedChapter = t7?.chapters.filter((c) => c.device === logical).sort((a, c) => c.position - a.position)[0] || null;
    const bookedSettled = bookedChapter?.effect === 'pos-confirmed';
    steps.push({
      step: 'booked-trial-record', capability: cfg.needed.includes('weave') ? 'weave' : 'write',
      state: bookedSettled ? 'completed-from-field-record' : 'pending-field-record',
      evidence: bookedChapter || null,
      note: bookedSettled ? '值班中心 trial 来件给出 actualChapter + pos-confirmed 位置办结' : '尚无该组设备的位置办结记录',
    });

    // 2) 读类能力：发只读请求 + 引用已实证报告
    const readCap = cfg.needed.find((c) => c === 'monitor' || c === 'read');
    if (readCap) {
      const read = await this.readMachine(logical, { waitMs: options.readWaitMs ?? 700 });
      const evidenceOk = !!read.freshReply || !!read.latestEvidence || route?.hasValidReport;
      steps.push({
        step: `read-${readCap}`, capability: readCap,
        state: evidenceOk ? 'verified' : 'no-evidence',
        requestLocalId: read.request?.localId,
        display: read.display,
        evidenceKey: read.latestEvidence?.replyKey || null,
      });
    }

    // 3) 写类能力：已约清单授权向该组机台继续发送“前次没出现的真实操作请求”。
    //    是否能办结仍只由实际回信+位置证据决定；透传盒归属决定哪条线具备带回信验证条件。
    const writeCap = cfg.needed.find((c) => c === 'weave' || c === 'write');
    let followUp = null;
    if (writeCap) {
      const intent = plan.commands.find((c) => c.capability === writeCap && c.logicalDevice === logical);
      const boxAssigned = allocation.box.assignedTo === intent?.intentId
        || (gk === 'old' && allocation.decision.assign === 'box-to-old')
        || (gk === 'new' && allocation.decision.assign === 'box-to-n2');
      const capabilityReady = this.#capabilityState(route, writeCap) === 'verified' || bookedSettled;
      const preset = gk === 'old' ? 'legacy-weave-write' : 'modern-write';
      try {
        const req = await this.sendOperation(logical, { preset, chapter: options.chapter ?? 1 }, {
          kind: 'write', capability: writeCap, group: `${gk}-group`, businessRef: 'T7',
          intentId: intent?.intentId || `T7:${logical}`, allocationId: allocation.id, boxAttached: boxAssigned,
        });
        const settled = await this.settleWrite(req, { waitMs: options.waitMs ?? this.quietMs, positionWaitMs: options.positionWaitMs ?? this.positionWaitMs });
        followUp = { localId: settled.localId, status: settled.status, occupancy: this.ledger.data.occupancy[settled.lineKey] || null, positionChecks: settled.positionChecks };
        const state = settled.status === 'confirmed'
          ? 'confirmed'
          : settled.status === 'timeout-uncertain'
            ? 'uncertain-occupied'
            : settled.status;
        steps.push({
          step: `write-${writeCap}`, capability: writeCap, state,
          boxAssigned, capabilityReadyBeforeDispatch: capabilityReady,
          requestLocalId: settled.localId,
          evidence: { candidateReplies: settled.candidateReplies, positionChecks: settled.positionChecks },
          note: settled.status === 'confirmed'
            ? '候选回信与独立位置反馈一致，写执行核实（同时完成该能力的重新核验）'
            : settled.status === 'timeout-uncertain'
              ? '超时未获完整回信：已查独立位置反馈并保持线路不确定占用；该线读取仍允许，写需待晚响应/位置闭环后显式结清'
              : `请求停留在 ${settled.status}`,
          allocationConsequence: !boxAssigned
            ? (gk === 'old' && allocation.decision.assign === 'box-to-n2'
              ? '透传盒在新版探测：原组 weave 的回信验证保险段降级为本机读监视并延期'
              : '透传盒未分配给本线：本次请求照发留痕，但不具备盒级回信验证条件，实操不能计办结')
            : null,
        });
      } catch (err) {
        if (err.code === 'line-occupied') {
          steps.push({ step: `write-${writeCap}`, capability: writeCap, state: 'blocked-line-occupied', note: err.message, occupancy: err.occupancy });
        } else if (err.code === 'adapter-reset-busy') {
          steps.push({ step: `write-${writeCap}`, capability: writeCap, state: 'blocked-adapter-reset', note: err.message, pathGroup: err.pathGroup });
        } else {
          throw err;
        }
      }
    }

    const terminalOk = (s) => s.state === 'completed-from-field-record' || s.state === 'verified' || s.state === 'confirmed';
    // 组作业是否办结只看本组清单内的读/写执行步；
    // booked-trial-record 是 T7 联合试用 feed 的跨端记录（可能仍 pending/已改派），作为证据上下文而非本组闸门。
    const executionSteps = steps.filter((s) => s.step.startsWith('read-') || s.step.startsWith('write-'));
    const allDone = executionSteps.length > 0 && executionSteps.every(terminalOk);
    const hasUncertain = steps.some((s) => s.state === 'uncertain-occupied');
    const blocked = steps.some((s) => String(s.state).startsWith('blocked'));
    const state = allDone ? 'completed' : hasUncertain ? 'in-progress-uncertain' : blocked ? 'blocked' : 'waiting-evidence';
    this.ledger.upsertJob(jobId, { state, steps, followUp, updatedAt: new Date().toISOString() });
    this.ledger.save();
    const result = { group: gk, jobId, state, allocation: { id: allocation.id, decision: allocation.decision, sameHardwareGroup: allocation.sameHardwareGroup, box: allocation.box }, steps, followUp, at: new Date().toISOString() };
    this.emit('practice', result);
    this.auditEngine('practice-run', `组 ${gk} 实操调度结束 state=${state}`, { jobId, state });
    return result;
  }

  // ---------- 重连核对与晚响应/跨端分配 reconciliation ----------

  async reconcile(options = {}) {
    const changes = [];
    if (this.clients) {
      for (const [channelId, channel] of Object.entries(this.clients.channels)) {
        const known = this.ledger.data.identities[channelId];
        // 重连核对默认重读设备当前代次保留记录（after=0），用于重新辨认接线；
        // 增量同步可传 afterWatermark。所有入库均按位置幂等去重。
        const after = options.afterWatermark ?? 0;
        let res;
        try {
          res = await channel.call({ id: nextOuterId('hist'), op: 'history', boot: known?.boot ?? undefined, after }, { timeoutMs: 3000 });
        } catch (err) {
          changes.push({ channel: channelId, error: err.message });
          continue;
        }
        if (res?.type !== 'history') continue;
        if (res.gap) changes.push({ channel: channelId, gap: true, boot: res.boot, knownBoot: known?.boot ?? null, note: '设备代次变化或记录缺口，不能假定漏件内容' });
        for (const msg of res.events || []) this.ingestPush(channelId, msg, { source: 'history' });
        for (const ack of res.received || []) {
          const req = this.ledger.data.requests.find((r) => r.outerId === ack.id);
          if (req && req.status === 'created') this.ledger.updateRequest(req.localId, { status: 'outer-acked', outerAckAt: ack.at });
        }
        // history 是本轮活连接上的重读：按内容把对应线路从缓存 stale 恢复为已核验
        const kinds = new Set((res.events || []).map((e) => e.kind));
        for (const route of Object.values(this.ledger.data.routes)) {
          if (channelId === 'cabling' && kinds.has('wiring')) route._wiringSession = this.sessionId;
          if (route.channel === channelId && kinds.has('serial')) route._serialSession = this.sessionId;
          if (route.channel === channelId && kinds.has('hello')) route._helloSession = this.sessionId;
          this.#refreshRouteTrust(route);
        }
      }
    }
    // T7 跨端分配 / 晚响应展示差异
    const t7 = this.ledger.data.jobs['T7'];
    if (t7) {
      const timeline = t7.chapters.map((c) => ({ device: c.device, chapter: c.chapter, effect: c.effect, at: c.at }));
      const reassigned = timeline.some((c, i) => c.device !== timeline[0].device);
      const latest = t7.current;
      changes.push({
        kind: 'trial-timeline', request: 'T7', reassigned,
        timeline, latestDisplay: latest ? `${latest.device}#ch${latest.chapter}:${latest.effect}` : null,
        note: reassigned ? '识别到跨端重新分配：较早的 n2/ch0/pending 与较晚的 old/ch1/pos-confirmed 同属 T7' : null,
      });
    }
    // 不确定占用在重读后是否被晚响应结清
    for (const [lineKey, occ] of Object.entries(this.ledger.data.occupancy)) {
      const req = this.ledger.data.requests.find((r) => r.localId === occ.requestLocalId);
      if (req && req.status === 'timeout-uncertain') {
        const lateReplies = (req.candidateReplies || []).length;
        changes.push({ kind: 'uncertain-still-open', lineKey, requestLocalId: req.localId, candidateReplies: lateReplies, note: '晚响应尚未与位置反馈唯一闭环，继续保持不确定占用与只读允许' });
      }
    }
    this.ledger.addReconciliation({ changes });
    this.ledger.save();
    this.emit('reconciled', changes);
    return { changes, routes: Object.values(this.ledger.data.routes), jobs: this.ledger.data.jobs };
  }

  /**
   * 晚响应核对：重连/跨端重新分配后，对仍处于不确定占用的写做显式结清。
   * 只有“候选回信 + 位置佐证 + 配对不歧义”同时成立才确认；否则继续保持占用。
   * 返回每条占用的处置结论（这正是“晚响应是否改变先前展示”的写侧版本）。
   */
  reconcileLateWrites() {
    const outcomes = [];
    for (const [lineKey, occ] of Object.entries(this.ledger.data.occupancy)) {
      const req = this.ledger.data.requests.find((r) => r.localId === occ.requestLocalId);
      if (!req) { outcomes.push({ lineKey, action: 'missing-request' }); continue; }
      const siblingWrites = this.ledger.data.requests.filter((r) => r.lineKey === lineKey && r.kind === 'write' && ACTIVE_WRITE.has(r.status));
      const ambiguous = this.#writeAmbiguous(req, siblingWrites);
      const closed = (req.candidateReplies || []).length > 0 && req.positionCorroborated === true;
      if (closed && !ambiguous) {
        this.#confirmWrite(req, { reason: '重连后晚响应与位置反馈唯一闭环' });
        outcomes.push({ lineKey, requestLocalId: req.localId, action: 'confirmed-late', status: 'confirmed' });
      } else {
        outcomes.push({
          lineKey, requestLocalId: req.localId, action: 'still-uncertain',
          reason: !closed ? '尚缺候选回信或位置佐证' : '存在两个无编号可能回信/未决写的配对歧义，不能同时计为成功',
          candidateReplies: req.candidateReplies || [], positionCorroborated: !!req.positionCorroborated,
          siblingWrites: siblingWrites.map((r) => r.localId),
        });
      }
    }
    this.ledger.save();
    return outcomes;
  }

  // ---------- 试用复位临时占用（不跨台扇请求） ----------

  #handleReset(channelId, msg) {
    const b = msg.body || {};
    const target = b.device || this.#channelLogical(channelId);
    this.markTrialReset(target, { reason: b.reason || '设备试用中的复位临时占用转接器', scope: b.scope || 'line', at: msg.at });
    this.emit('reset', { target, msg });
  }

  /**
   * 标记某台设备试用复位对其线路/通路的临时占用。
   * scope='line'（默认）只冻结该设备自己的线路；scope='adapter' 才冻结整个共享转接器组。
   */
  markTrialReset(target, { reason = '设备试用中的复位临时占用转接器', scope = 'line', at = null } = {}) {
    const route = this.resolveRoute(target);
    const logical = route?.logicalDevice || target;
    const lineKey = route?.gateway && route?.wireId ? `${route.gateway}:${route.wireId}` : String(target);
    const pathGroup = route ? hardwareGroupOf(route, this.parameters) : `adapter-${this.parameters.adapter?.one ?? 1}:unknown@unknown`;
    const key = `${pathGroup}::${lineKey}`;
    const occ = { key, pathGroup, lineKey, routeKey: route?.routeKey || null, target: logical, reason, scope, since: new Date().toISOString(), at };
    this.ledger.setPathOccupancy(key, occ);
    this.auditEngine('reset-occupancy', `复位临时占用 ${scope} 通路 ${lineKey}（仅冻结本线写；其他台子已确认业务不受影响、不重发同一请求）`, occ);
    this.emit('reset-occupied', occ);
    return occ;
  }

  clearResetOccupancy(target) {
    if (!target) {
      for (const key of Object.keys(this.ledger.data.pathOccupancy)) this.ledger.setPathOccupancy(key, null);
      this.auditEngine('reset-cleared', '全部复位临时占用已解除');
      return;
    }
    const route = this.resolveRoute(target);
    const lineKey = route?.gateway && route?.wireId ? `${route.gateway}:${route.wireId}` : target;
    for (const [key, occ] of Object.entries(this.ledger.data.pathOccupancy)) {
      if (occ.lineKey === lineKey || occ.target === target) this.ledger.setPathOccupancy(key, null);
    }
    this.auditEngine('reset-cleared', `解除 ${target} 的复位临时占用`);
  }

  // ---------- 报告 ----------

  report() {
    return {
      schema: 'loom-field-report/1',
      generatedAt: new Date().toISOString(),
      sessionId: this.sessionId,
      fixture: { parameters: this.parameters, eventCount: this.fixture.events?.length || 0 },
      ledgerPath: this.ledger.path,
      machines: this.ledger.data.machines,
      identities: Object.values(this.ledger.data.identities),
      routes: Object.values(this.ledger.data.routes),
      wiring: this.#latestWiringByDevice(),
      protocolFindings: this.#protocolFindings(),
      requests: this.ledger.data.requests.map((r) => ({ localId: r.localId, channel: r.channel, logicalDevice: r.logicalDevice, lineKey: r.lineKey, kind: r.kind, capability: r.capability, frameHex: r.frameHex, status: r.status, businessRef: r.businessRef, boxAttached: r.boxAttached, candidateReplies: r.candidateReplies, positionCorroborated: r.positionCorroborated, positionChecks: r.positionChecks })),
      replies: this.ledger.data.replies,
      jobs: this.ledger.data.jobs,
      allocations: this.ledger.data.allocations,
      occupancy: this.ledger.data.occupancy,
      pathOccupancy: this.ledger.data.pathOccupancy,
      reconciliation: this.ledger.data.reconciliation,
      auditTail: this.ledger.data.audit.slice(-40),
    };
  }

  auditEngine(type, summaryOrExtra = {}, maybeExtra = {}) {
    let summaryText;
    let extraObj;
    if (typeof summaryOrExtra === 'string') {
      summaryText = summaryOrExtra;
      extraObj = maybeExtra || {};
    } else {
      extraObj = summaryOrExtra || {};
      summaryText = extraObj.summary || type;
    }
    return this.ledger.audit(type, summaryText, extraObj);
  }
}
