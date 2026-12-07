// 本地作业台账：断网/重连后保留值班中心已获得的实际本机作业。
// 所有记录以稳定键去重，写入采用临时文件 + rename 原子替换。
import { mkdirSync, readFileSync, writeFileSync, renameSync, existsSync, copyFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { randomUUID } from 'node:crypto';

export const LEDGER_SCHEMA = 'loom-field-ledger/1';

export function freshLedger() {
  return {
    schema: LEDGER_SCHEMA,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    runSeq: 0,
    station: null,
    machines: [],          // 操作员录入的新机台（声称信息，不代表已验证）
    identities: {},         // bench 设备 id -> 联机核验到的设备身份/能力
    wiring: [],             // 接线板来件（按序，去重）
    routes: {},             // 逻辑设备名 -> 已辨认的实际线路
    observations: [],       // 全部原始来件 + 解码结果（持久证据）
    requests: [],           // 本程序发出的代理命令/真实操作请求
    replies: [],            // 解码并关联的回信记录
    jobs: {},               // 两组师傅的已约实操（按业务请求号）
    allocations: [],        // 透传盒/硬件通路调配记录
    occupancy: {},          // lineKey -> 不确定写占用
    pathOccupancy: {},      // pathGroup -> 复位等临时占用
    reconciliation: [],     // 重连核对结论
    audit: [],              // 审计事件
  };
}

function obsKey(msg) {
  return `${msg.device}:${msg.boot}:${msg.position}:${msg.kind}`;
}

export class Ledger {
  constructor(path) {
    this.path = resolve(path);
    this.data = this.#load();
    this._saveQueued = false;
  }

  #load() {
    if (!existsSync(this.path)) return freshLedger();
    try {
      const parsed = JSON.parse(readFileSync(this.path, 'utf8'));
      if (parsed?.schema !== LEDGER_SCHEMA) {
        const backup = `${this.path}.corrupt-${Date.now()}`;
        try { copyFileSync(this.path, backup); } catch { /* 忽略备份失败 */ }
        return freshLedger();
      }
      return { ...freshLedger(), ...parsed };
    } catch {
      const backup = `${this.path}.unreadable-${Date.now()}`;
      try { copyFileSync(this.path, backup); } catch { /* 忽略 */ }
      return freshLedger();
    }
  }

  /** 同步原子落盘；关键状态变更后调用。 */
  save() {
    this.data.updatedAt = new Date().toISOString();
    mkdirSync(dirname(this.path), { recursive: true });
    const tmp = `${this.path}.tmp-${process.pid}-${randomUUID().slice(0, 8)}`;
    writeFileSync(tmp, JSON.stringify(this.data, null, 2), 'utf8');
    renameSync(tmp, this.path);
    return this;
  }

  audit(type, summary, extra = {}) {
    const seq = ++this.data.runSeq;
    const entry = { seq, at: new Date().toISOString(), type, summary, ...extra };
    this.data.audit.push(entry);
    if (this.data.audit.length > 2000) this.data.audit.shift();
    this.save(); // 审计是现场留存记录，立即原子落盘
    return entry;
  }

  setStation(station) {
    this.data.station = { ...this.data.station, ...station };
    this.save();
  }

  /** 录入一台新到机台（操作员声明；后续必须由联机证据核验）。 */
  enterMachine(input) {
    // 仅以显式 key 做幂等合并；不用 channel+协议模糊匹配，
    // 否则同一通道上录入第二台机会把第一台的标签覆盖。
    const key = input.key || `m-${String(input.name || input.label || 'machine').toLowerCase().replace(/[^a-z0-9]+/g, '-')}-${randomUUID().slice(0, 6)}`;
    const existing = input.key ? this.data.machines.find((m) => m.key === key) : null;
    const record = {
      key,
      label: input.label || input.name || key,
      claimedProtocol: input.claimedProtocol || 'unknown', // legacy | modern | unknown
      claimedModel: input.claimedModel || null,            // 仅作录入备注，绝不据此替设备回答
      candidateAddress: input.candidateAddress ?? null,    // 候选地址（可能来自上一轮缓存）
      channel: input.channel || null,                      // 对应的台架设备通道 id
      note: input.note || '',
      enteredAt: existing?.enteredAt || new Date().toISOString(),
      enteredBy: input.enteredBy || 'operator',
      status: existing?.status || 'registered',
      verifiedAt: existing?.verifiedAt || null,
      routeKey: existing?.routeKey || null,
    };
    if (existing) Object.assign(existing, record);
    else this.data.machines.push(record);
    this.audit('machine-entered', `录入机台 ${record.label}（声称协议 ${record.claimedProtocol}）`, { machineKey: record.key });
    this.save();
    return existing || record;
  }

  linkMachine(machineKey, routeKey, patch = {}) {
    const m = this.data.machines.find((item) => item.key === machineKey);
    if (!m) return null;
    m.routeKey = routeKey;
    m.status = 'verified';
    m.verifiedAt = new Date().toISOString();
    Object.assign(m, patch);
    this.save();
    return m;
  }

  upsertIdentity(channelId, patch) {
    const current = this.data.identities[channelId] || { channel: channelId, firstSeenAt: new Date().toISOString() };
    Object.assign(current, patch, { lastSeenAt: new Date().toISOString() });
    this.data.identities[channelId] = current;
    return current;
  }

  addWiring(msg, body) {
    const key = obsKey(msg);
    if (this.data.wiring.some((w) => w.key === key)) return false;
    this.data.wiring.push({ key, at: msg.at, position: msg.position, boot: msg.boot, body });
    return true;
  }

  upsertRoute(routeKey, patch) {
    const current = this.data.routes[routeKey] || { routeKey, firstSeenAt: new Date().toISOString(), evidence: [] };
    Object.assign(current, patch, { lastSeenAt: new Date().toISOString() });
    current.evidence = Array.from(new Set([...(current.evidence || []), ...(patch.evidence || [])]));
    this.data.routes[routeKey] = current;
    return current;
  }

  /** 记录一条原始来件及解码结果；按设备代次+位置去重。返回 {record, duplicated}。 */
  addObservation(msg, decoded = null, extra = {}) {
    const key = obsKey(msg);
    const existing = this.data.observations.find((o) => o.key === key);
    if (existing) {
      // 同一位置的重复推送（例如重放）不重复入账，但允许补充解码
      if (decoded && !existing.decoded) existing.decoded = decoded;
      return { record: existing, duplicated: true };
    }
    const record = {
      key,
      at: msg.at,
      device: msg.device,
      boot: msg.boot,
      position: msg.position,
      kind: msg.kind,
      body: msg.body,
      decoded,
      receivedAt: new Date().toISOString(),
      ...extra,
    };
    this.data.observations.push(record);
    if (this.data.observations.length > 2000) this.data.observations.splice(0, this.data.observations.length - 2000);
    return { record, duplicated: false };
  }

  addRequest(req) {
    const existing = this.data.requests.find((r) => r.localId === req.localId);
    if (existing) { Object.assign(existing, req); return existing; }
    this.data.requests.push(req);
    return req;
  }

  updateRequest(localId, patch) {
    const req = this.data.requests.find((r) => r.localId === localId);
    if (!req) return null;
    Object.assign(req, patch, { updatedAt: new Date().toISOString() });
    return req;
  }

  addReply(reply) {
    const key = reply.replyKey || `${reply.device}:${reply.position ?? ''}:${reply.hex}`;
    const existing = this.data.replies.find((r) => r.replyKey === key);
    if (existing) return { record: existing, duplicated: true };
    const record = { replyKey: key, receivedAt: new Date().toISOString(), ...reply };
    this.data.replies.push(record);
    return { record, duplicated: false };
  }

  upsertJob(id, patch = {}) {
    const existing = this.data.jobs[id];
    this.data.jobs[id] = { ...(existing || {}), ...patch, id, updatedAt: new Date().toISOString() };
    return this.data.jobs[id];
  }

  addAllocation(allocation) {
    this.data.allocations.push(allocation);
    this.save();
    return allocation;
  }

  setOccupancy(lineKey, occupancy) {
    if (occupancy === null) delete this.data.occupancy[lineKey];
    else this.data.occupancy[lineKey] = occupancy;
    this.save();
  }

  setPathOccupancy(pathGroup, occupancy) {
    if (occupancy === null) delete this.data.pathOccupancy[pathGroup];
    else this.data.pathOccupancy[pathGroup] = occupancy;
    this.save();
  }

  addReconciliation(entry) {
    this.data.reconciliation.push({ at: new Date().toISOString(), ...entry });
    this.save();
  }

  /** 导出供报告/校验使用的精简快照（不含完整大对象也可直接用 data）。 */
  snapshot() {
    return structuredCloneSafe(this.data);
  }
}

function structuredCloneSafe(value) {
  return JSON.parse(JSON.stringify(value));
}
