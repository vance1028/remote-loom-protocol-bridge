import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { start } from '../tools/bench.mjs';
import { Ledger } from '../src/ledger.mjs';
import { FieldStation, LineOccupiedError, AdapterBusyError } from '../src/engine.mjs';
import {
  encodeLegacy, encodeModern, parseFrame, FrameStreamDecoder, legacyChecksum,
} from '../src/protocol.mjs';

const fixture = JSON.parse(await readFile(new URL('../fixtures/station.json', import.meta.url), 'utf8'));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function setupStation(t, options = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'loom-field-'));
  const ledgerPath = join(dir, 'ledger.json');
  const bench = await start(fixture);
  const ledger = new Ledger(ledgerPath);
  const station = new FieldStation({
    fixture, ledger, addresses: bench.addresses,
    quietMs: options.quietMs ?? 5000,
    positionWaitMs: options.positionWaitMs ?? 900,
    ...options.station,
  });
  await station.connect();
  t.after(async () => {
    await station.close().catch(() => {});
    await bench.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });
  return { dir, ledgerPath, bench, ledger, station, controller: station.clients.controller };
}

async function inject(controller, id, kind, body) {
  return controller.inject(id, kind, body);
}

test('合成协议向量、校验和与流式分帧（含采样边界）', () => {
  // 文档公布的旧例
  const echo = parseFrame('7e100203157f');
  assert.equal(echo.ok, true);
  assert.equal(echo.protocol, 'legacy');
  assert.equal(echo.checksum, 0x15);
  assert.equal(echo.bodyHex, '100203');
  assert.equal(legacyChecksum([0x10, 0x02, 0x03]), 0x15);
  assert.equal(encodeLegacy([0x10, 0x02, 0x03]).toString('hex'), '7e100203157f');

  const reply = parseFrame('7e100402167f');
  assert.equal(reply.ok, true);
  assert.equal(reply.checksumValid, true);
  assert.equal(reply.bodyHex, '100402');

  // 新例：02 帧头 + 长度 02 + 载荷 0555 + 03
  const modern = parseFrame('0202055503');
  assert.equal(modern.ok, true);
  assert.equal(modern.length, 2);
  assert.equal(modern.payloadHex, '0555');
  assert.equal(encodeModern([0x05, 0x55]).toString('hex'), '0202055503');

  // 坏校验和不得被当成回信
  const bad = parseFrame('7e100203107f');
  assert.equal(bad.ok, false);
  assert.match(bad.reason, /校验和/);
  // 长度字节与实际不符
  assert.equal(parseFrame('0203055503').ok, false);

  // 流式分帧：两帧粘连 + 任意 3 字节切块 + 噪声前缀
  const stream = new FrameStreamDecoder({ maxFrameLength: 64 });
  const blob = Buffer.concat([
    Buffer.from('aa bb', 'hex'),
    encodeLegacy([0x10, 0x02, 0x03]),
    encodeModern([0x05, 0x55]),
  ]);
  let frames = [];
  for (let i = 0; i < blob.length; i += 3) {
    const out = stream.push(blob.subarray(i, i + 3));
    frames.push(...out.frames);
  }
  assert.equal(frames.length, 2);
  assert.deepEqual(frames.map((f) => f.hex), ['7e100203157f', '0202055503']);
});

test('剧本回放：辨认实际接线、身份、报文结构与 T7 跨端分配', async (t) => {
  const { station, ledger } = await setupStation(t);
  station.enterMachine({ key: 'n2', label: '新到新版轮询织造机', claimedProtocol: 'modern', channel: 'new-serial', candidateAddress: 37 });
  await station.advanceTimeline({ stepMs: 5 });
  const disc = await station.discover();

  const oldRoute = disc.routes.find((r) => r.routeKey === 'old');
  const n2Route = disc.routes.find((r) => r.routeKey === 'n2');
  assert.equal(oldRoute.trust, 'verified');
  assert.equal(n2Route.trust, 'verified');
  assert.deepEqual([oldRoute.gateway, oldRoute.wireId, oldRoute.panel, oldRoute.plug, oldRoute.protocol], ['G', '1', 'p0', 't1', 'legacy']);
  assert.deepEqual([n2Route.gateway, n2Route.wireId, n2Route.panel, n2Route.plug, n2Route.protocol], ['G', '2', 'p0', 'p2', 'modern']);

  assert.equal(disc.protocolFindings.legacy.valid, 3);
  assert.equal(disc.protocolFindings.legacy.echoes, 1);
  assert.equal(disc.protocolFindings.legacy.genuine, 2);
  assert.equal(disc.protocolFindings.modern.genuine, 1);

  const identity = ledger.data.identities['new-serial'];
  assert.equal(identity.name, 'n2');
  assert.equal(identity.generation, 10);
  assert.deepEqual(identity.features, ['monitor', 'read']);

  assert.deepEqual(oldRoute.issuableCommands.sort(), ['monitor', 'weave']);
  assert.deepEqual(n2Route.issuableCommands.sort(), ['monitor', 'read']);
  assert.ok(!n2Route.issuableCommands.includes('write'));

  // 录入的新机台经本轮证据绑定，候选地址 37 只作备注
  const machine = ledger.data.machines.find((m) => m.key === 'n2');
  assert.equal(machine.status, 'verified');
  assert.equal(machine.routeKey, 'n2');
  assert.equal(machine.candidateAddress, 37);

  // T7：n2/ch0/pending 之后跨端分配为 old/ch1/pos-confirmed
  const t7 = ledger.data.jobs['T7'];
  assert.ok(t7);
  assert.equal(t7.chapters.length, 2);
  assert.equal(t7.current.device, 'old');
  assert.equal(t7.current.chapter, 1);
  assert.equal(t7.current.effect, 'pos-confirmed');
  assert.ok(ledger.data.reconciliation.some((r) => r.type === 'display-change' && r.to.includes('old')));

  const plan = station.planTrial('T7');
  assert.equal(plan.sameHardwareGroup, true);
  assert.equal(plan.hardwareGroups.length, 1);
  assert.equal(plan.contention, true);
  assert.equal(plan.box.count, 1);
  assert.equal(plan.decision.assign, 'box-to-old');
  assert.ok(plan.mustReverify.some((m) => m.route === 'n2' && m.capability === 'write'));
  assert.ok(plan.stillValidViews.some((v) => v.route === 'old' && v.kind === 'legacy-tension-report'));
});

test('成功写闭环：回显不是执行，候选回信+位置反馈一致才确认', async (t) => {
  const { station, controller, ledger } = await setupStation(t);
  await station.advanceTimeline({ stepMs: 5 });

  const req = await station.sendOperation('old', { preset: 'legacy-weave-write', chapter: 1 }, {
    kind: 'write', capability: 'weave', businessRef: 'T7',
  });
  assert.equal(req.frameHex, '7e100701187f'); // 正文 10 07 01 校验 0x18

  const confirmed = station.waitForEvent('write-confirmed', { timeoutMs: 3000 });
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: req.frameHex, localTick: 101, direction: 'echo', boot: 5 });
  await sleep(30);
  const replyHex = encodeLegacy([0x10, 0x08, 0x01]).toString('hex'); // 7e100801197f
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: replyHex, localTick: 130, direction: 'receive', boot: 5 });
  await sleep(30);
  await inject(controller, 'cabling', 'local-read', { device: 'old', position: 57 }); // 水位 56 -> 57
  const evt = await confirmed;
  assert.ok(evt, '应在回信与位置反馈齐备后发出 write-confirmed');

  const updated = ledger.data.requests.find((r) => r.localId === req.localId);
  assert.equal(updated.status, 'confirmed');
  assert.equal(updated.positionCorroborated, true);
  assert.deepEqual(ledger.data.occupancy, {});
  assert.ok(station.getRouteByLogical('old').verifiedCapabilities.includes('weave'));
  assert.ok(ledger.data.audit.some((a) => a.type === 'echo-matched' && a.requestLocalId === req.localId));

  const benchReqs = (await controller.requests()).requests;
  assert.ok(benchReqs.some((r) => r.device === 'old-serial' && r.command.frameHex === req.frameHex));
});

test('写超时：查位置反馈并保持不确定占用；读取放行；两个无编号回信不得双成功', async (t) => {
  const { station, controller, ledger } = await setupStation(t, { positionWaitMs: 500 });
  await station.advanceTimeline({ stepMs: 5 });

  const req2 = await station.sendOperation('old', { preset: 'legacy-weave-write', chapter: 2 }, {
    kind: 'write', capability: 'weave',
  });
  assert.equal(req2.frameHex, '7e100702197f'); // 10 07 02 -> 0x19

  const settledP = station.settleWrite(req2, { waitMs: 150, positionWaitMs: 450 });
  await sleep(60);
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: req2.frameHex, localTick: 110, direction: 'echo', boot: 5 });
  const settled = await settledP;
  assert.equal(settled.status, 'timeout-uncertain');
  assert.ok(ledger.data.occupancy['G:1'], '超时写必须保持线路不确定占用');
  assert.equal(ledger.data.occupancy['G:1'].requestLocalId, req2.localId);

  // 同线再写必须被占用拦截（错误类型可被操作员识别）
  await assert.rejects(
    () => station.sendOperation('old', { preset: 'legacy-weave-write' }, { kind: 'write' }),
    (err) => err instanceof LineOccupiedError && err.code === 'line-occupied',
  );

  // 独立可查实的读取继续允许
  const readP = station.readMachine('old', { waitMs: 1500 });
  await sleep(100);
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x04, 0x02]).toString('hex'), localTick: 200, direction: 'receive', boot: 5 });
  const readRes = await readP;
  assert.equal(readRes.freshReply?.status, 'read-confirmed');
  assert.match(readRes.display || '', /张紧回报/);

  // 两个没有业务编号的可能回信
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x09, 0x01]).toString('hex'), localTick: 220, direction: 'receive', boot: 5 });
  await sleep(30);
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x09, 0x02]).toString('hex'), localTick: 230, direction: 'receive', boot: 5 });
  await sleep(80);

  const w2 = ledger.data.requests.find((r) => r.localId === req2.localId);
  assert.equal(w2.status, 'timeout-uncertain', '歧义下不得自动判成功');
  assert.equal(w2.candidateReplies.length, 2);
  assert.equal(w2.correlation.ambiguous, true);
  const late = station.reconcileLateWrites();
  const item = late.find((o) => o.requestLocalId === req2.localId);
  assert.equal(item.action, 'still-uncertain');
  assert.ok(ledger.data.occupancy['G:1'], '歧义未闭环前占用保持');
});

test('重连后缓存候选不自动认现行接线；history 重读恢复；晚闭环重新核验新机写', async (t) => {
  const ctx = await setupStation(t);
  const { bench, ledgerPath } = ctx;
  const A = ctx.station;
  A.enterMachine({ key: 'n2', label: '新到机台', claimedProtocol: 'modern', channel: 'new-serial', candidateAddress: 12 });
  await A.advanceTimeline({ stepMs: 5 });
  await A.discover();
  assert.equal(A.getRouteByLogical('old').trust, 'verified');
  await A.close(); // 模拟值班中心断网后程序重开（同一台账）

  const ledgerB = new Ledger(ledgerPath);
  const B = new FieldStation({ fixture, ledger: ledgerB, addresses: bench.addresses, quietMs: 5000, positionWaitMs: 900 });
  await B.connect();
  t.after(async () => { await B.close().catch(() => {}); });

  // 刚重连、尚未重读本轮证据：缓存路由一律不得直接算现行接线
  const discB = await B.discover();
  assert.ok(discB.routes.length >= 2);
  assert.ok(discB.routes.every((r) => r.trust === 'cached-stale'), discB.routes.map((r) => `${r.routeKey}:${r.trust}`).join(','));
  // 断网期间获得的本机作业仍在台账里
  assert.ok(ledgerB.data.machines.some((m) => m.key === 'n2'));
  assert.ok(ledgerB.data.jobs['T7']);

  // 活连接上重读设备当前代次保留记录 -> 重新辨认
  await B.reconcile();
  const afterReconcile = Object.values(ledgerB.data.routes);
  assert.ok(afterReconcile.every((r) => r.trust === 'verified'), afterReconcile.map((r) => `${r.routeKey}:${r.trust}`).join(','));
  // 重放同一 T7 章节不得重复产生 display-change（章节键幂等）
  assert.equal(ledgerB.data.reconciliation.filter((r) => r.type === 'display-change').length, 1);

  // 重连后给新机继续发真实写请求，并用实际回信+位置反馈完成能力重新核验
  const reqN = await B.sendOperation('n2', { preset: 'modern-write', chapter: 1 }, { kind: 'write', capability: 'write' });
  assert.equal(reqN.frameHex, '020306013303');
  const confirmed = B.waitForEvent('write-confirmed', { timeoutMs: 3000 });
  await inject(B.clients.controller, 'new-serial', 'serial', { gateway: 'G', wireId: '2', bytes: reqN.frameHex, localTick: 300, direction: 'echo', boot: 10 });
  await sleep(30);
  await inject(B.clients.controller, 'new-serial', 'serial', { gateway: 'G', wireId: '2', bytes: encodeModern([0x07, 0x02]).toString('hex'), localTick: 320, direction: 'receive', boot: 10 });
  await sleep(30);
  await inject(B.clients.controller, 'cabling', 'local-read', { device: 'n2', position: 52 }); // 水位 51 -> 52
  await confirmed;
  assert.equal(ledgerB.data.requests.find((r) => r.localId === reqN.localId).status, 'confirmed');
  assert.ok(B.getRouteByLogical('n2').verifiedCapabilities.includes('write'));

  // 单台通道分别断接/重连：old-serial 断开即降 stale，重连+重读后恢复
  await B.clients.controller.deviceAction('isolate', 'old-serial');
  await sleep(120);
  assert.equal(B.getRouteByLogical('old').trust, 'cached-stale');
  await B.clients.controller.deviceAction('connect', 'old-serial');
  await B.reconnectChannel('old-serial');
  assert.equal(B.getRouteByLogical('old').trust, 'cached-stale');
  await B.reconcile();
  assert.equal(B.getRouteByLogical('old').trust, 'verified');
});

test('试用复位临时占用只冻结本线，不向其他台子扇出同一请求', async (t) => {
  const { station, controller } = await setupStation(t);
  await station.advanceTimeline({ stepMs: 5 });

  const before = (await controller.requests()).requests;
  const oldBefore = before.filter((r) => r.device === 'old-serial').length;

  station.markTrialReset('old', { reason: '试用中的复位临时占用转接器' });
  await assert.rejects(
    () => station.sendOperation('old', { preset: 'legacy-weave-write' }, { kind: 'write' }),
    (err) => err instanceof AdapterBusyError && err.code === 'adapter-reset-busy',
  );

  // 其他台子（n2）已确认的业务不受影响：精确下发一次
  const reqN = await station.sendOperation('n2', { preset: 'modern-write' }, { kind: 'write', capability: 'write' });
  await station.settleWrite(reqN, { waitMs: 80, positionWaitMs: 80 });
  const after = (await controller.requests()).requests;
  assert.equal(after.filter((r) => r.device === 'old-serial').length, oldBefore, '复位期间不得向老台重发/扇出请求');
  const n2Hits = after.filter((r) => r.device === 'new-serial' && r.command.frameHex === reqN.frameHex);
  assert.equal(n2Hits.length, 1, '新台请求只发一次');

  // 复位来件本身也能建立占用
  station.clearResetOccupancy('old');
  await inject(controller, 'old-serial', 'reset', { device: 'old', reason: 'trial reset' });
  await sleep(50);
  assert.ok(Object.keys(station.ledger.data.pathOccupancy).length >= 1);
  await assert.rejects(
    () => station.sendOperation('old', { preset: 'legacy-weave-write' }, { kind: 'write' }),
    AdapterBusyError,
  );
  station.clearResetOccupancy();
  const reqOld = await station.sendOperation('old', { preset: 'legacy-weave-write', chapter: 3 }, { kind: 'write' });
  assert.ok(reqOld.localId);
});

test('台账原子持久化并可重新加载', () => {
  const dir = mkdtempSync(join(tmpdir(), 'loom-ledger-'));
  const path = join(dir, 'ledger.json');
  const a = new Ledger(path);
  a.enterMachine({ key: 'm1', label: '持久化机台', claimedProtocol: 'legacy', channel: 'old-serial' });
  a.audit('x', 'y');
  const b = new Ledger(path);
  assert.equal(b.data.machines[0].key, 'm1');
  assert.equal(b.data.audit.some((e) => e.type === 'x'), true);
  rmSync(dir, { recursive: true, force: true });
});

test('CLI 帮助与录入命令可独立运行', () => {
  const help = spawnSync(process.execPath, ['tools/field.mjs', '--help'], { cwd: new URL('../', import.meta.url).pathname, encoding: 'utf8' });
  assert.equal(help.status, 0, help.stderr);
  assert.match(help.stdout, /demo/);
  assert.match(help.stdout, /add-machine/);
  const dir = mkdtempSync(join(tmpdir(), 'loom-cli-'));
  const ledgerPath = join(dir, 'ledger.json');
  const add = spawnSync(process.execPath, ['tools/field.mjs', 'add-machine', '--name', 'CLI新机', '--protocol', 'modern', '--channel', 'new-serial', '--ledger', ledgerPath, '--json'], { cwd: new URL('../', import.meta.url).pathname, encoding: 'utf8' });
  assert.equal(add.status, 0, add.stderr);
  const saved = JSON.parse(readFileSync(ledgerPath, 'utf8'));
  assert.equal(saved.machines[0].label, 'CLI新机');
  rmSync(dir, { recursive: true, force: true });
});

test('回归：实时等待路径上两个无编号候选+位置佐证也不得自动确认（歧义闸门）', async (t) => {
  const { station, controller, ledger } = await setupStation(t);
  await station.advanceTimeline({ stepMs: 5 });
  let confirmedFired = false;
  station.on('write-confirmed', () => { confirmedFired = true; });

  const req = await station.sendOperation('old', { preset: 'legacy-weave-write', chapter: 7 }, { kind: 'write', capability: 'weave' });
  const settleP = station.settleWrite(req, { waitMs: 400, positionWaitMs: 250 });
  await sleep(50);
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: req.frameHex, localTick: 520, direction: 'echo', boot: 5 });
  await sleep(20);
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x08, 0x07]).toString('hex'), localTick: 540, direction: 'receive', boot: 5 });
  await sleep(20);
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x09, 0x09]).toString('hex'), localTick: 560, direction: 'receive', boot: 5 });
  await sleep(20);
  await inject(controller, 'cabling', 'local-read', { device: 'old', position: 60 }); // 水位 56 -> 60
  const settled = await settleP;

  assert.equal(settled.status, 'timeout-uncertain');
  assert.equal(confirmedFired, false, '歧义未消除前不得发出 write-confirmed');
  const w = ledger.data.requests.find((r) => r.localId === req.localId);
  assert.equal(w.candidateReplies.length, 2);
  assert.equal(w.correlation.ambiguous, true);
  assert.ok(ledger.data.occupancy['G:1']);
  const late = station.reconcileLateWrites();
  assert.equal(late.find((o) => o.requestLocalId === req.localId).action, 'still-uncertain');
});

test('回归：与本端帧逐字节相同的来件即使标成 receive 也按回显处理', async (t) => {
  const { station, controller, ledger } = await setupStation(t);
  await station.advanceTimeline({ stepMs: 5 });

  const req = await station.sendOperation('old', { preset: 'legacy-weave-write', chapter: 8 }, { kind: 'write', capability: 'weave' });
  const settleP = station.settleWrite(req, { waitMs: 400, positionWaitMs: 250 });
  await sleep(50);
  // 误导性标注：direction=receive，但字节就是我们刚发出的帧（机台/短路回显）
  await inject(controller, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: req.frameHex, localTick: 700, direction: 'receive', boot: 5 });
  await sleep(30);
  await inject(controller, 'cabling', 'local-read', { device: 'old', position: 61 });
  const settled = await settleP;

  assert.equal(settled.status, 'timeout-uncertain');
  assert.equal((settled.candidateReplies || []).length, 0, '回显不得成为写候选回信');
  assert.ok(ledger.data.audit.some((a) => a.type === 'echo-matched' && a.requestLocalId === req.localId));
  assert.ok(ledger.data.occupancy['G:1']);
});

test('目标别名 new 解析到 n2 线路（API 与 CLI 共用 resolveRoute）', async (t) => {
  const { station } = await setupStation(t);
  await station.advanceTimeline({ stepMs: 5 });
  assert.equal(station.resolveRoute('new')?.routeKey, 'n2');
  assert.equal(station.resolveRoute('new')?.protocol, 'modern');
  const read = await station.readMachine('new', { waitMs: 200 });
  assert.match(read.display || '', /轮询/);
});
