// 端到端现场演练（合成台架剧本驱动）。
//
// 角色分离：本文件像 test/field.test.mjs 一样，通过台架控制端 inject 送来“现场来件”
// （回显、真回信、独立位置反馈、复位、晚响应），用来驱动 FieldStation 的证据状态机；
// FieldStation 本身绝不替设备编造回答。演练产出结构化检查清单与报告，供操作员/验收核对。
import { readFile, writeFile, mkdir } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { start } from '../tools/bench.mjs';
import { BenchHandle } from './bench-client.mjs';
import { Ledger, freshLedger } from './ledger.mjs';
import { FieldStation } from './engine.mjs';
import { encodeLegacy, encodeModern } from './protocol.mjs';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const DEFAULT_FIXTURE = resolve(REPO_ROOT, 'fixtures', 'station.json');
// 演练是自带剧本的可重复彩排：每次使用独立的 drill 台账并在开场重置，
// 不与操作员长期台账 data/field-ledger.json 混用（后者的不确定占用必须跨进程保留）。
const DEFAULT_LEDGER = resolve(REPO_ROOT, 'data', 'drill-ledger.json');
const DEFAULT_REPORT = resolve(REPO_ROOT, 'data', 'field-report.json');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function injectRig(station, deviceId, kind, body) {
  await station.clients.controller.inject(deviceId, kind, body);
}

/** 等待某组最新一条写请求出现在台账中（runPractice 先做读步骤，写稍后下发）。 */
async function waitForGroupWrite(ledger, group, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const req = ledger.data.requests.filter((r) => r.kind === 'write' && r.group === group).sort((a, b) => b.seq - a.seq)[0];
    if (req) return req;
    await sleep(20);
  }
  throw new Error(`等待 ${group} 写请求超时`);
}

export async function runDrill(options = {}) {
  const fixturePath = options.fixturePath || DEFAULT_FIXTURE;
  const ledgerPath = options.ledgerPath || DEFAULT_LEDGER;
  const reportPath = options.reportPath || DEFAULT_REPORT;
  const log = options.log || ((line) => process.stdout.write(`${line}\n`));
  const fixture = JSON.parse(await readFile(fixturePath, 'utf8'));

  const checks = [];
  const check = (id, ok, detail) => {
    checks.push({ id, ok: !!ok, detail: typeof detail === 'string' ? detail : JSON.stringify(detail) });
    log(`${ok ? '✅' : '❌'} ${id}${detail !== undefined ? ` — ${typeof detail === 'string' ? detail : JSON.stringify(detail)}` : ''}`);
  };

  const bench = await start(fixture);
  const handle = new BenchHandle({ addresses: bench.addresses }); // 演练自行关闭 bench
  const ledger = new Ledger(ledgerPath);
  ledger.data = freshLedger(); // 彩排每次从干净台账开始，保证可重复运行
  ledger.save();
  const station = new FieldStation({
    fixture, ledger, handle,
    quietMs: options.quietMs ?? 6000,
    positionWaitMs: options.positionWaitMs ?? 400,
    boxCount: 1,
  });
  const frames = { oldVerified: null, newVerified: null, unsafe: null };
  let secondStation = null;

  try {
    await station.connect();
    log(`台架已联机：controller=${bench.addresses.controller}`);
    for (const [id, info] of Object.entries(bench.addresses.devices)) {
      log(`  - ${id}: ${info.mode} 127.0.0.1:${info.port}`);
    }

    // 0) 操作员录入新到机台（声称信息，后续以证据核验）
    const machine = station.enterMachine({
      key: 'n2', label: '新到新版轮询织造机（操作员录入）', claimedProtocol: 'modern',
      channel: 'new-serial', candidateAddress: 37, note: '培训中心新到，待实地发现线路',
    });
    check('machine-entered', !!machine.key, machine.label);

    // 1) 推进剧本时钟，释放接线/回显/真回信/hello/trial 来件
    await station.advanceTimeline({ stepMs: 12 });
    const disc = await station.discover();
    const oldRoute = disc.routes.find((r) => r.routeKey === 'old');
    const n2Route = disc.routes.find((r) => r.routeKey === 'n2');
    check('wiring-and-routes-verified',
      oldRoute?.trust === 'verified' && n2Route?.trust === 'verified' &&
      oldRoute.wireId === '1' && n2Route.wireId === '2' && oldRoute.plug === 't1' && n2Route.plug === 'p2',
      { old: `${oldRoute?.panel}/${oldRoute?.plug}/wire${oldRoute?.wireId}`, n2: `${n2Route?.panel}/${n2Route?.plug}/wire${n2Route?.wireId}` });
    check('legacy-codec-echo-vs-reply',
      disc.protocolFindings.legacy?.echoes === 1 && disc.protocolFindings.legacy?.genuine === 2 && disc.protocolFindings.legacy?.valid === 3,
      { echoes: disc.protocolFindings.legacy?.echoes, genuine: disc.protocolFindings.legacy?.genuine });
    check('modern-codec-and-identity',
      disc.protocolFindings.modern?.genuine === 1 && ledger.data.identities['new-serial']?.features?.join(',') === 'monitor,read',
      ledger.data.identities['new-serial']?.features);
    check('no-write-capability-for-n2-yet', !n2Route.issuableCommands.includes('write'), n2Route.issuableCommands);

    // 2) 同一次试用请求 T7 的通路区分与唯一透传盒分配（默认保守策略：盒保留给原组老协议）
    const plan = station.planTrial('T7');
    check('same-hardware-group-and-one-box', plan.sameHardwareGroup && plan.box.count === 1 && plan.decision.assign === 'box-to-old',
      { groups: plan.hardwareGroups, assign: plan.decision.assign });
    check('reads-still-valid', plan.stillValidViews.length >= 4, `${plan.stillValidViews.length} 条查看证据仍成立`);
    check('new-write-must-reverify', plan.mustReverify.some((m) => m.route === 'n2' && m.capability === 'write'),
      plan.mustReverify.map((m) => m.route));
    const t7 = ledger.data.jobs['T7'];
    check('t7-cross-end-reassignment-recorded', t7?.current?.device === 'old' && t7?.current?.effect === 'pos-confirmed',
      t7?.chapters?.map((c) => `${c.device}/ch${c.chapter}/${c.effect}`));

    // 3) 原组实操（盒->老协议）：runPractice 内部下发新织造写；
    //    演练在其证据等待期间注入“回显 + 间隔外真回信 + 独立位置反馈”，闭环必须被引擎核实。
    const oldPracticeP = station.runPractice('old', { policy: 'box-to-old', waitMs: 5000, positionWaitMs: 1500, readWaitMs: 250 });
    const oldWrite = await waitForGroupWrite(ledger, 'old-group');
    frames.oldVerified = oldWrite.frameHex;
    await injectRig(station, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: oldWrite.frameHex, localTick: 101, direction: 'echo', boot: 5 });
    await sleep(20);
    const oldReplyHex = encodeLegacy([0x10, 0x08, 0x01]).toString('hex');
    await injectRig(station, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: oldReplyHex, localTick: 130, direction: 'receive', boot: 5 });
    await sleep(20);
    await injectRig(station, 'cabling', 'local-read', { device: 'old', position: 57 }); // 水位 56 -> 57
    const oldPractice = await oldPracticeP;
    const oldWriteFinal = ledger.data.requests.find((r) => r.localId === oldWrite.localId);
    check('old-group-practice-completed-with-reply',
      oldPractice.state === 'completed' && oldWriteFinal.status === 'confirmed',
      { practiceState: oldPractice.state, writeStatus: oldWriteFinal.status, frame: oldWrite.frameHex, reply: oldReplyHex });

    // 4) 备选轮次：把唯一透传盒换到新版做端到端探测，实际答复+位置反馈重新核验 n2 的 write
    const newPracticeP = station.runPractice('new', { policy: 'box-to-n2', waitMs: 5000, positionWaitMs: 1500, readWaitMs: 250 });
    const newWrite = await waitForGroupWrite(ledger, 'new-group');
    frames.newVerified = newWrite.frameHex;
    await injectRig(station, 'new-serial', 'serial', { gateway: 'G', wireId: '2', bytes: newWrite.frameHex, localTick: 300, direction: 'echo', boot: 10 });
    await sleep(20);
    const newReplyHex = encodeModern([0x07, 0x02]).toString('hex');
    await injectRig(station, 'new-serial', 'serial', { gateway: 'G', wireId: '2', bytes: newReplyHex, localTick: 320, direction: 'receive', boot: 10 });
    await sleep(20);
    await injectRig(station, 'cabling', 'local-read', { device: 'n2', position: 52 }); // 水位 51 -> 52
    const newPractice = await newPracticeP;
    const newWriteFinal = ledger.data.requests.find((r) => r.localId === newWrite.localId);
    check('new-probe-reverifies-write',
      newPractice.state === 'completed' && newWriteFinal.status === 'confirmed' &&
      station.getRouteByLogical('n2').verifiedCapabilities.includes('write'),
      { practiceState: newPractice.state, writeStatus: newWriteFinal.status, frame: newWrite.frameHex, reply: newReplyHex });

    // 5) 安全规则轮：老线再发一笔写，只给回显、不给真回信 -> 超时查位置并保持不确定占用
    const unsafeWrite = await station.sendOperation('old', { preset: 'legacy-weave-write', chapter: 2 }, { kind: 'write', capability: 'weave', group: 'old-group' });
    frames.unsafe = unsafeWrite.frameHex;
    const settleP = station.settleWrite(unsafeWrite, { waitMs: 150, positionWaitMs: 350 });
    await sleep(50);
    await injectRig(station, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: unsafeWrite.frameHex, localTick: 401, direction: 'echo', boot: 5 });
    const settled = await settleP;
    check('write-timeout-keeps-uncertain-occupation',
      settled.status === 'timeout-uncertain' && ledger.data.occupancy['G:1']?.requestLocalId === unsafeWrite.localId,
      { status: settled.status });

    let blockedByOccupancy = false;
    try {
      await station.sendOperation('old', { preset: 'legacy-weave-write' }, { kind: 'write', group: 'old-group' });
    } catch (err) { blockedByOccupancy = err.code === 'line-occupied'; }
    check('occupied-line-blocks-new-write', blockedByOccupancy);

    // 读取不受不确定占用影响
    const readP = station.readMachine('old', { waitMs: 1200 });
    await sleep(80);
    await injectRig(station, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x04, 0x02]).toString('hex'), localTick: 420, direction: 'receive', boot: 5 });
    const readRes = await readP;
    check('independent-read-still-verified', readRes.freshReply?.status === 'read-confirmed', readRes.freshReply?.status);

    // 两个无编号可能回信：只能作候选，不能同时/自动判成功
    await injectRig(station, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x09, 0x01]).toString('hex'), localTick: 430, direction: 'receive', boot: 5 });
    await sleep(20);
    await injectRig(station, 'old-serial', 'serial', { gateway: 'G', wireId: '1', bytes: encodeLegacy([0x10, 0x09, 0x02]).toString('hex'), localTick: 440, direction: 'receive', boot: 5 });
    await sleep(60);
    const lateOutcomes = station.reconcileLateWrites();
    const ambItem = lateOutcomes.find((o) => o.requestLocalId === unsafeWrite.localId);
    check('two-unnumbered-replies-not-double-success',
      ambItem?.action === 'still-uncertain' && ledger.data.requests.find((r) => r.localId === unsafeWrite.localId)?.status === 'timeout-uncertain' &&
      !!ledger.data.occupancy['G:1'],
      { action: ambItem?.action, candidates: ambItem?.candidateReplies?.length });

    // 6) 试用复位临时占用：只冻结复位设备本线，不向其他台子扇请求
    station.markTrialReset('n2', { reason: '演练：新机试用复位临时占用转接器' });
    let resetBlocked = false;
    try {
      await station.sendOperation('n2', { preset: 'modern-write' }, { kind: 'write', group: 'new-group' });
    } catch (err) { resetBlocked = err.code === 'adapter-reset-busy'; }
    check('reset-occupies-only-its-line', resetBlocked);
    station.clearResetOccupancy('n2');

    // 7) 重连/跨端核对：关闭当前会话，用同一台账开新会话 -> 缓存路由先 stale，重读后恢复
    await station.close(); // handle 不拥有 bench（ownsBench=false），台架继续运行
    const ledgerB = new Ledger(ledgerPath);
    secondStation = new FieldStation({ fixture, ledger: ledgerB, addresses: bench.addresses, quietMs: 6000, positionWaitMs: 400 });
    await secondStation.connect();
    const discB = await secondStation.discover();
    const staleOk = discB.routes.length >= 2 && discB.routes.every((r) => r.trust === 'cached-stale');
    check('reconnect-cache-not-auto-current', staleOk, discB.routes.map((r) => `${r.routeKey}:${r.trust}`).join(','));
    await secondStation.reconcile();
    const restored = Object.values(ledgerB.data.routes).every((r) => r.trust === 'verified');
    check('reconnect-reread-restores-wiring', restored);
    const reconChanges = ledgerB.data.reconciliation.at(-1)?.changes || [];
    check('reconcile-records-t7-reassignment', reconChanges.some((c) => c.request === 'T7' && c.reassigned === true),
      reconChanges.find((c) => c.request === 'T7')?.latestDisplay);

    // 8) 台架真实收到程序发出的全部新请求（前次剧本未出现的帧），且每帧一次
    const benchRequests = await secondStation.clients.controller.requests();
    const frameHits = Object.values(frames).map((hex) => ({ hex, hits: benchRequests.requests.filter((r) => r.command.frameHex === hex).length }));
    check('fresh-requests-recorded-on-bench-once', frameHits.every((f) => f.hits === 1), frameHits);

    const ok = checks.every((c) => c.ok);
    const report = {
      schema: 'loom-drill-report/1',
      generatedAt: new Date().toISOString(),
      ok,
      checks,
      recommendation: {
        currentBooking: 'T7（两组师傅各一份已约实操）',
        boxPolicy: 'preserve-booked -> box-to-old',
        reason: '原组老协议证据链完整，已在第一轮闭环办结；新组 write 已在备选轮用实际闭环重新核验，现场唯一透传盒当前仍应保留给原组完成已约实操，新组先以独立屏幕监视并按轮换盒复核',
      },
      frames,
      ledger: ledgerB.snapshot(),
      benchRequestCount: benchRequests.requests.length,
    };
    await mkdir(dirname(reportPath), { recursive: true });
    await writeFile(reportPath, JSON.stringify(report, null, 2), 'utf8');
    log(`\n演练报告已写入 ${reportPath}`);
    log(`台账已留存 ${ledgerPath}`);
    log(`结果：${checks.filter((c) => c.ok).length}/${checks.length} 项检查通过`);
    return { ok, checks, report, reportPath, ledgerPath };
  } finally {
    if (secondStation) await secondStation.close().catch(() => {});
    await station.close().catch(() => {}); // 幂等
    await bench.close().catch(() => {});
  }
}

// 允许直接 node src/drill.mjs 运行
if (process.argv[1] && fileURLToPath(import.meta.url) === resolve(process.argv[1])) {
  const args = process.argv.slice(2);
  const opts = {};
  for (let i = 0; i < args.length; i += 1) {
    if (args[i] === '--ledger') opts.ledgerPath = resolve(args[++i]);
    else if (args[i] === '--report') opts.reportPath = resolve(args[++i]);
    else if (args[i] === '--fixture') opts.fixturePath = resolve(args[++i]);
    else if (args[i] === '--json') opts.log = () => {};
  }
  const result = await runDrill(opts);
  if (args.includes('--json')) process.stdout.write(`${JSON.stringify(result.report, null, 2)}\n`);
  if (!result.ok) process.exitCode = 1;
}
