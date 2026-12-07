#!/usr/bin/env node
// 多站织造控制台 —— 现场设备接入与调配程序（零第三方依赖，Node 22）。
//
// 用法：
//   node tools/field.mjs demo [--ledger F] [--report F] [--json]
//       一键端到端演练：联机合成台架+接线板，跑完发现/调配/读写/超时/重连全部规则
//   node tools/field.mjs add-machine --name <名称> --protocol legacy|modern \
//       [--channel old-serial|new-serial] [--candidate-address 12|37] [--ledger F]
//       操作员录入一台新到机台（仅记录声称信息，能力以后续联机证据为准）
//   node tools/field.mjs discover [--addresses-file F] [--spawn-bench] [--no-advance]
//       实地发现：辨认接线、报文结构、身份与当前可下发命令集合
//   node tools/field.mjs routes
//   node tools/field.mjs read <old|n2|old-serial|new-serial> [--wait-ms N]
//   node tools/field.mjs send <target> [--frame HEX | --preset NAME | --body HEX --protocol P]
//       [--kind read|write] [--wait-ms N]
//   node tools/field.mjs practice <old|new> [--policy preserve-booked|box-to-old|box-to-n2] [--wait-ms N]
//   node tools/field.mjs plan [T7] [--policy ...]
//   node tools/field.mjs reconcile
//   node tools/field.mjs status | report
//   node tools/field.mjs watch [--duration-ms N]
//   node tools/field.mjs repl
//
// 通用选项：--ledger <path>（默认 ./data/field-ledger.json）、--fixture <path>、--json。
import { readFile } from 'node:fs/promises';
import { resolve, join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createInterface } from 'node:readline';
import { Ledger } from '../src/ledger.mjs';
import { FieldStation } from '../src/engine.mjs';
import { BenchHandle, readAddressesFile } from '../src/bench-client.mjs';
import { runDrill } from '../src/drill.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(HERE, '..');
const DEFAULT_FIXTURE = join(REPO_ROOT, 'fixtures', 'station.json');
const DEFAULT_LEDGER = join(REPO_ROOT, 'data', 'field-ledger.json');

const HELP = `
多站织造控制台（本地 Node.js 设备接入与调配）

命令：
  demo                 端到端演练（自动联机合成台架，输出检查清单与 data/field-report.json）
  add-machine          录入新到机台：--name 必填；--protocol legacy|modern|unknown；
                       --channel old-serial|new-serial|cabling|operator；
                       --candidate-address 12|37；--claimed-model 型号备注（不据此回答设备）
  discover             实地发现实际接线/报文结构/身份/可下发命令集合
  routes               仅打印已辨认线路
  read <目标>          读设备（目标：old / n2 / old-serial / new-serial / 机台 key）
  send <目标>          下发一帧：--frame <完整hex> 或 --preset <名称> 或 --body <hex> --protocol <legacy|modern>
                       --kind read|write（默认 read）；--wait-ms N 时写命令进入证据等待/超时状态机
  practice <old|new>   按两组师傅的已约清单执行下一笔实操（证据不足一律不判成功）
  plan [T7]            同一次试用请求的两条命令通路区分与唯一透传盒分配
  reconcile            重连后重读 history、核对跨端分配/晚响应与不确定占用
  status               查看本地台账摘要（断网保留的实际本机作业）
  report               导出完整台账/报告 JSON
  watch                实时打印现场来件与状态事件（Ctrl+C 结束）
  repl                 交互式操作员终端

联机方式（discover/read/send/practice/plan/reconcile/watch/repl）：
  默认在进程内启动合成台架（真实 loopback 端口）；
  --spawn-bench        改为子进程启动 node tools/bench.mjs；
  --addresses-file F   连接已用 \`npm run bench\` 启动的台架（把首行地址 JSON 存入 F）。

通用：--ledger <path>（默认 ./data/field-ledger.json）  --fixture <path>  --json
`;

function parseArgs(argv) {
  const flags = {};
  const positional = [];
  const booleanFlags = new Set(['json', 'help', 'h', 'no-advance', 'spawn-bench', 'yes']);
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a.startsWith('--')) {
      const key = a.slice(2);
      if (booleanFlags.has(key)) flags[key] = true;
      else if (i + 1 >= argv.length || argv[i + 1].startsWith('--')) {
        throw new Error(`选项 --${key} 缺少值`);
      } else flags[key] = argv[++i];
    } else if (a === '-h') {
      flags.help = true;
    } else {
      positional.push(a);
    }
  }
  return { flags, positional };
}

function ledgerPathFrom(flags) {
  return flags.ledger ? resolve(flags.ledger) : DEFAULT_LEDGER;
}

/** --json 模式下把预期错误也输出为可解析信封，便于外部验收脚本判定。 */
function failEnvelope(err, json) {
  if (json) {
    process.stdout.write(`${JSON.stringify({ ok: false, error: { code: err?.code || 'field-error', message: err?.message || String(err) } }, null, 2)}\n`);
    process.exitCode = 1;
  } else {
    process.stderr.write(`现场控制台失败：${err?.stack || err}\n`);
    process.exit(1);
  }
}

function out(result, flags, human) {
  if (flags.json) process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
  else process.stdout.write(`${human(result)}\n`);
}

async function openSession(flags, { advance = true } = {}) {
  const fixturePath = flags.fixture ? resolve(flags.fixture) : DEFAULT_FIXTURE;
  const fixture = JSON.parse(await readFile(fixturePath, 'utf8'));
  const ledgerPath = ledgerPathFrom(flags);
  const ledger = new Ledger(ledgerPath);
  let handle;
  if (flags['addresses-file']) {
    handle = BenchHandle.fromAddresses(await readAddressesFile(resolve(flags['addresses-file'])));
  } else if (flags['spawn-bench']) {
    handle = await BenchHandle.spawn(fixturePath);
  } else {
    handle = await BenchHandle.startInProcess(fixture);
  }
  const station = new FieldStation({
    fixture, ledger, handle,
    quietMs: Number(flags['wait-ms'] ?? 2500),
    positionWaitMs: Number(flags['position-wait-ms'] ?? 1200),
    boxCount: Number(flags['boxes'] ?? 1),
  });
  await station.connect();
  if (advance && !flags['no-advance']) {
    await station.advanceTimeline({ stepMs: Number(flags['step-ms'] ?? 8) });
  }
  return { fixture, ledger, station, ledgerPath, fixturePath };
}

function routeLine(r) {
  const trustIcon = { verified: '🟢', 'partially-verified': '🟡', 'cached-stale': '⚪', unverified: '❓' }[r.trust] || '❓';
  return `  ${trustIcon} ${r.routeKey}（${r.logicalDevice || '?'}）通道=${r.channel || '-'} 协议=${r.protocol || '?'} `
    + `线=${r.gateway || '?'}:${r.wireId || '?'} 面板=${r.panel || '?'}/${r.plug || '?'} connected=${r.connected} `
    + `信任=${r.trust} 可下发=[${(r.issuableCommands || []).join(',')}]`;
}

function renderDiscover(d) {
  const lines = ['【实地发现结果】'];
  lines.push(`会话 ${d.sessionId}，线路 ${d.routes.length} 条：`);
  for (const r of d.routes) lines.push(routeLine(r));
  lines.push('设备身份：');
  for (const i of d.identities) lines.push(`  - ${i.channel} -> ${i.name} generation=${i.generation ?? '-'} features=[${(i.features || []).join(',')}]`);
  lines.push('报文统计：' + JSON.stringify(d.protocolFindings));
  lines.push(`候选地址（仅录入候选，不作现行接线）：[${d.lineInventory.candidateAddresses.join(', ')}]；实测线：[${d.lineInventory.observedWires.join(', ')}]`);
  return lines.join('\n');
}

async function cmdDemo(flags) {
  const result = await runDrill({
    ledgerPath: flags.ledger ? resolve(flags.ledger) : undefined,
    reportPath: flags.report ? resolve(flags.report) : undefined,
    fixturePath: flags.fixture ? resolve(flags.fixture) : undefined,
    log: flags.json ? () => {} : undefined,
  });
  if (flags.json) process.stdout.write(`${JSON.stringify(result.report, null, 2)}\n`);
  else {
    process.stdout.write(`\n演练${result.ok ? '全部通过' : '存在未通过检查'}：${result.checks.filter((c) => c.ok).length}/${result.checks.length}\n`);
    process.stdout.write(`报告：${result.reportPath}\n台账：${result.ledgerPath}\n`);
  }
  if (!result.ok) process.exitCode = 1;
}

async function cmdAddMachine(flags) {
  if (!flags.name) throw new Error('add-machine 需要 --name <机台名称>');
  const ledgerPath = ledgerPathFrom(flags);
  const ledger = new Ledger(ledgerPath);
  const machine = ledger.enterMachine({
    key: flags.key,
    label: String(flags.name),
    claimedProtocol: flags.protocol || 'unknown',
    claimedModel: flags['claimed-model'] || null,
    channel: flags.channel || null,
    candidateAddress: flags['candidate-address'] != null ? Number(flags['candidate-address']) : null,
    note: flags.note || '',
  });
  return { ok: true, ledgerPath, machine, note: '已录入；声称型号/协议不代表设备真实能力，须经 discover 联机核验' };
}

function cmdStatus(flags) {
  const ledgerPath = ledgerPathFrom(flags);
  const ledger = new Ledger(ledgerPath);
  const d = ledger.data;
  return {
    ok: true, ledgerPath,
    counts: { machines: d.machines.length, routes: Object.keys(d.routes).length, observations: d.observations.length, requests: d.requests.length, replies: d.replies.length, jobs: Object.keys(d.jobs).length, allocations: d.allocations.length },
    machines: d.machines.map((m) => ({ key: m.key, label: m.label, claimedProtocol: m.claimedProtocol, channel: m.channel, status: m.status, routeKey: m.routeKey, candidateAddress: m.candidateAddress })),
    routes: Object.values(d.routes).map((r) => ({ routeKey: r.routeKey, trust: r.trust, protocol: r.protocol, gateway: r.gateway, wireId: r.wireId, panel: r.panel, plug: r.plug, connected: r.connected, issuableCommands: r.issuableCommands, verifiedCapabilities: r.verifiedCapabilities })),
    jobs: Object.values(d.jobs).map((j) => ({ id: j.id, state: j.state, current: j.current || null, bookedNeeded: j.bookedNeeded || null })),
    occupancy: d.occupancy,
    pathOccupancy: d.pathOccupancy,
    latestAudit: d.audit.slice(-12),
  };
}

async function cmdLive(name, positional, flags) {
  const session = await openSession(flags);
  try {
    const { station } = session;
    if (name === 'discover' || name === 'routes') {
      const d = await station.discover();
      return { result: d, human: renderDiscover(d) };
    }
    if (name === 'read') {
      const target = positional[1];
      if (!target) throw new Error('read 需要目标：old|n2|old-serial|new-serial');
      const r = await station.readMachine(target, { waitMs: Number(flags['wait-ms'] ?? 1200) });
      return { result: { ok: true, ...r }, human: `读取 ${target}：\n  最新实证：${r.display || '暂无已解码报告'}\n  本次请求状态：${r.request?.status}\n  证据：${r.latestEvidence?.replyKey || '（无）'}` };
    }
    if (name === 'send') {
      const target = positional[1];
      if (!target) throw new Error('send 需要目标');
      const spec = buildSendSpec(flags);
      const kind = flags.kind || 'read';
      const req = await station.sendOperation(target, spec, { kind, capability: flags.capability });
      let settled = null;
      if (kind === 'write' && flags['wait-ms']) {
        settled = await station.settleWrite(req, { waitMs: Number(flags['wait-ms']), positionWaitMs: Number(flags['position-wait-ms'] ?? 800) });
      }
      return { result: { ok: true, request: req, settled }, human: `已向 ${target} 下发 ${kind} 帧 ${req.frameHex}（外层 ${req.outerId}，代理接收=${req.status}）${settled ? `\n  证据状态：${settled.status}${settled.lineKey ? `\n  线路占用：${JSON.stringify(station.ledger.data.occupancy[settled.lineKey] || null)}` : ''}` : '\n  注意：外层 received 只代表代理接收，不代表设备执行。'}` };
    }
    if (name === 'practice') {
      const group = positional[1] || 'old';
      const r = await station.runPractice(group, {
        policy: flags.policy || undefined,
        waitMs: Number(flags['wait-ms'] ?? 600),
        positionWaitMs: Number(flags['position-wait-ms'] ?? 500),
        readWaitMs: 500,
      });
      return { result: r, human: renderPractice(r) };
    }
    if (name === 'plan') {
      const trial = positional[1] && !positional[1].startsWith('--') ? positional[1] : 'T7';
      const p = station.planTrial(trial, { policy: flags.policy || undefined });
      return { result: p, human: renderPlan(p) };
    }
    if (name === 'reconcile') {
      const changes = await station.reconcile();
      const lateWrites = station.reconcileLateWrites();
      return { result: { ok: true, ...changes, lateWrites }, human: `重连核对完成：${changes.changes.length} 组变化\n${JSON.stringify(changes.changes, null, 2)}\n晚写结清：${JSON.stringify(lateWrites, null, 2)}` };
    }
    if (name === 'watch') {
      const watchResult = await runWatch(station, flags);
      await station.close().catch(() => {});
      return { result: watchResult, human: '监视已结束' };
    }
    throw new Error(`未知实时命令 ${name}`);
  } finally {
    if (name !== 'watch') await session.station.close();
  }
}

function buildSendSpec(flags) {
  if (flags.frame) return { frameHex: String(flags.frame) };
  if (flags.preset) return { preset: String(flags.preset), chapter: flags.chapter ? Number(flags.chapter) : 1 };
  if (flags.body) {
    const protocol = flags.protocol || 'legacy';
    const hex = String(flags.body).replace(/\s/g, '');
    const bytes = [];
    for (let i = 0; i < hex.length; i += 2) bytes.push(parseInt(hex.slice(i, i + 2), 16));
    return { protocol, body: bytes };
  }
  throw new Error('send 需要 --frame <hex> / --preset <name> / --body <hex> + --protocol');
}

function renderPractice(r) {
  const lines = [`【${r.group} 组实操调度】状态=${r.state}`, `调配：${r.allocation.decision.assign}（同硬件组=${r.allocation.sameHardwareGroup}，透传盒->${r.allocation.box.assignedTo}）`];
  for (const s of r.steps) {
    lines.push(`  - [${s.state}] ${s.step}${s.note ? `：${s.note}` : ''}`);
  }
  if (r.followUp) lines.push(`  下一笔请求 ${r.followUp.localId} 最终状态=${r.followUp.status}`);
  return lines.join('\n');
}

function renderPlan(p) {
  const lines = [`【试用请求 ${p.trialRequest} 通路调配】`, `同一硬件通路组：${p.sameHardwareGroup}（组：${p.hardwareGroups.join(' , ')}）；竞争=${p.contention}`, `透传盒：${p.box.count} 个 -> ${p.decision.assign}（${p.box.assignedTo}）`];
  for (const c of p.commands) lines.push(`  命令 ${c.intentId} [${c.capability}] 线路组=${c.hardwareGroup} 信任=${c.routeTrust} 能力=${c.capabilityState}`);
  lines.push('决策理由：');
  for (const r of p.decision.rationale) lines.push(`  · ${r}`);
  lines.push('仍成立的查看：' + p.stillValidViews.map((v) => `${v.kind}@${v.route}`).join('；'));
  lines.push('必须重新核验：' + (p.mustReverify.map((m) => `${m.route}:${m.capability}`).join('；') || '无'));
  return lines.join('\n');
}

async function runWatch(station, flags) {
  const events = ['serial-classified', 'wiring', 'identity', 'trial', 'allocation', 'write-confirmed', 'write-uncertain', 'display-change', 'channel-close'];
  for (const ev of events) {
    station.on(ev, (payload) => {
      process.stdout.write(`[event:${ev}] ${JSON.stringify(payload && typeof payload === 'object' ? compact(payload) : payload)}\n`);
    });
  }
  process.stdout.write('监视中（Ctrl+C 结束）\n');
  return new Promise((resolve) => {
    const duration = flags['duration-ms'] ? Number(flags['duration-ms']) : 0;
    const timer = duration ? setTimeout(() => resolve({ ok: true, watchedMs: duration }), duration) : null;
    const stop = () => { if (timer) clearTimeout(timer); resolve({ ok: true, stopped: true }); };
    process.once('SIGINT', stop);
    process.once('SIGTERM', stop);
  });
}

function compact(obj) {
  try {
    const seen = new WeakSet();
    return JSON.parse(JSON.stringify(obj, (k, v) => {
      if (typeof v === 'object' && v !== null) {
        if (seen.has(v)) return '[circular]';
        seen.add(v);
      }
      if (k === 'auditTail' || k === 'chapters') return Array.isArray(v) ? `[${v.length} items]` : v;
      return v;
    }));
  } catch { return String(obj); }
}

async function runRepl(flags) {
  const session = await openSession(flags);
  const rl = createInterface({ input: process.stdin, output: process.stdout, prompt: 'loom-field> ' });
  process.stdout.write('现场控制台 REPL（输入 help 查看命令，quit 退出）\n');
  rl.prompt();
  rl.on('line', async (line) => {
    const [cmd, ...rest] = line.trim().split(/\s+/);
    try {
      if (!cmd || cmd === 'help') process.stdout.write(HELP + '\n');
      else if (cmd === 'quit' || cmd === 'exit') { rl.close(); return; }
      else if (cmd === 'add') {
        const name = rest[0] || '未命名机台';
        const machine = session.ledger.enterMachine({ key: rest[3], label: name, claimedProtocol: rest[1] || 'unknown', channel: rest[2] || null });
        process.stdout.write(JSON.stringify(machine, null, 2) + '\n');
      } else if (cmd === 'discover' || cmd === 'routes') {
        process.stdout.write(renderDiscover(await session.station.discover()) + '\n');
      } else if (cmd === 'read') {
        const r = await session.station.readMachine(rest[0] || 'old', { waitMs: 1000 });
        process.stdout.write(JSON.stringify({ status: r.request?.status, display: r.display, evidenceKey: r.latestEvidence?.replyKey }, null, 2) + '\n');
      } else if (cmd === 'practice') {
        process.stdout.write(renderPractice(await session.station.runPractice(rest[0] || 'old', { waitMs: 500, positionWaitMs: 400 })) + '\n');
      } else if (cmd === 'plan') {
        process.stdout.write(renderPlan(session.station.planTrial(rest[0] || 'T7')) + '\n');
      } else if (cmd === 'status') {
        process.stdout.write(JSON.stringify(cmdStatus(flags), null, 2) + '\n');
      } else {
        process.stdout.write(`未知命令 ${cmd}（help）\n`);
      }
    } catch (err) {
      process.stdout.write(`错误：${err.message}\n`);
    }
    rl.prompt();
  });
  await new Promise((resolve) => rl.on('close', resolve));
  await session.station.close();
}

async function main() {
  const { flags, positional } = parseArgs(process.argv.slice(2));
  const command = positional[0] || (flags.help ? 'help' : 'repl');
  if (flags.help && !positional.length) {
    process.stdout.write(HELP);
    return;
  }
  switch (command) {
    case 'help': process.stdout.write(HELP); return;
    case 'demo': case 'drill': await cmdDemo(flags); return;
    case 'add-machine': out(await cmdAddMachine(flags), flags, (r) => `已录入机台：${r.machine.label}（${r.machine.key}）\n  声称协议=${r.machine.claimedProtocol} 通道=${r.machine.channel || '-'} 候选地址=${r.machine.candidateAddress ?? '-'}\n  台账：${r.ledgerPath}\n  ${r.note}`); return;
    case 'status': out(cmdStatus(flags), flags, (r) => {
      const lines = [`台账：${r.ledgerPath}`, `计数：${JSON.stringify(r.counts)}`];
      lines.push('线路：'); for (const x of r.routes) lines.push(routeLine(x));
      lines.push('作业：'); for (const j of r.jobs) lines.push(`  - ${j.id} [${j.state}] 当前=${JSON.stringify(j.current)}`);
      if (Object.keys(r.occupancy).length) lines.push('不确定占用：' + JSON.stringify(r.occupancy, null, 2));
      return lines.join('\n');
    }); return;
    case 'report': {
      const ledgerPath = ledgerPathFrom(flags);
      const ledger = new Ledger(ledgerPath);
      out(ledger.snapshot(), flags, () => `完整台账：${ledgerPath}（用 --json 输出全量）`);
      return;
    }
    case 'discover': case 'routes': case 'read': case 'send': case 'practice': case 'plan': case 'reconcile': case 'watch': {
      const { result, human } = await cmdLive(command, positional, flags);
      out(result, flags, () => human);
      return;
    }
    case 'repl': await runRepl(flags); return;
    default:
      process.stderr.write(`未知命令：${command}\n${HELP}\n`);
      process.exitCode = 2;
  }
}

main().catch((err) => {
  failEnvelope(err, process.argv.includes('--json'));
});
