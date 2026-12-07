import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, resolve } from 'node:path';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const node = process.execPath;

function runField(args, { timeoutMs = 60000 } = {}) {
  return spawnSync(node, ['tools/field.mjs', ...args], {
    cwd: ROOT,
    encoding: 'utf8',
    timeout: timeoutMs,
    env: process.env,
  });
}

test('CLI demo：一键演练 20 项现场规则全部通过并写出报告', { timeout: 90000 }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'loom-cli-demo-'));
  const ledger = join(dir, 'ledger.json');
  const report = join(dir, 'report.json');
  const res = runField(['demo', '--ledger', ledger, '--report', report, '--json']);
  assert.equal(res.status, 0, `demo 退出码 ${res.status}\nstdout=${res.stdout.slice(-2000)}\nstderr=${res.stderr.slice(-3000)}`);
  const out = JSON.parse(res.stdout);
  assert.equal(out.ok, true);
  assert.ok(out.checks.length >= 20, `检查项数量 ${out.checks.length}`);
  const failed = out.checks.filter((c) => !c.ok);
  assert.deepEqual(failed.map((c) => c.id), [], `未通过检查：${failed.map((c) => c.id)}`);
  // 报告文件与台账均已留存
  const onDisk = JSON.parse(readFileSync(report, 'utf8'));
  assert.equal(onDisk.ok, true);
  const ledgerOnDisk = JSON.parse(readFileSync(ledger, 'utf8'));
  assert.ok(ledgerOnDisk.jobs.T7);
  assert.ok(Object.keys(ledgerOnDisk.routes).includes('old'));
  assert.ok(Object.keys(ledgerOnDisk.routes).includes('n2'));
  rmSync(dir, { recursive: true, force: true });
});

test('CLI discover --json：进程内台架回放后给出两条已核验线路', { timeout: 30000 }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'loom-cli-disc-'));
  const ledger = join(dir, 'ledger.json');
  const res = runField(['discover', '--ledger', ledger, '--json'], { timeoutMs: 30000 });
  assert.equal(res.status, 0, res.stderr);
  const d = JSON.parse(res.stdout);
  const byKey = Object.fromEntries(d.routes.map((r) => [r.routeKey, r]));
  assert.equal(byKey.old.trust, 'verified');
  assert.equal(byKey.n2.trust, 'verified');
  assert.deepEqual(byKey.old.issuableCommands.sort(), ['monitor', 'weave']);
  assert.deepEqual(byKey.n2.issuableCommands.sort(), ['monitor', 'read']);
  assert.equal(d.protocolFindings.legacy.echoes, 1);
  assert.equal(d.protocolFindings.legacy.genuine, 2);
  rmSync(dir, { recursive: true, force: true });
});

test('CLI practice old：按许可调度并诚实报告证据状态（无注入时不谎报成功）', { timeout: 30000 }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'loom-cli-prac-'));
  const ledger = join(dir, 'ledger.json');
  const res = runField(['practice', 'old', '--ledger', ledger, '--json', '--wait-ms', '120', '--position-wait-ms', '80'], { timeoutMs: 30000 });
  assert.equal(res.status, 0, res.stderr);
  const r = JSON.parse(res.stdout);
  assert.equal(r.group, 'old');
  assert.ok(r.steps.some((s) => s.step === 'booked-trial-record' && s.state === 'completed-from-field-record'));
  assert.ok(r.steps.some((s) => s.step === 'read-monitor' && s.state === 'verified'));
  // 静态剧本没有针对新下发帧的回信：写步必须停在不确定/等待，而不是伪造 confirmed
  const writeStep = r.steps.find((s) => s.step === 'write-weave');
  assert.ok(['uncertain-occupied', 'waiting-evidence', 'timeout-uncertain'].includes(writeStep.state) || writeStep.state.startsWith('blocked'));
  rmSync(dir, { recursive: true, force: true });
});

test('CLI read new：组名别名解析到 n2 并返回新版轮询读数', { timeout: 30000 }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'loom-cli-new-'));
  const ledger = join(dir, 'ledger.json');
  const res = runField(['read', 'new', '--ledger', ledger, '--json', '--wait-ms', '200'], { timeoutMs: 30000 });
  assert.equal(res.status, 0, `exit=${res.status}\nstderr=${res.stderr}\nstdout=${res.stdout}`);
  const r = JSON.parse(res.stdout);
  assert.equal(r.ok, true);
  assert.match(r.display || '', /轮询/);
  rmSync(dir, { recursive: true, force: true });
});

test('CLI --json 未知目标返回错误信封而非空 stdout 堆栈', { timeout: 30000 }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'loom-cli-err-'));
  const ledger = join(dir, 'ledger.json');
  const res = runField(['read', 'no-such-machine', '--ledger', ledger, '--json', '--wait-ms', '100'], { timeoutMs: 30000 });
  assert.notEqual(res.status, 0);
  const envelope = JSON.parse(res.stdout);
  assert.equal(envelope.ok, false);
  assert.ok(envelope.error.code);
  assert.match(envelope.error.message, /未知设备/);
  rmSync(dir, { recursive: true, force: true });
});
