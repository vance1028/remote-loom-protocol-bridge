#!/usr/bin/env node
// 端到端演练入口：npm run drill [-- --ledger ... --report ...]
import { resolve } from 'node:path';
import { runDrill } from '../src/drill.mjs';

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
if (!result.ok) {
  process.stderr.write(`演练有 ${result.checks.filter((c) => !c.ok).length} 项检查未通过\n`);
  process.exitCode = 1;
}
