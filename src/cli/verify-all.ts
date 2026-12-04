/**
 * 一条本地命令的总入口（`npm test`）：顺序运行
 *   1. src/cli/demo.ts         既有分批发布端到端验收（19 项检查）
 *   2. src/cli/ledger-verify.ts 来源回退 / 断点补账 / 离线查询专项验收
 * 任一套件失败则本进程以非零码退出。总预算 80 秒（含两套进程拉起）。
 */
import { spawn } from 'node:child_process';
import { join } from 'node:path';

const ROOT = join(import.meta.dirname, '..', '..');
const BUDGET_MS = 80_000;

const suites = [
  { name: '分批发布端到端验收（demo）', script: 'src/cli/demo.ts' },
  { name: '来源台账专项验收（ledger-verify）', script: 'src/cli/ledger-verify.ts' },
];

function runSuite(script: string): Promise<number> {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ['--no-warnings', join(ROOT, script)], {
      cwd: ROOT,
      stdio: 'inherit',
      env: { ...process.env, NODE_NO_WARNINGS: '1' },
    });
    child.on('exit', (code) => resolve(code ?? 1));
    child.on('error', (err) => {
      console.error(`failed to launch ${script}:`, err);
      resolve(1);
    });
  });
}

async function main(): Promise<void> {
  const started = Date.now();
  const budgetTimer = setTimeout(() => {
    console.error(`\n[verify-all] FATAL: total budget ${BUDGET_MS / 1000}s exceeded`);
    process.exit(2);
  }, BUDGET_MS);
  budgetTimer.unref?.();

  let failed = false;
  for (const suite of suites) {
    process.stdout.write(`\n\n########## ${suite.name}: ${suite.script} ##########\n`);
    const code = await runSuite(suite.script);
    if (code !== 0) {
      console.error(`\n[verify-all] suite FAILED (exit ${code}): ${suite.name}`);
      failed = true;
      // 第一套失败仍尝试跑第二套？不：demo 失败说明基础链路坏了，直接收尾。
      break;
    }
    console.log(`\n[verify-all] suite passed: ${suite.name}`);
  }

  const elapsed = ((Date.now() - started) / 1000).toFixed(1);
  clearTimeout(budgetTimer);
  console.log(`\n[verify-all] total elapsed ${elapsed}s (budget ${BUDGET_MS / 1000}s)`);
  process.exit(failed ? 1 : 0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
