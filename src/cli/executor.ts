import { ReleaseEngine } from '../shared/release-engine.ts';
import { SourceWatcher } from '../shared/source-watcher.ts';
import { initControllerSchema } from '../shared/schema.ts';
import { openSharedStore } from '../shared/db.ts';
import { log, parseArgs } from '../shared/util.ts';

/**
 * 发布执行器进程（与运维 HTTP 进程相互独立、可分别重启）。
 *
 * 职责只有两件：
 *   1. 周期探活版本源（在线状态落 SOURCE_* 事件）
 *   2. 运行无状态编排引擎：从共享 SQLite 读命令与进度，驱动各现场服务
 *
 * 不监听任何 HTTP 端口。运维端写入的创建/暂停/恢复/回退命令全部持久化
 * 在同一数据库，因此本进程停掉不影响已受理命令，重启后自动接续。
 *
 * 用法：
 *   node --no-warnings src/cli/executor.ts \
 *     --data-dir=data/controller --source=http://127.0.0.1:8101
 */
async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const dataDir = String(args['data-dir'] ?? 'data/controller');
  const sourceUrl = args.source ? String(args.source) : null;
  const tickMs = Number(process.env.RELEASE_TICK_MS ?? 300);

  const store = openSharedStore(`${dataDir}/controller.db`, initControllerSchema);

  // 探活事件直接落库（release_id=0），与引擎写事件共用同一张 events 表
  const watcher = new SourceWatcher(sourceUrl, (type, message) => {
    store.run(
      'INSERT INTO events (release_id, ts, type, message) VALUES (?, ?, ?, ?)',
      0,
      new Date().toISOString(),
      type,
      message,
    );
  });
  const engine = new ReleaseEngine(
    store,
    () => (watcher.isOnline() ? watcher.url() : null),
    tickMs,
  );

  watcher.startLoop();
  engine.start();
  log(
    'executor',
    `release executor running (no http port), data=${dataDir}, source=${sourceUrl ?? 'none'}, tick=${tickMs}ms`,
  );

  const shutdown = (): void => {
    log('executor', 'shutting down (state is persisted; restart will resume)');
    engine.stop();
    watcher.stopLoop();
    store.close();
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
