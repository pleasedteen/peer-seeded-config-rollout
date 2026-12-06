import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { ReleaseCommands } from '../shared/release-commands.ts';
import { SourceWatcher } from '../shared/source-watcher.ts';
import { buildOpsRouter } from '../shared/ops-api.ts';
import { initControllerSchema } from '../shared/schema.ts';
import { openSharedStore } from '../shared/db.ts';
import { Router, listen } from '../shared/http.ts';
import { log, parseArgs } from '../shared/util.ts';
import type { ServiceRegistryEntry } from '../shared/protocol.ts';

/**
 * 运维 HTTP 进程（与发布执行器相互独立、可分别重启）。
 *
 * 提供与旧版单进程控制器完全相同的 HTTP 接口与端口语义，但不运行编排
 * 引擎：写命令（创建/暂停/恢复/回退）落共享 SQLite 后由执行器接续。
 * 执行器停掉时本进程仍可查询已提交进度、受理暂停与回退。
 *
 * 与执行器打开同一个 --data-dir 下的 controller.db（WAL 多进程并发）。
 *
 * 用法：
 *   node --no-warnings src/cli/ops-server.ts --port=8080 \
 *     --data-dir=data/controller --source=http://127.0.0.1:8101 \
 *     [--registry=config/services.json]
 */
async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const port = Number(args.port ?? 8080);
  const dataDir = String(args['data-dir'] ?? 'data/controller');
  const sourceUrl = args.source ? String(args.source) : null;

  const store = openSharedStore(`${dataDir}/controller.db`, initControllerSchema);

  if (args.registry) {
    const entries = JSON.parse(await readFile(String(args.registry), 'utf8')) as ServiceRegistryEntry[];
    await store.tx(() => {
      for (const e of entries) {
        store.run(
          'INSERT INTO registry (id, base_url) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET base_url = excluded.base_url',
          e.id,
          e.baseUrl,
        );
      }
    });
    log('ops-server', `loaded ${entries.length} services from ${args.registry}`);
  }

  const commands = new ReleaseCommands(store);
  const watcher = new SourceWatcher(sourceUrl);
  const router: Router = buildOpsRouter({ store, commands, watcher });
  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    void router.handle(req, res);
  });
  await listen(server, port);
  log(
    'ops-server',
    `ops http api listening on 127.0.0.1:${port}, data=${dataDir}, source=${sourceUrl ?? 'none'}`,
  );

  const shutdown = (): void => {
    log('ops-server', 'shutting down (state is persisted; executor keeps driving)');
    server.close(() => {
      store.close();
      process.exit(0);
    });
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
