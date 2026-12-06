import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { ReleaseEngine } from '../shared/release-engine.ts';
import { ReleaseCommands } from '../shared/release-commands.ts';
import { SourceWatcher } from '../shared/source-watcher.ts';
import { buildOpsRouter } from '../shared/ops-api.ts';
import { initControllerSchema } from '../shared/schema.ts';
import { openSharedStore } from '../shared/db.ts';
import { Router, listen } from '../shared/http.ts';
import type { Store } from '../shared/store.ts';
import { log, parseArgs } from '../shared/util.ts';
import type { ServiceRegistryEntry } from '../shared/protocol.ts';

/**
 * 发布控制进程（单进程兼容模式）。
 *
 * 这是历史启动方式：在同一个进程里同时装配“运维 HTTP 接口”和“发布执行
 * 引擎”，CLI 参数、HTTP 接口、SQLite 文件位置与旧版完全一致，已有数据
 * 直接打开即用。新部署可改为分别启动 ops-server.ts 与 executor.ts 两个
 * 可独立重启的进程，两者共享同一 controller.db，行为与本进程等价。
 *
 *  - SQLite 持久化全部编排状态，重启后自动接着原进度跑
 *  - 版本源地址是“软依赖”：探活失败即视为断开，编排继续靠服务间互传
 */
class Controller {
  private readonly store: Store;
  private readonly engine: ReleaseEngine;
  private readonly commands: ReleaseCommands;
  private readonly watcher: SourceWatcher;

  constructor(dataDir: string, sourceUrl: string | null) {
    this.store = openSharedStore(`${dataDir}/controller.db`, initControllerSchema);
    this.watcher = new SourceWatcher(sourceUrl, (type, message) =>
      this.engine.event(0, type, message),
    );
    this.engine = new ReleaseEngine(
      this.store,
      () => (this.watcher.isOnline() ? this.watcher.url() : null),
      Number(process.env.RELEASE_TICK_MS ?? 300),
    );
    this.commands = new ReleaseCommands(this.store);
  }

  start(): void {
    this.engine.start();
    this.watcher.startLoop();
  }

  stop(): void {
    this.engine.stop();
    this.watcher.stopLoop();
    this.store.close();
  }

  router(): Router {
    // 单进程模式下 watcher 由后台循环持续刷新，路由内的按需探活只是兜底
    return buildOpsRouter({ store: this.store, commands: this.commands, watcher: this.watcher });
  }

  server(): ReturnType<typeof createServer> {
    const router = this.router();
    return createServer((req: IncomingMessage, res: ServerResponse) => {
      void router.handle(req, res);
    });
  }
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const port = Number(args.port ?? 8080);
  const dataDir = String(args['data-dir'] ?? 'data/controller');
  const sourceUrl = args.source ? String(args.source) : null;
  const controller = new Controller(dataDir, sourceUrl);
  if (args.registry) {
    const entries = JSON.parse(await readFile(String(args.registry), 'utf8')) as ServiceRegistryEntry[];
    const store = openSharedStore(`${dataDir}/controller.db`, initControllerSchema);
    await store.tx(() => {
      for (const e of entries) {
        store.run(
          'INSERT INTO registry (id, base_url) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET base_url = excluded.base_url',
          e.id,
          e.baseUrl,
        );
      }
    });
    store.close();
    log('controller', `loaded ${entries.length} services from ${args.registry}`);
  }
  const server = controller.server();
  await listen(server, port);
  controller.start();
  log('controller', `release controller listening on 127.0.0.1:${port}, data=${dataDir}, source=${sourceUrl ?? 'none'}`);
  const shutdown = (): void => {
    log('controller', 'shutting down (state is persisted; restart will resume)');
    controller.stop();
    server.close(() => process.exit(0));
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

export { Controller };
