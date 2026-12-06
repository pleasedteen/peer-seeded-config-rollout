import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { Store } from '../shared/store.ts';
import { ReleaseEngine } from '../shared/release-engine.ts';
import { Router, sendJson, readJsonBody, listen, httpJson } from '../shared/http.ts';
import { log, parseArgs, nowIso } from '../shared/util.ts';
import type {
  BatchStatus,
  ReleaseProgress,
  ReleaseServiceStatus,
  ReleaseStatus,
  ServiceRegistryEntry,
  ServiceState,
  VersionManifest,
} from '../shared/protocol.ts';

/**
 * 控制器访问服务/版本源的超时。“单台服务请求卡住”不应该拖住健康检查、
 * 进度查询、实际版本查询等任何对外接口。
 */
const PROBE_TIMEOUT_MS = Number(process.env.RELEASE_PROBE_TIMEOUT_MS ?? 800);

/**
 * 发布控制进程：
 *  - SQLite 持久化全部编排状态，重启后自动接着原进度跑
 *  - 版本源地址是“软依赖”：探活失败即视为断开，编排继续靠服务间互传
 */
class Controller {
  private readonly store: Store;
  private readonly engine: ReleaseEngine;
  private sourceUrl: string | null;
  private sourceOnline = false;

  constructor(dataDir: string, sourceUrl: string | null) {
    this.sourceUrl = sourceUrl;
    this.store = new Store(`${dataDir}/controller.db`);
    this.store.exec(`
      CREATE TABLE IF NOT EXISTS registry (
        id TEXT PRIMARY KEY,
        base_url TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS releases (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        target_version TEXT NOT NULL,
        status TEXT NOT NULL,
        paused INTEGER NOT NULL DEFAULT 0,
        manifest_body TEXT NOT NULL,
        baseline_body TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS batches (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        release_id INTEGER NOT NULL REFERENCES releases(id),
        batch_name TEXT NOT NULL,
        ord INTEGER NOT NULL,
        status TEXT NOT NULL,
        admitted INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE IF NOT EXISTS release_services (
        release_id INTEGER NOT NULL REFERENCES releases(id),
        service_id TEXT NOT NULL,
        batch_id INTEGER NOT NULL REFERENCES batches(id),
        baseline_version TEXT,
        status TEXT NOT NULL,
        active_version TEXT,
        PRIMARY KEY (release_id, service_id)
      );
      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        release_id INTEGER NOT NULL,
        ts TEXT NOT NULL,
        type TEXT NOT NULL,
        message TEXT NOT NULL
      );
    `);
    // 向后兼容旧库：补齐栅栏相关列（已存在则忽略）
    this.addColumnIfMissing('releases', 'rollback_requested_at_status', 'TEXT');
    this.addColumnIfMissing('releases', 'fence', 'INTEGER NOT NULL DEFAULT 0');
    this.addColumnIfMissing('release_services', 'rollback_fence', 'INTEGER NOT NULL DEFAULT 0');
    // 给已有发布补一个栅栏值（按 id 递增），保证升级后新回退仍然单调
    this.store.run(
      `UPDATE releases SET fence = id * 2
       WHERE fence = 0`,
    );
    this.engine = new ReleaseEngine(
      this.store,
      () => (this.sourceOnline ? this.sourceUrl : null),
      Number(process.env.RELEASE_TICK_MS ?? 300),
    );
  }

  start(): void {
    this.engine.start();
    void this.probeSourceLoop();
  }

  stop(): void {
    this.engine.stop();
    this.store.close();
  }

  /** 旧库迁移：列不存在才加，避免 ALTER TABLE 报错 */
  private addColumnIfMissing(table: string, column: string, decl: string): void {
    const cols = this.store.all<{ name: string }>(`PRAGMA table_info(${table})`);
    if (!cols.some((c) => c.name === column)) {
      this.store.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${decl}`);
    }
  }

  private async probeSourceLoop(): Promise<void> {
    while (true) {
      if (!this.sourceUrl) {
        this.sourceOnline = false;
        return;
      }
      try {
        await httpJson('GET', this.sourceUrl, '/healthz');
        if (!this.sourceOnline) {
          this.sourceOnline = true;
          this.engine.event(0, 'SOURCE_ONLINE', `version source reachable at ${this.sourceUrl}`);
        }
      } catch {
        if (this.sourceOnline) {
          this.sourceOnline = false;
          this.engine.event(0, 'SOURCE_OFFLINE', 'version source unreachable; falling back to service-to-service transfers');
        }
      }
      await new Promise((r) => setTimeout(r, 1000));
    }
  }

  private async progress(releaseId: number): Promise<ReleaseProgress | undefined> {
    const release = this.store.get<any>('SELECT * FROM releases WHERE id = ?', releaseId);
    if (!release) return undefined;
    const batches = this.store
      .all<any>('SELECT * FROM batches WHERE release_id = ? ORDER BY ord', releaseId)
      .sort((a, b) => a.ord - b.ord);
    const services = this.store.all<any>(
      'SELECT * FROM release_services WHERE release_id = ?',
      releaseId,
    );
    const events = this.store
      .all<{ ts: string; type: string; message: string }>(
        'SELECT ts, type, message FROM events WHERE release_id = ? ORDER BY id',
        releaseId,
      )
      .concat(
        this.store
          .all<{ ts: string; type: string; message: string }>(
            "SELECT ts, type, message FROM events WHERE release_id = 0 AND type IN ('SOURCE_ONLINE','SOURCE_OFFLINE') ORDER BY id DESC LIMIT 4",
          )
          .reverse(),
      );
    const manifest = JSON.parse(release.manifest_body) as VersionManifest;
    const targetHashes = new Set(manifest.blobs.map((b) => b.hash));

    // 缺失资源实时向各服务核对，保证进度查询反映真实持有情况；
    // 单台服务卡住时用超时兜底，绝不让查询接口本身被拖住。
    const liveStates = new Map<string, ServiceState>();
    await Promise.all(
      this.engine.registry().map(async (entry) => {
        try {
          liveStates.set(
            entry.id,
            (await httpJson('GET', entry.baseUrl, '/state', undefined, PROBE_TIMEOUT_MS)) as ServiceState,
          );
        } catch {
          /* 不可达/卡住时沿用上一轮持久化状态 */
        }
      }),
    );

    return {
      id: release.id,
      targetVersion: release.target_version,
      status: release.status as ReleaseStatus,
      paused: release.paused === 1,
      rollbackRequestedAtStatus: (release.rollback_requested_at_status ?? null) as ReleaseStatus | null,
      fence: Number(release.fence ?? 0),
      batchOrder: batches.map((b) => b.batch_name),
      batches: batches.map((b) => ({
        batch: b.batch_name,
        order: b.ord,
        status: b.status as BatchStatus,
        admitted: b.admitted === 1,
        services: services
          .filter((s) => s.batch_id === b.id)
          .map((s) => {
            const live = liveStates.get(s.service_id);
            const held = new Set((live?.blobs ?? []).map((x) => x.hash));
            return {
              serviceId: s.service_id,
              status: s.status as ReleaseServiceStatus,
              activeVersion: s.active_version,
              missingHashes: [...targetHashes].filter((h) => !held.has(h)),
            };
          }),
      })),
      events,
      createdAt: release.created_at,
      updatedAt: release.updated_at,
    };
  }

  router(): Router {
    const router = new Router();

    router.add('GET', '/healthz', async (_req, res) => {
      sendJson(res, 200, { ok: true, sourceOnline: this.sourceOnline, sourceUrl: this.sourceUrl });
    });

    router.add('POST', '/registry', async (req, res) => {
      const body = (await readJsonBody(req)) as ServiceRegistryEntry[] | ServiceRegistryEntry;
      const entries = Array.isArray(body) ? body : [body];
      await this.store.tx(() => {
        for (const e of entries) {
          if (!e.id || !e.baseUrl) throw new Error('id and baseUrl required');
          this.store.run(
            'INSERT INTO registry (id, base_url) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET base_url = excluded.base_url',
            e.id,
            e.baseUrl,
          );
        }
      });
      sendJson(res, 200, { ok: true, registry: this.engine.registry() });
    });

    router.add('GET', '/registry', async (_req, res) => {
      sendJson(res, 200, { services: this.engine.registry(), sourceOnline: this.sourceOnline });
    });

    /** 查询各服务实际在用的版本（直接向服务读取，不看本地缓存） */
    router.add('GET', '/services/active-versions', async (_req, res) => {
      const services = this.engine.registry();
      const result = await Promise.all(
        services.map(async (s) => {
          try {
            const state = (await httpJson('GET', s.baseUrl, '/state', undefined, PROBE_TIMEOUT_MS)) as ServiceState;
            return {
              serviceId: s.id,
              reachable: true,
              activeVersion: state.activeVersion,
              fence: state.fence,
              blobCount: state.blobs.length,
            };
          } catch (err) {
            return {
              serviceId: s.id,
              reachable: false,
              activeVersion: null,
              fence: null,
              error: err instanceof Error ? err.message : String(err),
            };
          }
        }),
      );
      sendJson(res, 200, { queriedAt: nowIso(), sourceOnline: this.sourceOnline, services: result });
    });

    /** 直接向服务读取某服务当前已生效版本的完整配置 */
    router.add('GET', '/services/:id/config', async (_req, res, _url, params) => {
      const svc = this.engine.registry().find((s) => s.id === params.id);
      if (!svc) return sendJson(res, 404, { error: `service ${params.id} not registered` });
      try {
        const config = await httpJson('GET', svc.baseUrl, '/config');
        sendJson(res, 200, config);
      } catch (err) {
        const status = (err as Error & { status?: number }).status ?? 502;
        sendJson(res, status, { error: err instanceof Error ? err.message : String(err) });
      }
    });

    /** 创建发布：指定目标版本与批次顺序，清单从版本源获取（创建时要求源在线） */
    router.add('POST', '/releases', async (req, res) => {
      const body = (await readJsonBody(req)) as {
        targetVersion: string;
        batchOrder: { batch: string; serviceIds: string[] }[];
      };
      if (!body.targetVersion || !Array.isArray(body.batchOrder) || body.batchOrder.length === 0) {
        return sendJson(res, 400, { error: 'targetVersion and non-empty batchOrder required' });
      }
      if (!this.sourceOnline) {
        return sendJson(res, 503, { error: 'version source offline; release creation needs the source to fetch the target manifest' });
      }
      const manifest = (await httpJson(
        'GET',
        this.sourceUrl!,
        `/manifests/${encodeURIComponent(body.targetVersion)}`,
      )) as VersionManifest;
      const id = await this.engine.createRelease(body.targetVersion, body.batchOrder, manifest);
      sendJson(res, 201, { releaseId: id, progress: await this.progress(id) });
    });

    router.add('GET', '/releases', async (_req, res) => {
      const rows = this.store.all<{ id: number }>('SELECT id FROM releases ORDER BY id');
      const releases = await Promise.all(rows.map((r) => this.progress(r.id)));
      sendJson(res, 200, { releases });
    });

    router.add('GET', '/releases/:id', async (_req, res, _url, params) => {
      const progress = await this.progress(Number(params.id));
      if (!progress) return sendJson(res, 404, { error: 'release not found' });
      sendJson(res, 200, progress);
    });

    router.add('POST', '/releases/:id/pause', async (_req, res, _url, params) => {
      await this.engine.setPaused(Number(params.id), true);
      sendJson(res, 200, await this.progress(Number(params.id)));
    });

    router.add('POST', '/releases/:id/resume', async (_req, res, _url, params) => {
      await this.engine.setPaused(Number(params.id), false);
      sendJson(res, 200, await this.progress(Number(params.id)));
    });

    router.add('POST', '/releases/:id/rollback', async (_req, res, _url, params) => {
      await this.engine.requestRollback(Number(params.id));
      sendJson(res, 202, await this.progress(Number(params.id)));
    });

    return router;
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
    const store = new Store(`${dataDir}/controller.db`);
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
