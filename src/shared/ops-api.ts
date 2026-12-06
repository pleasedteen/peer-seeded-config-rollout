import { Router, sendJson, readJsonBody, httpJson } from './http.ts';
import { nowIso } from './util.ts';
import { ReleaseCommands } from './release-commands.ts';
import { SourceWatcher } from './source-watcher.ts';
import type { Store } from './store.ts';
import type {
  ServiceRegistryEntry,
  ServiceState,
  VersionManifest,
} from './protocol.ts';

/**
 * 运维 HTTP 接口的路由工厂。
 *
 * 只依赖传入的 Store（编排状态）与 SourceWatcher（源探活），不依赖执行器
 * 进程：执行器停掉时，进度查询（实时问各服务）、暂停/恢复/回退受理
 * （只写库）全部照常工作；执行器重启后从库里接续执行这些已受理命令。
 */
export function buildOpsRouter(deps: {
  store: Store;
  commands: ReleaseCommands;
  watcher: SourceWatcher;
}): Router {
  const { store, commands, watcher } = deps;
  const router = new Router();

  router.add('GET', '/healthz', async (_req, res) => {
    // 按需探一次（有短缓存），保证运维端单独运行时也能给出真实的源在线状态
    const sourceOnline = await watcher.probeCached();
    sendJson(res, 200, {
      ok: true,
      role: 'ops',
      sourceOnline,
      sourceUrl: watcher.url(),
    });
  });

  router.add('POST', '/registry', async (req, res) => {
    const body = (await readJsonBody(req)) as ServiceRegistryEntry[] | ServiceRegistryEntry;
    const entries = Array.isArray(body) ? body : [body];
    await store.tx(() => {
      for (const e of entries) {
        if (!e.id || !e.baseUrl) throw new Error('id and baseUrl required');
        store.run(
          'INSERT INTO registry (id, base_url) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET base_url = excluded.base_url',
          e.id,
          e.baseUrl,
        );
      }
    });
    sendJson(res, 200, { ok: true, registry: commands.registry() });
  });

  router.add('GET', '/registry', async (_req, res) => {
    sendJson(res, 200, { services: commands.registry(), sourceOnline: await watcher.probeCached() });
  });

  /** 查询各服务实际在用的版本（直接向服务读取，不看本地缓存） */
  router.add('GET', '/services/active-versions', async (_req, res) => {
    const services = commands.registry();
    const result = await Promise.all(
      services.map(async (s) => {
        try {
          const state = (await httpJson('GET', s.baseUrl, '/state')) as ServiceState;
          return {
            serviceId: s.id,
            reachable: true,
            activeVersion: state.activeVersion,
            blobCount: state.blobs.length,
          };
        } catch (err) {
          return {
            serviceId: s.id,
            reachable: false,
            activeVersion: null,
            error: err instanceof Error ? err.message : String(err),
          };
        }
      }),
    );
    sendJson(res, 200, { queriedAt: nowIso(), sourceOnline: await watcher.probeCached(), services: result });
  });

  /** 直接向服务读取某服务当前已生效版本的完整配置 */
  router.add('GET', '/services/:id/config', async (_req, res, _url, params) => {
    const svc = commands.registry().find((s) => s.id === params.id);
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
    const sourceOnline = await watcher.probeCached();
    if (!sourceOnline) {
      return sendJson(res, 503, { error: 'version source offline; release creation needs the source to fetch the target manifest' });
    }
    const sourceUrl = watcher.url();
    if (!sourceUrl) {
      return sendJson(res, 503, { error: 'no version source configured' });
    }
    const manifest = (await httpJson(
      'GET',
      sourceUrl,
      `/manifests/${encodeURIComponent(body.targetVersion)}`,
    )) as VersionManifest;
    const id = await commands.createRelease(body.targetVersion, body.batchOrder, manifest);
    sendJson(res, 201, { releaseId: id, progress: await commands.progress(id) });
  });

  router.add('GET', '/releases', async (_req, res) => {
    const rows = store.all<{ id: number }>('SELECT id FROM releases ORDER BY id');
    const releases = await Promise.all(rows.map((r) => commands.progress(r.id)));
    sendJson(res, 200, { releases });
  });

  router.add('GET', '/releases/:id', async (_req, res, _url, params) => {
    const progress = await commands.progress(Number(params.id));
    if (!progress) return sendJson(res, 404, { error: 'release not found' });
    sendJson(res, 200, progress);
  });

  router.add('POST', '/releases/:id/pause', async (_req, res, _url, params) => {
    await commands.setPaused(Number(params.id), true);
    sendJson(res, 200, await commands.progress(Number(params.id)));
  });

  router.add('POST', '/releases/:id/resume', async (_req, res, _url, params) => {
    await commands.setPaused(Number(params.id), false);
    sendJson(res, 200, await commands.progress(Number(params.id)));
  });

  router.add('POST', '/releases/:id/rollback', async (_req, res, _url, params) => {
    await commands.requestRollback(Number(params.id));
    sendJson(res, 202, await commands.progress(Number(params.id)));
  });

  return router;
}
