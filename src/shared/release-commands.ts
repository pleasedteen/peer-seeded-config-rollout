import { Store } from './store.ts';
import { httpJson } from './http.ts';
import { nowIso } from './util.ts';
import type {
  BatchStatus,
  ReleaseProgress,
  ReleaseServiceStatus,
  ReleaseStatus,
  ServiceRegistryEntry,
  ServiceState,
  VersionManifest,
} from './protocol.ts';

interface ReleaseRow {
  id: number;
  target_version: string;
  status: ReleaseStatus;
  paused: number;
  manifest_body: string;
  baseline_body: string | null;
  created_at: string;
  updated_at: string;
}

/**
 * 发布编排的“写命令”与“进度视图”。
 *
 * 进程拆分后，这些命令由运维 HTTP 进程（ops-server）落库，发布执行器
 * （executor）只读库并驱动服务：命令一旦受理就持久化，任一侧重启后
 * 仍然有效。所有方法只用传入的 Store 连接，不持有进程内状态。
 */
export class ReleaseCommands {
  private readonly store: Store;

  constructor(store: Store) {
    this.store = store;
  }

  event(releaseId: number, type: string, message: string): void {
    this.store.run(
      'INSERT INTO events (release_id, ts, type, message) VALUES (?, ?, ?, ?)',
      releaseId,
      nowIso(),
      type,
      message,
    );
  }

  registry(): ServiceRegistryEntry[] {
    return this.store
      .all<{ id: string; base_url: string }>('SELECT id, base_url FROM registry ORDER BY id')
      .map((r) => ({ id: r.id, baseUrl: r.base_url }));
  }

  activeRelease(): ReleaseRow | undefined {
    return this.store.get<ReleaseRow>(
      `SELECT * FROM releases
       WHERE status IN ('RUNNING','PAUSED','ROLLING_BACK')
       ORDER BY id DESC LIMIT 1`,
    );
  }

  /** 新建发布：记录每台服务“本次发布前自己实际在用的版本”作为回退基线 */
  async createRelease(
    targetVersion: string,
    batchOrder: { batch: string; serviceIds: string[] }[],
    manifest: VersionManifest,
  ): Promise<number> {
    const existing = this.activeRelease();
    if (existing) throw new Error(`release #${existing.id} is still in progress`);
    const services = this.registry();
    const byId = new Map(services.map((s) => [s.id, s]));
    const flatIds = batchOrder.flatMap((b) => b.serviceIds);
    if (new Set(flatIds).size !== flatIds.length) {
      throw new Error('a service appears in more than one batch');
    }
    const missing = flatIds.filter((id) => !byId.has(id));
    if (missing.length > 0) throw new Error(`unknown services: ${missing.join(', ')}`);
    const unhandled = services.map((s) => s.id).filter((id) => !flatIds.includes(id));
    if (unhandled.length > 0) {
      throw new Error(`all registered services must be covered, missing: ${unhandled.join(', ')}`);
    }

    // 网络读取放在事务外完成：跨进程共享同一 SQLite，事务里只做纯本地写，
    // 尽量缩短锁占用，避免与执行器的 tick 互相阻塞。
    const baselines = new Map<string, string | null>();
    for (const serviceId of flatIds) {
      const state = (await httpJson('GET', byId.get(serviceId)!.baseUrl, '/state')) as ServiceState;
      baselines.set(serviceId, state.activeVersion);
    }

    return await this.store.tx(() => {
      const result = this.store.run(
        `INSERT INTO releases (target_version, status, paused, manifest_body, baseline_body, created_at, updated_at)
         VALUES (?, 'RUNNING', 0, ?, NULL, ?, ?)`,
        targetVersion,
        JSON.stringify(manifest),
        nowIso(),
        nowIso(),
      );
      const releaseId = result.lastInsertRowid;
      for (let ord = 0; ord < batchOrder.length; ord++) {
        const b = batchOrder[ord]!;
        const batchResult = this.store.run(
          'INSERT INTO batches (release_id, batch_name, ord, status, admitted) VALUES (?, ?, ?, ?, 0)',
          releaseId,
          b.batch,
          ord,
          'WAITING',
        );
        for (const serviceId of b.serviceIds) {
          const activeVersion = baselines.get(serviceId) ?? null;
          this.store.run(
            `INSERT INTO release_services (release_id, service_id, batch_id, baseline_version, status, active_version)
             VALUES (?, ?, ?, ?, 'PREPARING', ?)`,
            releaseId,
            serviceId,
            batchResult.lastInsertRowid,
            activeVersion,
            activeVersion,
          );
        }
      }
      this.event(
        releaseId,
        'CREATED',
        `release #${releaseId} targeting ${targetVersion}, ` +
          `${batchOrder.length} batches: ${batchOrder.map((b) => b.batch).join(' -> ')}`,
      );
      return releaseId;
    });
  }

  /** 暂停/恢复只改持久化标志位；执行器是否在线不影响命令受理 */
  async setPaused(releaseId: number, paused: boolean): Promise<void> {
    const release = this.store.get<ReleaseRow>('SELECT * FROM releases WHERE id = ?', releaseId);
    if (!release) throw new Error(`release #${releaseId} not found`);
    if (release.status === 'COMPLETE' || release.status === 'ROLLED_BACK') {
      throw new Error(`release #${releaseId} is terminal (${release.status})`);
    }
    await this.store.tx(() => {
      this.store.run(
        "UPDATE releases SET paused = ?, status = CASE WHEN status = 'ROLLING_BACK' THEN status ELSE 'PAUSED' END, updated_at = ? WHERE id = ?",
        paused ? 1 : 0,
        nowIso(),
        releaseId,
      );
      if (!paused) {
        this.store.run(
          "UPDATE releases SET status = 'RUNNING', updated_at = ? WHERE id = ? AND status = 'PAUSED'",
          nowIso(),
          releaseId,
        );
      }
      this.event(
        releaseId,
        paused ? 'PAUSED' : 'RESUMED',
        paused
          ? 'pause requested: new batches are blocked, in-flight batches will finish'
          : 'resumed: original batch order continues',
      );
    });
  }

  /**
   * 回退受理：只落库一个状态位，执行器随后逐台驱动回退。
   * 即使执行器暂时不在线，运维端也能受理该命令（重启后继续生效）。
   */
  async requestRollback(releaseId: number): Promise<void> {
    const release = this.store.get<ReleaseRow>('SELECT * FROM releases WHERE id = ?', releaseId);
    if (!release) throw new Error(`release #${releaseId} not found`);
    if (release.status === 'ROLLED_BACK') throw new Error('release already rolled back');
    await this.store.tx(() => {
      this.store.run(
        "UPDATE releases SET status = 'ROLLING_BACK', updated_at = ? WHERE id = ?",
        nowIso(),
        releaseId,
      );
      this.event(
        releaseId,
        'ROLLBACK_STARTED',
        'rollback requested; every service will restore its pre-release active version (source not required)',
      );
    });
  }

  /**
   * 发布进度视图：库内编排状态 + 对各服务的实时核对（缺失哈希直接问服务），
   * 不依赖执行器进程，运维端单独运行时也能给出真实进度。
   */
  async progress(releaseId: number): Promise<ReleaseProgress | undefined> {
    const release = this.store.get<ReleaseRow>('SELECT * FROM releases WHERE id = ?', releaseId);
    if (!release) return undefined;
    const batches = this.store
      .all<{ id: number; release_id: number; batch_name: string; ord: number; status: BatchStatus; admitted: number }>(
        'SELECT * FROM batches WHERE release_id = ? ORDER BY ord',
        releaseId,
      )
      .sort((a, b) => a.ord - b.ord);
    const services = this.store.all<{
      release_id: number;
      service_id: string;
      batch_id: number;
      baseline_version: string | null;
      status: ReleaseServiceStatus;
      active_version: string | null;
    }>('SELECT * FROM release_services WHERE release_id = ?', releaseId);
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

    // 缺失资源实时向各服务核对，保证进度查询反映真实持有情况
    const registry = this.registry();
    const liveStates = new Map<string, ServiceState>();
    await Promise.all(
      registry.map(async (entry) => {
        try {
          liveStates.set(entry.id, (await httpJson('GET', entry.baseUrl, '/state')) as ServiceState);
        } catch {
          /* 不可达时沿用上一轮持久化状态 */
        }
      }),
    );

    return {
      id: release.id,
      targetVersion: release.target_version,
      status: release.status,
      paused: release.paused === 1,
      batchOrder: batches.map((b) => b.batch_name),
      batches: batches.map((b) => ({
        batch: b.batch_name,
        order: b.ord,
        status: b.status,
        admitted: b.admitted === 1,
        services: services
          .filter((s) => s.batch_id === b.id)
          .map((s) => {
            const live = liveStates.get(s.service_id);
            const held = new Set((live?.blobs ?? []).map((x) => x.hash));
            return {
              serviceId: s.service_id,
              status: s.status,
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
}
