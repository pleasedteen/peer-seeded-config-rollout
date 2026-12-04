import { Store } from './store.ts';
import { httpJson } from './http.ts';
import { nowIso } from './util.ts';
import { manifestRevision, manifestKey } from './revision.ts';
import type {
  BatchStatus,
  ReleaseServiceStatus,
  ReleaseStatus,
  ServiceRegistryEntry,
  ServiceState,
  VersionManifest,
} from './protocol.ts';

interface ReleaseRow {
  id: number;
  target_version: string;
  target_revision: string;
  target_manifest_key: string;
  status: ReleaseStatus;
  paused: number;
  manifest_body: string;
  baseline_body: string | null;
  created_at: string;
  updated_at: string;
}

interface RServiceRow {
  release_id: number;
  service_id: string;
  batch_id: number;
  baseline_version: string | null;
  baseline_revision: string | null;
  status: ReleaseServiceStatus;
  active_version: string | null;
  active_revision: string | null;
}

interface BatchRow {
  id: number;
  release_id: number;
  batch_name: string;
  ord: number;
  status: BatchStatus;
  admitted: number;
}

/**
 * 发布编排引擎。所有状态都落在 SQLite，循环本身是无状态的：
 * 控制器进程被杀后重启，新建 Engine 加载同一数据库即可从原进度继续。
 */
export class ReleaseEngine {
  private ticking = false;
  private stopping = false;
  private timer: NodeJS.Timeout | null = null;
  private readonly store: Store;
  private readonly getSourceUrl: () => string | null;
  private readonly tickIntervalMs: number;

  constructor(
    store: Store,
    getSourceUrl: () => string | null,
    tickIntervalMs = 300,
  ) {
    this.store = store;
    this.getSourceUrl = getSourceUrl;
    this.tickIntervalMs = tickIntervalMs;
  }

  start(): void {
    this.stopping = false;
    this.timer = setInterval(() => void this.tickSafe(), this.tickIntervalMs);
  }

  stop(): void {
    this.stopping = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  private tickSafe(): void {
    if (this.ticking || this.stopping) return;
    this.ticking = true;
    this.tick()
      .catch((err) =>
        this.event(0, 'ERROR', `tick failed: ${err instanceof Error ? err.message : String(err)}`),
      )
      .finally(() => {
        this.ticking = false;
      });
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

  /**
   * 新建发布：把本次目标清单整份锁定进 releases.manifest_body，并记录锁定修订键；
   * 随后记录每台服务“本次发布前自己实际在用的版本+修订”作为回退基线。
   * 此后源端同名清单如何更新都与本发布无关，各批始终应用这份锁定内容。
   */
  async createRelease(
    targetVersion: string,
    batchOrder: { batch: string; serviceIds: string[] }[],
    manifest: VersionManifest,
  ): Promise<number> {
    const targetRevision = manifestRevision(manifest);
    const targetKey = manifestKey(manifest);
    if (manifest.version !== targetVersion) {
      throw new Error(
        `manifest version ${manifest.version} does not match targetVersion ${targetVersion}`,
      );
    }
    return await this.store.tx(async () => {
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

      const result = this.store.run(
        `INSERT INTO releases
           (target_version, target_revision, target_manifest_key, status, paused,
            manifest_body, baseline_body, created_at, updated_at)
         VALUES (?, ?, ?, 'RUNNING', 0, ?, NULL, ?, ?)`,
        targetVersion,
        targetRevision,
        targetKey,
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
          // 直接读取服务当前真实生效的“版本+修订”作为回退基线
          const state = (await httpJson('GET', byId.get(serviceId)!.baseUrl, '/state')) as ServiceState;
          this.store.run(
            `INSERT INTO release_services
               (release_id, service_id, batch_id, baseline_version, baseline_revision,
                status, active_version, active_revision)
             VALUES (?, ?, ?, ?, ?, 'PREPARING', ?, ?)`,
            releaseId,
            serviceId,
            batchResult.lastInsertRowid,
            state.activeVersion,
            state.activeRevision ?? null,
            state.activeVersion,
            state.activeRevision ?? null,
          );
        }
      }
      this.event(
        releaseId,
        'CREATED',
        `release #${releaseId} locked ${targetKey} (${manifest.blobs.length} resources), ` +
          `${batchOrder.length} batches: ${batchOrder.map((b) => b.batch).join(' -> ')}; ` +
          'later source updates to the same version name do not affect this release',
      );
      return releaseId;
    });
  }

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
      this.event(releaseId, paused ? 'PAUSED' : 'RESUMED', paused ? 'pause requested: new batches are blocked, in-flight batches will finish' : 'resumed: original batch order continues');
    });
  }

  /**
   * 回退本次发布：即使只生效了一部分、版本源离线也可执行。
   * 每台服务只需切回发布前自己实际在用的版本，清单与 blob 发布前就在本机，
   * 全程不访问版本源。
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

  // ------------------------------------------------------------------
  // 主循环
  // ------------------------------------------------------------------
  private async tick(): Promise<void> {
    const release = this.activeRelease();
    if (!release) return;

    if (release.status === 'ROLLING_BACK') {
      await this.tickRollback(release);
      return;
    }

    const batches = this.store
      .all<BatchRow>('SELECT * FROM batches WHERE release_id = ? ORDER BY ord', release.id)
      .sort((a, b) => a.ord - b.ord);
    const rServices = this.store.all<RServiceRow>(
      'SELECT * FROM release_services WHERE release_id = ?',
      release.id,
    );
    const services = this.registry();
    const stateByService = await this.snapshotStates(services);
    const manifest = JSON.parse(release.manifest_body) as VersionManifest;
    // 始终以创建时锁定的清单修订为准（DB 中持久化的键；旧库回退为现算）
    const targetKey = release.target_manifest_key || manifestKey(manifest);
    const targetRevision = release.target_revision || manifestRevision(manifest);
    const targetHashes = new Set(manifest.blobs.map((b) => b.hash));

    // 1) 校准：以服务自身上报的真实修订为准，刷新服务级状态与当前生效修订
    this.reconcile(release, rServices, stateByService, targetKey, targetRevision, targetHashes);

    // 2) 放行规则：首批总是可放行；后续批次仅在前一批已 EFFECTIVE 时放行。
    //    暂停只挡住“新批次放行”，已放行的批次不受影响。
    for (let i = 0; i < batches.length; i++) {
      const batch = batches[i]!;
      if (batch.admitted) continue;
      if (release.paused === 1) break; // 排在后面的一律不再放行
      const prev = i === 0 ? undefined : batches[i - 1];
      if (prev && prev.status !== 'EFFECTIVE') break;
      await this.store.tx(() => {
        this.store.run(
          "UPDATE batches SET admitted = 1, status = 'PREPARING' WHERE id = ?",
          batch.id,
        );
        this.event(release.id, 'BATCH_ADMITTED', `batch ${batch.batch_name} admitted (order #${batch.ord + 1})`);
      });
      batch.admitted = 1;
      batch.status = 'PREPARING';
    }

    // 3) 已放行批次准备资源（版本源断开时，候选来源只包含能联络到的服务）
    const sourceUrl = this.getSourceUrl();
    for (const batch of batches.filter((b) => b.admitted && b.status !== 'EFFECTIVE')) {
      const members = rServices.filter((rs) => rs.batch_id === batch.id);
      await Promise.all(
        members.map((rs) =>
          this.ensurePrepared(release.id, rs, services, stateByService, manifest, sourceUrl),
        ),
      );
    }

    // 4) 批次汇总：全部 READY/ACTIVE => READY；全部 ACTIVE => EFFECTIVE
    for (const batch of batches.filter((b) => b.admitted && b.status !== 'EFFECTIVE')) {
      const members = this.store.all<RServiceRow>(
        'SELECT * FROM release_services WHERE release_id = ? AND batch_id = ?',
        release.id,
        batch.id,
      );
      const allActive = members.every((m) => m.status === 'ACTIVE');
      const allReady = members.every((m) => m.status === 'READY' || m.status === 'ACTIVE');
      const nextStatus: BatchStatus = allActive ? 'EFFECTIVE' : allReady ? 'READY' : 'PREPARING';
      if (nextStatus !== batch.status) {
        this.store.run('UPDATE batches SET status = ? WHERE id = ?', nextStatus, batch.id);
        this.event(
          release.id,
          nextStatus === 'EFFECTIVE' ? 'BATCH_EFFECTIVE' : 'BATCH_READY',
          `batch ${batch.batch_name} -> ${nextStatus}`,
        );
      }
    }

    // 5) 切换门：上一批全部生效后，下一批才能切换（首批资源备齐即可切）
    const fresh = this.store
      .all<BatchRow>('SELECT * FROM batches WHERE release_id = ? ORDER BY ord', release.id)
      .sort((a, b) => a.ord - b.ord);
    for (let i = 0; i < fresh.length; i++) {
      const batch = fresh[i]!;
      if (batch.status !== 'READY') continue;
      const prev = i === 0 ? undefined : fresh[i - 1];
      if (prev && prev.status !== 'EFFECTIVE') continue;
      await this.activateBatch(release, batch, manifest, sourceUrl, services, stateByService);
    }

    // 6) 完成判定
    const terminal = fresh.every((b) => b.status === 'EFFECTIVE');
    if (terminal) {
      await this.store.tx(() => {
        this.store.run(
          "UPDATE releases SET status = 'COMPLETE', paused = 0, updated_at = ? WHERE id = ?",
          nowIso(),
          release.id,
        );
        this.event(release.id, 'COMPLETED', `release #${release.id} complete: every service runs ${targetKey} (locked manifest)`);
      });
    }
  }

  /** 探测所有服务存活状态；不可达的服务沿用上一轮快照，由后续 tick 重试 */
  private async snapshotStates(
    services: ServiceRegistryEntry[],
  ): Promise<Map<string, ServiceState>> {
    const out = new Map<string, ServiceState>();
    await Promise.all(
      services.map(async (s) => {
        try {
          const state = (await httpJson('GET', s.baseUrl, '/state')) as ServiceState;
          out.set(s.id, state);
        } catch {
          /* 服务暂时不可达，下一轮再试 */
        }
      }),
    );
    return out;
  }

  /**
   * 用服务真实状态修正本地记录（控制器重启后尤其重要）。
   * 是否“已生效”按实际修订键判断：版本名相同但修订不同（源端换过同名清单）
   * 绝不能被误判为目标已生效。
   */
  private reconcile(
    release: ReleaseRow,
    rServices: RServiceRow[],
    states: Map<string, ServiceState>,
    targetKey: string,
    targetRevision: string,
    targetHashes: Set<string>,
  ): void {
    for (const rs of rServices) {
      const state = states.get(rs.service_id);
      if (!state) continue;
      const isTarget =
        state.activeManifestKey === targetKey ||
        (state.activeVersion === release.target_version &&
          state.activeRevision != null &&
          state.activeRevision === targetRevision);
      const hasAll = [...targetHashes].every((h) => state.blobs.some((b) => b.hash === h));
      let next: ReleaseServiceStatus = rs.status;
      if (rs.status === 'ROLLED_BACK') next = 'ROLLED_BACK';
      else if (isTarget) next = 'ACTIVE';
      else if (hasAll) next = rs.status === 'ACTIVE' ? 'ACTIVE' : 'READY';
      else next = 'PREPARING';
      const liveRevision = state.activeRevision ?? null;
      if (
        next !== rs.status ||
        state.activeVersion !== rs.active_version ||
        liveRevision !== (rs.active_revision ?? null)
      ) {
        this.store.run(
          'UPDATE release_services SET status = ?, active_version = ?, active_revision = ? WHERE release_id = ? AND service_id = ?',
          next,
          state.activeVersion,
          liveRevision,
          release.id,
          rs.service_id,
        );
        if (next === 'ACTIVE' && rs.status !== 'ACTIVE') {
          this.event(release.id, 'SERVICE_ACTIVE', `${rs.service_id} now running ${targetKey}`);
        }
        rs.status = next;
        rs.active_version = state.activeVersion;
        rs.active_revision = liveRevision;
      }
    }
  }

  /**
   * 让单台服务备齐目标资源并切换：
   * 候选来源顺序 = 已持有相关资源的其它服务（P2P，先试） + 版本源（最后兜底）。
   * 服务自己做去重与原子激活，控制器这层失败就留给下一轮 tick 重试。
   */
  private async ensurePrepared(
    releaseId: number,
    rs: RServiceRow,
    services: ServiceRegistryEntry[],
    states: Map<string, ServiceState>,
    manifest: VersionManifest,
    sourceUrl: string | null,
  ): Promise<void> {
    if (rs.status === 'ACTIVE' || rs.status === 'ROLLED_BACK') return;
    const self = services.find((s) => s.id === rs.service_id);
    if (!self) return;
    const selfState = states.get(rs.service_id);
    if (!selfState) return; // 本轮不可达，下轮重试

    const held = new Set(selfState.blobs.map((b) => b.hash));
    const missing = manifest.blobs
      .map((b) => b.hash)
      .filter((h, i, arr) => arr.indexOf(h) === i && !held.has(h));
    if (missing.length === 0 && rs.status === 'PREPARING') {
      this.store.run(
        "UPDATE release_services SET status = 'READY' WHERE release_id = ? AND service_id = ?",
        releaseId,
        rs.service_id,
      );
      rs.status = 'READY';
      this.event(releaseId, 'SERVICE_READY', `${rs.service_id} holds every target resource`);
      return;
    }

    // 能联络到、且确实持有缺失资源的服务，才进入 P2P 候选列表
    const peerSources: string[] = [];
    for (const other of services) {
      if (other.id === rs.service_id) continue;
      const otherState = states.get(other.id);
      if (!otherState) continue;
      const otherHas = new Set(otherState.blobs.map((b) => b.hash));
      if (missing.some((h) => otherHas.has(h))) peerSources.push(other.baseUrl);
    }
    const sources = sourceUrl ? [...peerSources, sourceUrl] : peerSources;
    if (sources.length === 0) {
      this.event(
        releaseId,
        'WAITING_RESOURCES',
        `${rs.service_id} missing ${missing.length} blob(s) and no reachable holder yet (source offline)`,
      );
      return;
    }
    const targetKey = manifestKey(manifest);
    try {
      const result = (await httpJson('POST', self.baseUrl, '/pull-and-activate', {
        manifest,
        sources,
      })) as {
        fetchedHashes: string[];
        switched: boolean;
        activeVersion: string | null;
        activeRevision: string | null;
        activeManifestKey: string | null;
        state: ServiceState;
      };
      const fetched = result.fetchedHashes ?? [];
      if (fetched.length > 0) {
        this.event(
          releaseId,
          'BLOB_FETCHED',
          `${rs.service_id} fetched ${fetched.length} blob(s) ` +
            `[${fetched.map((h) => h.slice(0, 8)).join(', ')}] via ` +
            (sourceUrl
              ? `${peerSources.length} peer candidate(s) + source fallback`
              : 'peers only (source offline)'),
        );
      }
      const nowHeld = new Set(result.state.blobs.map((b) => b.hash));
      const hasAll = manifest.blobs.every((b) => nowHeld.has(b.hash));
      const resultKey =
        result.activeManifestKey ??
        (result.activeVersion && result.activeRevision
          ? `${result.activeVersion}@${result.activeRevision}`
          : null);
      if (hasAll && resultKey === targetKey) {
        this.store.run(
          `UPDATE release_services SET status = 'ACTIVE', active_version = ?, active_revision = ?
           WHERE release_id = ? AND service_id = ?`,
          result.activeVersion,
          result.activeRevision ?? manifestRevision(manifest),
          releaseId,
          rs.service_id,
        );
        rs.status = 'ACTIVE';
        rs.active_version = result.activeVersion;
        rs.active_revision = result.activeRevision ?? manifestRevision(manifest);
      } else if (hasAll) {
        this.store.run(
          `UPDATE release_services SET status = 'READY', active_version = ?, active_revision = ?
           WHERE release_id = ? AND service_id = ?`,
          result.activeVersion,
          result.activeRevision ?? null,
          releaseId,
          rs.service_id,
        );
      }
    } catch (err) {
      this.event(
        releaseId,
        'FETCH_RETRY',
        `${rs.service_id} prepare failed, will retry: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  /** 切换门放行后，让整批服务激活目标版本（已激活的服务端自行幂等处理） */
  private async activateBatch(
    release: ReleaseRow,
    batch: BatchRow,
    manifest: VersionManifest,
    sourceUrl: string | null,
    services: ServiceRegistryEntry[],
    states: Map<string, ServiceState>,
  ): Promise<void> {
    const members = this.store.all<RServiceRow>(
      'SELECT * FROM release_services WHERE release_id = ? AND batch_id = ?',
      release.id,
      batch.id,
    );
    const peerSources = services
      .filter((s) => states.has(s.id))
      .map((s) => s.baseUrl);
    const sources = sourceUrl ? [...peerSources, sourceUrl] : peerSources;
    const targetKey = manifestKey(manifest);
    const results = await Promise.allSettled(
      members.map(async (rs) => {
        const svc = services.find((s) => s.id === rs.service_id)!;
        const result = (await httpJson('POST', svc.baseUrl, '/pull-and-activate', {
          manifest,
          sources,
        })) as {
          activeVersion: string | null;
          activeRevision: string | null;
          activeManifestKey: string | null;
        };
        return { rs, result };
      }),
    );
    for (const r of results) {
      if (r.status !== 'fulfilled') {
        this.event(release.id, 'ACTIVATE_RETRY', `activation in ${batch.batch_name} failed, will retry: ${r.reason instanceof Error ? r.reason.message : String(r.reason)}`);
        continue;
      }
      const { rs, result } = r.value;
      const resultKey =
        result.activeManifestKey ??
        (result.activeVersion && result.activeRevision
          ? `${result.activeVersion}@${result.activeRevision}`
          : null);
      if (resultKey === targetKey) {
        this.store.run(
          `UPDATE release_services SET status = 'ACTIVE', active_version = ?, active_revision = ?
           WHERE release_id = ? AND service_id = ?`,
          result.activeVersion,
          result.activeRevision ?? manifestRevision(manifest),
          release.id,
          rs.service_id,
        );
        rs.status = 'ACTIVE';
        rs.active_version = result.activeVersion;
        rs.active_revision = result.activeRevision ?? manifestRevision(manifest);
      }
    }
  }

  /** 回退循环：逐台切回基线版本，不访问版本源，失败无限重试直到全部完成 */
  private async tickRollback(release: ReleaseRow): Promise<void> {
    const services = this.registry();
    const rServices = this.store.all<RServiceRow>(
      'SELECT * FROM release_services WHERE release_id = ?',
      release.id,
    );
    let pending = 0;
    await Promise.all(
      rServices.map(async (rs) => {
        if (rs.status === 'ROLLED_BACK') return;
        const svc = services.find((s) => s.id === rs.service_id);
        if (!svc) return;
        const baseline = rs.baseline_version;
        const baselineRevision = rs.baseline_revision;
        try {
          let restoredRevision: string | null = baselineRevision;
          if (baseline === null) {
            // 发布前就没有生效版本的服务，本次也不应被切走过；直接标记
          } else {
            // 精确切回发布前该服务实际生效的那份“版本名@修订”完整清单；
            // 清单与 blob 发布前就在本机，全程不访问版本源。
            const rb = (await httpJson('POST', svc.baseUrl, '/activate', {
              version: baseline,
              revision: baselineRevision ?? undefined,
            })) as { activeRevision?: string | null; activeManifestKey?: string | null };
            restoredRevision = rb.activeRevision ?? baselineRevision;
          }
          this.store.run(
            `UPDATE release_services SET status = 'ROLLED_BACK', active_version = ?, active_revision = ?
             WHERE release_id = ? AND service_id = ?`,
            baseline,
            restoredRevision,
            release.id,
            rs.service_id,
          );
          this.event(
            release.id,
            'SERVICE_ROLLED_BACK',
            `${rs.service_id} restored ${baseline ?? '∅'}${restoredRevision ? `@${restoredRevision}` : ''} (pre-release effective manifest)`,
          );
        } catch (err) {
          pending++;
          this.event(
            release.id,
            'ROLLBACK_RETRY',
            `${rs.service_id} rollback failed, retrying: ${err instanceof Error ? err.message : String(err)}`,
          );
        }
      }),
    );
    if (pending === 0) {
      const left = this.store.get<{ n: number }>(
        "SELECT COUNT(*) AS n FROM release_services WHERE release_id = ? AND status != 'ROLLED_BACK'",
        release.id,
      );
      if ((left?.n ?? 1) === 0) {
        await this.store.tx(() => {
          this.store.run(
            "UPDATE releases SET status = 'ROLLED_BACK', paused = 0, updated_at = ? WHERE id = ?",
            nowIso(),
            release.id,
          );
          this.event(release.id, 'ROLLBACK_COMPLETE', 'all services restored to pre-release versions');
        });
      }
    }
  }
}
