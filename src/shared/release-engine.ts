import { Store } from './store.ts';
import { httpJson } from './http.ts';
import { nowIso } from './util.ts';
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
  status: ReleaseServiceStatus;
  active_version: string | null;
}

interface BatchRow {
  id: number;
  release_id: number;
  batch_name: string;
  ord: number;
  status: BatchStatus;
  admitted: number;
}

/** 回退围栏已在服务端生效（或此前已设置过）时，服务返回 409 且带这个错误码 */
export const FENCE_CONFLICT_STATUS = 409;

/**
 * 发布编排执行引擎（运行在独立的 executor 进程，不含任何 HTTP 服务端）。
 *
 * 所有状态都落在 SQLite，循环本身无状态：执行器进程被杀后重启，新建
 * Engine 加载同一数据库即可从原进度继续。写命令（创建/暂停/恢复/回退）
 * 由运维进程落库，本引擎只读取并执行——任一侧重启，已受理的命令仍有效。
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
    const targetHashes = new Set(manifest.blobs.map((b) => b.hash));

    // 1) 校准：以服务自身上报为准，刷新服务级状态与当前生效版本
    this.reconcile(release, rServices, stateByService, targetHashes);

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
        this.event(release.id, 'COMPLETED', `release #${release.id} complete: every service runs ${release.target_version}`);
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

  /** 用服务真实状态修正本地记录（执行器重启后尤其重要） */
  private reconcile(
    release: ReleaseRow,
    rServices: RServiceRow[],
    states: Map<string, ServiceState>,
    targetHashes: Set<string>,
  ): void {
    for (const rs of rServices) {
      const state = states.get(rs.service_id);
      if (!state) continue;
      const isTarget = state.activeVersion === release.target_version;
      const hasAll = [...targetHashes].every((h) => state.blobs.some((b) => b.hash === h));
      let next: ReleaseServiceStatus = rs.status;
      if (rs.status === 'ROLLED_BACK') next = 'ROLLED_BACK';
      else if (isTarget) next = 'ACTIVE';
      else if (hasAll) next = rs.status === 'ACTIVE' ? 'ACTIVE' : 'READY';
      else next = 'PREPARING';
      if (next !== rs.status || state.activeVersion !== rs.active_version) {
        this.store.run(
          'UPDATE release_services SET status = ?, active_version = ? WHERE release_id = ? AND service_id = ?',
          next,
          state.activeVersion,
          release.id,
          rs.service_id,
        );
        if (next === 'ACTIVE' && rs.status !== 'ACTIVE') {
          this.event(release.id, 'SERVICE_ACTIVE', `${rs.service_id} now running ${release.target_version}`);
        }
        rs.status = next;
        rs.active_version = state.activeVersion;
      }
    }
  }

  /**
   * 让单台服务备齐目标资源并切换：
   * 候选来源顺序 = 已持有相关资源的其它服务（P2P，先试） + 版本源（最后兜底）。
   * 服务自己做去重与原子激活，执行器这层失败就留给下一轮 tick 重试。
   * 携带 fenceReleaseId：一旦该发布进入回退，服务端围栏会直接拒绝迟到切换。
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
    try {
      const result = (await httpJson('POST', self.baseUrl, '/pull-and-activate', {
        manifest,
        sources,
        fenceReleaseId: releaseId,
      })) as { fetchedHashes: string[]; activeVersion: string | null; state: ServiceState };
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
      if (hasAll && result.activeVersion === manifest.version) {
        this.store.run(
          "UPDATE release_services SET status = 'ACTIVE', active_version = ? WHERE release_id = ? AND service_id = ?",
          result.activeVersion,
          releaseId,
          rs.service_id,
        );
      } else if (hasAll) {
        this.store.run(
          "UPDATE release_services SET status = 'READY' WHERE release_id = ? AND service_id = ?",
          releaseId,
          rs.service_id,
        );
      }
    } catch (err) {
      if ((err as Error & { status?: number }).status === FENCE_CONFLICT_STATUS) {
        // 回退围栏已生效：该发布的迟到切换被服务挡下，等待回退 tick 处理，不再重试
        this.event(releaseId, 'SWITCH_FENCED', `${rs.service_id} rejected a late switch for rolled-back release #${releaseId}`);
        return;
      }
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
    const results = await Promise.allSettled(
      members.map(async (rs) => {
        const svc = services.find((s) => s.id === rs.service_id)!;
        const result = (await httpJson('POST', svc.baseUrl, '/pull-and-activate', {
          manifest,
          sources,
          fenceReleaseId: release.id,
        })) as { activeVersion: string | null };
        return { rs, activeVersion: result.activeVersion };
      }),
    );
    for (const r of results) {
      if (r.status !== 'fulfilled') {
        const reason = r.reason as Error & { status?: number };
        if (reason?.status === FENCE_CONFLICT_STATUS) {
          this.event(release.id, 'SWITCH_FENCED', `activation in ${batch.batch_name} rejected by rollback fence`);
          continue;
        }
        this.event(release.id, 'ACTIVATE_RETRY', `activation in ${batch.batch_name} failed, will retry: ${reason instanceof Error ? reason.message : String(reason)}`);
        continue;
      }
      const { rs, activeVersion } = r.value;
      if (activeVersion === release.target_version) {
        this.store.run(
          "UPDATE release_services SET status = 'ACTIVE', active_version = ? WHERE release_id = ? AND service_id = ?",
          activeVersion,
          release.id,
          rs.service_id,
        );
      }
    }
  }

  /**
   * 回退循环：先在每台服务上设置“回退围栏”，再切回基线版本。
   * 围栏持久化在服务本机，此后本次发布的任何迟到切换请求都被拒绝，
   * 因此即使执行器/运维端重启、或在途请求晚到，恢复后的配置都不会被改掉。
   * 全程只访问服务本机已存清单与 blob，不访问版本源；失败无限重试直到完成。
   */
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
        try {
          // 1) 先立围栏（幂等：已设置时服务返回 409，视为成功继续）
          try {
            await httpJson('POST', svc.baseUrl, '/fence', { releaseId: release.id });
          } catch (fenceErr) {
            if ((fenceErr as Error & { status?: number }).status !== FENCE_CONFLICT_STATUS) {
              throw fenceErr;
            }
          }
          // 2) 再切回发布前自己实际在用的版本（blob 不 GC，离线也在本机）
          if (baseline !== null) {
            await httpJson('POST', svc.baseUrl, '/activate', { version: baseline });
          }
          this.store.run(
            "UPDATE release_services SET status = 'ROLLED_BACK', active_version = ? WHERE release_id = ? AND service_id = ?",
            baseline,
            release.id,
            rs.service_id,
          );
          this.event(release.id, 'SERVICE_ROLLED_BACK', `${rs.service_id} restored ${baseline ?? '∅'}`);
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
          this.event(release.id, 'ROLLBACK_COMPLETE', 'all services restored to pre-release versions and fenced against late switches');
        });
      }
    }
  }
}
