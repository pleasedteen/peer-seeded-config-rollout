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

/**
 * 探活/状态读取的超时。单台服务“卡住”（连接占着但不回包）不能拖住编排循环，
 * 更不能拖住 /services/* 等查询接口。
 */
const PROBE_TIMEOUT_MS = Number(process.env.RELEASE_PROBE_TIMEOUT_MS ?? 800);
/** 控制器驱动切换/回退请求的超时；超时只是本轮放弃等待，服务端仍会继续处理。 */
const HTTP_TIMEOUT_MS = Number(process.env.RELEASE_HTTP_TIMEOUT_MS ?? 4000);

interface ReleaseRow {
  id: number;
  target_version: string;
  status: ReleaseStatus;
  paused: number;
  manifest_body: string;
  baseline_body: string | null;
  created_at: string;
  updated_at: string;
  rollback_requested_at_status: ReleaseStatus | null;
  fence: number;
}

interface RServiceRow {
  release_id: number;
  service_id: string;
  batch_id: number;
  baseline_version: string | null;
  status: ReleaseServiceStatus;
  active_version: string | null;
  rollback_fence: number;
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
 *
 * 防串扰的关键机制是“切换栅栏”（fence）：
 *  - 每次发布分配一个递增的栅栏值，切换请求都携带它；
 *  - 回退使用比所属发布更大的栅栏值；
 *  - 服务把栅栏持久化在本地，任何携带更小栅栏的切换请求一律拒绝。
 * 因此无论请求迟到、重送，还是控制器/服务重启后旧请求才到达，都无法覆盖
 * 已经确认的回退。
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

  /** 下一发布的栅栏值：当前最大发布栅栏 + 2（留下 +1 给它的回退使用） */
  private nextReleaseFence(): number {
    const row = this.store.get<{ f: number }>('SELECT COALESCE(MAX(fence), 0) AS f FROM releases');
    return (row?.f ?? 0) + 2;
  }

  private statusOf(releaseId: number): ReleaseStatus | null {
    return this.store.get<{ status: ReleaseStatus }>(
      'SELECT status FROM releases WHERE id = ?',
      releaseId,
    )?.status ?? null;
  }

  /** 新建发布：记录每台服务“本次发布前自己实际在用的版本”作为回退基线 */
  async createRelease(
    targetVersion: string,
    batchOrder: { batch: string; serviceIds: string[] }[],
    manifest: VersionManifest,
  ): Promise<number> {
    // 先取真实状态（放在事务外，避免服务不可达时长时间占用写事务）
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
    const baselines = new Map<string, string | null>();
    await Promise.all(
      flatIds.map(async (serviceId) => {
        try {
          const state = (await httpJson(
            'GET',
            byId.get(serviceId)!.baseUrl,
            '/state',
            undefined,
            PROBE_TIMEOUT_MS,
          )) as ServiceState;
          baselines.set(serviceId, state.activeVersion);
        } catch (err) {
          throw new Error(
            `cannot record baseline for ${serviceId} (service unreachable): ${
              err instanceof Error ? err.message : String(err)
            }`,
          );
        }
      }),
    );

    return await this.store.tx(async () => {
      const existing = this.activeRelease();
      if (existing) throw new Error(`release #${existing.id} is still in progress`);
      const fence = this.nextReleaseFence();
      const result = this.store.run(
        `INSERT INTO releases
           (target_version, status, paused, manifest_body, baseline_body, created_at, updated_at, rollback_requested_at_status, fence)
         VALUES (?, 'RUNNING', 0, ?, NULL, ?, ?, NULL, ?)`,
        targetVersion,
        JSON.stringify(manifest),
        nowIso(),
        nowIso(),
        fence,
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
          const baseline = baselines.get(serviceId) ?? null;
          this.store.run(
            `INSERT INTO release_services
               (release_id, service_id, batch_id, baseline_version, status, active_version, rollback_fence)
             VALUES (?, ?, ?, ?, 'PREPARING', ?, 0)`,
            releaseId,
            serviceId,
            batchResult.lastInsertRowid,
            baseline,
            baseline,
          );
        }
      }
      this.event(
        releaseId,
        'CREATED',
        `release #${releaseId} targeting ${targetVersion} (fence ${fence}), ` +
          `${batchOrder.length} batches: ${batchOrder.map((b) => b.batch).join(' -> ')}; ` +
          `baselines: ${[...baselines].map(([id, v]) => `${id}=${v ?? '∅'}`).join(', ')}`,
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
   * 回退本次发布：即使只生效了一部分、版本源离线、甚至某次旧切换请求仍在途，
   * 也立即受理（这里只写库）。真正的切换在 tickRollback 中逐台进行，全程不访问版本源。
   *
   * 回退为每台服务分配 rollback_fence = release.fence + 1，并持久化到服务：
   * 它会单调覆盖所有发布内的切换请求，迟到的旧切换因此失效。
   */
  async requestRollback(releaseId: number): Promise<void> {
    const release = this.store.get<ReleaseRow>('SELECT * FROM releases WHERE id = ?', releaseId);
    if (!release) throw new Error(`release #${releaseId} not found`);
    if (release.status === 'ROLLED_BACK') throw new Error('release already rolled back');
    if (release.status === 'ROLLING_BACK') {
      this.event(releaseId, 'ROLLBACK_ALREADY_REQUESTED', 'rollback already in progress');
      return;
    }
    const prior = release.status;
    await this.store.tx(() => {
      this.store.run(
        `UPDATE releases
           SET status = 'ROLLING_BACK', rollback_requested_at_status = ?, updated_at = ?
         WHERE id = ?`,
        prior,
        nowIso(),
        releaseId,
      );
      this.store.run(
        `UPDATE release_services SET rollback_fence = ?
         WHERE release_id = ? AND rollback_fence < ?`,
        release.fence + 1,
        releaseId,
        release.fence + 1,
      );
      this.event(
        releaseId,
        'ROLLBACK_STARTED',
        `rollback requested while release was ${prior}; fence ${release.fence + 1} will override every ` +
          `in-flight switch (fence ${release.fence}); every reachable service restores its pre-release active version`,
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
    if (this.statusOf(release.id) === 'ROLLING_BACK') return; // 等待期间已被要求回退

    const manifest = JSON.parse(release.manifest_body) as VersionManifest;
    const targetHashes = new Set(manifest.blobs.map((b) => b.hash));

    // 1) 校准：以服务自身上报为准，刷新服务级状态与当前生效版本
    this.reconcile(release, rServices, stateByService, targetHashes);

    // 2) 放行规则：首批总是可放行；后续批次仅在前一批已 EFFECTIVE 时放行。
    //    暂停只挡住“新批次放行”，已放行的批次不受影响。
    //    每轮都从库里重读 paused/status：暂停请求可能在上一轮等待中到达。
    for (let i = 0; i < batches.length; i++) {
      const batch = batches[i]!;
      if (batch.admitted) continue;
      const fresh = this.store.get<ReleaseRow>('SELECT * FROM releases WHERE id = ?', release.id);
      if (!fresh || fresh.status === 'ROLLING_BACK') return;
      if (fresh.paused === 1) break; // 排在后面的一律不再放行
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
      if (this.statusOf(release.id) === 'ROLLING_BACK') return;
      const members = rServices.filter((rs) => rs.batch_id === batch.id);
      await Promise.all(
        members.map((rs) =>
          this.ensurePrepared(release, rs, services, stateByService, manifest, sourceUrl),
        ),
      );
    }
    if (this.statusOf(release.id) === 'ROLLING_BACK') return;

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
      if (this.statusOf(release.id) === 'ROLLING_BACK') return;
      await this.activateBatch(release, batch, manifest, sourceUrl, services, stateByService);
    }
    if (this.statusOf(release.id) === 'ROLLING_BACK') return;

    // 6) 完成判定
    const terminal = fresh.every((b) => b.status === 'EFFECTIVE');
    if (terminal) {
      await this.store.tx(() => {
        this.store.run(
          "UPDATE releases SET status = 'COMPLETE', paused = 0, updated_at = ? WHERE id = ? AND status IN ('RUNNING','PAUSED')",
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
          const state = (await httpJson('GET', s.baseUrl, '/state', undefined, PROBE_TIMEOUT_MS)) as ServiceState;
          out.set(s.id, state);
        } catch {
          /* 服务暂时不可达/卡住，下一轮再试 */
        }
      }),
    );
    return out;
  }

  /** 用服务真实状态修正本地记录（控制器重启后尤其重要） */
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
      if (rs.status === 'ROLLED_BACK' || rs.status === 'PENDING_ROLLBACK') next = rs.status;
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
   * 服务自己做去重与原子激活，控制器这层失败就留给下一轮 tick 重试。
   * 切换携带发布栅栏；请求超时会放弃等待，但服务端迟到完成时仍受栅栏约束。
   */
  private async ensurePrepared(
    release: ReleaseRow,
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
        release.id,
        rs.service_id,
      );
      rs.status = 'READY';
      this.event(release.id, 'SERVICE_READY', `${rs.service_id} holds every target resource`);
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
        release.id,
        'WAITING_RESOURCES',
        `${rs.service_id} missing ${missing.length} blob(s) and no reachable holder yet (source offline)`,
      );
      return;
    }
    try {
      const result = (await httpJson(
        'POST',
        self.baseUrl,
        '/pull-and-activate',
        { manifest, sources, fence: release.fence },
        HTTP_TIMEOUT_MS,
      )) as { fetchedHashes: string[]; activeVersion: string | null; state: ServiceState };
      // 请求返回时发布可能已被要求回退；此时不再落任何编排状态
      if (this.statusOf(release.id) === 'ROLLING_BACK') return;
      const fetched = result.fetchedHashes ?? [];
      if (fetched.length > 0) {
        this.event(
          release.id,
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
          release.id,
          rs.service_id,
        );
      } else if (hasAll) {
        this.store.run(
          "UPDATE release_services SET status = 'READY' WHERE release_id = ? AND service_id = ?",
          release.id,
          rs.service_id,
        );
      }
    } catch (err) {
      const status = (err as Error & { status?: number }).status;
      if (status === 409) {
        this.event(
          release.id,
          'FENCED_SWITCH_REJECTED',
          `${rs.service_id} rejected switch to ${manifest.version}: ${(err as Error).message}`,
        );
        return;
      }
      this.event(
        release.id,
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
        const result = (await httpJson(
          'POST',
          svc.baseUrl,
          '/pull-and-activate',
          { manifest, sources, fence: release.fence },
          HTTP_TIMEOUT_MS,
        )) as { activeVersion: string | null };
        return { rs, activeVersion: result.activeVersion };
      }),
    );
    if (this.statusOf(release.id) === 'ROLLING_BACK') return;
    for (const r of results) {
      if (r.status !== 'fulfilled') {
        const reason = r.reason as Error & { status?: number };
        if (reason?.status === 409) {
          this.event(release.id, 'FENCED_SWITCH_REJECTED', `activation in ${batch.batch_name} rejected by service fence: ${reason.message}`);
        } else {
          this.event(release.id, 'ACTIVATE_RETRY', `activation in ${batch.batch_name} failed, will retry: ${reason instanceof Error ? reason.message : String(reason)}`);
        }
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
   * 回退循环：逐台切回基线版本，不访问版本源。
 *  - 可达服务：用 rollback_fence 切回并确认，带更高栅栏，覆盖任何在途/迟到的旧切换；
 *  - 不可达服务：标记 PENDING_ROLLBACK，发布保持 ROLLING_BACK，等服务恢复可达后继续；
 *  - 全部确认后才把发布置为 ROLLED_BACK。
   */
  private async tickRollback(release: ReleaseRow): Promise<void> {
    const services = this.registry();
    const rServices = this.store.all<RServiceRow>(
      'SELECT * FROM release_services WHERE release_id = ?',
      release.id,
    );
    const byId = new Map(services.map((s) => [s.id, s]));
    await Promise.all(
      rServices.map(async (rs) => {
        if (rs.status === 'ROLLED_BACK') return;
        const svc = byId.get(rs.service_id);
        const baseline = rs.baseline_version;
        const fence = rs.rollback_fence > 0 ? rs.rollback_fence : release.fence + 1;
        try {
          if (!svc) throw new Error('service not registered');
          if (baseline === null) {
            // 发布前就没有生效版本：不切换任何版本，但仍要抬高栅栏，阻断旧切换
            await httpJson('POST', svc.baseUrl, '/fence', { fence }, PROBE_TIMEOUT_MS);
          } else {
            const result = (await httpJson(
              'POST',
              svc.baseUrl,
              '/activate',
              { version: baseline, fence },
              HTTP_TIMEOUT_MS,
            )) as { activeVersion: string | null; fence?: number };
            if (result.activeVersion !== baseline) {
              throw new Error(`service answered ${result.activeVersion}, expected ${baseline}`);
            }
          }
          this.store.run(
            "UPDATE release_services SET status = 'ROLLED_BACK', active_version = ? WHERE release_id = ? AND service_id = ?",
            baseline,
            release.id,
            rs.service_id,
          );
          if (rs.status === 'PENDING_ROLLBACK') {
            this.event(release.id, 'SERVICE_ROLLBACK_CONFIRMED', `${rs.service_id} reachable again, restored ${baseline ?? '∅'} (fence ${fence})`);
          } else {
            this.event(release.id, 'SERVICE_ROLLED_BACK', `${rs.service_id} restored ${baseline ?? '∅'} (fence ${fence})`);
          }
        } catch (err) {
          const status = (err as Error & { status?: number }).status;
          if (status === 409) {
            // 服务端栅栏已经更高：如果它已在基线版本，视为已确认；否则下一轮重试
            try {
              const st = (await httpJson('GET', svc!.baseUrl, '/state', undefined, PROBE_TIMEOUT_MS)) as ServiceState;
              if (st.activeVersion === baseline && st.fence > release.fence) {
                this.store.run(
                  "UPDATE release_services SET status = 'ROLLED_BACK', active_version = ? WHERE release_id = ? AND service_id = ?",
                  baseline,
                  release.id,
                  rs.service_id,
                );
                this.event(release.id, 'SERVICE_ROLLED_BACK', `${rs.service_id} already at ${baseline} (fence ${st.fence})`);
                return;
              }
            } catch {
              /* fallthrough to pending */
            }
          }
          if (rs.status !== 'PENDING_ROLLBACK') {
            this.store.run(
              "UPDATE release_services SET status = 'PENDING_ROLLBACK' WHERE release_id = ? AND service_id = ?",
              release.id,
              rs.service_id,
            );
            this.event(
              release.id,
              'ROLLBACK_PENDING',
              `${rs.service_id} not reachable yet; release stays ROLLING_BACK and will resume when it comes back: ${
                err instanceof Error ? err.message : String(err)
              }`,
            );
          } else {
            this.event(
              release.id,
              'ROLLBACK_RETRY',
              `${rs.service_id} still unreachable, rollback pending: ${
                err instanceof Error ? err.message : String(err)
              }`,
            );
          }
        }
      }),
    );

    const left = this.store.get<{ n: number }>(
      "SELECT COUNT(*) AS n FROM release_services WHERE release_id = ? AND status != 'ROLLED_BACK'",
      release.id,
    );
    if ((left?.n ?? 1) === 0) {
      await this.store.tx(() => {
        this.store.run(
          "UPDATE releases SET status = 'ROLLED_BACK', paused = 0, updated_at = ? WHERE id = ? AND status = 'ROLLING_BACK'",
          nowIso(),
          release.id,
        );
        this.event(release.id, 'ROLLBACK_COMPLETE', 'all services confirmed back at their pre-release versions');
      });
    }
  }
}
