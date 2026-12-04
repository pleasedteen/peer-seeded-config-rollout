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
  was_effective: number;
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
  /** 门控等待事件去重：key = 批次DB id + 完整原因消息 */
  private lastGateWait = new Map<string, string>();
  /**
   * 每台服务在途的 /prepare 请求。慢链路上单次备料可能耗时十几秒，
   * 若在 tick 里 await 它，批次汇总与切换门都会被拖住；改为“发起后不等待”，
   * 后台请求结束自行落库，后续 tick 只通过服务 /state 做快速 reconcile。
   * key = serviceId
   */
  private prepareInFlight = new Map<string, Promise<void>>();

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

  /** 新建发布：记录每台服务“本次发布前自己实际在用的版本”作为回退基线 */
  async createRelease(
    targetVersion: string,
    batchOrder: { batch: string; serviceIds: string[] }[],
    manifest: VersionManifest,
  ): Promise<number> {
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
          // 直接读取服务当前真实生效版本作为回退基线
          const state = (await httpJson('GET', byId.get(serviceId)!.baseUrl, '/state')) as ServiceState;
          this.store.run(
            `INSERT INTO release_services (release_id, service_id, batch_id, baseline_version, status, active_version)
             VALUES (?, ?, ?, ?, 'PREPARING', ?)`,
            releaseId,
            serviceId,
            batchResult.lastInsertRowid,
            state.activeVersion,
            state.activeVersion,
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
    const targetHashes = new Set(manifest.blobs.map((b) => b.hash));

    // 1) 校准：以服务自身上报为准，刷新服务级状态与当前生效版本
    this.reconcile(release, rServices, stateByService, targetHashes);

    // 2) 放行规则：首批总是可放行；后续批次仅在前一批已 EFFECTIVE 时放行。
    //    暂停只挡住“新批次放行”，已放行的批次不受影响。
    //    注意：放行只决定“能否切换”，资源准备（第 3 步）对所有批次一视同仁，
    //    因此后续批次在前一批生效前就能通过现有现场服务直传备料。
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

    // 3) 全批次备料：不受放行/门控/暂停限制。版本源断开时，候选来源只包含
    //    能联络到的服务。备料只拉 blob、存清单，绝不切换服务生效版本。
    //    慢链路的 /prepare 可能很久才返回，因此“发起即走”、不在 tick 里等待；
    //    请求结束后由 reconcile 依据服务真实 /state 推进 READY，批次汇总与切换
    //    门始终能在每个 tick 快速运行，首批不会被后批的慢传拖住。
    const sourceUrl = this.getSourceUrl();
    for (const rs of rServices) {
      if (rs.status === 'ACTIVE' || rs.status === 'ROLLED_BACK') continue;
      if (this.prepareInFlight.has(rs.service_id)) continue; // 该服务已有备料请求在途
      const task = this.ensurePrepared(release.id, rs, services, stateByService, manifest, sourceUrl)
        .catch((err) =>
          this.event(
            release.id,
            'FETCH_RETRY',
            `${rs.service_id} prepare failed, will retry: ${err instanceof Error ? err.message : String(err)}`,
          ),
        )
        .finally(() => this.prepareInFlight.delete(rs.service_id));
      this.prepareInFlight.set(rs.service_id, task);
    }

    // 4) 批次汇总：全部 READY/ACTIVE => READY；全部 ACTIVE => EFFECTIVE。
    //    只对已放行批次做状态推进；未放行批次即使资源已备齐也保持 WAITING。
    //    已 EFFECTIVE 的批次同样参与汇总——任一成员退回旧版即自动降级，
    //    从而把后续批次的切换门重新关上。
    const freshBatches = this.store
      .all<BatchRow>('SELECT * FROM batches WHERE release_id = ? ORDER BY ord', release.id)
      .sort((a, b) => a.ord - b.ord);
    for (const batch of freshBatches) {
      if (!batch.admitted) continue;
      const members = this.store.all<RServiceRow>(
        'SELECT * FROM release_services WHERE release_id = ? AND batch_id = ?',
        release.id,
        batch.id,
      );
      const allActive = members.every((m) => m.status === 'ACTIVE');
      const allReady = members.every((m) => m.status === 'READY' || m.status === 'ACTIVE');
      const nextStatus: BatchStatus = allActive ? 'EFFECTIVE' : allReady ? 'READY' : 'PREPARING';
      // 首次到达 EFFECTIVE 时落 was_effective 标记，之后即使降级也保留，
      // 用于区分“正向推进”与“曾生效后退回”：退回批次不允许控制器强制重激活。
      if (nextStatus === 'EFFECTIVE' && batch.was_effective !== 1) {
        this.store.run('UPDATE batches SET status = ?, was_effective = 1 WHERE id = ?', nextStatus, batch.id);
        batch.was_effective = 1;
        this.event(release.id, 'BATCH_EFFECTIVE', `batch ${batch.batch_name} -> ${nextStatus}`);
      } else if (nextStatus !== batch.status) {
        this.store.run('UPDATE batches SET status = ? WHERE id = ?', nextStatus, batch.id);
        this.event(
          release.id,
          nextStatus === 'EFFECTIVE' ? 'BATCH_EFFECTIVE' : nextStatus === 'READY' ? 'BATCH_READY' : 'BATCH_REGRESSED',
          `batch ${batch.batch_name} -> ${nextStatus}`,
        );
      }
    }

    // 5) 切换门：首批资源备齐即可切；后续批次切换前必须重新核对前一批各节点
    //    的“实际”版本（失联或退回旧版就等待），核对通过后按原顺序继续。
    //    先在“任何激活之前”采集一次全量实时快照，本 tick 的复核都基于它，
    //    避免同 tick 内先激活把退回节点修复、让后批复核提前通过。
    const gateSnapshot = await this.snapshotStates(services);
    const gateBatches = this.store
      .all<BatchRow>('SELECT * FROM batches WHERE release_id = ? ORDER BY ord', release.id)
      .sort((a, b) => a.ord - b.ord);
    for (let i = 0; i < gateBatches.length; i++) {
      const batch = gateBatches[i]!;
      if (!batch.admitted || batch.status !== 'READY') continue;
      const prev = i === 0 ? undefined : gateBatches[i - 1];
      if (prev) {
        const verdict = this.verifyBatchLive(release, prev, gateSnapshot);
        if (verdict !== null) {
          this.gateWaitEvent(release.id, batch.id, `${batch.batch_name} switch held: ${verdict}`);
          continue; // 不切换，下一轮 tick 重新核对
        }
      }
      // 曾生效后又退回的批次：控制器不强制重激活，等待节点自己回到目标版本
      // （运维修复 / 带数据重启），避免把人为退回在同一轮静默撤销。
      if (batch.was_effective === 1) {
        this.gateWaitEvent(
          release.id,
          batch.id,
          `${batch.batch_name} switch held: batch previously regressed; waiting for its nodes to return to ${release.target_version}`,
        );
        continue;
      }
      for (const k of this.lastGateWait.keys()) {
        if (k.startsWith(`${batch.id}::`)) this.lastGateWait.delete(k);
      }
      await this.activateBatch(release, batch, manifest, services);
    }

    // 6) 完成判定
    const terminal = gateBatches.every((b) => b.status === 'EFFECTIVE');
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
      if (rs.status === 'ROLLED_BACK') next = 'ROLLED_BACK';
      else if (isTarget) next = 'ACTIVE';
      // 退回旧版的服务不再保持 ACTIVE：资源仍齐则回到 READY（等待再次切换），
      // 否则回到 PREPARING。批次汇总随之降级，后续批次的切换门自动关上。
      else if (hasAll) next = 'READY';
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
   * 让单台服务备齐目标资源（只备料、不切换）：
   * 候选来源顺序 = 已持有相关资源的其它服务（P2P，先试） + 版本源（最后兜底）。
   * 服务自己做去重；控制器这层失败就留给下一轮 tick 重试。
   */
  private async ensurePrepared(
    releaseId: number,
    rs: RServiceRow,
    services: ServiceRegistryEntry[],
    states: Map<string, ServiceState>,
    manifest: VersionManifest,
    sourceUrl: string | null,
  ): Promise<void> {
    const self = services.find((s) => s.id === rs.service_id);
    if (!self) return;
    const selfState = states.get(rs.service_id);
    if (!selfState) return; // 本轮不可达，下轮重试

    const held = new Set(selfState.blobs.map((b) => b.hash));
    const missing = manifest.blobs
      .map((b) => b.hash)
      .filter((h, i, arr) => arr.indexOf(h) === i && !held.has(h));
    if (missing.length === 0) return; // 已备齐：READY 推进交给每轮 reconcile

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
    // /prepare 只拉 blob + 存清单，active 版本保持不变；状态推进由 reconcile 处理
    const result = (await httpJson('POST', self.baseUrl, '/prepare', {
      manifest,
      sources,
    })) as { fetchedHashes: string[]; activeVersion: string | null; state: ServiceState };
    const fetched = result.fetchedHashes ?? [];
    if (fetched.length > 0) {
      this.event(
        releaseId,
        'BLOB_FETCHED',
        `${rs.service_id} staged ${fetched.length} blob(s) ` +
          `[${fetched.map((h) => h.slice(0, 8)).join(', ')}] via ` +
          (sourceUrl
            ? `${peerSources.length} peer candidate(s) + source fallback`
            : 'peers only (source offline)'),
      );
    }
  }

  /** 门控等待事件去重：同一条完整原因只记一次，原因变化（失联 -> 退回旧版）会产生新事件 */
  private gateWaitEvent(releaseId: number, batchDbId: number, message: string): void {
    const key = `${batchDbId}::${message}`;
    if (this.lastGateWait.has(key)) return;
    // 该批次上一条等待原因已失效，清掉旧记录
    for (const k of this.lastGateWait.keys()) {
      if (k.startsWith(`${batchDbId}::`)) this.lastGateWait.delete(k);
    }
    this.lastGateWait.set(key, message);
    this.event(releaseId, 'GATE_WAIT', message);
  }

  /**
   * 切换前复核前一批每个节点的“实际”版本。
   * 复核依据是本 tick 门控阶段开始时、在“任何激活之前”采集的一次实时快照
   * （liveSnapshot）：这样本 tick 内先放行的批次即便把退回节点重新激活，
   * 也不会让同 tick 后批的复核“提前通过”，退回/失联状态至少稳定呈现一个 tick。
   * 返回 null 表示全部核对通过；否则返回阻碍原因（某节点失联 / 已退回旧版）。
   */
  private verifyBatchLive(
    release: ReleaseRow,
    prevBatch: BatchRow,
    liveSnapshot: Map<string, ServiceState>,
  ): string | null {
    const members = this.store.all<RServiceRow>(
      'SELECT * FROM release_services WHERE release_id = ? AND batch_id = ?',
      release.id,
      prevBatch.id,
    );
    const reasons: string[] = [];
    for (const rs of members) {
      const state = liveSnapshot.get(rs.service_id);
      if (!state) {
        reasons.push(`${rs.service_id} unreachable`);
        continue;
      }
      if (state.activeVersion !== release.target_version) {
        reasons.push(`${rs.service_id} reverted to ${state.activeVersion ?? '∅'}`);
      }
    }
    if (reasons.length === 0) return null;
    return `previous batch ${prevBatch.batch_name} verification failed: ${reasons.join('; ')}`;
  }

  /** 切换门放行后，让整批服务原子激活目标版本（已激活的服务端自行幂等处理） */
  private async activateBatch(
    release: ReleaseRow,
    batch: BatchRow,
    manifest: VersionManifest,
    services: ServiceRegistryEntry[],
  ): Promise<void> {
    const members = this.store.all<RServiceRow>(
      'SELECT * FROM release_services WHERE release_id = ? AND batch_id = ?',
      release.id,
      batch.id,
    );
    const results = await Promise.allSettled(
      members.map(async (rs) => {
        const svc = services.find((s) => s.id === rs.service_id)!;
        const result = (await httpJson('POST', svc.baseUrl, '/activate', {
          version: manifest.version,
        })) as { activeVersion: string | null };
        return { rs, activeVersion: result.activeVersion };
      }),
    );
    for (const r of results) {
      if (r.status !== 'fulfilled') {
        this.event(release.id, 'ACTIVATE_RETRY', `activation in ${batch.batch_name} failed, will retry: ${r.reason instanceof Error ? r.reason.message : String(r.reason)}`);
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
        try {
          if (baseline === null) {
            // 发布前就没有生效版本的服务，本次也不应被切走过；直接标记
          } else {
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
          this.event(release.id, 'ROLLBACK_COMPLETE', 'all services restored to pre-release versions');
        });
      }
    }
  }
}
