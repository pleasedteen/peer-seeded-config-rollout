import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Store, isUniqueError } from './store.ts';
import { nowIso } from './util.ts';
import type {
  BlobProvenance,
  LedgerDocument,
  LedgerEntry,
  LedgerSourceKind,
  ResourceProvenanceReport,
  SourceAttempt,
  VersionManifest,
} from './protocol.ts';

interface LedgerRow {
  id: number;
  release_id: number;
  service_id: string;
  batch_id: number | null;
  path: string;
  hash: string;
  size: number;
  source_kind: LedgerSourceKind | null;
  source_ref: string | null;
  source_url: string | null;
  verified: number;
  attempts_body: string | null;
  status: 'PENDING' | 'RECORDED';
  initial_held: number;
  created_at: string;
  recorded_at: string | null;
  updated_at: string;
}

export interface PendingGroup {
  releaseId: number;
  serviceId: string;
  hashes: string[];
}

/**
 * 发布资源来源台账（控制器侧持久化）。
 *
 * 唯一性：`UNIQUE(release_id, service_id, path)` —— 每次发布中每台服务的每份
 * 目标资源只允许一条账；同版本再次发布是新的 release_id，独立记账。
 *
 * 生命周期：
 *  - 发布创建时预建全部账行；发布前已按内容持有的资源直接记 `local`
 *  - 正常拉取响应带回逐资源来源结论时即时落账
 *  - 回包丢失 / 控制器重启后，修复扫描从服务端持久化的获取凭据补账
 *  - 归档把完整台账文档写入 `ledger_archives` 与归档文件，并回收热表明细；
 *    之后查询只读本库，现场服务与版本源全离线也能查到完整旧账
 */
export class LedgerStore {
  private readonly store: Store;
  private readonly archiveDir: string | null;

  constructor(store: Store, archiveDir?: string) {
    this.store = store;
    this.archiveDir = archiveDir ?? null;
    this.store.exec(`
      CREATE TABLE IF NOT EXISTS ledger_entries (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        release_id INTEGER NOT NULL REFERENCES releases(id),
        service_id TEXT NOT NULL,
        batch_id INTEGER,
        path TEXT NOT NULL,
        hash TEXT NOT NULL,
        size INTEGER NOT NULL,
        source_kind TEXT,
        source_ref TEXT,
        source_url TEXT,
        verified INTEGER NOT NULL DEFAULT 0,
        attempts_body TEXT,
        status TEXT NOT NULL DEFAULT 'PENDING',
        initial_held INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        recorded_at TEXT,
        updated_at TEXT NOT NULL,
        UNIQUE (release_id, service_id, path)
      );
      CREATE INDEX IF NOT EXISTS idx_ledger_release_service
        ON ledger_entries (release_id, service_id);
      CREATE INDEX IF NOT EXISTS idx_ledger_pending
        ON ledger_entries (status);
      CREATE TABLE IF NOT EXISTS ledger_archives (
        release_id INTEGER PRIMARY KEY REFERENCES releases(id),
        target_version TEXT NOT NULL,
        body TEXT NOT NULL,
        entry_count INTEGER NOT NULL,
        archived_at TEXT NOT NULL
      );
    `);
  }

  /**
   * 发布创建时预建账行。`heldByService` 来自创建时刻对各服务 /state 的真实读取：
   * 那时已持有的目标哈希属于“按内容本地复用”，直接记成 RECORDED/local。
   */
  initRelease(
    releaseId: number,
    manifest: VersionManifest,
    serviceIds: string[],
    heldByService: Map<string, Set<string>>,
    batchIdByService: Map<string, number>,
  ): void {
    const ts = nowIso();
    for (const serviceId of serviceIds) {
      const held = heldByService.get(serviceId) ?? new Set<string>();
      const batchId = batchIdByService.get(serviceId) ?? null;
      for (const blob of manifest.blobs) {
        const initialHeld = held.has(blob.hash) ? 1 : 0;
        try {
          this.store.run(
            `INSERT INTO ledger_entries
               (release_id, service_id, batch_id, path, hash, size,
                source_kind, source_ref, source_url, verified, attempts_body,
                status, initial_held, created_at, recorded_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(release_id, service_id, path) DO NOTHING`,
            releaseId,
            serviceId,
            batchId,
            blob.path,
            blob.hash,
            blob.size,
            initialHeld ? 'local' : null,
            initialHeld ? serviceId : null,
            null,
            initialHeld ? 1 : 0,
            initialHeld ? JSON.stringify([]) : null,
            initialHeld ? 'RECORDED' : 'PENDING',
            initialHeld,
            ts,
            initialHeld ? ts : null,
            ts,
          );
        } catch (err) {
          // 并发/重复初始化不应产生重复账行
          if (!isUniqueError(err)) throw err;
        }
      }
    }
  }

  /** 从一次成功的 /pull-and-activate 响应落账（快速路径） */
  recordPullResult(
    releaseId: number,
    serviceId: string,
    manifest: VersionManifest,
    reports: ResourceProvenanceReport[],
  ): number {
    const byPath = new Map(reports.map((r) => [r.path, r]));
    let changed = 0;
    for (const blob of manifest.blobs) {
      const row = this.getRow(releaseId, serviceId, blob.path);
      if (!row) continue; // 账行应由 initRelease 预建
      // 发布创建时已在本地持有的资源，按发布口径永远是本地复用，
      // 不被服务侧的历史获取来源（例如更早发布从版本源拉过）覆盖。
      if (row.initial_held === 1 && row.source_kind === 'local') continue;
      const report = byPath.get(blob.path) ?? reports.find((r) => r.hash === blob.hash);
      if (!report || !report.verified) continue;
      const kind: LedgerSourceKind =
        report.sourceKind === 'peer' || report.sourceKind === 'source' || report.sourceKind === 'local'
          ? report.sourceKind
          : 'peer';
      changed += this.applyAttribution(row, kind, report.sourceRef, report.sourceUrl, report.attempts, true);
    }
    return changed;
  }

  /** 重启补账：用服务端持久化的 provenance 补齐仍 PENDING 的账行 */
  applyProvenanceGroup(
    releaseId: number,
    serviceId: string,
    provenance: Record<string, BlobProvenance>,
  ): number {
    const rows = this.store.all<LedgerRow>(
      'SELECT * FROM ledger_entries WHERE release_id = ? AND service_id = ? AND status = ?',
      releaseId,
      serviceId,
      'PENDING',
    );
    let changed = 0;
    for (const row of rows) {
      const prov = provenance[row.hash];
      if (!prov || !prov.verified) continue;
      let kind: LedgerSourceKind;
      if (prov.sourceKind === 'peer' || prov.sourceKind === 'source' || prov.sourceKind === 'local') {
        kind = prov.sourceKind;
      } else if (prov.sourceKind === 'push') {
        // 夹具直接推送落盘、且发布前已持有会在 init 阶段记 local；
        // 走到这里说明是发布期间经推送进入本机，按本地复用记账。
        kind = 'local';
      } else {
        kind = 'peer';
      }
      changed += this.applyAttribution(
        row,
        kind,
        prov.sourceRef,
        prov.sourceUrl,
        prov.attempts ?? [],
        prov.verified,
      );
    }
    return changed;
  }

  /** 所有仍未记成最终来源的账行，按 发布×服务 分组（供修复扫描查询服务） */
  pendingGroups(): PendingGroup[] {
    const rows = this.store.all<{ release_id: number; service_id: string; hash: string }>(
      `SELECT DISTINCT release_id, service_id, hash
       FROM ledger_entries WHERE status = 'PENDING' ORDER BY release_id, service_id`,
    );
    const map = new Map<string, PendingGroup>();
    for (const r of rows) {
      const key = `${r.release_id}:${r.service_id}`;
      let group = map.get(key);
      if (!group) {
        group = { releaseId: r.release_id, serviceId: r.service_id, hashes: [] };
        map.set(key, group);
      }
      group.hashes.push(r.hash);
    }
    return [...map.values()];
  }

  listEntries(releaseId: number): LedgerEntry[] {
    return this.store
      .all<LedgerRow>('SELECT * FROM ledger_entries WHERE release_id = ? ORDER BY service_id, path', releaseId)
      .map((r) => this.toEntry(r));
  }

  countHot(releaseId: number): number {
    return this.store.get<{ n: number }>(
      'SELECT COUNT(*) AS n FROM ledger_entries WHERE release_id = ?',
      releaseId,
    )?.n ?? 0;
  }

  /** 归档：导出完整台账文档到归档表 + 归档文件，然后回收热表明细 */
  async archive(releaseId: number, targetVersion: string): Promise<LedgerDocument> {
    const entries = this.listEntries(releaseId);
    const archivedAt = nowIso();
    const doc: LedgerDocument = {
      releaseId,
      targetVersion,
      archived: true,
      archivedAt,
      entryCount: entries.length,
      entries,
    };
    const body = JSON.stringify(doc, null, 2);
    await this.store.tx(() => {
      this.store.run(
        `INSERT INTO ledger_archives (release_id, target_version, body, entry_count, archived_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(release_id) DO UPDATE SET
           target_version = excluded.target_version,
           body = excluded.body,
           entry_count = excluded.entry_count,
           archived_at = excluded.archived_at`,
        releaseId,
        targetVersion,
        body,
        entries.length,
        archivedAt,
      );
      this.store.run('DELETE FROM ledger_entries WHERE release_id = ?', releaseId);
    });
    if (this.archiveDir) {
      await mkdir(this.archiveDir, { recursive: true });
      await writeFile(join(this.archiveDir, `release-${releaseId}-ledger.json`), body, 'utf8');
    }
    return doc;
  }

  getArchiveDocument(releaseId: number): LedgerDocument | undefined {
    const row = this.store.get<{ body: string }>(
      'SELECT body FROM ledger_archives WHERE release_id = ?',
      releaseId,
    );
    if (!row) return undefined;
    return JSON.parse(row.body) as LedgerDocument;
  }

  archiveFilePath(releaseId: number): string | null {
    return this.archiveDir ? join(this.archiveDir, `release-${releaseId}-ledger.json`) : null;
  }

  listArchives(): { releaseId: number; targetVersion: string; entryCount: number; archivedAt: string }[] {
    return this.store
      .all<{
        release_id: number;
        target_version: string;
        entry_count: number;
        archived_at: string;
      }>('SELECT release_id, target_version, entry_count, archived_at FROM ledger_archives ORDER BY release_id')
      .map((r) => ({
        releaseId: r.release_id,
        targetVersion: r.target_version,
        entryCount: r.entry_count,
        archivedAt: r.archived_at,
      }));
  }

  /** 查询入口：热表优先；热表已被归档回收时读归档（纯本地，不访问任何现场服务/版本源） */
  documentFor(releaseId: number, targetVersion: string): LedgerDocument | undefined {
    const hot = this.listEntries(releaseId);
    if (hot.length > 0) {
      return { releaseId, targetVersion, archived: false, entryCount: hot.length, entries: hot };
    }
    return this.getArchiveDocument(releaseId);
  }

  // ------------------------------------------------------------------

  private getRow(releaseId: number, serviceId: string, path: string): LedgerRow | undefined {
    return this.store.get<LedgerRow>(
      'SELECT * FROM ledger_entries WHERE release_id = ? AND service_id = ? AND path = ?',
      releaseId,
      serviceId,
      path,
    );
  }

  /**
   * 写入最终来源。仅当结论通过校验（verified=1）时才置 RECORDED；
   * 重复补账走同一 upsert，天然幂等且不会新增账行。
   */
  private applyAttribution(
    row: LedgerRow,
    kind: LedgerSourceKind,
    ref: string,
    url: string | null,
    attempts: SourceAttempt[],
    verified: boolean,
  ): number {
    if (!verified) return 0;
    const ts = nowIso();
    this.store.run(
      `UPDATE ledger_entries
         SET source_kind = ?, source_ref = ?, source_url = ?, verified = 1,
             attempts_body = ?, status = 'RECORDED', recorded_at = COALESCE(recorded_at, ?),
             updated_at = ?
       WHERE id = ?`,
      kind,
      ref,
      url,
      JSON.stringify(attempts ?? []),
      ts,
      ts,
      row.id,
    );
    return 1;
  }

  private toEntry(r: LedgerRow): LedgerEntry {
    let attempts: SourceAttempt[] = [];
    if (r.attempts_body) {
      try {
        attempts = JSON.parse(r.attempts_body) as SourceAttempt[];
      } catch {
        attempts = [];
      }
    }
    return {
      releaseId: r.release_id,
      serviceId: r.service_id,
      batchId: r.batch_id,
      path: r.path,
      hash: r.hash,
      size: r.size,
      sourceKind: r.source_kind,
      sourceRef: r.source_ref,
      sourceUrl: r.source_url,
      verified: r.verified === 1,
      attempts,
      status: r.status,
      initialHeld: r.initial_held === 1,
      createdAt: r.created_at,
      recordedAt: r.recorded_at,
      updatedAt: r.updated_at,
    };
  }
}
