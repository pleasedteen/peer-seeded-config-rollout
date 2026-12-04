import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { Store } from '../shared/store.ts';
import { Router, sendJson, readJsonBody, listen, httpGetBuffer } from '../shared/http.ts';
import { sha256Buffer, log, parseArgs, nowIso } from '../shared/util.ts';
import type {
  BlobProvenance,
  ResourceProvenanceReport,
  ServiceState,
  SourceAttempt,
  SourceCandidate,
  VersionManifest,
} from '../shared/protocol.ts';

/** 一次 blob 拉取的最终结论（含完整候选尝试链） */
interface FetchOutcome {
  hash: string;
  winner: SourceCandidate & { kind: 'peer' | 'source' };
  attempts: SourceAttempt[];
}

/**
 * 现场本地服务。
 *
 * 资源按 sha256 内容寻址存储，引用计数（refs）记录被多少个已存版本清单引用。
 * 版本“切换”只修改 active_version 一行（单条 sqlite 记录更新，天然原子），
 * 读取接口每次都从该版本清单枚举全部资源并重新从 blob 存储读出完整内容，
 * 因此外部每次读到的都是同一个已生效版本的完整配置，不可能读到半切换状态。
 */
class LocalService {
  private readonly store: Store;
  private readonly blobDir: string;
  private readonly manifestDir: string;
  private readonly id: string;
  private inflight = new Map<string, Promise<FetchOutcome>>();
  /** 测试/验收用故障注入：哈希前缀 -> 剩余失败次数（/blobs 出口返回 500） */
  private readonly blobFaults = new Map<string, number>();
  /** 测试/验收用：/pull-and-activate 完成落盘与切换后丢弃响应（模拟回包丢失） */
  private readonly dropPullResponse: boolean = process.env.FAULT_DROP_PULL_RESPONSE === '1';

  constructor(
    id: string,
    dataDir: string,
  ) {
    this.id = id;
    this.blobDir = join(dataDir, 'blobs');
    this.manifestDir = join(dataDir, 'manifests');
    mkdirSyncAll(this.blobDir, this.manifestDir);
    this.store = new Store(join(dataDir, 'service.db'));
    this.store.exec(`
      CREATE TABLE IF NOT EXISTS blobs (
        hash TEXT PRIMARY KEY,
        size INTEGER NOT NULL,
        refs INTEGER NOT NULL DEFAULT 1
      );
      CREATE TABLE IF NOT EXISTS manifests (
        version TEXT PRIMARY KEY,
        body TEXT NOT NULL,
        stored_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS active (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        version TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS blob_acquisitions (
        hash TEXT PRIMARY KEY,
        source_kind TEXT NOT NULL,
        source_ref TEXT NOT NULL,
        source_url TEXT,
        attempts_body TEXT NOT NULL,
        verified INTEGER NOT NULL DEFAULT 1,
        acquired_at TEXT NOT NULL
      );
    `);
    this.loadFaultHooks();
  }

  /**
   * 故障注入仅用于一条命令的验收场景，默认全部关闭，不影响正常发布：
   *  FAULT_BLOB_FAIL="<hash前缀>:<次数>[;...]"  匹配的 /blobs 请求先失败 N 次
   *  FAULT_DROP_PULL_RESPONSE=1                  pull 提交后不回响应（字段直接读环境）
   */
  private loadFaultHooks(): void {
    const spec = process.env.FAULT_BLOB_FAIL;
    if (spec) {
      for (const part of spec.split(';')) {
        const [prefix, times] = part.split(':');
        if (prefix) this.blobFaults.set(prefix, Math.max(1, Number(times ?? 1)));
      }
    }
    if (this.blobFaults.size > 0 || this.dropPullResponse) {
      log(
        this.id,
        `fault hooks armed: blobFail=[${[...this.blobFaults.entries()]
          .map(([p, n]) => `${p.slice(0, 8)}..x${n}`)
          .join(', ')}], dropPull=${this.dropPullResponse}`,
      );
    }
  }

  /** /blobs 出口故障检查：命中注入规则时消耗一次失败并返回 true */
  private consumeBlobFault(hash: string): boolean {
    for (const [prefix, remaining] of this.blobFaults) {
      if (remaining <= 0 || !hash.startsWith(prefix)) continue;
      this.blobFaults.set(prefix, remaining - 1);
      return true;
    }
    return false;
  }

  private manifest(version: string): VersionManifest | undefined {
    const row = this.store.get<{ body: string }>(
      'SELECT body FROM manifests WHERE version = ?',
      version,
    );
    return row ? (JSON.parse(row.body) as VersionManifest) : undefined;
  }

  private activeVersion(): string | null {
    const row = this.store.get<{ version: string }>('SELECT version FROM active WHERE id = 1');
    return row?.version ?? null;
  }

  private blobPath(hash: string): string {
    return join(this.blobDir, hash);
  }

  /** 保存一份 blob；已存在则只增加引用计数（同内容复用，不产生额外拷贝） */
  private async putBlob(hash: string, data: Buffer): Promise<void> {
    const actual = sha256Buffer(data);
    if (actual !== hash) {
      throw Object.assign(new Error(`content hash mismatch for ${hash}`), { status: 422 });
    }
    const existing = this.store.get<{ refs: number }>(
      'SELECT refs FROM blobs WHERE hash = ?',
      hash,
    );
    if (existing) {
      this.store.run('UPDATE blobs SET refs = refs + 1 WHERE hash = ?', hash);
      return;
    }
    // 同目录临时文件 + rename，避免半成品被其它请求读到
    const tmp = join(this.blobDir, `.tmp-${hash}-${process.pid}-${Math.random().toString(36).slice(2)}`);
    await writeFile(tmp, data);
    await rename(tmp, this.blobPath(hash));
    this.store.run('INSERT INTO blobs (hash, size, refs) VALUES (?, ?, 1)', hash, data.length);
  }

  /** 保存版本清单；清单内每个 blob 记一次引用 */
  private async putManifest(manifest: VersionManifest): Promise<void> {
    await this.store.tx(() => {
      const existed = this.store.get(
        'SELECT 1 FROM manifests WHERE version = ?',
        manifest.version,
      );
      this.store.run(
        'INSERT OR REPLACE INTO manifests (version, body, stored_at) VALUES (?, ?, ?)',
        manifest.version,
        JSON.stringify(manifest),
        nowIso(),
      );
      if (!existed) {
        for (const blob of manifest.blobs) {
          this.store.run(
            'INSERT INTO blobs (hash, size, refs) VALUES (?, ?, 1) ON CONFLICT(hash) DO UPDATE SET refs = refs + 1',
            blob.hash,
            blob.size,
          );
        }
      }
    });
  }

  private state(): ServiceState {
    const active = this.activeVersion();
    const blobs = this.store
      .all<{ hash: string; size: number; refs: number }>(
        'SELECT hash, size, refs FROM blobs ORDER BY hash',
      )
      .map((r) => ({ hash: r.hash, size: r.size, refs: r.refs }));
    const activeManifest = active ? this.manifest(active) : undefined;
    return {
      id: this.id,
      activeVersion: active,
      blobs,
      activeBlobs: activeManifest
        ? activeManifest.blobs.map((b) => ({ path: b.path, hash: b.hash }))
        : [],
    };
  }

  /** 把控制器下发的候选来源（字符串或带身份的描述符）归一化 */
  private normalizeSources(sources: Array<string | SourceCandidate>): SourceCandidate[] {
    return sources.map((s) =>
      typeof s === 'string' ? { url: s, kind: 'candidate' as const } : s,
    );
  }

  private getAcquisition(hash: string): BlobProvenance | undefined {
    const row = this.store.get<{
      source_kind: BlobProvenance['sourceKind'];
      source_ref: string;
      source_url: string | null;
      attempts_body: string;
      verified: number;
      acquired_at: string;
    }>('SELECT * FROM blob_acquisitions WHERE hash = ?', hash);
    if (!row) return undefined;
    let attempts: SourceAttempt[] = [];
    try {
      attempts = JSON.parse(row.attempts_body) as SourceAttempt[];
    } catch {
      attempts = [];
    }
    return {
      hash,
      sourceKind: row.source_kind,
      sourceRef: row.source_ref,
      sourceUrl: row.source_url,
      verified: row.verified === 1,
      attempts,
      acquiredAt: row.acquired_at,
    };
  }

  /** 持久化“首个通过校验的提供者”及其完整候选尝试链（重启后补账的证据） */
  private saveAcquisition(
    hash: string,
    winner: SourceCandidate & { kind: 'peer' | 'source' },
    attempts: SourceAttempt[],
  ): void {
    this.store.run(
      `INSERT INTO blob_acquisitions
         (hash, source_kind, source_ref, source_url, attempts_body, verified, acquired_at)
       VALUES (?, ?, ?, ?, ?, 1, ?)
       ON CONFLICT(hash) DO NOTHING`,
      hash,
      winner.kind,
      winner.ref ?? winner.url,
      winner.url,
      JSON.stringify(attempts),
      nowIso(),
    );
  }

  /**
   * 从候选来源拉取一个 blob，同哈希并发去重。
   * 逐个候选尝试：网络失败 / 非 200 / 落盘后 sha256 校验失败都视为该候选失败，
   * 继续回退下一个；只有最终落盘且哈希校验通过的提供者会被记录为胜出来源。
   */
  private fetchBlob(hash: string, sources: SourceCandidate[]): Promise<FetchOutcome> {
    const existing = this.inflight.get(hash);
    if (existing) return existing;
    const task = (async (): Promise<FetchOutcome> => {
      const attempts: SourceAttempt[] = [];
      let lastErr: unknown;
      for (const candidate of sources) {
        const at = nowIso();
        try {
          const { data, status } = await httpGetBuffer(candidate.url, `/blobs/${hash}`);
          if (status !== 200) throw new Error(`blob ${hash} status ${status}`);
          // putBlob 内部重算 sha256，不符即抛错 —— 该候选内容未通过校验
          await this.putBlob(hash, data);
          attempts.push({
            url: candidate.url,
            kind: candidate.kind ?? 'candidate',
            ref: candidate.ref,
            ok: true,
            status: 200,
            at,
          });
          const winnerKind: 'peer' | 'source' =
            candidate.kind === 'source' ? 'source' : 'peer';
          const winner: SourceCandidate & { kind: 'peer' | 'source' } = {
            url: candidate.url,
            kind: winnerKind,
            ref: candidate.ref ?? (winnerKind === 'source' ? 'version-source' : undefined),
          };
          this.saveAcquisition(hash, winner, attempts);
          log(this.id, `pulled blob ${hash.slice(0, 12)}… from ${shortUrl(candidate.url)} (${winnerKind}${winner.ref ? `:${winner.ref}` : ''})`);
          return { hash, winner, attempts };
        } catch (err) {
          lastErr = err;
          attempts.push({
            url: candidate.url,
            kind: candidate.kind ?? 'candidate',
            ref: candidate.ref,
            ok: false,
            status: (err as Error & { status?: number }).status,
            error: err instanceof Error ? err.message : String(err),
            at,
          });
          log(
            this.id,
            `candidate ${shortUrl(candidate.url)} failed for ${hash.slice(0, 12)}…: ${
              err instanceof Error ? err.message : String(err)
            }; trying next source`,
          );
        }
      }
      throw new Error(
        `no verified source for blob ${hash}: ${lastErr instanceof Error ? lastErr.message : String(lastErr)}`,
      );
    })().finally(() => this.inflight.delete(hash));
    this.inflight.set(hash, task);
    return task;
  }

  router(): Router {
    const router = new Router();

    router.add('GET', '/healthz', async (_req, res) => {
      sendJson(res, 200, { ok: true, id: this.id });
    });

    router.add('GET', '/state', async (_req, res) => {
      sendJson(res, 200, this.state());
    });

    /** 读取某版本完整配置：逐资源读取当前 blob 存储内容并校验哈希 */
    router.add('GET', '/config', async (_req, res, url) => {
      const version = url.searchParams.get('version') ?? this.activeVersion();
      if (!version) return sendJson(res, 409, { error: 'no active version' });
      const manifest = this.manifest(version);
      if (!manifest) return sendJson(res, 404, { error: `manifest ${version} not found` });
      const files: { path: string; hash: string; size: number; content: string }[] = [];
      for (const blob of manifest.blobs) {
        if (!existsSync(this.blobPath(blob.hash))) {
          return sendJson(res, 409, {
            error: `blob ${blob.hash} missing on service ${this.id}`,
          });
        }
        const data = await readFile(this.blobPath(blob.hash));
        if (sha256Buffer(data) !== blob.hash) {
          return sendJson(res, 500, { error: `corrupt blob ${blob.hash}` });
        }
        files.push({
          path: blob.path,
          hash: blob.hash,
          size: blob.size,
          content: data.toString('utf8'),
        });
      }
      sendJson(res, 200, { version, files });
    });

    router.add('GET', '/manifests/:version', async (_req, res, _url, params) => {
      const manifest = this.manifest(params.version!);
      if (!manifest) return sendJson(res, 404, { error: `manifest ${params.version} not found` });
      sendJson(res, 200, manifest);
    });

    /** P2P 出口：其它服务按哈希拉取本服务持有的资源 */
    router.add('GET', '/blobs/:hash', async (_req, res, _url, params) => {
      const hash = params.hash!;
      if (this.consumeBlobFault(hash)) {
        log(this.id, `injected blob failure for ${hash.slice(0, 12)}…`);
        return sendJson(res, 500, { error: `injected candidate failure for blob ${hash}` });
      }
      const row = this.store.get<{ hash: string }>(
        'SELECT hash FROM blobs WHERE hash = ?',
        hash,
      );
      if (!row) return sendJson(res, 404, { error: `blob ${hash} not held` });
      const data = await readFile(this.blobPath(hash));
      res.writeHead(200, {
        'content-type': 'application/octet-stream',
        'content-length': data.length,
      });
      res.end(data);
    });

    /** 台账补账用：返回本服务为指定哈希持久化的获取来源凭据 */
    router.add('GET', '/provenance', async (_req, res, url) => {
      const hashes = (url.searchParams.get('hashes') ?? '')
        .split(',')
        .map((h) => h.trim())
        .filter(Boolean);
      const provenance: Record<string, BlobProvenance> = {};
      for (const hash of hashes) {
        const record = this.getAcquisition(hash);
        if (record) provenance[hash] = record;
      }
      sendJson(res, 200, { ok: true, serviceId: this.id, provenance });
    });

    /**
     * 控制器驱动的主操作：给出版本清单 + 候选来源，服务自行补齐资源后激活。
     * 幂等：资源已齐 / 已是该版本时直接返回成功。
     * 响应逐资源给出最终来源结论（本地复用 / 具体同伴 / 版本源 + 候选尝试链），
     * 控制器据此落发布台账；即使响应丢失，服务端 blob_acquisitions 仍可用于补账。
     */
    router.add('POST', '/pull-and-activate', async (req, res) => {
      const body = (await readJsonBody(req)) as {
        manifest: VersionManifest;
        sources: Array<string | SourceCandidate>;
        releaseId?: number;
      };
      const { manifest, sources } = body;
      if (!manifest?.version || !Array.isArray(manifest.blobs) || !Array.isArray(sources)) {
        return sendJson(res, 400, { error: 'manifest and sources[] required' });
      }
      const candidates = this.normalizeSources(sources);
      const heldBefore = new Set(
        this.store.all<{ hash: string }>('SELECT hash FROM blobs').map((r) => r.hash),
      );
      const missing = manifest.blobs
        .map((b) => b.hash)
        .filter((h, i, arr) => arr.indexOf(h) === i && !heldBefore.has(h));
      const outcomes = new Map<string, FetchOutcome>();
      if (missing.length > 0) {
        const settled = await Promise.allSettled(missing.map((h) => this.fetchBlob(h, candidates)));
        settled.forEach((r, i) => {
          if (r.status === 'fulfilled') outcomes.set(missing[i]!, r.value);
        });
        const firstFailure = settled.find((r) => r.status === 'rejected');
        if (firstFailure && firstFailure.status === 'rejected') throw firstFailure.reason;
      }
      await this.putManifest(manifest);
      const before = this.activeVersion();
      this.store.run(
        'INSERT INTO active (id, version) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET version = excluded.version',
        manifest.version,
      );
      const after = this.state();
      log(
        this.id,
        before === manifest.version
          ? `activate ${manifest.version} (already active, idempotent)`
          : `switched ${before ?? '∅'} -> ${manifest.version}`,
      );

      const resources: ResourceProvenanceReport[] = manifest.blobs.map((blob) => {
        const outcome = outcomes.get(blob.hash);
        if (outcome) {
          return {
            path: blob.path,
            hash: blob.hash,
            alreadyHeld: false,
            sourceKind: outcome.winner.kind,
            sourceRef: outcome.winner.ref ?? outcome.winner.url,
            sourceUrl: outcome.winner.url,
            verified: true,
            attempts: outcome.attempts,
          };
        }
        const acquired = this.getAcquisition(blob.hash);
        if (acquired) {
          const kind: ResourceProvenanceReport['sourceKind'] =
            acquired.sourceKind === 'peer' || acquired.sourceKind === 'source'
              ? acquired.sourceKind
              : 'local';
          return {
            path: blob.path,
            hash: blob.hash,
            alreadyHeld: heldBefore.has(blob.hash),
            sourceKind: kind,
            sourceRef: acquired.sourceRef,
            sourceUrl: acquired.sourceUrl,
            verified: acquired.verified,
            attempts: acquired.attempts,
          };
        }
        // 已在本地 blob 表但没有获取凭据（夹具直接落盘等）：按本地复用上报
        return {
          path: blob.path,
          hash: blob.hash,
          alreadyHeld: true,
          sourceKind: 'local',
          sourceRef: this.id,
          sourceUrl: null,
          verified: true,
          attempts: [],
        };
      });

      const payload = {
        ok: true,
        releaseId: body.releaseId ?? null,
        fetchedHashes: missing,
        activeVersion: after.activeVersion,
        state: after,
        resources,
      };
      if (this.dropPullResponse) {
        // 验收故障：工作（下载、校验、落盘、清单、切换、凭据）已全部提交，
        // 但不发送响应、直接断开连接，模拟“回包丢失”。
        log(this.id, 'FAULT: dropping /pull-and-activate response after commit');
        req.socket.destroy();
        return;
      }
      sendJson(res, 200, payload);
    });

    /** 回退：激活本服务此前存过的旧版本清单（blob 不做 GC，离线也可回退） */
    router.add('POST', '/activate', async (req, res) => {
      const body = (await readJsonBody(req)) as { version: string };
      const manifest = this.manifest(body.version);
      if (!manifest) {
        return sendJson(res, 404, { error: `manifest ${body.version} not stored on service` });
      }
      const missing = manifest.blobs.filter(
        (b) => !existsSync(this.blobPath(b.hash)),
      );
      if (missing.length > 0) {
        return sendJson(res, 409, { error: 'rollback blobs missing', missing });
      }
      const before = this.activeVersion();
      this.store.run(
        'INSERT INTO active (id, version) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET version = excluded.version',
        body.version,
      );
      log(this.id, `rollback switch ${before ?? '∅'} -> ${body.version}`);
      sendJson(res, 200, { ok: true, activeVersion: this.activeVersion() });
    });

    /** 运维/夹具用：直接推送一份 blob（内容寻址，自带哈希校验） */
    router.add('PUT', '/blobs/:hash', async (req, res, _url, params) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      await this.putBlob(params.hash!, Buffer.concat(chunks));
      sendJson(res, 200, { ok: true, hash: params.hash });
    });

    /** 夹具用：推送版本清单 */
    router.add('PUT', '/manifests/:version', async (req, res, _url, params) => {
      const manifest = (await readJsonBody(req)) as VersionManifest;
      if (manifest.version !== params.version) {
        return sendJson(res, 400, { error: 'version mismatch' });
      }
      await this.putManifest(manifest);
      sendJson(res, 200, { ok: true });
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

function mkdirSyncAll(...dirs: string[]): void {
  for (const dir of dirs) mkdir(dir, { recursive: true });
}

function shortUrl(url: string): string {
  return url.replace('http://127.0.0.1:', ':');
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const id = String(args.id ?? 'svc');
  const port = Number(args.port ?? 0);
  const dataDir = String(args['data-dir'] ?? `data/${id}`);
  // 注意：不清理 dataDir —— 服务重启后必须仍然持有原资源与生效版本
  const service = new LocalService(id, dataDir);
  const server = service.server();
  await listen(server, port);
  const realPort = (server.address() as { port: number }).port;
  log(id, `local service listening on 127.0.0.1:${realPort}, data=${dataDir}`);
  const shutdown = (): void => {
    log(id, 'shutting down');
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

export { LocalService };
