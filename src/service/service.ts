import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { Store } from '../shared/store.ts';
import { Router, sendJson, readJsonBody, listen, httpGetBuffer } from '../shared/http.ts';
import { sha256Buffer, log, parseArgs, nowIso } from '../shared/util.ts';
import type { ServiceState, VersionManifest } from '../shared/protocol.ts';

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
  private inflight = new Map<string, Promise<void>>();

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
      CREATE TABLE IF NOT EXISTS fence (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        value INTEGER NOT NULL
      );
    `);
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

  /**
   * 本地切换栅栏。所有带 fence 的切换请求必须严格大于当前栅栏值才被接受，
   * 服务端会把栅栏抬到该值。回退请求用更大的值，从而让迟到的旧切换失效。
   * 默认 0：老数据（未写入 fence 行）没有栅栏限制。
   */
  private fenceValue(): number {
    const row = this.store.get<{ value: number }>('SELECT value FROM fence WHERE id = 1');
    return row?.value ?? 0;
  }

  /** 原子地抬高栅栏并切换版本（单事务，栅栏比较与写入不可分割） */
  private async switchIfFenced(
    version: string,
    fence: number,
  ): Promise<{ ok: boolean; fence: number }> {
    let ok = false;
    let current = 0;
    if (fence <= 0) {
      // 未携带栅栏（夹具/手工运维）：只有在本地从未进入过栅栏保护时才允许
      await this.store.tx(() => {
        current = this.fenceValue();
        if (current > 0) return;
        this.store.run(
          'INSERT INTO active (id, version) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET version = excluded.version',
          version,
        );
        ok = true;
      });
      return { ok, fence: current };
    }
    await this.store.tx(() => {
      current = this.fenceValue();
      if (fence <= current) {
        // 同一栅栏重复下发且目标就是当前版本：幂等重放，成功返回；
        // 其它更小/相等的栅栏一律视为过期切换。
        ok = fence === current && this.activeVersion() === version;
        return;
      }
      this.store.run(
        'INSERT INTO active (id, version) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET version = excluded.version',
        version,
      );
      this.store.run(
        'INSERT INTO fence (id, value) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET value = excluded.value',
        fence,
      );
      current = fence;
      ok = true;
    });
    return { ok, fence: current };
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
      fence: this.fenceValue(),
    };
  }

  /** 从候选来源（版本源或其它服务）拉取一个 blob，同哈希并发去重 */
  private fetchBlob(hash: string, sources: string[]): Promise<void> {
    const existing = this.inflight.get(hash);
    if (existing) return existing;
    const task = (async () => {
      let lastErr: unknown;
      for (const source of sources) {
        try {
          const { data, status } = await httpGetBuffer(source, `/blobs/${hash}`);
          if (status !== 200) throw new Error(`blob ${hash} status ${status}`);
          await this.putBlob(hash, data);
          log(this.id, `pulled blob ${hash.slice(0, 12)}… from ${shortUrl(source)}`);
          return;
        } catch (err) {
          lastErr = err;
        }
      }
      throw new Error(
        `no reachable source for blob ${hash}: ${lastErr instanceof Error ? lastErr.message : String(lastErr)}`,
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
      const row = this.store.get<{ hash: string }>(
        'SELECT hash FROM blobs WHERE hash = ?',
        params.hash,
      );
      if (!row) return sendJson(res, 404, { error: `blob ${params.hash} not held` });
      const data = await readFile(this.blobPath(params.hash!));
      res.writeHead(200, {
        'content-type': 'application/octet-stream',
        'content-length': data.length,
      });
      res.end(data);
    });

    /**
     * 控制器驱动的切换：给出版本清单 + 候选来源 + 栅栏值，服务自行补齐资源后
     * 在单个事务内做栅栏比较与版本切换。栅栏值小于等于本地已落库值时拒绝切换，
     * 用来挡掉迟到/重送的旧切换（例如已确认回退之后）。资源准备与回退无关，
     * 缺失资源仍会被本地拉取以便后续批次使用。
     */
    router.add('POST', '/pull-and-activate', async (req, res) => {
      const body = (await readJsonBody(req)) as {
        manifest: VersionManifest;
        sources: string[];
        fence?: number;
      };
      const { manifest, sources } = body;
      const fence = typeof body.fence === 'number' ? body.fence : 0;
      if (!manifest?.version || !Array.isArray(manifest.blobs) || !Array.isArray(sources)) {
        return sendJson(res, 400, { error: 'manifest and sources[] required' });
      }
      const held = new Set(
        this.store.all<{ hash: string }>('SELECT hash FROM blobs').map((r) => r.hash),
      );
      const missing = manifest.blobs
        .map((b) => b.hash)
        .filter((h, i, arr) => arr.indexOf(h) === i && !held.has(h));
      if (missing.length > 0) {
        await Promise.all(missing.map((h) => this.fetchBlob(h, sources)));
      }
      await this.putManifest(manifest);
      const before = this.activeVersion();
      const switchResult = await this.switchIfFenced(manifest.version, fence);
      const after = this.state();
      if (!switchResult.ok) {
        log(
          this.id,
          `fenced switch to ${manifest.version} rejected (fence ${fence} <= ${switchResult.fence}); staying at ${before ?? '∅'}`,
        );
        return sendJson(res, 409, {
          ok: false,
          fenced: true,
          fetchedHashes: missing,
          activeVersion: after.activeVersion,
          fence: after.fence,
          state: after,
          error: `stale fence ${fence} <= ${switchResult.fence}`,
        });
      }
      log(
        this.id,
        before === manifest.version
          ? `activate ${manifest.version} (already active, idempotent, fence ${fence})`
          : `switched ${before ?? '∅'} -> ${manifest.version} (fence ${fence})`,
      );
      sendJson(res, 200, {
        ok: true,
        fetchedHashes: missing,
        activeVersion: after.activeVersion,
        fence: after.fence,
        state: after,
      });
    });

    /**
     * 回退/切换：激活本服务此前存过的旧版本清单（blob 不做 GC，离线也可回退）。
     * 回退请求必须携带一个更大的栅栏值；它能覆盖所有更小（含旧的）切换请求。
     */
    router.add('POST', '/activate', async (req, res) => {
      const body = (await readJsonBody(req)) as { version: string; fence?: number };
      const fence = typeof body.fence === 'number' ? body.fence : 0;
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
      const switchResult = await this.switchIfFenced(body.version, fence);
      if (!switchResult.ok) {
        log(
          this.id,
          `fenced activate to ${body.version} rejected (fence ${fence} <= ${switchResult.fence})`,
        );
        return sendJson(res, 409, {
          ok: false,
          fenced: true,
          activeVersion: this.activeVersion(),
          fence: switchResult.fence,
        });
      }
      log(this.id, `switch ${before ?? '∅'} -> ${body.version} (fence ${fence})`);
      sendJson(res, 200, { ok: true, activeVersion: this.activeVersion(), fence: switchResult.fence });
    });

    /**
     * 仅抬高栅栏、不切换版本。用于发布前没有生效版本的服务：回退时也要
     * 让迟到的旧切换失效。栅栏只能抬高，不会降低。
     */
    router.add('POST', '/fence', async (req, res) => {
      const body = (await readJsonBody(req)) as { fence?: number };
      const fence = typeof body.fence === 'number' ? body.fence : 0;
      const result = await this.store.tx(() => {
        const current = this.fenceValue();
        if (fence <= current) return { ok: false, fence: current };
        this.store.run(
          'INSERT INTO fence (id, value) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET value = excluded.value',
          fence,
        );
        return { ok: true, fence };
      });
      if (!result.ok) {
        return sendJson(res, 409, { ok: false, fenced: true, fence: result.fence });
      }
      log(this.id, `fence raised to ${fence}`);
      sendJson(res, 200, { ok: true, fence: result.fence, activeVersion: this.activeVersion() });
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
