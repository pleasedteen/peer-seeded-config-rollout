import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { Store } from '../shared/store.ts';
import { Router, sendJson, readJsonBody, listen, httpGetBuffer } from '../shared/http.ts';
import { sha256Buffer, log, parseArgs, nowIso } from '../shared/util.ts';
import { manifestRevision } from '../shared/revision.ts';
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
        manifest_key TEXT PRIMARY KEY,
        version TEXT NOT NULL,
        revision TEXT NOT NULL,
        body TEXT NOT NULL,
        stored_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS active (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        version TEXT NOT NULL,
        revision TEXT
      );
    `);
    this.migrateLegacySchema();
  }

  /**
   * 旧版数据库迁移：旧 manifests 以 version 为主键（同名版本只留一份），
   * 旧 active 只有 version 列。迁移后按修订键存储并尽量回填当前修订。
   * 验证命令每次使用全新 data 目录；这里保证手工升级时旧服务也能精确回退。
   */
  private migrateLegacySchema(): void {
    const manifestCols = this.store.all<{ name: string }>('PRAGMA table_info(manifests)');
    if (!manifestCols.some((c) => c.name === 'manifest_key')) {
      const oldRows = this.store.all<{ version: string; body: string; stored_at: string }>(
        'SELECT version, body, stored_at FROM manifests',
      );
      this.store.exec('ALTER TABLE manifests RENAME TO manifests_legacy');
      this.store.exec(`
        CREATE TABLE manifests (
          manifest_key TEXT PRIMARY KEY,
          version TEXT NOT NULL,
          revision TEXT NOT NULL,
          body TEXT NOT NULL,
          stored_at TEXT NOT NULL
        )
      `);
      for (const row of oldRows) {
        const m = JSON.parse(row.body) as VersionManifest;
        const revision = manifestRevision(m);
        this.store.run(
          'INSERT INTO manifests (manifest_key, version, revision, body, stored_at) VALUES (?, ?, ?, ?, ?)',
          `${m.version}@${revision}`,
          m.version,
          revision,
          row.body,
          row.stored_at,
        );
      }
      this.store.exec('DROP TABLE manifests_legacy');
    }
    const activeCols = this.store.all<{ name: string }>('PRAGMA table_info(active)');
    if (!activeCols.some((c) => c.name === 'revision')) {
      this.store.exec('ALTER TABLE active ADD COLUMN revision TEXT');
      const active = this.store.get<{ version: string }>('SELECT version FROM active WHERE id = 1');
      if (active) {
        const mrow = this.store.get<{ revision: string }>(
          'SELECT revision FROM manifests WHERE version = ? ORDER BY stored_at DESC LIMIT 1',
          active.version,
        );
        if (mrow) this.store.run('UPDATE active SET revision = ? WHERE id = 1', mrow.revision);
      }
    }
  }

  private manifestByKey(key: string): VersionManifest | undefined {
    const row = this.store.get<{ body: string }>(
      'SELECT body FROM manifests WHERE manifest_key = ?',
      key,
    );
    return row ? (JSON.parse(row.body) as VersionManifest) : undefined;
  }

  /** 按版本名 + 可选修订取清单；不给修订时取该版本最近存入的一份 */
  private manifest(version: string, revision?: string | null): VersionManifest | undefined {
    if (revision) {
      const exact = this.manifestByKey(`${version}@${revision}`);
      if (exact) return exact;
    }
    const row = this.store.get<{ body: string }>(
      'SELECT body FROM manifests WHERE version = ? ORDER BY stored_at DESC LIMIT 1',
      version,
    );
    return row ? (JSON.parse(row.body) as VersionManifest) : undefined;
  }

  private activePointer(): { version: string; revision: string | null; key: string | null } | null {
    const row = this.store.get<{ version: string; revision: string | null }>(
      'SELECT version, revision FROM active WHERE id = 1',
    );
    if (!row) return null;
    return {
      version: row.version,
      revision: row.revision ?? null,
      key: row.revision ? `${row.version}@${row.revision}` : null,
    };
  }

  /** 原子切换生效指针到指定修订键（单行 UPSERT） */
  private setActive(version: string, revision: string): void {
    this.store.run(
      `INSERT INTO active (id, version, revision) VALUES (1, ?, ?)
       ON CONFLICT(id) DO UPDATE SET version = excluded.version, revision = excluded.revision`,
      version,
      revision,
    );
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

  /**
   * 保存一份版本修订清单（按 `版本名@修订` 去重，同名不同修订各自保留）；
   * 每个新清单引用的 blob 各记一次引用。同内容 blob 早已存在时只增引用，
   * 与资源的逻辑路径无关——路径变化但哈希相同仍命中同一份 blob。
   */
  private async putManifest(manifest: VersionManifest): Promise<{ key: string; revision: string; existed: boolean }> {
    const revision = manifestRevision(manifest);
    const key = `${manifest.version}@${revision}`;
    let existed = false;
    await this.store.tx(() => {
      existed = this.store.get('SELECT 1 FROM manifests WHERE manifest_key = ?', key) !== undefined;
      this.store.run(
        'INSERT OR REPLACE INTO manifests (manifest_key, version, revision, body, stored_at) VALUES (?, ?, ?, ?, ?)',
        key,
        manifest.version,
        revision,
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
    return { key, revision, existed };
  }

  private state(): ServiceState {
    const pointer = this.activePointer();
    const blobs = this.store
      .all<{ hash: string; size: number; refs: number }>(
        'SELECT hash, size, refs FROM blobs ORDER BY hash',
      )
      .map((r) => ({ hash: r.hash, size: r.size, refs: r.refs }));
    const activeManifest = pointer?.key
      ? this.manifestByKey(pointer.key)
      : pointer
        ? this.manifest(pointer.version)
        : undefined;
    return {
      id: this.id,
      activeVersion: pointer?.version ?? null,
      activeRevision: pointer?.revision ?? null,
      activeManifestKey: pointer?.key ?? null,
      blobs,
      activeBlobs: activeManifest
        ? activeManifest.blobs.map((b) => ({ path: b.path, hash: b.hash }))
        : [],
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

    /**
     * 读取一份完整配置：默认读取当前生效修订（原子指针指向的那份清单），
     * 也可用 ?version=&revision= 精确读取本机存过的某份修订。
     * 逐资源从 blob 存储重读并校验 SHA-256；任何时刻返回的都是一份完整清单，
     * 响应同时保留版本名与修订标识（同名修订可区分）。
     */
    router.add('GET', '/config', async (_req, res, url) => {
      const queryVersion = url.searchParams.get('version');
      const queryRevision = url.searchParams.get('revision');
      const pointer = this.activePointer();
      let manifest: VersionManifest | undefined;
      let effective = false;
      if (!queryVersion && !queryRevision) {
        if (!pointer) return sendJson(res, 409, { error: 'no active version' });
        manifest = pointer.key ? this.manifestByKey(pointer.key) : this.manifest(pointer.version);
        effective = true;
      } else {
        const version = queryVersion ?? pointer?.version;
        if (!version) return sendJson(res, 409, { error: 'no active version' });
        manifest = this.manifest(version, queryRevision);
      }
      if (!manifest) {
        return sendJson(res, 404, {
          error: `manifest ${queryVersion ?? pointer?.version ?? ''}${queryRevision ? `@${queryRevision}` : ''} not found`,
        });
      }
      const revision = manifestRevision(manifest);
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
      sendJson(res, 200, {
        version: manifest.version,
        revision,
        manifestKey: `${manifest.version}@${revision}`,
        effective,
        files,
      });
    });

    router.add('GET', '/manifests/:version', async (_req, res, url, params) => {
      const revision = url.searchParams.get('revision') ?? undefined;
      const manifest = this.manifest(params.version!, revision);
      if (!manifest) return sendJson(res, 404, { error: `manifest ${params.version} not found` });
      sendJson(res, 200, { ...manifest, revision: manifestRevision(manifest) });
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
     * 控制器驱动的主操作：给出版本修订清单 + 候选来源，服务自行补齐资源后激活。
     * 幂等：资源已齐 / 当前生效修订键与目标一致时直接返回 switched=false，
     * 不重复切换；同名版本名但修订不同（version@revision 不同）时会真正切换。
     */
    router.add('POST', '/pull-and-activate', async (req, res) => {
      const body = (await readJsonBody(req)) as {
        manifest: VersionManifest;
        sources: string[];
      };
      const { manifest, sources } = body;
      if (!manifest?.version || !Array.isArray(manifest.blobs) || !Array.isArray(sources)) {
        return sendJson(res, 400, { error: 'manifest and sources[] required' });
      }
      const targetRevision = manifestRevision(manifest);
      const targetKey = `${manifest.version}@${targetRevision}`;
      const held = new Set(
        this.store.all<{ hash: string }>('SELECT hash FROM blobs').map((r) => r.hash),
      );
      const missing = manifest.blobs
        .map((b) => b.hash)
        .filter((h, i, arr) => arr.indexOf(h) === i && !held.has(h));
      if (missing.length > 0) {
        await Promise.all(missing.map((h) => this.fetchBlob(h, sources)));
      }
      const { existed } = await this.putManifest(manifest);
      const before = this.activePointer();
      // 按“实际修订”判断是否需要切换：版本名相同但修订不同也要切
      const switched = before?.key !== targetKey;
      if (switched) this.setActive(manifest.version, targetRevision);
      const after = this.state();
      log(
        this.id,
        switched
          ? `switch ${before?.key ?? '∅'} -> ${targetKey}`
          : `activate ${targetKey} (already the effective revision, idempotent)`,
      );
      sendJson(res, 200, {
        ok: true,
        fetchedHashes: missing,
        manifestExisted: existed,
        switched,
        activeVersion: after.activeVersion,
        activeRevision: after.activeRevision,
        activeManifestKey: after.activeManifestKey,
        state: after,
      });
    });

    /**
     * 回退：激活本服务此前存过的某份版本修订清单（blob 不做 GC，离线也可回退）。
     * 请求体 {version, revision?}；带 revision 时精确切回发布前那份完整清单，
     * 不带时切到该版本名最近存储的修订（兼容旧调用方）。
     */
    router.add('POST', '/activate', async (req, res) => {
      const body = (await readJsonBody(req)) as { version: string; revision?: string | null };
      const manifest = this.manifest(body.version, body.revision ?? null);
      if (!manifest) {
        return sendJson(res, 404, {
          error: `manifest ${body.version}${body.revision ? `@${body.revision}` : ''} not stored on service`,
        });
      }
      const revision = manifestRevision(manifest);
      const key = `${manifest.version}@${revision}`;
      const missing = manifest.blobs.filter(
        (b) => !existsSync(this.blobPath(b.hash)),
      );
      if (missing.length > 0) {
        return sendJson(res, 409, { error: 'rollback blobs missing', missing });
      }
      const before = this.activePointer();
      const switched = before?.key !== key;
      this.setActive(manifest.version, revision);
      log(this.id, `rollback switch ${before?.key ?? '∅'} -> ${key}`);
      sendJson(res, 200, {
        ok: true,
        switched,
        activeVersion: manifest.version,
        activeRevision: revision,
        activeManifestKey: key,
      });
    });

    /** 运维/夹具用：直接推送一份 blob（内容寻址，自带哈希校验） */
    router.add('PUT', '/blobs/:hash', async (req, res, _url, params) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      await this.putBlob(params.hash!, Buffer.concat(chunks));
      sendJson(res, 200, { ok: true, hash: params.hash });
    });

    /** 夹具用：推送版本修订清单（按 version@revision 存储，允许同名多修订） */
    router.add('PUT', '/manifests/:version', async (req, res, _url, params) => {
      const manifest = (await readJsonBody(req)) as VersionManifest;
      if (manifest.version !== params.version) {
        return sendJson(res, 400, { error: 'version mismatch' });
      }
      const { key, revision } = await this.putManifest(manifest);
      sendJson(res, 200, { ok: true, manifestKey: key, revision });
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
