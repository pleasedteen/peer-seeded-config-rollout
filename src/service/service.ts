import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import {
  mkdir,
  open,
  readFile,
  rename,
  unlink,
  writeFile,
} from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { Store } from '../shared/store.ts';
import {
  Router,
  sendJson,
  readJsonBody,
  listen,
  serveBlobFile,
  httpDownloadRangeToHandle,
} from '../shared/http.ts';
import { sha256File, sha256Buffer, log, parseArgs, nowIso } from '../shared/util.ts';
import type { ServiceState, VersionManifest } from '../shared/protocol.ts';

/** 续传块大小：单次断线重发的响应体不会超过这一上限（题目要求 ≤ 4 MiB） */
const CHUNK_SIZE = 4 * 1024 * 1024;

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
  /** 出口统计：按实际写入响应体的字节计数（含被对端中断时已发出的部分） */
  private servedBytesByHash = new Map<string, number>();
  /** 入口统计：本服务作为接收方，按哈希累计实际收到的响应体字节（含断线重传） */
  private receivedBytesByHash = new Map<string, number>();
  private servedBlobs = 0;
  private activeTransfers = 0;
  /** >0 时 P2P 出口每条连接发出该字节数后主动断连（测试用，模拟中途断线） */
  private readonly failAfterBytes: number;

  constructor(
    id: string,
    dataDir: string,
    failAfterBytes = 0,
  ) {
    this.id = id;
    this.failAfterBytes = failAfterBytes;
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
   * 续传落盘后的入库门控：只有完整收齐且按原哈希校验通过的资源才能
   * rename 进 blob 目录并写入持有表；校验失败一律删除，外部永远看不到它。
   */
  private async finalizeBlob(hash: string, expectedSize: number, partPath: string): Promise<void> {
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    try {
      handle = await open(partPath, 'r');
      const stat = await handle.stat();
      if (stat.size !== expectedSize) {
        throw new Error(
          `incomplete blob ${hash}: got ${stat.size} of ${expectedSize} bytes, refusing to store`,
        );
      }
      const actual = await sha256File(partPath);
      if (actual !== hash) {
        throw Object.assign(new Error(`content hash mismatch for ${hash}`), { status: 422 });
      }
      const existing = this.store.get<{ refs: number }>(
        'SELECT refs FROM blobs WHERE hash = ?',
        hash,
      );
      if (existing) {
        this.store.run('UPDATE blobs SET refs = refs + 1 WHERE hash = ?', hash);
        await unlink(partPath);
        return;
      }
      await rename(partPath, this.blobPath(hash));
      this.store.run('INSERT INTO blobs (hash, size, refs) VALUES (?, ?, 1)', hash, expectedSize);
    } catch (err) {
      // 未收齐 / 哈希失败：半成品不得对外声明持有，直接清理
      await unlink(partPath).catch(() => undefined);
      throw err;
    } finally {
      await handle?.close();
    }
  }

  private partPath(hash: string): string {
    return join(this.blobDir, `.part-${hash}`);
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

  /**
   * 从候选来源（版本源或其它服务）分块续传一个 blob，同哈希并发去重。
   *
   * 协议：每块最多 CHUNK_SIZE 字节（4 MiB），用 Range 请求拉取；已收齐并落盘的
   * 前缀在进程重启 / 来源断线后仍然有效，下一块从落盘偏移继续。任一来源中断
   * 时自动切换到持有同一哈希的下一个来源，单次断线最多重传当前这一块。
   * 未收齐 / 哈希校验失败前只存在于 .part 文件，不入库、不对外暴露。
   */
  private fetchBlob(hash: string, expectedSize: number, sources: string[]): Promise<void> {
    const existing = this.inflight.get(hash);
    if (existing) return existing;
    const task = (async () => {
      if (this.store.get('SELECT hash FROM blobs WHERE hash = ?', hash)) return;
      const part = this.partPath(hash);
      let lastErr: unknown;
      for (const source of sources) {
        try {
          // 每个来源都重新确认落盘前缀：中断场景前缀保留可续传；
          // 上一来源哈希失败时 part 已删除，这里重建空文件、回到偏移 0。
          if (!existsSync(part)) {
            const touch = await open(part, 'a');
            await touch.close();
          }
          let offset = 0;
          const partHandle = await open(part, 'r');
          try {
            offset = (await partHandle.stat()).size;
          } finally {
            await partHandle.close();
          }
          // 从该来源逐块续传；连接中断时不重试本来源，直接带着落盘偏移换源
          const r = await this.streamFromSource(source, hash, part, offset, expectedSize);
          offset = r.offset;
          if (r.interrupted) {
            log(
              this.id,
              `blob ${hash.slice(0, 12)}… source ${shortUrl(source)} disconnected at ${offset} B, switching to next holder of same hash`,
            );
            continue; // 进入下一个来源，从 offset 续传，已收字节不重发
          }
          if (offset < expectedSize) throw new Error(`transfer ended at ${offset}/${expectedSize} B`);
          // 收齐后按原哈希校验入库；失败会删除 part，由下一个来源从 0 重拉
          await this.finalizeBlob(hash, expectedSize, part);
          log(this.id, `pulled blob ${hash.slice(0, 12)}… (${expectedSize} B) with resume, stored by hash`);
          return;
        } catch (err) {
          lastErr = err;
          const corrupt = err instanceof Error && /hash mismatch/i.test(err.message);
          log(
            this.id,
            corrupt
              ? `blob ${hash.slice(0, 12)}… failed hash check from ${shortUrl(source)}, discarding and switching source`
              : `blob ${hash.slice(0, 12)}… transfer from ${shortUrl(source)} interrupted, switching source`,
          );
          if (corrupt) await unlink(part).catch(() => undefined);
        }
      }
      throw new Error(
        `no valid source for blob ${hash}: ${lastErr instanceof Error ? lastErr.message : String(lastErr)}`,
      );
    })().finally(() => this.inflight.delete(hash));
    this.inflight.set(hash, task);
    return task;
  }

  /**
   * 从单个来源续传：逐块 Range 流式拉取，按显式偏移写入 part 文件，返回落盘大小。
   *
   * 每轮循环都以 part 文件的**真实大小**作为唯一偏移来源，并据此重新计算一个
   * ≤ CHUNK_SIZE 的 Range（边界随真实偏移对齐，不固定在旧块起点）。连接在块
   * 中途断开时 httpDownloadRangeToHandle 抛出，但已写入的字节都在盘上；此时
   * 直接返回文件真实大小，调用方换源后从该偏移续传。于是：
   *   - 已完整落盘的字节对应的区间永远不会被再次请求；
   *   - 单次断线最多重发“中断那一块尚未落盘的尾部”，严格 ≤ 4 MiB。
   */
  /**
   * 从单个来源续传：逐块 Range 流式拉取，按显式偏移写入 part 文件。
   *
   * 每轮以 part 文件真实大小作为唯一偏移，请求一个 ≤ CHUNK_SIZE 的 Range。
   * 一旦该来源的连接中断（含块中途断线），立即停止重试**这个来源**并返回
   * 当前落盘大小与 interrupted=true，由 fetchBlob 切换到下一个持有同一哈希的
   * 来源——已落盘字节对应的区间不会被再次请求，单次断线额外重传严格 ≤ 4 MiB。
   * 正常收齐则返回 expectedSize 与 interrupted=false。
   */
  private async streamFromSource(
    source: string,
    hash: string,
    part: string,
    startOffset: number,
    expectedSize: number,
  ): Promise<{ offset: number; interrupted: boolean }> {
    // r+：随机读写，写入位置完全由显式偏移决定
    const handle = await open(part, 'r+');
    try {
      let offset = startOffset;
      while (offset < expectedSize) {
        const end = Math.min(offset + CHUNK_SIZE, expectedSize) - 1;
        let interrupted = false;
        let result: Awaited<ReturnType<typeof httpDownloadRangeToHandle>>;
        try {
          result = await httpDownloadRangeToHandle(
            source,
            `/blobs/${hash}`,
            offset,
            end,
            handle,
            (n) =>
              this.receivedBytesByHash.set(
                hash,
                (this.receivedBytesByHash.get(hash) ?? 0) + n,
              ),
          );
        } catch (err) {
          // 连接中断：不再重试本来源，带着真实落盘偏移返回，让上层换源
          interrupted = true;
          const st = await handle.stat();
          log(
            this.id,
            `blob ${hash.slice(0, 12)}… connection to ${shortUrl(source)} dropped at ${st.size} B`,
          );
          return { offset: st.size, interrupted };
        }
        if (result.status !== 206 && result.status !== 200) {
          throw new Error(`blob ${hash} status ${result.status}`);
        }
        if (result.fullSize !== undefined && result.fullSize !== expectedSize) {
          throw new Error(`source size ${result.fullSize} != expected ${expectedSize} for ${hash}`);
        }
        if (result.status === 200 && offset !== 0) {
          throw new Error(`source ${shortUrl(source)} ignored Range at offset ${offset}`);
        }
        const st = await handle.stat();
        if (st.size <= offset) throw new Error(`no progress from ${shortUrl(source)} at ${offset}`);
        offset = st.size;
      }
      return { offset, interrupted: false };
    } finally {
      await handle.close();
    }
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

    /**
     * P2P 出口：其它服务按哈希拉取本服务持有的资源。
     * 只有通过哈希校验、已入库的 blob 可被拉取；.part 半成品不在持有表中，
     * 因此未收齐 / 校验失败的资源不可能对外声明持有或供其它服务拉取。
     * 支持 Range，供对端断线续传；流式发送，大资源不整份进内存。
     */
    router.add('GET', '/blobs/:hash', async (_req, res, _url, params) => {
      const row = this.store.get<{ hash: string; size: number }>(
        'SELECT hash, size FROM blobs WHERE hash = ?',
        params.hash,
      );
      if (!row) return sendJson(res, 404, { error: `blob ${params.hash} not held` });
      const file = this.blobPath(row.hash);
      if (!existsSync(file)) return sendJson(res, 404, { error: `blob ${row.hash} missing on disk` });
      this.activeTransfers++;
      const countBytes = (n: number): void => {
        this.servedBytesByHash.set(row.hash, (this.servedBytesByHash.get(row.hash) ?? 0) + n);
      };
      try {
        serveBlobFile(res, file, row.size, {
          onBytes: countBytes,
          hash: row.hash,
          abortAfterBytes: this.failAfterBytes > 0 ? this.failAfterBytes : undefined,
        });
        res.on('finish', () => this.servedBlobs++);
      } finally {
        res.on('close', () => this.activeTransfers--);
      }
    });

    /** 收发统计：出口按实发字节、入口按实收字节（含断线重传），用于核算额外重传量 */
    router.add('GET', '/stats', async (_req, res) => {
      sendJson(res, 200, {
        id: this.id,
        activeTransfers: this.activeTransfers,
        servedBlobs: this.servedBlobs,
        servedBytes: [...this.servedBytesByHash.values()].reduce((a, b) => a + b, 0),
        servedBytesByHash: Object.fromEntries(this.servedBytesByHash),
        receivedBytes: [...this.receivedBytesByHash.values()].reduce((a, b) => a + b, 0),
        receivedBytesByHash: Object.fromEntries(this.receivedBytesByHash),
      });
    });

    /**
     * 控制器驱动的主操作：给出版本清单 + 候选来源，服务自行补齐资源后激活。
     * 幂等：资源已齐 / 已是该版本时直接返回成功。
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
      const held = new Set(
        this.store.all<{ hash: string }>('SELECT hash FROM blobs').map((r) => r.hash),
      );
      const missing = manifest.blobs
        .filter((b, i, arr) => arr.findIndex((x) => x.hash === b.hash) === i && !held.has(b.hash));
      if (missing.length > 0) {
        await Promise.all(
          missing.map((b) => this.fetchBlob(b.hash, b.size, sources)),
        );
      }
      const fetchedHashes = missing.map((b) => b.hash);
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
      sendJson(res, 200, {
        ok: true,
        fetchedHashes,
        activeVersion: after.activeVersion,
        state: after,
      });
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
  const failAfterBytes = Number(args['fail-after-bytes'] ?? 0);
  // 注意：不清理 dataDir —— 服务重启后必须仍然持有原资源与生效版本
  const service = new LocalService(id, dataDir, failAfterBytes);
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
