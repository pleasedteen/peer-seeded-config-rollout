import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { stat } from 'node:fs/promises';
import { readFile, readdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { Router, sendJson, listen, serveBlobFile } from '../shared/http.ts';
import { log, parseArgs, sleep } from '../shared/util.ts';
import type { VersionManifest } from '../shared/protocol.ts';

/**
 * 版本源：只从项目自带的本地目录提供配置，自身不参与编排。
 *
 * “带宽有限”建模为：同一时刻最多 maxConcurrent 个 blob 传输，
 * 每个 blob 额外产生 delayMs 的节流延迟。控制器侧的“先找服务间拷贝、
 * 实在没有才找版本源”策略也会尽量减少对它的占用。
 *
 * blob 出口支持 Range：现场服务传输中断后可从已收偏移续传，或直接切到
 * 持有同一哈希的现场服务续传；响应体按实际发出字节流式统计。
 */
class VersionSource {
  private readonly root: string;
  private readonly blobDir: string;
  private readonly manifestDir: string;
  private readonly maxConcurrent: number;
  private readonly delayMs: number;
  /** >0 时，每个 blob 连接发出这么多字节后主动中断（确定性模拟传输断线） */
  private readonly failAfterBytes: number;
  private active = 0;
  private servedBlobs = 0;
  private servedBytes = 0;
  private readonly servedBytesByHash = new Map<string, number>();
  private activeTransfersByHash = new Map<string, number>();

  constructor(root: string, maxConcurrent: number, delayMs: number, failAfterBytes = 0) {
    this.root = root;
    this.blobDir = join(root, 'blobs');
    this.manifestDir = join(root, 'manifests');
    this.maxConcurrent = maxConcurrent;
    this.delayMs = delayMs;
    this.failAfterBytes = failAfterBytes;
  }

  private async acquireSlot(): Promise<void> {
    while (this.active >= this.maxConcurrent) {
      await sleep(25);
    }
    this.active++;
  }

  private releaseSlot(): void {
    this.active--;
  }

  router(): Router {
    const router = new Router();

    router.add('GET', '/healthz', async (_req, res) => {
      sendJson(res, 200, { ok: true, kind: 'version-source' });
    });

    router.add('GET', '/versions', async (_req, res) => {
      const files = (await readdir(this.manifestDir)).filter((f) =>
        f.startsWith('manifest-'),
      );
      const versions = files.map((f) => f.replace(/^manifest-/, '').replace(/\.json$/, ''));
      sendJson(res, 200, { versions: versions.sort() });
    });

    router.add('GET', '/manifests/:version', async (_req, res, _url, params) => {
      const file = join(this.manifestDir, `manifest-${params.version}.json`);
      if (!existsSync(file)) {
        return sendJson(res, 404, { error: `version ${params.version} not found in source` });
      }
      const manifest = JSON.parse(await readFile(file, 'utf8')) as VersionManifest;
      sendJson(res, 200, manifest);
    });

    router.add('GET', '/blobs/:hash', async (_req, res, _url, params) => {
      const hash = params.hash!;
      const file = join(this.blobDir, hash);
      if (!existsSync(file)) {
        return sendJson(res, 404, { error: `blob ${hash} not found in source` });
      }
      await this.acquireSlot();
      this.activeTransfersByHash.set(hash, (this.activeTransfersByHash.get(hash) ?? 0) + 1);
      let slotReleased = false;
      const releaseOnce = (): void => {
        if (slotReleased) return;
        slotReleased = true;
        this.releaseSlot();
        const n = (this.activeTransfersByHash.get(hash) ?? 1) - 1;
        if (n <= 0) this.activeTransfersByHash.delete(hash);
        else this.activeTransfersByHash.set(hash, n);
      };
      try {
        if (this.delayMs > 0) await sleep(this.delayMs);
        const size = (await stat(file)).size;
        this.servedBlobs++;
        const countBytes = (n: number): void => {
          this.servedBytes += n;
          this.servedBytesByHash.set(hash, (this.servedBytesByHash.get(hash) ?? 0) + n);
        };
        // 流式发送：正常结束或客户端断线（续传）都在 close 时释放并发槽
        serveBlobFile(res, file, size, {
          onBytes: countBytes,
          hash,
          abortAfterBytes: this.failAfterBytes > 0 ? this.failAfterBytes : undefined,
          onAbort: () => log('source', `injected disconnect after ${this.failAfterBytes} B on blob ${hash.slice(0, 12)}…`),
        });
        res.on('close', releaseOnce);
        log(
          'source',
          `serving blob ${hash.slice(0, 12)}… (${size} B, ` +
            `in-flight=${this.active}, total=${this.servedBlobs})`,
        );
      } catch (err) {
        releaseOnce();
        if (!res.headersSent) sendJson(res, 500, { error: err instanceof Error ? err.message : 'read error' });
      }
    });

    router.add('GET', '/stats', async (_req, res) => {
      sendJson(res, 200, {
        maxConcurrent: this.maxConcurrent,
        delayMs: this.delayMs,
        activeTransfers: this.active,
        activeTransfersByHash: Object.fromEntries(this.activeTransfersByHash),
        servedBlobs: this.servedBlobs,
        servedBytes: this.servedBytes,
        servedBytesByHash: Object.fromEntries(this.servedBytesByHash),
      });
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

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const port = Number(args.port ?? 8101);
  const root = String(args.root ?? 'config/versions');
  const maxConcurrent = Number(args['max-concurrent'] ?? 1);
  const delayMs = Number(args['delay-ms'] ?? 150);
  const failAfterBytes = Number(args['fail-after-bytes'] ?? 0);
  const source = new VersionSource(root, maxConcurrent, delayMs, failAfterBytes);
  const server = source.server();
  await listen(server, port);
  log('source', `version source listening on 127.0.0.1:${port}, root=${root}${failAfterBytes > 0 ? `, fail-after-bytes=${failAfterBytes}` : ''}`);
  const shutdown = (): void => {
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

export { VersionSource };
