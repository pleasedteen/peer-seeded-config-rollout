import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile, readdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { Router, sendJson, listen } from '../shared/http.ts';
import { log, parseArgs, sleep } from '../shared/util.ts';
import type { VersionManifest } from '../shared/protocol.ts';

/**
 * 版本源：只从项目自带的本地目录提供配置，自身不参与编排。
 *
 * “带宽有限”建模为：同一时刻最多 maxConcurrent 个 blob 传输，
 * 每个 blob 额外产生 delayMs 的节流延迟。控制器侧的“先找服务间拷贝、
 * 实在没有才找版本源”策略也会尽量减少对它的占用。
 */
class VersionSource {
  private readonly root: string;
  private readonly blobDir: string;
  private readonly manifestDir: string;
  private readonly maxConcurrent: number;
  private readonly delayMs: number;
  private active = 0;
  private servedBlobs = 0;
  private servedBytes = 0;

  constructor(root: string, maxConcurrent: number, delayMs: number) {
    this.root = root;
    this.blobDir = join(root, 'blobs');
    this.manifestDir = join(root, 'manifests');
    this.maxConcurrent = maxConcurrent;
    this.delayMs = delayMs;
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
      const file = join(this.blobDir, params.hash!);
      if (!existsSync(file)) {
        return sendJson(res, 404, { error: `blob ${params.hash} not found in source` });
      }
      await this.acquireSlot();
      try {
        if (this.delayMs > 0) await sleep(this.delayMs);
        const data = await readFile(file);
        this.servedBlobs++;
        this.servedBytes += data.length;
        res.writeHead(200, {
          'content-type': 'application/octet-stream',
          'content-length': data.length,
        });
        res.end(data);
        log(
          'source',
          `served blob ${params.hash!.slice(0, 12)}… (${data.length} B, ` +
            `in-flight=${this.active}, total=${this.servedBlobs})`,
        );
      } finally {
        this.releaseSlot();
      }
    });

    router.add('GET', '/stats', async (_req, res) => {
      sendJson(res, 200, {
        maxConcurrent: this.maxConcurrent,
        delayMs: this.delayMs,
        activeTransfers: this.active,
        servedBlobs: this.servedBlobs,
        servedBytes: this.servedBytes,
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
  const source = new VersionSource(root, maxConcurrent, delayMs);
  const server = source.server();
  await listen(server, port);
  log('source', `version source listening on 127.0.0.1:${port}, root=${root}`);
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
