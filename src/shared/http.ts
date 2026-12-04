import { createReadStream } from 'node:fs';
import { get as httpGet, type IncomingMessage as HttpIncoming } from 'node:http';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';

/** JSON 请求体解析（带大小上限） */
export function readJsonBody(req: IncomingMessage, maxBytes = 64 * 1024 * 1024): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > maxBytes) {
        reject(new Error('request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      if (raw.length === 0) return resolve({});
      try {
        resolve(JSON.parse(raw));
      } catch (err) {
        reject(err instanceof Error ? err : new Error('invalid json'));
      }
    });
    req.on('error', reject);
  });
}

export function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = Buffer.from(JSON.stringify(body, null, 2));
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': payload.length,
  });
  res.end(payload);
}

type Handler = (
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
) => Promise<void> | void;

interface Route {
  method: string;
  pattern: RegExp;
  paramNames: string[];
  handler: (
    req: IncomingMessage,
    res: ServerResponse,
    url: URL,
    params: Record<string, string>,
  ) => Promise<void> | void;
}

/** 极小路由：支持 /path/:param 形式的路径参数 */
export class Router {
  private routes: Route[] = [];

  add(method: string, path: string, handler: Route['handler']): void {
    const paramNames: string[] = [];
    const pattern = new RegExp(
      '^' +
        path
          .split('/')
          .map((seg) => {
            if (seg.startsWith(':')) {
              paramNames.push(seg.slice(1));
              return '([^/]+)';
            }
            return seg.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
          })
          .join('/') +
        '$',
    );
    this.routes.push({ method, pattern, paramNames, handler });
  }

  async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://localhost');
    for (const route of this.routes) {
      if (route.method !== (req.method ?? '')) continue;
      const match = route.pattern.exec(url.pathname);
      if (!match) continue;
      const params: Record<string, string> = {};
      route.paramNames.forEach((name, i) => {
        params[name] = match[i + 1] ?? '';
      });
      try {
        await route.handler(req, res, url, params);
      } catch (err) {
        if (!res.headersSent) {
          sendJson(res, 500, {
            error: err instanceof Error ? err.message : 'internal error',
          });
        }
      }
      return;
    }
    sendJson(res, 404, { error: `no route for ${req.method} ${url.pathname}` });
  }
}

export function listen(server: Server, port: number): Promise<void> {
  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => resolve());
  });
}

/** 对 baseUrl 发起 JSON HTTP 请求；网络/非 2xx 一律抛错，由调用方重试 */
export async function httpJson(
  method: string,
  baseUrl: string,
  path: string,
  body?: unknown,
): Promise<any> {
  const res = await fetch(baseUrl.replace(/\/$/, '') + path, {
    method,
    headers: body === undefined ? undefined : { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  const parsed = text.length > 0 ? JSON.parse(text) : {};
  if (!res.ok) {
    const err = new Error(
      `${method} ${path} -> ${res.status}: ${(parsed as { error?: string }).error ?? text}`,
    );
    (err as Error & { status: number }).status = res.status;
    throw err;
  }
  return parsed;
}

/** 用 GET 拉取二进制资源（整文件；分片续传请用 httpDownloadRangeToHandle） */
export async function httpGetBuffer(
  baseUrl: string,
  path: string,
): Promise<{ data: Buffer; status: number }> {
  const res = await fetch(baseUrl.replace(/\/$/, '') + path);
  const data = Buffer.from(await res.arrayBuffer());
  return { data, status: res.status };
}

/** 解析 Range: bytes=start-end 形式的请求头（仅支持单个字节区间，符合本系统续传协议） */
export function parseByteRange(
  header: string | undefined,
  size: number,
): { start: number; end: number } | undefined {
  if (!header) return undefined;
  const m = /^bytes=(\d+)-(\d*)$/.exec(header.trim());
  if (!m) return undefined;
  const start = Number(m[1]);
  const end = m[2] ? Number(m[2]) : size - 1;
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end)) return undefined;
  if (start > end || start >= size || end >= size) return undefined;
  return { start, end };
}

/**
 * 内容寻址 blob 的统一出口（版本源与现场服务共用）：
 *  - 无 Range 头：200 整文件流式发送
 *  - 有合法 Range 头：206 只发送请求区间，支持断线后续传
 *  - 全程 createReadStream 流式收发，大资源不整份进入内存
 *  - onBytes 按“实际写入响应体的字节数”计数（含被中断时已经发出的部分），
 *    用于统计发送方视角的额外重传字节。
 */
export function serveBlobFile(
  res: ServerResponse,
  filePath: string,
  size: number,
  opts: {
    onBytes?: (n: number) => void;
    hash?: string;
    /**
     * 确定性中断：本次连接累计发出这么多响应体字节后主动 destroy 连接，
     * 用于模拟“传输中途断线”。已发出字节仍计入 onBytes，客户端可凭落盘
     * 前缀续传。不设置则发完整段。
     */
    abortAfterBytes?: number;
    onAbort?: () => void;
  } = {},
): void {
  const range = parseByteRange(
    typeof res.req.headers.range === 'string' ? res.req.headers.range : undefined,
    size,
  );
  if (res.req.headers.range !== undefined && !range) {
    sendJson(res, 416, { error: 'unsupported or unsatisfiable range' });
    return;
  }
  const start = range?.start ?? 0;
  const end = range?.end ?? size - 1;
  const length = end - start + 1;
  res.writeHead(range ? 206 : 200, {
    'content-type': 'application/octet-stream',
    'accept-ranges': 'bytes',
    'content-length': length,
    ...(range ? { 'content-range': `bytes ${start}-${end}/${size}` } : {}),
    ...(opts.hash ? { 'etag': `"${opts.hash}"` } : {}),
  });
  const stream = createReadStream(filePath, { start, end });
  let emitted = 0;
  let aborted = false;
  stream.on('data', (chunk: Buffer) => {
    if (aborted) return;
    opts.onBytes?.(chunk.length);
    emitted += chunk.length;
    if (
      opts.abortAfterBytes !== undefined &&
      opts.abortAfterBytes > 0 &&
      emitted >= opts.abortAfterBytes
    ) {
      // 模拟中途断线：本连接已发出 abortAfterBytes 字节后销毁连接。
      // 已发出字节计入统计且对端已落盘，客户端从真实偏移续传即可。
      aborted = true;
      stream.destroy();
      res.destroy();
      opts.onAbort?.();
      return;
    }
    if (!res.write(chunk)) {
      stream.pause();
      res.once('drain', () => stream.resume());
    }
  });
  stream.on('end', () => {
    if (!aborted) res.end();
  });
  // 客户端断开（续传场景的预期事件）：只停流，不抛 500（响应头已发出也无法再写）
  stream.on('error', (err: NodeJS.ErrnoException) => {
    stream.destroy();
    if (!res.writableEnded) res.destroy(err);
  });
  res.on('close', () => stream.destroy());
}

/** 流式 Range 下载的结果：状态码、完整资源大小、实际写入的字节数 */
export interface StreamRangeResult {
  status: number;
  fullSize?: number;
  bytesWritten: number;
}

/**
 * 用原生 node:http 发起 Range GET，并把响应体**流式写入文件句柄的显式偏移处**。
 *
 * 不走全局 fetch/undici：原生 http 的流动模式按 socket 包（约 16–64 KiB）
 * 回调，不会为响应预读数 MiB 缓冲，把并发传输的内存占用压到最低。
 *
 * 写入位置由 start 起的显式偏移推进（不依赖 append 指针），因此配合
 * truncate(块起点) 重写不会错位；连接中途断开时 reject，但此前已写入并
 * sync 的字节都保留，调用方从“已落盘偏移”续传即可。
 */
export function httpDownloadRangeToHandle(
  baseUrl: string,
  path: string,
  start: number,
  end: number,
  handle: import('node:fs/promises').FileHandle,
  onBytes?: (n: number) => void,
): Promise<StreamRangeResult> {
  const url = new URL(baseUrl.replace(/\/$/, '') + path);
  return new Promise((resolve, reject) => {
    const req = httpGet(
      {
        hostname: url.hostname,
        port: url.port,
        path: url.pathname + url.search,
        method: 'GET',
        headers: { range: `bytes=${start}-${end}` },
      },
      (res: HttpIncoming) => {
        let fullSize: number | undefined;
        const contentRange = res.headers['content-range'];
        if (typeof contentRange === 'string') {
          const m = /\/(\d+)$/.exec(contentRange);
          if (m) fullSize = Number(m[1]);
        }
        const status = res.statusCode ?? 0;
        if (status !== 200 && status !== 206) {
          res.resume();
          resolve({ status, fullSize, bytesWritten: 0 });
          return;
        }
        let bytesWritten = 0;
        let writeOffset = start;
        // 流动模式：小块到达即按显式偏移落盘；背压时暂停 socket 防止内存堆积
        res.on('data', (chunk: Buffer) => {
          res.pause();
          handle.write(chunk, 0, chunk.length, writeOffset).then(
            () => {
              writeOffset += chunk.length;
              bytesWritten += chunk.length;
              onBytes?.(chunk.length);
              res.resume();
            },
            (err) => {
              res.destroy(err);
              reject(err);
            },
          );
        });
        let settled = false;
        const finish = (fn: () => void): void => {
          if (settled) return;
          settled = true;
          fn();
        };
        res.on('end', () => {
          handle
            .sync()
            .catch(() => undefined)
            .then(() => finish(() => resolve({ status, fullSize, bytesWritten })));
        });
        res.on('error', (err) => {
          handle
            .sync()
            .catch(() => undefined)
            .then(() => finish(() => reject(err)));
        });
        // 服务端主动 destroy（模拟中途断线）：可能既无 error 也无 end，
        // 必须在这里把“响应未完整结束”显式变成 reject，调用方据此换源续传。
        res.on('aborted', () => {
          handle
            .sync()
            .catch(() => undefined)
            .then(() =>
              finish(() =>
                reject(Object.assign(new Error('response aborted by peer (transfer interrupted)'), {
                  code: 'ECONNABORTED',
                })),
              ),
            );
        });
        res.on('close', () => {
          if (!res.complete) {
            handle
              .sync()
              .catch(() => undefined)
              .then(() =>
                finish(() =>
                  reject(Object.assign(new Error('connection closed before response completed'), {
                    code: 'EINCOMPLETE',
                  })),
                ),
              );
          }
        });
      },
    );
    req.on('error', reject);
  });
}
