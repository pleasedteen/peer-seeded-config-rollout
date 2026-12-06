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

/** 对 baseUrl 发起 JSON HTTP 请求；网络/非 2xx 一律抛错，由调用方重试。
 *  timeoutMs > 0 时用 AbortSignal 限时，避免单台服务卡死拖住整个编排循环。 */
export async function httpJson(
  method: string,
  baseUrl: string,
  path: string,
  body?: unknown,
  timeoutMs = 0,
): Promise<any> {
  const res = await fetch(baseUrl.replace(/\/$/, '') + path, {
    method,
    headers: body === undefined ? undefined : { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    ...(timeoutMs > 0 ? { signal: AbortSignal.timeout(timeoutMs) } : {}),
  });
  const text = await res.text();
  const parsed = text.length > 0 ? JSON.parse(text) : {};
  if (!res.ok) {
    const err = new Error(
      `${method} ${path} -> ${res.status}: ${(parsed as { error?: string }).error ?? text}`,
    );
    (err as Error & { status: number; body: unknown }).status = res.status;
    (err as Error & { status: number; body: unknown }).body = parsed;
    throw err;
  }
  return parsed;
}

/** 用 GET 拉取二进制资源 */
export async function httpGetBuffer(
  baseUrl: string,
  path: string,
  timeoutMs = 0,
): Promise<{ data: Buffer; status: number }> {
  const res = await fetch(baseUrl.replace(/\/$/, '') + path, {
    ...(timeoutMs > 0 ? { signal: AbortSignal.timeout(timeoutMs) } : {}),
  });
  const data = Buffer.from(await res.arrayBuffer());
  return { data, status: res.status };
}
