import { httpJson } from './http.ts';

/**
 * 版本源探活。两种进程共用：
 *  - executor：周期性后台探活，在线状态变化时写入 SOURCE_ONLINE/OFFLINE 事件
 *  - ops-server：HTTP 请求需要“源是否在线”结论时按需探一次（短超时 + 短时缓存）
 *
 * 版本源是软依赖：探活失败即视为断开，编排继续靠服务间互传。
 */
export class SourceWatcher {
  private timer: NodeJS.Timeout | null = null;
  private online = false;
  private stopped = false;
  private cachedAt = 0;
  private readonly sourceUrl: string | null;
  private readonly onEvent:
    | ((type: 'SOURCE_ONLINE' | 'SOURCE_OFFLINE', message: string) => void)
    | undefined;
  private readonly probeIntervalMs: number;

  constructor(
    sourceUrl: string | null,
    onEvent?: (type: 'SOURCE_ONLINE' | 'SOURCE_OFFLINE', message: string) => void,
    probeIntervalMs = 1000,
  ) {
    this.sourceUrl = sourceUrl;
    this.onEvent = onEvent;
    this.probeIntervalMs = probeIntervalMs;
  }

  isOnline(): boolean {
    return this.online;
  }

  url(): string | null {
    return this.sourceUrl;
  }

  /** 执行器用：启动周期探活循环 */
  startLoop(): void {
    this.stopped = false;
    if (!this.sourceUrl) {
      this.online = false;
      return;
    }
    this.timer = setInterval(() => void this.probe(), this.probeIntervalMs);
    void this.probe();
  }

  stopLoop(): void {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  /** 单轮探活；状态翻转时回调记录事件 */
  async probe(timeoutMs = 1500): Promise<boolean> {
    if (!this.sourceUrl) {
      this.online = false;
      return false;
    }
    let reachable = false;
    try {
      await httpJsonWithTimeout('GET', this.sourceUrl, '/healthz', timeoutMs);
      reachable = true;
    } catch {
      reachable = false;
    }
    if (reachable && !this.online) {
      this.online = true;
      this.onEvent?.('SOURCE_ONLINE', `version source reachable at ${this.sourceUrl}`);
    } else if (!reachable && this.online) {
      this.online = false;
      this.onEvent?.(
        'SOURCE_OFFLINE',
        'version source unreachable; falling back to service-to-service transfers',
      );
    } else {
      this.online = reachable;
    }
    return reachable;
  }

  /** 运维进程用：按需探活，结果在 ttlMs 内复用，避免每个 HTTP 请求都打一次源 */
  async probeCached(ttlMs = 800): Promise<boolean> {
    const now = Date.now();
    if (now - this.cachedAt < ttlMs) return this.online;
    this.cachedAt = now;
    return this.probe();
  }
}

async function httpJsonWithTimeout(
  method: string,
  baseUrl: string,
  path: string,
  timeoutMs: number,
): Promise<unknown> {
  const res = await fetch(baseUrl.replace(/\/$/, '') + path, {
    method,
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) throw new Error(`probe ${path} -> ${res.status}`);
  return res.json().catch(() => ({}));
}
