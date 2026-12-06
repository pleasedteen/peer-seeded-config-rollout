import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';

/** 计算文件内容的 sha256（hex） */
export function sha256File(path: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const hash = createHash('sha256');
    const stream = createReadStream(path);
    stream.on('error', reject);
    stream.on('data', (chunk) => hash.update(chunk));
    stream.on('end', () => resolve(hash.digest('hex')));
  });
}

export function sha256Buffer(buf: Buffer): string {
  return createHash('sha256').update(buf).digest('hex');
}

export function nowIso(): string {
  return new Date().toISOString();
}

/** 携带 HTTP 状态码的错误：Router 会按 status 返回，而不是一律 500 */
export function httpError(status: number, message: string): Error {
  return Object.assign(new Error(message), { status });
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export interface ParsedArgs {
  [key: string]: string | boolean | string[];
  _: string[];
}

/** 极简命令行参数解析：--port=8101 / --port 8101，布尔标志 --flag；位置参数收集到 _ */
export function parseArgs(argv: string[]): ParsedArgs {
  const out: ParsedArgs = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i] ?? '';
    if (!token.startsWith('--')) {
      out._.push(token);
      continue;
    }
    const eq = token.indexOf('=');
    if (eq >= 0) {
      out[token.slice(2, eq)] = token.slice(eq + 1);
    } else {
      const next = argv[i + 1];
      if (next !== undefined && !next.startsWith('--')) {
        out[token.slice(2)] = next;
        i++;
      } else {
        out[token.slice(2)] = true;
      }
    }
  }
  return out;
}

/** 带时间戳的行日志（写到 stderr，不干扰 HTTP/演示的 stdout 结果） */
export function log(component: string, message: string): void {
  process.stderr.write(
    `${new Date().toISOString().slice(11, 23)} [${component}] ${message}\n`,
  );
}
