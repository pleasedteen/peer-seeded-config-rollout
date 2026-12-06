/**
 * 故障交错场景运行器（本地离线，一条命令）：
 *
 *   node --no-warnings src/cli/fault-demo.ts      （npm run faults）
 *
 * 在 80 秒内用进程内“故障注入代理”控制控制器到各服务的请求，
 * 复现并断言以下交错故障：
 *
 *   1. 单台服务请求卡住时，暂停必须在请求解除前返回；暂停只拦未放行批次，
 *      已放行批次照常完成；恢复后沿用原批次顺序。
 *   2. 版本源断开且一个旧切换请求仍卡在途时，回退仍被立即受理：
 *      可达服务各自恢复发布前实际版本；不可达服务保持待处理，发布维持
 *      “回退中”，待其恢复可达后继续回退直至完成。
 *   3. 控制器与服务各自用原数据重启后，迟到投递或重送的旧切换都被服务端
 *      栅栏拒绝，无法覆盖已确认的回退。
 *   4. 回退完成后仍可针对同一目标版本发起新发布，并继续按批次切换。
 *
 * 所有“实际生效版本”核对都通过直连真实服务端口读取（绕过故障代理），
 * 结果以表格打印；故障注入的每一次卡住/投递/重送都记录在可读日志中。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import {
  createServer,
  request as httpRequest,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from 'node:http';
import { rm, readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { httpJson, listen } from '../shared/http.ts';
import { sleep } from '../shared/util.ts';
import type {
  ReleaseProgress,
  ServiceState,
  VersionManifest,
} from '../shared/protocol.ts';

const ROOT = join(import.meta.dirname, '..', '..');
const DATA = join(ROOT, 'data', 'fault');
const CONTROLLER_URL = 'http://127.0.0.1:8080';
const SOURCE_URL = 'http://127.0.0.1:8101';
const TICK_MS = 150;
const STEP_TIMEOUT_MS = 25_000;
/** “请求仍卡住时接口必须尽快返回”的断言上限 */
const FAST_MS = 1_500;

const SERVICE_IDS = ['svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5'] as const;
const realPort = (id: string): number => 8200 + Number(id.split('-')[1]);
const proxyPort = (id: string): number => 8300 + Number(id.split('-')[1]);
const realUrl = (id: string): string => `http://127.0.0.1:${realPort(id)}`;

// ----------------------------------------------------------------------------
// 结果、日志与断言
// ----------------------------------------------------------------------------
interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

const results: CheckResult[] = [];
const t0 = Date.now();
const elapsed = (): string => ((Date.now() - t0) / 1000).toFixed(2);

function section(title: string): void {
  process.stdout.write(`\n${'═'.repeat(80)}\n  ${title}\n${'═'.repeat(80)}\n`);
}

/** 故障注入与场景日志（带相对时间，便于阅读交错顺序） */
function faultLog(message: string): void {
  process.stdout.write(`  [${elapsed().padStart(6)}s] \x1b[33m⚡ ${message}\x1b[0m\n`);
}

function info(message: string): void {
  process.stdout.write(`  ▸ ${message}\n`);
}

function check(name: string, ok: boolean, detail: string): void {
  results.push({ name, ok, detail });
  process.stdout.write(`  ${ok ? '✅' : '❌'} ${name}\n     ${detail}\n`);
}

function timed<T>(fn: () => Promise<T>): Promise<{ value: T; ms: number }> {
  const start = Date.now();
  return fn().then((value) => ({ value, ms: Date.now() - start }));
}

async function waitFor(
  description: string,
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = STEP_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      if (await predicate()) return;
    } catch (err) {
      lastErr = err;
    }
    await sleep(TICK_MS);
  }
  throw new Error(`timeout waiting for: ${description}${lastErr ? ` (${String(lastErr)})` : ''}`);
}

async function getProgress(id: number): Promise<ReleaseProgress> {
  return (await httpJson('GET', CONTROLLER_URL, `/releases/${id}`)) as ReleaseProgress;
}

interface Truth {
  reachable: boolean;
  activeVersion: string | null;
  configVersion: string | null;
  fence: number | null;
}

/** 直连真实服务端口读取实际生效版本（不经过故障代理） */
async function truth(id: string): Promise<Truth> {
  try {
    const state = (await httpJson('GET', realUrl(id), '/state')) as ServiceState;
    let configVersion: string | null = null;
    try {
      configVersion = ((await httpJson('GET', realUrl(id), '/config')) as { version: string }).version;
    } catch {
      configVersion = null;
    }
    return { reachable: true, activeVersion: state.activeVersion, configVersion, fence: state.fence };
  } catch {
    return { reachable: false, activeVersion: null, configVersion: null, fence: null };
  }
}

async function truthAll(): Promise<Map<string, Truth>> {
  const out = new Map<string, Truth>();
  await Promise.all(
    SERVICE_IDS.map(async (id) => {
      out.set(id, await truth(id));
    }),
  );
  return out;
}

/** 打印“直接读取的实际生效版本核对结果”表 */
async function printTruthTable(label: string): Promise<Map<string, Truth>> {
  const all = await truthAll();
  process.stdout.write(`\n  ── 实际生效版本核对（直连真实端口：${label}）──\n`);
  process.stdout.write('     service  实际版本  /config    fence    状态\n');
  for (const id of SERVICE_IDS) {
    const t = all.get(id)!;
    process.stdout.write(
      `     ${id.padEnd(8)} ${String(t.activeVersion ?? '∅').padEnd(9)} ` +
        `${String(t.configVersion ?? '∅').padEnd(10)} ${String(t.fence ?? '∅').padEnd(8)} ` +
        `${t.reachable ? 'reachable' : 'UNREACHABLE'}\n`,
    );
  }
  process.stdout.write('\n');
  return all;
}

// ----------------------------------------------------------------------------
// 故障注入代理：控制器 -> 服务请求可被精确卡住、解除、迟到投递
// ----------------------------------------------------------------------------
interface HeldRequest {
  label: string;
  method: string;
  url: string;
  headers: IncomingMessage['headers'];
  body: Buffer;
  res?: ServerResponse;
}

interface ProxyControl {
  holdPathPrefix: string | null;
  holdSwitchOnly?: boolean;
  held: HeldRequest[];
  heldLogCount?: number;
}

interface RawResult {
  status: number;
  body: any;
}

class FaultProxy {
  private controls = new Map<string, ProxyControl>();
  private servers: Server[] = [];

  constructor() {
    for (const id of SERVICE_IDS) this.controls.set(id, { holdPathPrefix: null, held: [] });
  }

  async start(): Promise<void> {
    for (const id of SERVICE_IDS) {
      const server = createServer((req, res) => void this.handle(id, req, res));
      await listen(server, proxyPort(id));
      this.servers.push(server);
    }
  }

  async stop(): Promise<void> {
    await Promise.all(this.servers.map((s) => new Promise<void>((r) => s.close(() => r()))));
  }

  private control(id: string): ProxyControl {
    const c = this.controls.get(id);
    if (!c) throw new Error(`no proxy control for ${id}`);
    return c;
  }

  /** 仅卡住切换请求（/state 等探测照常转发） */
  holdSwitch(id: string, pathPrefix = '/pull-and-activate'): void {
    const c = this.control(id);
    c.holdPathPrefix = pathPrefix;
    c.holdSwitchOnly = true;
    faultLog(`注入故障：${id} 的代理开始卡住 ${pathPrefix} 请求（/state 探测照常转发）`);
  }

  /** 整台服务卡住（所有请求都不返回） */
  holdAll(id: string): void {
    const c = this.control(id);
    c.holdPathPrefix = '/';
    c.holdSwitchOnly = false;
    faultLog(`注入故障：${id} 的代理开始卡住所有请求（整台服务看似卡住）`);
  }

  heldCount(id: string): number {
    return this.control(id).held.length;
  }

  /** 取第 n 个被截获请求的原始请求体（用于事后再重送） */
  heldBody(id: string, index = 0): Buffer | undefined {
    const h = this.control(id).held[index];
    return h ? Buffer.from(h.body) : undefined;
  }

  /** 第一个匹配子串的被截获请求下标；没有则返回 0 */
  findHeldIndex(id: string, substring: string): number {
    const idx = this.control(id).held.findIndex((h) => h.label.includes(substring));
    return idx >= 0 ? idx : 0;
  }

  /** 被截获请求中匹配某子串的数量 */
  heldMatching(id: string, substring: string): number {
    return this.control(id).held.filter((h) => h.label.includes(substring)).length;
  }

  /** 日志节流：同一类路径只详记前 3 次，其余合并计数 */
  private logHeld(c: ProxyControl, id: string, label: string): void {
    c.heldLogCount = (c.heldLogCount ?? 0) + 1;
    if (c.heldLogCount <= 3) {
      faultLog(`${id} 代理截获并卡住 ${label}（累计 ${c.heldLogCount} 个）`);
    } else if (c.heldLogCount % 10 === 0) {
      faultLog(`${id} 代理继续卡住请求（累计 ${c.heldLogCount} 个，只记录每 10 个一次）`);
    }
  }

  /** 解除卡住并“迟到投递”全部已截获请求 */
  release(id: string): number {
    const c = this.control(id);
    c.holdPathPrefix = null;
    const held = c.held.splice(0);
    if (held.length === 0) {
      faultLog(`${id} 代理解除卡住（没有截获到请求）`);
      return 0;
    }
    faultLog(`${id} 代理解除卡住，迟到投递 ${held.length} 个已截获请求`);
    for (const h of held) this.forward(id, h, h.res);
    return held.length;
  }

  /**
   * 通过代理向服务发请求。若路径被卡住，则请求会被截获：
   * 返回的 Promise 一直挂起，直到 release 后才拿到真实响应。
   */
  sendViaProxy(id: string, path: string, body: unknown): Promise<RawResult> {
    return new Promise((resolve, reject) => {
      const payload = Buffer.from(JSON.stringify(body));
      const req = httpRequest(
        {
          hostname: '127.0.0.1',
          port: proxyPort(id),
          path,
          method: 'POST',
          headers: { 'content-type': 'application/json', 'content-length': payload.length },
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on('data', (d) => chunks.push(d as Buffer));
          res.on('end', () => resolve(this.rawResult(res.statusCode ?? 0, Buffer.concat(chunks).toString('utf8'))));
        },
      );
      req.on('error', reject);
      req.end(payload);
    });
  }

  /** 重送：把一份请求体原样投递到服务真实端口（用于验证旧切换被栅栏拒绝） */
  deliverRaw(id: string, method: string, url: string, body: Buffer): Promise<RawResult> {
    return new Promise((resolve, reject) => {
      const req = httpRequest(
        {
          hostname: '127.0.0.1',
          port: realPort(id),
          path: url,
          method,
          headers: { 'content-type': 'application/json', 'content-length': body.length },
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on('data', (d) => chunks.push(d as Buffer));
          res.on('end', () => resolve(this.rawResult(res.statusCode ?? 0, Buffer.concat(chunks).toString('utf8'))));
        },
      );
      req.on('error', reject);
      req.end(body);
    });
  }

  private rawResult(status: number, text: string): RawResult {
    let body: any = text;
    try {
      body = JSON.parse(text);
    } catch {
      /* keep text */
    }
    return { status, body };
  }

  private async handle(id: string, req: IncomingMessage, res: ServerResponse): Promise<void> {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const body = Buffer.concat(chunks);
    const path = (req.url ?? '/').split('?')[0] ?? '/';
    const c = this.control(id);
    if (c.holdPathPrefix && path.startsWith(c.holdPathPrefix)) {
      const entry: HeldRequest = {
        label: `${req.method} ${path}`,
        method: req.method ?? 'GET',
        url: req.url ?? '/',
        headers: req.headers,
        body,
        res,
      };
      c.held.push(entry);
      this.logHeld(c, id, entry.label);
      return; // 故意 hang：不转发、不响应
    }
    this.forward(id, { method: req.method ?? 'GET', url: req.url ?? '/', headers: req.headers, body }, res);
  }

  private forward(
    id: string,
    h: Pick<HeldRequest, 'method' | 'url' | 'headers' | 'body'>,
    res?: ServerResponse,
  ): void {
    const upstream = httpRequest(
      { hostname: '127.0.0.1', port: realPort(id), path: h.url, method: h.method, headers: h.headers },
      (upRes) => {
        if (!res) return;
        res.writeHead(upRes.statusCode ?? 502, upRes.headers);
        upRes.pipe(res);
      },
    );
    upstream.on('error', (err) => {
      if (res && !res.headersSent) {
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: `proxy upstream failed: ${err.message}` }));
      } else if (!res) {
        faultLog(`${id} 迟到投递失败：${err.message}`);
      }
    });
    upstream.end(h.body);
  }
}

// ----------------------------------------------------------------------------
// 子进程管理
// ----------------------------------------------------------------------------
const children: ChildProcess[] = [];
const expectedKills = new WeakSet<ChildProcess>();
const childLogs = new Map<ChildProcess, { label: string; buf: string }>();
const VERBOSE = process.env.VERBOSE === '1';

function spawnNode(script: string, args: string[], label: string): ChildProcess {
  const child = spawn(process.execPath, [join(ROOT, script), ...args], {
    cwd: ROOT,
    env: {
      ...process.env,
      NODE_NO_WARNINGS: '1',
      RELEASE_TICK_MS: String(TICK_MS),
      // 控制器/服务用原数据重启后，旧请求可能迟到很久；超时放长但仍有限
      RELEASE_HTTP_TIMEOUT_MS: '2500',
      RELEASE_PROBE_TIMEOUT_MS: '700',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const entry = { label, buf: '' };
  childLogs.set(child, entry);
  const absorb = (d: Buffer): void => {
    entry.buf += d.toString();
    if (entry.buf.length > 16_384) entry.buf = entry.buf.slice(-16_384);
    if (VERBOSE) process.stdout.write(`     \x1b[90m[${label}] ${d.toString().trimEnd()}\x1b[0m\n`);
  };
  child.stdout?.on('data', absorb);
  child.stderr?.on('data', absorb);
  child.on('exit', (code, signal) => {
    if (expectedKills.has(child)) return;
    if (code !== null && code !== 0) {
      process.stdout.write(`     \x1b[31m[${label}] exited ${code}${signal ? `/${signal}` : ''}, last logs:\x1b[0m\n`);
      process.stdout.write(
        entry.buf
          .split('\n')
          .filter(Boolean)
          .slice(-12)
          .map((l) => `       \x1b[90m${l}\x1b[0m`)
          .join('\n') + '\n',
      );
    }
  });
  children.push(child);
  return child;
}

async function waitHttp(url: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      await httpJson('GET', url, '/healthz');
      return;
    } catch (err) {
      lastErr = err;
      await sleep(100);
    }
  }
  throw new Error(`service at ${url} did not become ready: ${String(lastErr)}`);
}

function kill(child: ChildProcess | undefined): Promise<void> {
  return new Promise((resolve) => {
    if (!child || child.killed) return resolve();
    expectedKills.add(child);
    child.once('exit', () => resolve());
    child.kill('SIGTERM');
    setTimeout(() => {
      if (!child.killed) child.kill('SIGKILL');
    }, 3000);
  });
}

async function waitDown(url: string, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      await httpJson('GET', url, '/healthz');
    } catch {
      return;
    }
    await sleep(100);
  }
  throw new Error(`${url} did not go down`);
}

// ----------------------------------------------------------------------------
// 场景主流程
// ----------------------------------------------------------------------------
let controllerProc: ChildProcess | undefined;
let sourceProc: ChildProcess | undefined;
const serviceProcs = new Map<string, ChildProcess>();

async function startController(loadRegistry = false): Promise<void> {
  const args = [
    '--port=8080',
    '--data-dir=data/fault/controller',
    `--source=${SOURCE_URL}`,
  ];
  // 首次启动从文件载入真实服务地址，随后立刻被代理注册表覆盖；
  // 重启时不带 --registry，避免把库里的代理地址重新覆盖回真实地址。
  if (loadRegistry) args.push('--registry=config/services.json');
  controllerProc = spawnNode('src/cli/controller.ts', args, 'controller');
  await waitHttp(CONTROLLER_URL);
}

async function startSource(): Promise<void> {
  sourceProc = spawnNode(
    'src/source/source.ts',
    ['--port=8101', '--root=config/versions', '--max-concurrent=1', '--delay-ms=120'],
    'source',
  );
  await waitHttp(SOURCE_URL);
}

async function startService(id: string): Promise<void> {
  const proc = spawnNode(
    'src/service/service.ts',
    [`--id=${id}`, `--port=${realPort(id)}`, `--data-dir=data/fault/${id}`],
    id,
  );
  serviceProcs.set(id, proc);
  await waitHttp(realUrl(id));
}

/** 用代理地址注册控制器（控制器所有到服务的请求都经过故障代理） */
async function registerProxyRegistry(): Promise<void> {
  const entries = SERVICE_IDS.map((id) => ({ id, baseUrl: `http://127.0.0.1:${proxyPort(id)}` }));
  await httpJson('POST', CONTROLLER_URL, '/registry', entries);
  const confirm = (await httpJson('GET', CONTROLLER_URL, '/registry')) as {
    services: { id: string; baseUrl: string }[];
  };
  if (!confirm.services.every((s) => s.baseUrl.includes(String(proxyPort(s.id))))) {
    throw new Error('controller registry does not point at fault proxies');
  }
  info(`控制器注册表指向故障代理：${confirm.services.map((s) => `${s.id}→:${proxyPort(s.id)}`).join(', ')}`);
}

async function main(): Promise<void> {
  const overallDeadline = setTimeout(() => {
    console.error('\nFATAL: fault demo exceeded 80s budget');
    process.exit(2);
  }, 80_000);

  if (existsSync(DATA)) await rm(DATA, { recursive: true, force: true });

  section('0. 启动现场：版本源 + 5 台服务 + 故障代理 + 控制器');
  await startSource();
  for (const id of SERVICE_IDS) await startService(id);
  const proxy = new FaultProxy();
  await proxy.start();
  await startController(true);
  info('7 台进程 + 5 个故障注入代理已就绪');

  // 播种：直接直连服务（不经代理），让各服务处于 v1/v2 混合
  spawnNode('src/cli/seed.ts', [`--source=${SOURCE_URL}`, '--services=config/services.json'], 'seed');
  await waitFor('seeding complete', async () => {
    const versions = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
    return versions.services.every((s: any) => s.activeVersion !== null);
  });
  await registerProxyRegistry();
  const baseline = await printTruthTable('发布前基线（播种后）');
  const baselineVersions = new Map(SERVICE_IDS.map((id) => [id, baseline.get(id)!.activeVersion]));
  check(
    '发布前基线：各服务实际版本为 v1/v2 混合',
    [...baselineVersions.values()].some((v) => v === 'v1') &&
      [...baselineVersions.values()].some((v) => v === 'v2'),
    SERVICE_IDS.map((id) => `${id}=${baselineVersions.get(id)}`).join(', '),
  );

  const plan = JSON.parse(await readFile(join(ROOT, 'config/release-plan.json'), 'utf8')) as {
    targetVersion: string;
    batchOrder: { batch: string; serviceIds: string[] }[];
  };
  const v3Manifest = (await httpJson('GET', SOURCE_URL, '/manifests/v3')) as VersionManifest;

  // ==========================================================================
  section('1. 单台服务请求卡住：暂停在请求解除前返回；已放行批次可完成');
  // ==========================================================================
  const created = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: plan.targetVersion,
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid1 = created.releaseId;
  info(`release #${rid1} 创建（目标 ${plan.targetVersion}，批次 ${plan.batchOrder.map((b) => b.batch).join(' -> ')}）`);

  // 让整台 svc-2 卡住（代理截获它所有请求）：控制器调用它的状态/切换都会 hang，
  // 只能靠自身超时脱身。与此同时 svc-2 上有一个被截获的切换请求。
  proxy.holdAll('svc-2');
  await waitFor('svc-2 request gets stuck', () => proxy.heldCount('svc-2') >= 1);
  info(`svc-2 整台卡住：已截获 ${proxy.heldCount('svc-2')} 个请求（/state 与 /pull-and-activate 都会被 hang）`);

  // 在请求仍卡住时发暂停：必须很快返回，且只影响“未放行批次”
  await waitFor('batch-1 admitted', async () => (await getProgress(rid1)).batches[0]!.admitted);
  const pause = await timed(() => httpJson('POST', CONTROLLER_URL, `/releases/${rid1}/pause`));
  check(
    '暂停在卡住的请求解除前返回',
    pause.ms < FAST_MS && (pause.value as ReleaseProgress).paused === true,
    `POST /pause 用时 ${pause.ms}ms（svc-2 整台仍卡住，held=${proxy.heldCount('svc-2')}），paused=${(pause.value as any).paused}`,
  );
  const pausedProgress = pause.value as ReleaseProgress;
  check(
    '暂停只拦未放行批次：batch-2/batch-3 未被放行',
    pausedProgress.batches[1]!.status === 'WAITING' &&
      pausedProgress.batches[2]!.status === 'WAITING' &&
      !pausedProgress.batches[1]!.admitted &&
      !pausedProgress.batches[2]!.admitted,
    `batch-2=${pausedProgress.batches[1]!.status}, batch-3=${pausedProgress.batches[2]!.status}`,
  );

  // 解除卡住：已放行的 batch-1 应照常完成（svc-1 与 svc-2 都切到 v3）
  const released = proxy.release('svc-2');
  info(`svc-2 代理解除，迟到投递 ${released} 个请求；观察已放行首批在暂停下是否照常完成`);
  await waitFor('batch-1 effective while paused', async () => {
    const p = await getProgress(rid1);
    return p.batches[0]!.status === 'EFFECTIVE';
  });
  const afterBatch1 = await getProgress(rid1);
  const pausedTruth = await printTruthTable('暂停中，首批完成后');
  check(
    '已放行批次在暂停期间照常完成（svc-1/svc-2 均为 v3）',
    afterBatch1.batches[0]!.status === 'EFFECTIVE' &&
      pausedTruth.get('svc-1')!.activeVersion === 'v3' &&
      pausedTruth.get('svc-2')!.activeVersion === 'v3' &&
      afterBatch1.batches[1]!.status === 'WAITING',
    `batch-1=${afterBatch1.batches[0]!.status}, svc-1=${pausedTruth.get('svc-1')!.activeVersion}, svc-2=${pausedTruth.get('svc-2')!.activeVersion}, batch-2=${afterBatch1.batches[1]!.status}`,
  );

  // 恢复：后续批次沿用原批次顺序推进
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid1}/resume`);
  info('恢复发布，期望按原顺序 batch-2 -> batch-3 推进');
  await waitFor('release #1 completes', async () => (await getProgress(rid1)).status === 'COMPLETE');
  const p1 = await getProgress(rid1);
  const events1 = p1.events;
  const idxEffect2 = events1.findIndex((e) => e.type === 'BATCH_EFFECTIVE' && e.message.includes('batch-2'));
  const idxAdmit3 = events1.findIndex((e) => e.type === 'BATCH_ADMITTED' && e.message.includes('batch-3'));
  const admitCount = events1.filter((e) => e.type === 'BATCH_ADMITTED').length;
  check(
    '恢复后沿用原批次顺序：batch-3 只在 batch-2 生效后才被放行',
    idxEffect2 >= 0 && idxAdmit3 >= 0 && idxEffect2 < idxAdmit3,
    `event #${idxEffect2} BATCH_EFFECTIVE(batch-2) < event #${idxAdmit3} BATCH_ADMITTED(batch-3)`,
  );
  check(
    '发布 #1 全批次完成（三批各被放行一次，顺序不变）',
    admitCount === 3 && p1.batches.every((b) => b.status === 'EFFECTIVE'),
    `BATCH_ADMITTED × ${admitCount}；顺序 batch-1 -> batch-2 -> batch-3`,
  );

  // 场景 2 需要回到发布前的混合基线：先回退 #1（版本源仍在线，速度更快）
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid1}/rollback`);
  await waitFor('release #1 rolled back to mixed baseline', async () =>
    (await getProgress(rid1)).status === 'ROLLED_BACK',
  );
  const restored = await printTruthTable('回退 #1 后（场景 2 的新基线）');
  check(
    '场景 2 前基线恢复：回到 v1/v2 混合版本',
    SERVICE_IDS.every((id) => restored.get(id)!.activeVersion === baselineVersions.get(id)),
    SERVICE_IDS.map((id) => `${id}=${restored.get(id)!.activeVersion}`).join(', '),
  );

  // ==========================================================================
  section('2. 版本源断开 + 旧切换请求仍卡住：回退立即受理，部分服务待处理');
  // ==========================================================================
  // 新发布 #2：目标同为 v3，基线是刚才回退恢复的 v1/v2 混合。
  // 在创建前先让 svc-2 的代理卡住切换请求：首批放行后 svc-1 会切到 v3，
  // 而 svc-2 的旧切换请求会一直卡在代理里，形成“旧切换仍在途”。
  proxy.holdSwitch('svc-2', '/pull-and-activate');
  const created2 = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: 'v3',
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid2 = created2.releaseId;
  info(`release #${rid2} 创建（同为 v3；用于“旧切换在途时回退”）`);
  await waitFor('svc-2 old switch stuck for release #2', () =>
    proxy.heldMatching('svc-2', '/pull-and-activate') >= 1,
  );
  faultLog(`svc-2 的旧切换请求已卡住（held=${proxy.heldCount('svc-2')}），先让同批 svc-1 完成切换`);
  await waitFor('svc-1 switched to v3 while svc-2 request still stuck', async () => {
    const t = await truth('svc-1');
    return t.activeVersion === 'v3' && proxy.heldMatching('svc-2', '/pull-and-activate') >= 1;
  });
  info(`svc-1=${(await truth('svc-1')).activeVersion}（已推进），svc-2 旧切换仍卡住`);

  // 抓取真实被截获的切换请求（含发布栅栏）用于事后重送
  const staleIndex = proxy.findHeldIndex('svc-2', '/pull-and-activate');
  const staleSwitchBody = proxy.heldBody('svc-2', staleIndex);
  if (!staleSwitchBody) throw new Error('expected a held stale switch request body');
  const staleFence = (JSON.parse(staleSwitchBody.toString()) as { fence?: number }).fence;
  const oldFence = staleFence ?? 0;
  info(`已保存被截获的真实旧切换请求体（${staleSwitchBody.length} B，fence=${staleFence}）`);

  // 让 svc-5（batch-3）暂时不可达：直接 kill 进程，稍后原数据重启
  faultLog('注入故障：kill svc-5（模拟不可达服务；后续用原数据重启恢复）');
  await kill(serviceProcs.get('svc-5'));
  await waitDown(realUrl('svc-5'));

  // 断开版本源
  faultLog('注入故障：kill 版本源进程（模拟版本源断开）');
  await kill(sourceProc);
  sourceProc = undefined;
  await waitFor('controller sees source offline', async () =>
    ((await httpJson('GET', CONTROLLER_URL, '/healthz')) as any).sourceOnline === false,
  );

  // 旧切换仍卡住时，发起回退：必须在“请求解除前”被受理
  const rollback = await timed(() => httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/rollback`));
  check(
    '版本源断开且旧切换请求仍卡住时，回退仍被受理',
    rollback.ms < FAST_MS && (rollback.value as ReleaseProgress).status === 'ROLLING_BACK',
    `POST /rollback 用时 ${rollback.ms}ms，status=${(rollback.value as any).status}，sourceOnline=false，svc-2 held=${proxy.heldCount('svc-2')}`,
  );
  info('回退已受理；等待可达服务逐个恢复发布前版本（svc-1/svc-3/svc-4/svc-2，svc-5 不可达应保持待处理）');
  await waitFor('reachable services rolled back while svc-5 unreachable', async () => {
    const p = await getProgress(rid2);
    const pending = p.batches.flatMap((b) => b.services).filter((s) => s.serviceId !== 'svc-5');
    return pending.every((s) => s.status === 'ROLLED_BACK');
  });
  const midRollback = await getProgress(rid2);
  const midTruth = await printTruthTable('回退中（svc-5 不可达）');
  const svc5Entry = midRollback.batches.flatMap((b) => b.services).find((s) => s.serviceId === 'svc-5')!;
  check(
    '可达服务各自恢复到发布前的实际版本',
    SERVICE_IDS.filter((id) => id !== 'svc-5').every(
      (id) => midTruth.get(id)!.activeVersion === baselineVersions.get(id),
    ),
    SERVICE_IDS.filter((id) => id !== 'svc-5')
      .map((id) => `${id}: ${midTruth.get(id)!.activeVersion} (期望 ${baselineVersions.get(id)})`)
      .join(', '),
  );
  check(
    '未确认的服务保持待处理，发布维持回退中',
    svc5Entry.status === 'PENDING_ROLLBACK' &&
      midRollback.status === 'ROLLING_BACK' &&
      !midTruth.get('svc-5')!.reachable,
    `svc-5 status=${svc5Entry.status}（不可达），release status=${midRollback.status}`,
  );

  // 迟到的旧切换请求此时才投递：必须被栅栏拒绝，不能把 svc-2 拉回 v3
  // （回退已把 svc-2 的栅栏抬到 rollback_fence；被截获请求携带的是更小的发布栅栏）
  faultLog('注入故障：解除 svc-2 卡住，迟到投递回退前发出的旧切换请求');
  proxy.release('svc-2');
  await sleep(500);
  const svc2AfterLate = await truth('svc-2');
  check(
    '迟到的旧切换不能覆盖已确认的回退（svc-2 仍为发布前版本）',
    svc2AfterLate.activeVersion === baselineVersions.get('svc-2'),
    `svc-2=${svc2AfterLate.activeVersion}（期望 ${baselineVersions.get('svc-2')}），` +
      `旧请求 fence=${staleFence} < svc-2 当前 fence=${svc2AfterLate.fence}`,
  );

  // svc-5 原数据重启 → 恢复可达 → 回退继续并完成
  faultLog('注入故障恢复：svc-5 用原数据目录重启');
  await startService('svc-5');
  await waitFor('svc-5 reachable again', async () => (await truth('svc-5')).reachable);
  await waitFor('rollback continues and completes once svc-5 returns', async () =>
    (await getProgress(rid2)).status === 'ROLLED_BACK',
  );
  const finalRollbackTruth = await printTruthTable('回退完成（svc-5 恢复可达后）');
  check(
    '服务恢复可达后继续回退直至完成：五台全部回到发布前实际版本',
    SERVICE_IDS.every((id) => finalRollbackTruth.get(id)!.activeVersion === baselineVersions.get(id)),
    SERVICE_IDS.map((id) => `${id}=${finalRollbackTruth.get(id)!.activeVersion}`).join(', '),
  );
  const rollbackEvents = (await getProgress(rid2)).events;
  const pendingEvent = rollbackEvents.find((e) => e.type === 'ROLLBACK_PENDING');
  const confirmedEvent = rollbackEvents.find((e) => e.type === 'SERVICE_ROLLBACK_CONFIRMED');
  check(
    '故障注入记录可读：svc-5 先待处理、恢复后被确认',
    pendingEvent !== undefined && confirmedEvent !== undefined,
    `ROLLBACK_PENDING: ${pendingEvent?.message ?? 'missing'}; SERVICE_ROLLBACK_CONFIRMED: ${confirmedEvent?.message ?? 'missing'}`,
  );

  // ==========================================================================
  section('3. 控制器与服务各自用原数据重启：迟到/重送的旧切换都不能覆盖已确认的回退');
  // ==========================================================================
  // 用第 2 节真实截获的旧切换请求体做“重送”：它携带旧发布的栅栏。

  // 控制器重启（原数据）
  faultLog('注入故障：kill 控制器并按原数据目录重启');
  await kill(controllerProc);
  controllerProc = undefined;
  await waitDown(CONTROLLER_URL);
  await startController(false);
  const restartedProgress = await getProgress(rid2);
  check(
    '控制器重启后已确认的回退状态保持（#2 仍为 ROLLED_BACK）',
    restartedProgress.status === 'ROLLED_BACK' && restartedProgress.fence === oldFence,
    `status=${restartedProgress.status}, fence=${restartedProgress.fence}`,
  );

  // 服务重启（原数据）：svc-2 重启后再重送旧切换
  faultLog('注入故障：kill svc-2 并用原数据目录重启（栅栏持久化在本地库）');
  await kill(serviceProcs.get('svc-2'));
  await waitDown(realUrl('svc-2'));
  await startService('svc-2');
  const svc2AfterRestart = await truth('svc-2');
  info(`svc-2 重启后：active=${svc2AfterRestart.activeVersion}, 持久化 fence=${svc2AfterRestart.fence}`);

  // 重送真实截获的旧切换（携带旧栅栏，直接打到服务真实端口）
  const redelivered = await proxy.deliverRaw('svc-2', 'POST', '/pull-and-activate', staleSwitchBody);
  faultLog(
    `重送真实旧切换到 svc-2（旧请求 fence=${staleFence}，svc-2 当前 fence=${svc2AfterRestart.fence}）：` +
      `HTTP ${redelivered.status} ${JSON.stringify(redelivered.body?.error ?? redelivered.body?.ok ?? '')}`,
  );
  const afterRedeliver = await truth('svc-2');
  check(
    '服务重启后重送的旧切换被栅栏拒绝，svc-2 仍为发布前版本',
    redelivered.status === 409 &&
      redelivered.body?.fenced === true &&
      afterRedeliver.activeVersion === baselineVersions.get('svc-2'),
    `HTTP ${redelivered.status} fenced=${redelivered.body?.fenced}; svc-2=${afterRedeliver.activeVersion}（期望 ${baselineVersions.get('svc-2')}），fence=${afterRedeliver.fence}`,
  );

  // 控制器重启后，再向 svc-1 迟到投递同一份旧切换（它当前栅栏等于回退栅栏）
  const svc1After = await truth('svc-1');
  const staleToSvc1 = await proxy.deliverRaw('svc-1', 'POST', '/pull-and-activate', staleSwitchBody);
  faultLog(
    `控制器重启后向 svc-1 迟到投递同一旧切换（请求 fence=${staleFence}，svc-1 当前 fence=${svc1After.fence}）：` +
      `HTTP ${staleToSvc1.status} ${JSON.stringify(staleToSvc1.body?.error ?? staleToSvc1.body?.ok ?? '')}`,
  );
  const svc1AfterStale = await truth('svc-1');
  check(
    '控制器重启后的迟到旧切换同样不能覆盖回退（svc-1 仍为发布前版本）',
    staleToSvc1.status === 409 &&
      svc1AfterStale.activeVersion === baselineVersions.get('svc-1'),
    `HTTP ${staleToSvc1.status}; svc-1=${svc1AfterStale.activeVersion}（期望 ${baselineVersions.get('svc-1')}），fence=${svc1AfterStale.fence}`,
  );
  const restartedTruth = await printTruthTable('控制器+服务原数据重启、重送旧切换之后');
  check(
    '重启与重送之后：五台服务实际版本仍全部为发布前版本',
    SERVICE_IDS.every((id) => restartedTruth.get(id)!.activeVersion === baselineVersions.get(id)),
    SERVICE_IDS.map((id) => `${id}=${restartedTruth.get(id)!.activeVersion}`).join(', '),
  );

  // ==========================================================================
  section('4. 回退完成后：针对同一目标版本发起新发布并按批次切换');
  // ==========================================================================
  await startSource();
  await waitFor('controller sees source back online', async () =>
    ((await httpJson('GET', CONTROLLER_URL, '/healthz')) as any).sourceOnline === true,
  );
  const created3 = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: 'v3',
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid3 = created3.releaseId;
  faultLog(`回退完成后创建新发布 #${rid3}（目标 v3，与之前同目标；fence 单调递增）`);
  await waitFor('release #3 completes', async () => (await getProgress(rid3)).status === 'COMPLETE');
  const finalTruth = await printTruthTable('新发布 #3 完成后');
  check(
    '回退完成后可再次发布同一目标版本并完成',
    (await getProgress(rid3)).status === 'COMPLETE' &&
      SERVICE_IDS.every((id) => finalTruth.get(id)!.activeVersion === 'v3'),
    SERVICE_IDS.map((id) => `${id}=${finalTruth.get(id)!.activeVersion}`).join(', '),
  );
  const batches3 = (await getProgress(rid3)).batches;
  check(
    '新发布仍按批次切换（三批依次 EFFECTIVE，且栅栏大于上一发布）',
    batches3.every((b) => b.status === 'EFFECTIVE') &&
      (await getProgress(rid3)).fence > oldFence,
    batches3.map((b) => `${b.batch}=${b.status}`).join(', ') + `; fence=${(await getProgress(rid3)).fence} > 旧发布 fence=${oldFence}`,
  );

  // 最终核对：直连读取所有服务实际版本
  section('5. 结果汇总');
  await printTruthTable('最终');
  const passed = results.filter((r) => r.ok).length;
  for (const r of results) {
    process.stdout.write(`  ${r.ok ? '✅' : '❌'} ${r.name}\n`);
  }
  process.stdout.write(`\n  ${passed}/${results.length} checks passed\n\n`);

  clearTimeout(overallDeadline);
  await proxy.stop();
  for (const child of children) void kill(child);
  setTimeout(() => process.exit(passed === results.length ? 0 : 1), 500);
}

main().catch((err) => {
  console.error('\nFATAL:', err);
  for (const child of children) void kill(child);
  process.exit(1);
});
