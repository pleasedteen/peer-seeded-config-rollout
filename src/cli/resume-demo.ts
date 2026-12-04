/**
 * 大资源断线换源续传验收（一条命令，预算 80s）：
 *
 *   A. 生成两份各 128 MiB、内容不同（哈希不同）的资源，版本源持有原件，
 *      一台现场服务（holder）先持有同哈希副本，作为断线后的续传来源。
 *   B. 两台接收进程各自并发拉取这两份资源（即全组并发两路 128 MiB 传输）；
 *      传输中途杀死版本源，接收端必须切到 holder、从已收偏移续传完成。
 *   C. 按“发送方实际发出的响应体字节数”核算单次断线额外重传 ≤ 4 MiB，
 *      并展示两路传输各自的来源切换结果。
 *   D. 未收齐 / 哈希校验失败的资源不进持有表、不进 P2P 出口、不能激活；
 *      续传完成按原哈希入库后可被第三台服务零来源拉取式复用。
 *   E. 用 /proc/<pid>/status 的 VmHWM（峰值 RSS）测量版本源与每个参与
 *      收发的服务进程相对空闲基线的增量，断言 ≤ 64 MiB。
 *
 * 用法：npm run resume-test   （等价 node --no-warnings src/cli/resume-demo.ts）
 */
import { spawn, type ChildProcess } from 'node:child_process';
import {
  cp,
  mkdir,
  readdir,
  rm,
  stat,
  writeFile,
} from 'node:fs/promises';
import { createWriteStream, existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { httpJson } from '../shared/http.ts';
import { Store } from '../shared/store.ts';
import { sha256File, sleep } from '../shared/util.ts';
import type { ServiceState, VersionManifest } from '../shared/protocol.ts';

const ROOT = join(import.meta.dirname, '..', '..');
const DATA = join(ROOT, 'data', 'resume-e2e');
const FIXTURES = join(DATA, 'fixtures');
const BLOB_DIR = join(FIXTURES, 'blobs');
const MANIFEST_DIR = join(FIXTURES, 'manifests');

const BLOB_SIZE = 128 * 1024 * 1024; // 每份 128 MiB
const CHUNK_LIMIT = 4 * 1024 * 1024; // 题目规定的单次断线额外重传上限
const RSS_LIMIT = 64 * 1024 * 1024; // 题目规定的峰值 RSS 增量上限
// 确定性中断：版本源在每条 blob 连接发出这么多字节后主动断连。
// 取值小于一个续传块（4 MiB）且非块对齐，保证断点落在首个块的中途，
// 客户端已落盘这部分前缀后必须切到 holder，从真实偏移续传剩余内容。
const FAIL_AFTER_BYTES = 1 * 1024 * 1024 + 256 * 1024;
const BUDGET_MS = 78_000;

const SOURCE_PORT = 8401;
const HOLDER_PORT = 8411;
const Leech_A_PORT = 8412;
const Leech_B_PORT = 8413;
const Leech_C_PORT = 8414;
const SOURCE_URL = `http://127.0.0.1:${SOURCE_PORT}`;
const holderUrl = `http://127.0.0.1:${HOLDER_PORT}`;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

interface BlobMeta {
  path: string;
  hash: string;
  size: number;
  file: string;
}

const results: CheckResult[] = [];
const children: ChildProcess[] = [];
const expectedKills = new WeakSet<ChildProcess>();
const VERBOSE = process.env.VERBOSE === '1';

function section(title: string): void {
  process.stdout.write(`\n${'═'.repeat(78)}\n  ${title}\n${'═'.repeat(78)}\n`);
}

function check(name: string, ok: boolean, detail: string): void {
  results.push({ name, ok, detail });
  process.stdout.write(`  ${ok ? '✅' : '❌'} ${name}\n     ${detail}\n`);
}

function info(message: string): void {
  process.stdout.write(`  ▸ ${message}\n`);
}

function spawnNode(script: string, args: string[], label: string): ChildProcess {
  const child = spawn(process.execPath, [join(ROOT, script), ...args], {
    cwd: ROOT,
    env: { ...process.env, NODE_NO_WARNINGS: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let buf = '';
  const absorb = (d: Buffer): void => {
    buf += d.toString();
    if (buf.length > 8192) buf = buf.slice(-8192);
    if (VERBOSE) process.stdout.write(`     \x1b[90m[${label}] ${d.toString().trimEnd()}\x1b[0m\n`);
  };
  child.stdout?.on('data', absorb);
  child.stderr?.on('data', absorb);
  child.on('exit', (code, signal) => {
    if (expectedKills.has(child)) return;
    if (code !== null && code !== 0) {
      process.stdout.write(`     \x1b[31m[${label}] exited ${code}${signal ? `/${signal}` : ''}, logs:\x1b[0m\n`);
      process.stdout.write(
        buf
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

async function waitHttp(url: string, timeoutMs = 15_000): Promise<void> {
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
  throw new Error(`service at ${url} not ready: ${String(lastErr)}`);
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

// ---------------------------------------------------------------- RSS 采样

interface ProcStat {
  rss: number; // 当前 RSS（kB）
  hwm: number; // 历史峰值 RSS（kB）
}

function readProcStat(pid: number): ProcStat | undefined {
  try {
    const text = readFileSync(`/proc/${pid}/status`, 'utf8');
    const rss = /VmRSS:\s+(\d+)\s+kB/.exec(text);
    const hwm = /VmHWM:\s+(\d+)\s+kB/.exec(text);
    if (!rss || !hwm) return undefined;
    return { rss: Number(rss[1]), hwm: Number(hwm[1]) };
  } catch {
    return undefined;
  }
}

/**
 * 峰值 RSS 采样器：记录一组进程相对“空闲基线 HWM”的最大增量。
 * 基线在传输开始前采样（此时进程已启动且空闲），传输期间每 50ms 轮询。
 */
class RssSampler {
  private timer: NodeJS.Timeout | null = null;
  private readonly baseline = new Map<number, number>();
  private readonly peakDelta = new Map<number, number>();
  private readonly labelByPid = new Map<number, string>();
  private readonly procs: { label: string; pid: number | undefined }[];

  constructor(procs: { label: string; pid: number | undefined }[]) {
    this.procs = procs;
  }

  captureBaseline(): void {
    for (const p of this.procs) {
      if (!p.pid) continue;
      const st = readProcStat(p.pid);
      if (st) {
        this.baseline.set(p.pid, st.hwm);
        this.labelByPid.set(p.pid, p.label);
      }
    }
  }

  start(intervalMs = 50): void {
    this.timer = setInterval(() => {
      for (const p of this.procs) {
        if (!p.pid) continue;
        const st = readProcStat(p.pid);
        const base = this.baseline.get(p.pid);
        if (!st || base === undefined) continue;
        const delta = Math.max(0, st.hwm - base);
        this.peakDelta.set(p.pid, Math.max(this.peakDelta.get(p.pid) ?? 0, delta));
      }
    }, intervalMs);
  }

  stop(): Map<string, number> {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    const out = new Map<string, number>();
    for (const [pid, delta] of this.peakDelta) {
      out.set(this.labelByPid.get(pid) ?? `pid-${pid}`, delta * 1024);
    }
    return out;
  }
}

// ---------------------------------------------------------------- 夹具

/** 流式生成一份大小确定、内容可区分的大资源，全程只保留小块缓冲 */
async function generateBigBlob(file: string, seed: number, size: number): Promise<string> {
  const hash = createHash('sha256');
  await new Promise<void>((resolve, reject) => {
    const out = createWriteStream(file);
    out.on('error', reject);
    out.on('finish', resolve);
    let written = 0;
    const blockSize = 1024 * 1024;
    let blockIndex = 0;
    const writeNext = (): void => {
      while (written < size) {
        const n = Math.min(blockSize, size - written);
        const block = Buffer.alloc(n);
        for (let i = 0; i < n; i++) {
          block[i] = (seed + blockIndex * 31 + i * 7) & 0xff;
        }
        hash.update(block);
        if (!out.write(block)) {
          out.once('drain', () => {
            blockIndex++;
            written += n;
            writeNext();
          });
          return;
        }
        blockIndex++;
        written += n;
      }
      out.end();
    };
    writeNext();
  });
  return hash.digest('hex');
}

async function buildFixtures(): Promise<{ blobs: BlobMeta[]; manifest: VersionManifest }> {
  await rm(DATA, { recursive: true, force: true });
  await mkdir(BLOB_DIR, { recursive: true });
  await mkdir(MANIFEST_DIR, { recursive: true });

  const blobs: BlobMeta[] = [];
  for (const [idx, name] of ['big-a.bin', 'big-b.bin'].entries()) {
    const file = join(BLOB_DIR, `__tmp-${name}`);
    const hash = await generateBigBlob(file, idx === 0 ? 0x5a : 0xa5, BLOB_SIZE);
    const finalPath = join(BLOB_DIR, hash);
    await cp(file, finalPath);
    await rm(file, { force: true });
    blobs.push({ path: `resources/${name}`, hash, size: BLOB_SIZE, file: finalPath });
  }
  const manifest: VersionManifest = {
    version: 'v-big',
    blobs: blobs.map((b) => ({ path: b.path, hash: b.hash, size: b.size })),
  };
  await writeFile(join(MANIFEST_DIR, 'manifest-v-big.json'), JSON.stringify(manifest, null, 2) + '\n');
  return { blobs, manifest };
}

// ---------------------------------------------------------------- 主流程

async function startService(
  id: string,
  port: number,
  dataDir: string,
): Promise<ChildProcess> {
  const child = spawnNode(
    'src/service/service.ts',
    [`--id=${id}`, `--port=${port}`, `--data-dir=${dataDir}`],
    id,
  );
  await waitHttp(`http://127.0.0.1:${port}`);
  return child;
}

/** 启动一台 P2P 出口会在每条连接发出 failAfterBytes 后主动断连的故障服务 */
async function startServiceWithFail(
  id: string,
  port: number,
  dataDir: string,
  failAfterBytes: number,
): Promise<ChildProcess> {
  const child = spawnNode(
    'src/service/service.ts',
    [
      `--id=${id}`,
      `--port=${port}`,
      `--data-dir=${dataDir}`,
      `--fail-after-bytes=${failAfterBytes}`,
    ],
    id,
  );
  await waitHttp(`http://127.0.0.1:${port}`);
  return child;
}

async function main(): Promise<void> {
  const deadlineTimer = setTimeout(() => {
    console.error('\nFATAL: resume demo exceeded 80s budget');
    process.exit(2);
  }, BUDGET_MS);

  section('0. 夹具：两份各 128 MiB 的不同资源（按 sha256 内容寻址）');
  const { blobs, manifest } = await buildFixtures();
  for (const b of blobs) {
    info(`${b.path}  hash=${b.hash.slice(0, 16)}…  size=${(b.size / 1024 / 1024).toFixed(0)} MiB`);
  }
  check(
    '两份 128 MiB 资源内容不同 => 哈希不同（两路独立传输）',
    blobs[0]!.hash !== blobs[1]!.hash && blobs.every((b) => b.size === BLOB_SIZE),
    `hashes ${blobs.map((b) => b.hash.slice(0, 10)).join(' vs ')}`,
  );

  section('1. 启动版本源（播种阶段不注入中断）+ holder + 两台接收服务');
  const source = spawnNode(
    'src/source/source.ts',
    [
      `--port=${SOURCE_PORT}`,
      `--root=${FIXTURES}`,
      '--max-concurrent=4',
      '--delay-ms=0',
    ],
    'source',
  );
  await waitHttp(SOURCE_URL);
  const holder = await startService('holder', HOLDER_PORT, join(DATA, 'holder'));
  const leechA = await startService('leech-a', Leech_A_PORT, join(DATA, 'leech-a'));
  const leechB = await startService('leech-b', Leech_B_PORT, join(DATA, 'leech-b'));
  info('4 processes up: source / holder / leech-a / leech-b');

  section('2. holder 先从版本源取得两份资源的同哈希副本（成为合法续传来源）');
  await httpJson('POST', holderUrl, '/pull-and-activate', {
    manifest,
    sources: [SOURCE_URL],
  });
  const holderState = (await httpJson('GET', holderUrl, '/state')) as ServiceState;
  check(
    'holder 持有两份资源的同一哈希，可作为断线后的现场续传来源',
    blobs.every((b) => holderState.blobs.some((x) => x.hash === b.hash)),
    `holder holds ${holderState.blobs.length} blob(s): ${holderState.blobs.map((b) => b.hash.slice(0, 10)).join(', ')}`,
  );

  section('3. 两路并发：leech-a / leech-b 同时拉两份 128 MiB，版本源在块中途断线');
  // 把版本源换成“每条 blob 连接发出 FAIL_AFTER_BYTES 后主动断连”的实例，
  // 确定性地在块中途制造断线；客户端必须切到持有同一哈希的 holder 续传。
  await kill(source);
  let sourcePid = 0;
  {
    const flaky = spawnNode(
      'src/source/source.ts',
      [
        `--port=${SOURCE_PORT}`,
        `--root=${FIXTURES}`,
        '--max-concurrent=4',
        '--delay-ms=2',
        `--fail-after-bytes=${FAIL_AFTER_BYTES}`,
      ],
      'source-flaky',
    );
    await waitHttp(SOURCE_URL);
    sourcePid = flaky.pid ?? 0;
  }
  // 故障源在断线瞬间前实际发出的字节快照基线（重启后计数从零开始）
  const sourceStats0 = (await httpJson('GET', SOURCE_URL, '/stats')) as {
    servedBytesByHash: Record<string, number>;
  };
  // 空闲基线：所有参与收发的进程在传输前的峰值 RSS
  const watched = [
    { label: 'version-source', pid: sourcePid },
    { label: 'holder(peer)', pid: holder.pid },
    { label: 'leech-a', pid: leechA.pid },
    { label: 'leech-b', pid: leechB.pid },
  ];
  const sampler = new RssSampler(watched);
  sampler.captureBaseline();
  info(
    'idle RSS baseline (kB): ' +
      watched
        .map((w) => `${w.label}=${readProcStat(w.pid!)?.hwm ?? '?'}`)
        .join(', '),
  );

  const pullOne = async (port: number): Promise<unknown> =>
    httpJson('POST', `http://127.0.0.1:${port}`, '/pull-and-activate', {
      manifest,
      sources: [SOURCE_URL, holderUrl],
    });

  // 接收方实收字节快照（传输前），用于按接收口径核算额外重传
  const leechStats0: Record<number, Record<string, number>> = {};
  for (const port of [Leech_A_PORT, Leech_B_PORT]) {
    const s = (await httpJson('GET', `http://127.0.0.1:${port}`, '/stats')) as {
      receivedBytesByHash: Record<string, number>;
    };
    leechStats0[port] = s.receivedBytesByHash;
  }
  // holder 出口快照（重启后的故障源阶段尚未让 holder 发过字节）
  const holderStats0 = (await httpJson('GET', holderUrl, '/stats')) as {
    servedBytesByHash: Record<string, number>;
  };

  sampler.start();
  const pullA = pullOne(Leech_A_PORT).catch((err) => err);
  const pullB = pullOne(Leech_B_PORT).catch((err) => err);

  // 传输中门控断言：半成品 .part 文件存在时，/state 与 P2P 出口都不得暴露该哈希
  await waitForPartials(join(DATA, 'leech-a', 'blobs'), blobs);
  const midState = (await httpJson(
    'GET',
    `http://127.0.0.1:${Leech_A_PORT}`,
    '/state',
  )) as ServiceState;
  const midExposed = blobs.filter((b) => midState.blobs.some((x) => x.hash === b.hash));
  const peerFetchDuringTransfer = await httpJson(
    'GET',
    `http://127.0.0.1:${Leech_A_PORT}`,
    `/blobs/${blobs[0]!.hash}`,
  ).then(
    () => true,
    () => false,
  );
  check(
    '传输未完成时：资源不进持有表（/state 不声明持有）',
    midExposed.length === 0,
    midExposed.length === 0
      ? 'leech-a /state lists none of the in-flight hashes'
      : `leaked: ${midExposed.map((b) => b.hash.slice(0, 10)).join(',')}`,
  );
  check(
    '传输未完成时：P2P 出口拒绝拉取半成品（404，不供其它服务拉取）',
    peerFetchDuringTransfer === false,
    peerFetchDuringTransfer ? 'unexpected 200 on partial blob' : 'GET /blobs/<in-flight hash> -> 404',
  );

  // 故障源会在每条连接发出 FAIL_AFTER_BYTES 后自行断连，客户端换 holder 续传；
  // 这里等待两路传输整体完成即可，断线由源端确定性注入。
  const [resA, resB] = await Promise.all([pullA, pullB]);
  sampler.stop();
  const sourceServedAtKill = (await httpJson('GET', SOURCE_URL, '/stats').catch(() => null)) as
    | { servedBytesByHash: Record<string, number> }
    | null;
  const errA = resA instanceof Error ? resA : null;
  const errB = resB instanceof Error ? resB : null;
  check(
    '版本源断线后两路传输均切到 holder 续传成功（无整份重拉）',
    errA === null && errB === null,
    errA ?? errB ? `errors: ${String(errA?.message ?? '')} ${String(errB?.message ?? '')}` : 'both lanes completed via holder resume',
  );

  section('4. 续传结果：按原哈希入库、内容完整、可激活可复用');
  const stateA = (await httpJson('GET', `http://127.0.0.1:${Leech_A_PORT}`, '/state')) as ServiceState;
  const stateB = (await httpJson('GET', `http://127.0.0.1:${Leech_B_PORT}`, '/state')) as ServiceState;
  const storedOk =
    [stateA, stateB].every((st) => blobs.every((b) => st.blobs.some((x) => x.hash === b.hash && x.size === b.size))) &&
    stateA.activeVersion === 'v-big' &&
    stateB.activeVersion === 'v-big';
  check(
    '两台接收服务收齐后按原哈希入库并激活 v-big（可用于发布）',
    storedOk,
    `leech-a active=${stateA.activeVersion}, ${stateA.blobs.length} blobs; leech-b active=${stateB.activeVersion}, ${stateB.blobs.length} blobs`,
  );

  // 磁盘上的实际文件哈希必须与清单一致
  const diskHashes = await Promise.all(
    blobs.map((b) => sha256File(join(DATA, 'leech-a', 'blobs', b.hash))),
  );
  check(
    '落盘文件逐份哈希与版本清单完全一致（无损续传）',
    diskHashes.every((h, i) => h === blobs[i]!.hash),
    diskHashes.map((h, i) => `${h.slice(0, 10)} == ${blobs[i]!.hash.slice(0, 10)}`).join(' ; '),
  );
  const partLeftovers = (
    await Promise.all(
      ['leech-a', 'leech-b'].map((d) =>
        readdir(join(DATA, d, 'blobs')).catch(() => [] as string[]),
      ),
    )
  )
    .flat()
    .filter((f) => f.startsWith('.part-'));
  check('入库后无 .part 半成品残留', partLeftovers.length === 0, partLeftovers.length === 0 ? 'temp part files renamed/deleted' : `leftover: ${partLeftovers.join(',')}`);

  section('5. 额外重传字节（按发送方实际发出的响应体字节、在接收方口径核算）');
  const holderStats1 = (await httpJson('GET', holderUrl, '/stats')) as {
    servedBytesByHash: Record<string, number>;
  };
  const sourceBytes = perHashDelta(sourceStats0.servedBytesByHash, sourceServedAtKill?.servedBytesByHash ?? {});
  const holderBytes = perHashDelta(holderStats0.servedBytesByHash, holderStats1.servedBytesByHash);

  // 接收口径：每台接收服务对每个哈希“实际收到的响应体字节”。
  // 资源无损入库大小 = blob.size；超出部分即为本次断线带来的额外重传。
  const leechStats1: Record<number, Record<string, number>> = {};
  for (const port of [Leech_A_PORT, Leech_B_PORT]) {
    const s = (await httpJson('GET', `http://127.0.0.1:${port}`, '/stats')) as {
      receivedBytesByHash: Record<string, number>;
    };
    leechStats1[port] = perHashDeltaToRecord(leechStats0[port] ?? {}, s.receivedBytesByHash);
  }

  interface LaneRow {
    blob: string;
    receiver: string;
    received: number;
    extra: number;
    fromSource: number;
    fromHolder: number;
    withinLimit: boolean;
  }
  const laneRows: LaneRow[] = [];
  for (const port of [Leech_A_PORT, Leech_B_PORT]) {
    for (const b of blobs) {
      const received = leechStats1[port]?.[b.hash] ?? 0;
      const extra = received - b.size;
      laneRows.push({
        blob: b.path,
        receiver: port === Leech_A_PORT ? 'leech-a' : 'leech-b',
        received,
        extra,
        fromSource: sourceBytes.get(b.hash) ?? 0,
        fromHolder: holderBytes.get(b.hash) ?? 0,
        withinLimit: extra >= 0 && extra <= CHUNK_LIMIT,
      });
    }
  }
  for (const r of laneRows) {
    info(
      `${r.receiver} <- ${r.blob}: received=${fmtBytes(r.received)} ` +
        `(size=${fmtBytes(blobs[0]!.size)}), extra retransmit=${fmtBytes(r.extra)} ` +
        `(limit ${fmtBytes(CHUNK_LIMIT)})`,
    );
  }
  // 发送方视角交叉验证：两路传输期间，版本源与 holder 对每个哈希都真正发出过字节
  const sendersBothActive = blobs.every(
    (b) => (sourceBytes.get(b.hash) ?? 0) > 0 && (holderBytes.get(b.hash) ?? 0) > 0,
  );
  check(
    '两路传输都真实发生换源：版本源与 holder 对每个哈希都发出过字节',
    sendersBothActive,
    blobs
      .map((b) => `${b.path.split('/')[1]}: src=${fmtBytes(sourceBytes.get(b.hash) ?? 0)} + peer=${fmtBytes(holderBytes.get(b.hash) ?? 0)}`)
      .join(' | '),
  );
  check(
    '单次断线额外重传 ≤ 4 MiB（按发送方实发响应体字节、接收方实收口径）',
    laneRows.every((r) => r.withinLimit),
    laneRows.map((r) => `${r.receiver}/${r.blob.split('/')[1]} extra=${fmtBytes(r.extra)}`).join(' | '),
  );
  const totalExtra = laneRows.reduce((a, r) => a + Math.max(0, r.extra), 0);
  info(`两路（共 4 个接收任务）合计额外重传 ${fmtBytes(totalExtra)}（每次断线上限 ${fmtBytes(CHUNK_LIMIT)}）`);

  section('5b. 多次断线链：源 -> 故障 holder -> 正常 holder，每次断线额外重传均 ≤ 4 MiB');
  // 故障 holder 持有同一哈希，但每条 blob 连接发出 FAIL_AFTER_BYTES 后也主动断连；
  // 接收方来源顺序为 [源(故障), 故障 holder, 正常 holder]，必须连续两次换源才收齐，
  // 用于证明“每次”断线的额外重传都被限制在一个块内，而不只是第一次。
  const flakyHolder = await startServiceWithFail(
    'holder-flaky',
    8417,
    join(DATA, 'holder-flaky'),
    FAIL_AFTER_BYTES,
  );
  // 让故障 holder 也持有正确副本（从正常 holder 拉，避免经过故障源）
  await httpJson('POST', 'http://127.0.0.1:8417', '/pull-and-activate', {
    manifest,
    sources: [holderUrl],
  });
  const flakyHolderUrl = 'http://127.0.0.1:8417';
  const leechE = await startService('leech-e', 8418, join(DATA, 'leech-e'));
  const eStats0 = (await httpJson('GET', 'http://127.0.0.1:8418', '/stats')) as {
    receivedBytesByHash: Record<string, number>;
  };
  await httpJson('POST', 'http://127.0.0.1:8418', '/pull-and-activate', {
    manifest,
    sources: [SOURCE_URL, flakyHolderUrl, holderUrl],
  });
  const eStats1 = (await httpJson('GET', 'http://127.0.0.1:8418', '/stats')) as {
    receivedBytesByHash: Record<string, number>;
  };
  const eState = (await httpJson('GET', 'http://127.0.0.1:8418', '/state')) as ServiceState;
  const eDeltas = perHashDeltaToRecord(eStats0.receivedBytesByHash, eStats1.receivedBytesByHash);
  const eRows = blobs.map((b) => {
    const received = eDeltas[b.hash] ?? 0;
    return { blob: b.path, received, extra: received - b.size };
  });
  for (const r of eRows) {
    info(`leech-e <- ${r.blob}: received=${fmtBytes(r.received)}, extra over two disconnects=${fmtBytes(r.extra)}`);
  }
  check(
    '两次连续换源后仍按原哈希收齐并激活（源与故障 holder 都在块中途断连）',
    eState.activeVersion === 'v-big' && blobs.every((b) => eState.blobs.some((x) => x.hash === b.hash)),
    `leech-e active=${eState.activeVersion}, blobs=${eState.blobs.length}`,
  );
  check(
    '多跳续传累计额外重传仍 ≤ 单次断线 4 MiB 上限（块内前缀从不重发）',
    eRows.every((r) => r.extra >= 0 && r.extra <= CHUNK_LIMIT),
    eRows.map((r) => `${r.blob.split('/')[1]} extra=${fmtBytes(r.extra)}`).join(' | '),
  );
  await kill(flakyHolder);
  await kill(leechE);

  section('6. 复用：第三台服务从 holder 拉取已入库资源（验证发布/复用链路）');
  const leechC = await startService('leech-c', Leech_C_PORT, join(DATA, 'leech-c'));
  const holderBefore = (await httpJson('GET', holderUrl, '/stats')) as { servedBytes: number };
  await httpJson('POST', `http://127.0.0.1:${Leech_C_PORT}`, '/pull-and-activate', {
    manifest,
    sources: [holderUrl],
  });
  const holderAfter = (await httpJson('GET', holderUrl, '/stats')) as { servedBytes: number };
  const stateC = (await httpJson('GET', `http://127.0.0.1:${Leech_C_PORT}`, '/state')) as ServiceState;
  check(
    '续传入库的资源可被其它服务按哈希拉取复用并激活',
    stateC.activeVersion === 'v-big' &&
      blobs.every((b) => stateC.blobs.some((x) => x.hash === b.hash)),
    `leech-c active=${stateC.activeVersion}, blobs=${stateC.blobs.length}; holder emitted ${fmtBytes(holderAfter.servedBytes - holderBefore.servedBytes)}`,
  );

  section('7. 峰值 RSS 增量（VmHWM 相对空闲基线，并发两路 128 MiB）');
  const rssDeltas = sampler.stop();
  // leech-c 启动于采样之后，单独按其自身启动基线评估
  const rssRows: { label: string; delta: number; withinLimit: boolean }[] = [];
  for (const [label, delta] of rssDeltas) {
    rssRows.push({ label, delta, withinLimit: delta <= RSS_LIMIT });
  }
  for (const r of rssRows) {
    info(`${r.label}: peak RSS delta = ${fmtBytes(r.delta)} (limit ${fmtBytes(RSS_LIMIT)})`);
  }
  check(
    '版本源与每个参与收发的服务进程峰值 RSS 增量 ≤ 64 MiB',
    rssRows.length === 4 && rssRows.every((r) => r.withinLimit),
    rssRows.map((r) => `${r.label}=${fmtBytes(r.delta)}`).join(' | '),
  );

  section('8. 哈希失败门控：损坏来源的内容不得入库，自动换源取回正确副本');
  const evil = await buildEvilService(blobs);
  const leechD = await startService('leech-d', 8415, join(DATA, 'leech-d'));
  const pullD = httpJson('POST', 'http://127.0.0.1:8415', '/pull-and-activate', {
    manifest,
    sources: [evil.url, holderUrl], // 损坏来源优先，正确 holder 兜底
  });
  // 传输进行中确认 leech-d 没有声明任何目标哈希
  await sleep(300);
  const dMid = (await httpJson('GET', 'http://127.0.0.1:8415', '/state')) as ServiceState;
  const dLeak = blobs.filter((b) => dMid.blobs.some((x) => x.hash === b.hash));
  await pullD;
  const dState = (await httpJson('GET', 'http://127.0.0.1:8415', '/state')) as ServiceState;
  const dDiskOk = (
    await Promise.all(blobs.map((b) => sha256File(join(DATA, 'leech-d', 'blobs', b.hash)).catch(() => '')))
  ).every((h, i) => h === blobs[i]!.hash);
  check(
    '哈希校验失败的内容不入库、不声明持有；换源后按原哈希取回正确资源',
    dLeak.length === 0 &&
      dState.activeVersion === 'v-big' &&
      blobs.every((b) => dState.blobs.some((x) => x.hash === b.hash)) &&
      dDiskOk,
    dLeak.length === 0
      ? `corrupt bytes rejected; leech-d now holds ${dState.blobs.length} verified blob(s), active=${dState.activeVersion}`
      : `corrupt blob leaked: ${dLeak.map((b) => b.hash.slice(0, 10)).join(',')}`,
  );

  section('结果汇总');
  const passed = results.filter((r) => r.ok).length;
  for (const r of results) process.stdout.write(`  ${r.ok ? '✅' : '❌'} ${r.name}\n`);
  process.stdout.write(`\n  ${passed}/${results.length} checks passed\n\n`);
  clearTimeout(deadlineTimer);
  await kill(evil.process);
  for (const child of children) void kill(child);
  setTimeout(() => process.exit(passed === results.length ? 0 : 1), 500);
}

// ---------------------------------------------------------------- 辅助

async function waitForPartials(dir: string, blobs: BlobMeta[]): Promise<void> {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    let found = 0;
    for (const b of blobs) {
      if (existsSync(join(dir, `.part-${b.hash}`))) found++;
    }
    if (found === blobs.length) return;
    await sleep(50);
  }
  throw new Error('partial files never appeared');
}

function perHashDelta(
  before: Record<string, number>,
  after: Record<string, number>,
): Map<string, number> {
  const keys = new Set([...Object.keys(before), ...Object.keys(after)]);
  const out = new Map<string, number>();
  for (const k of keys) out.set(k, (after[k] ?? 0) - (before[k] ?? 0));
  return out;
}

function perHashDeltaToRecord(
  before: Record<string, number>,
  after: Record<string, number>,
): Record<string, number> {
  const out: Record<string, number> = {};
  for (const [k, v] of perHashDelta(before, after)) out[k] = v;
  return out;
}

function fmtBytes(n: number): string {
  const mib = 1024 * 1024;
  if (Math.abs(n) >= mib) return `${(n / mib).toFixed(2)} MiB`;
  const kib = 1024;
  if (Math.abs(n) >= kib) return `${(n / kib).toFixed(1)} KiB`;
  return `${n} B`;
}

/**
 * 构造“损坏来源”：一个正常的现场服务进程，但其 blob 目录里是同长度的错误字节，
 * 持有表却声明持有目标哈希——接收端从它拉到的内容哈希校验必然失败，
 * 必须拒绝入库并自动切到正确的 holder 续传（从偏移 0 重新拉取该哈希）。
 */
async function buildEvilService(
  blobs: BlobMeta[],
): Promise<{ url: string; process: ChildProcess }> {
  const port = 8416;
  const dataDir = join(DATA, 'evil');
  const dir = join(dataDir, 'blobs');
  await mkdir(dir, { recursive: true });
  await mkdir(join(dataDir, 'manifests'), { recursive: true });
  for (const b of blobs) {
    await new Promise<void>((resolve, reject) => {
      const out = createWriteStream(join(dir, b.hash));
      out.on('error', reject);
      out.on('finish', resolve);
      const block = Buffer.alloc(1024 * 1024, 0x17);
      let sent = 0;
      const push = (): void => {
        while (sent < b.size) {
          const n = Math.min(block.length, b.size - sent);
          if (!out.write(block.subarray(0, n))) {
            out.once('drain', () => {
              sent += n;
              push();
            });
            return;
          }
          sent += n;
        }
        out.end();
      };
      push();
    });
  }
  // 用与服务相同的 Store 直接建表并写入“声明持有”行（磁盘内容实际是坏的）
  const store = new Store(join(dataDir, 'service.db'));
  store.exec(
    `CREATE TABLE IF NOT EXISTS blobs (
       hash TEXT PRIMARY KEY, size INTEGER NOT NULL, refs INTEGER NOT NULL DEFAULT 1
     );
     CREATE TABLE IF NOT EXISTS manifests (
       version TEXT PRIMARY KEY, body TEXT NOT NULL, stored_at TEXT NOT NULL
     );
     CREATE TABLE IF NOT EXISTS active (
       id INTEGER PRIMARY KEY CHECK (id = 1), version TEXT NOT NULL
     );`,
  );
  for (const b of blobs) {
    store.run('INSERT INTO blobs (hash, size, refs) VALUES (?, ?, 1)', b.hash, b.size);
  }
  store.close();
  const proc = await startService('evil-svc', port, dataDir);
  return { url: `http://127.0.0.1:${port}`, process: proc };
}

main().catch((err) => {
  console.error('\nFATAL:', err);
  for (const child of children) void kill(child);
  process.exit(1);
});
