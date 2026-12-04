/**
 * 门控语义端到端演示（一条命令，预算 80 秒，本机约 25~35 秒）。
 *
 * 在本进程拉起 1 个带宽受限的版本源 + 5 台现场服务 + 1 个发布控制器，
 * 围绕 v4（10 个资源、8 个新增 blob）的三批发布演示：
 *
 *   场景 A 慢传 + 提前备料 + 备料期读取旧版：
 *     慢链路上的后续批次在前一批生效前就开始直传备料；首批备齐即切换，
 *     此时后批仍在慢传；备料/等候期间直接读取始终返回该服务原有版本完整配置。
 *
 *   场景 B 前一批退回旧版 / 节点失联：
 *     后批切换前重新核对前一批各节点的实际版本——先制造节点失联，再制造
 *     存活节点退回旧版，后批都必须保持 READY 等待（GATE_WAIT）；故障消除、
 *     前批重新生效后，核对通过并按原顺序继续切换。
 *
 *   场景 C 暂停后控制器重启：
 *     暂停位与已放行批次全部落库；控制器被杀重启后保持暂停，已放行批次可以
 *     完成、未放行批次继续等恢复；恢复后按原顺序推进到全部 EFFECTIVE。
 *
 * 用法：npm run gate-demo   （VERBOSE=1 可看逐 blob 传输细节）
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { rm, readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { httpJson } from '../shared/http.ts';
import { sleep } from '../shared/util.ts';
import type {
  ReleaseProgress,
  ServiceState,
  VersionManifest,
} from '../shared/protocol.ts';

const ROOT = join(import.meta.dirname, '..', '..');
const DATA = join(ROOT, 'data', 'gate-demo');
const CONTROLLER_URL = 'http://127.0.0.1:8090';
const SOURCE_URL = 'http://127.0.0.1:8111';
const BASE_SERVICE_PORT = 8210; // svc-i -> 8210+i
const TICK_MS = 150;
const STEP_TIMEOUT_MS = 30_000;
const TARGET_VERSION = 'v4';

/** 慢链路参数：首批较快且并发拉取；后批串行拉取 + 每 blob 额外等待（模拟慢传） */
const FETCH_DELAY_MS: Record<string, number> = {
  'svc-1': 40,
  'svc-2': 40,
  'svc-3': 2000,
  'svc-4': 2200,
  'svc-5': 2400,
};
const FETCH_CONCURRENCY: Record<string, number> = {
  'svc-1': 0,
  'svc-2': 0,
  'svc-3': 1,
  'svc-4': 1,
  'svc-5': 1,
};

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

const results: CheckResult[] = [];
const children: ChildProcess[] = [];
const childLogs = new Map<ChildProcess, { label: string; buf: string }>();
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
  const child = spawn(
    process.execPath,
    [join(ROOT, script), ...args],
    {
      cwd: ROOT,
      env: { ...process.env, NODE_NO_WARNINGS: '1', RELEASE_TICK_MS: String(TICK_MS) },
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  );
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
          .slice(-15)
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

function serviceUrl(id: string): string {
  return `http://127.0.0.1:${BASE_SERVICE_PORT + Number(id.split('-')[1])}`;
}

async function getServiceState(id: string): Promise<ServiceState> {
  return (await httpJson('GET', serviceUrl(id), '/state')) as ServiceState;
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

/** 一行展示各批次状态与每台服务的实际版本 */
async function snapshotLine(label: string): Promise<void> {
  const versions = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as {
    services: { serviceId: string; activeVersion: string | null }[];
  };
  info(
    `${label}｜实际版本 ` +
      versions.services.map((s) => `${s.serviceId}=${s.activeVersion ?? '∅'}`).join(' '),
  );
}

async function main(): Promise<void> {
  const overallDeadline = setTimeout(() => {
    console.error('\nFATAL: gate demo exceeded 75s budget');
    process.exit(2);
  }, 75_000);

  if (existsSync(DATA)) await rm(DATA, { recursive: true, force: true });

  // ------------------------------------------------------------------
  section('0. 启动现场：带宽受限版本源 + 5 台服务（后批为慢链路）+ 控制器');
  // ------------------------------------------------------------------
  const source = spawnNode(
    'src/source/source.ts',
    // 源只做轻微节流并提供足够槽位：慢传瓶颈由慢链路服务自身的串行+延迟决定，
    // 避免慢服务长期占用源槽位反而把首批堵在队列里
    ['--port=8111', '--root=config/versions', '--max-concurrent=32', '--delay-ms=15'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  const serviceIds = ['svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5'];
  for (const id of serviceIds) {
    spawnNode(
      'src/service/service.ts',
      [
        `--id=${id}`,
        `--port=${BASE_SERVICE_PORT + Number(id.split('-')[1])}`,
        `--data-dir=data/gate-demo/${id}`,
        `--fetch-delay-ms=${FETCH_DELAY_MS[id]!}`,
        `--fetch-concurrency=${FETCH_CONCURRENCY[id]!}`,
      ],
      id,
    );
    await waitHttp(serviceUrl(id));
  }
  let controllerProc: ChildProcess | undefined = spawnNode(
    'src/cli/controller.ts',
    ['--port=8090', '--data-dir=data/gate-demo/controller', `--source=${SOURCE_URL}`, '--registry=config/gate-services.json'],
    'controller',
  );
  await waitHttp(CONTROLLER_URL);
  info('7 个进程就绪；svc-3/4/5 为慢链路（串行拉取，每 blob 额外 2.0~2.4s）');

  spawnNode('src/cli/seed.ts', [`--source=${SOURCE_URL}`, '--services=config/gate-services.json'], 'seed');
  await waitFor('seeding complete', async () => {
    const versions = await httpJson('GET', CONTROLLER_URL, '/services/active-versions');
    return (versions as any).services.every((s: any) => s.activeVersion !== null);
  });
  const initial = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  info('起始版本：' + initial.services.map((s: any) => `${s.serviceId}=${s.activeVersion}`).join(', '));

  const v4Manifest = (await httpJson('GET', SOURCE_URL, `/manifests/${TARGET_VERSION}`)) as VersionManifest;
  const v4Hashes = new Set(v4Manifest.blobs.map((b) => b.hash));

  // ------------------------------------------------------------------
  section('1. 创建 v4 三批发布：慢传中提前备料，备料期读取仍是旧版完整配置');
  // ------------------------------------------------------------------
  const plan = JSON.parse(await readFile(join(ROOT, 'config/gate-plan.json'), 'utf8')) as {
    targetVersion: string;
    batchOrder: { batch: string; serviceIds: string[] }[];
  };
  const created = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: plan.targetVersion,
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const releaseId = created.releaseId;
  info(`release #${releaseId} created（目标 ${TARGET_VERSION}，batch-1 -> batch-2 -> batch-3）`);

  const pendingIds = ['svc-3', 'svc-4', 'svc-5'];
  const expectedOld = new Map(
    pendingIds.map((id) => [
      id,
      initial.services.find((s: any) => s.serviceId === id)!.activeVersion ?? null,
    ]),
  );

  // 首批放行落库（admitted 与 PREPARING 在同一条事务 UPDATE 里提交）后再暂停，
  // 并多等一个编排周期，避免暂停请求与放行决定落在同一个 tick 产生竞态；
  // 暂停只挡“新批次放行”，已放行的 batch-1 仍可备料并切换
  await waitFor('batch-1 admitted before pausing', async () => {
    const p = await getProgress(releaseId);
    return p.batches[0]!.admitted && p.batches[0]!.status === 'PREPARING';
  });
  await sleep(TICK_MS * 2);

  // 断言 1a：放行瞬间后批已经开始直传备料（慢链路上首批生效必然更晚，先抓住慢传中途状态）
  await waitFor('pending batches start staging before first batch is effective', async () => {
    const states = await Promise.all(pendingIds.map((id) => getServiceState(id)));
    return states.some((st) => [...v4Hashes].some((h) => st.blobs.some((b) => b.hash === h)));
  });
  const midStagingStates = await Promise.all(pendingIds.map((id) => getServiceState(id)));
  const midStaging = midStagingStates.map((st, i) => ({
    id: pendingIds[i]!,
    held: st.blobs.length,
    active: st.activeVersion,
    partial: ![...v4Hashes].every((h) => st.blobs.some((b) => b.hash === h)),
  }));
  check(
    '后续批次在前批生效前已通过现场服务/版本源直传备料（慢传进行中，仅持有部分 v4 资源）',
    midStaging.some((m) => m.partial),
    midStaging.map((m) => `${m.id} 持有 ${m.held} blob、active=${m.active}`).join('；'),
  );

  await httpJson('POST', CONTROLLER_URL, `/releases/${releaseId}/pause`);
  await waitFor('pause persisted', async () => (await getProgress(releaseId)).paused === true);
  info('已暂停：batch-1 作为已放行批次继续推进；batch-2/3 必须保持 WAITING');

  // 等首批备齐并切换；在轮询命中 EFFECTIVE 的同一轮立即采样后批状态，
  // 避免 waitFor 返回后慢服务恰好备齐、错过“仍在慢传”的现场
  let pendingAtEffective: ServiceState[] = [];
  await waitFor('batch-1 effective first', async () => {
    const p = await getProgress(releaseId);
    if (p.batches[0]!.status !== 'EFFECTIVE') return false;
    pendingAtEffective = await Promise.all(pendingIds.map((id) => getServiceState(id)));
    return true;
  });
  await snapshotLine('首批已切换');

  // 断言 1b：首批生效的那一刻，后批仍在慢传（至少一台还缺 v4 blob）
  const stillStaging = pendingAtEffective.some(
    (st) => ![...v4Hashes].every((h) => st.blobs.some((b) => b.hash === h)),
  );
  check(
    '首批备齐即切换时，后续批次仍在慢传（尚未备齐）',
    stillStaging,
    pendingAtEffective
      .map((st, i) => `${pendingIds[i]} 持有 ${st.blobs.length} blob`)
      .join('；'),
  );

  // 断言 2：慢传过程中后批服务始终未切换
  const pendingStates = pendingAtEffective;
  const startedEarly = pendingStates.some((st) =>
    [...v4Hashes].some((h) => st.blobs.some((b) => b.hash === h)),
  );
  check(
    '备料只落资源不动版本：慢传中的后批服务仍运行各自旧版本',
    startedEarly && pendingStates.every((st, i) => st.activeVersion === expectedOld.get(pendingIds[i]!)),
    pendingStates.map((st, i) => `${pendingIds[i]} active=${st.activeVersion}`).join('；'),
  );

  // 断言 3：备料/等候期间，直接读取仍返回该服务原有版本的完整配置
  const oldReads = await Promise.all(
    pendingIds.map((id) => httpJson('GET', serviceUrl(id), '/config') as Promise<any>),
  );
  const readsStayOld = oldReads.every((r, i) => r.version === expectedOld.get(pendingIds[i]!));
  const readsComplete = oldReads.every((r) =>
    r.files.every(
      (f: any) => typeof f.content === 'string' && f.content.length > 0 && f.hash.length === 64,
    ),
  );
  check(
    '备料与等候放行期间，直接读取仍返回原有版本的完整配置',
    readsStayOld && readsComplete,
    oldReads.map((r, i) => `${pendingIds[i]} 读到 ${r.version}（${r.files.length} 个资源，内容完整）`).join('；'),
  );

  // 断言 4：暂停只阻止新批次放行——batch-2/3 始终未被放行
  await sleep(300);
  const pPaused = await getProgress(releaseId);
  check(
    '暂停只阻止新批次放行：batch-2 / batch-3 保持 WAITING 且未放行',
    !pPaused.batches[1]!.admitted && !pPaused.batches[2]!.admitted &&
      pPaused.batches[1]!.status === 'WAITING' && pPaused.batches[2]!.status === 'WAITING',
    `batch-2=${pPaused.batches[1]!.status}, batch-3=${pPaused.batches[2]!.status}, paused=${pPaused.paused}`,
  );

  // 断言 5：暂停不回收备料——后批在暂停期间继续把资源备齐（但仍不切换、读旧版）
  await waitFor('all pending services finish staging while paused', async () => {
    const states = await Promise.all(pendingIds.map((id) => getServiceState(id)));
    return states.every((st) => [...v4Hashes].every((h) => st.blobs.some((b) => b.hash === h)));
  });
  const pausedReads = await Promise.all(
    pendingIds.map((id) => httpJson('GET', serviceUrl(id), '/config') as Promise<any>),
  );
  const stillOldWhilePaused = pausedReads.every((r, i) => r.version === expectedOld.get(pendingIds[i]!));
  check(
    '暂停期间备料照常完成，但服务仍服务旧版本（备料与切换解耦）',
    stillOldWhilePaused,
    pausedReads.map((r, i) => `${pendingIds[i]} 备齐且读到 ${r.version}`).join('；'),
  );
  await snapshotLine('暂停中：资源已备齐，版本未切换');

  // ------------------------------------------------------------------
  section('2. 后批切换前重新核对前批：节点失联 / 退回旧版都必须等待');
  // ------------------------------------------------------------------
  // 语义前提：暂停只挡“新批次放行”，已放行批次可以完成。因此这里不靠暂停
  // 挡切换，而是让前批故障在 resume 之前就持续存在——门控在 batch-2 被放行
  // 后的每个 tick 都实时核对前批，故障不消除，batch-2 就永远停在 READY。
  const svc2Baseline = initial.services.find((s: any) => s.serviceId === 'svc-2')!.activeVersion as string;

  // —— 故障①：节点失联（仍处于暂停态，先杀，再 resume）——
  const svc1Proc = children.find((c) => childLogs.get(c)?.label === 'svc-1');
  info('注入故障①：杀掉前批节点 svc-1（模拟失联）');
  await kill(svc1Proc);
  await httpJson('POST', CONTROLLER_URL, `/releases/${releaseId}/resume`);
  await waitFor('batch-2 admitted after resume', async () =>
    (await getProgress(releaseId)).batches[1]!.admitted,
  );
  await waitFor('GATE_WAIT event for unreachable node', async () => {
    const p = await getProgress(releaseId);
    return p.events.some((e) => e.type === 'GATE_WAIT' && e.message.includes('svc-1 unreachable'));
  });
  // 故障持续期间反复确认：batch-2 一直 READY，绝不切换
  await sleep(1000);
  const pUnreach = await getProgress(releaseId);
  check(
    '前批节点失联时，后批保持 READY 等待，不切换',
    pUnreach.batches[1]!.status === 'READY' &&
      pUnreach.batches[1]!.services.every((s) => s.activeVersion !== TARGET_VERSION),
    `batch-2=${pUnreach.batches[1]!.status}；事件：${pUnreach.events.filter((e) => e.type === 'GATE_WAIT').slice(-1)[0]?.message ?? '∅'}`,
  );

  // 恢复 svc-1 之前，先让存活节点 svc-2 退回旧版。这样 svc-1 恢复上线的那一刻，
  // 前批仍有故障节点（svc-2 旧版），门控不会因为失联解除就放 batch-2 切换，
  // 从而干净地把阻碍原因从“失联”过渡到“退回旧版”，避免同 tick 竞速。
  info(`注入故障②：让前批存活节点 svc-2 退回旧版 ${svc2Baseline}`);
  await httpJson('POST', serviceUrl('svc-2'), '/activate', { version: svc2Baseline });

  info('恢复 svc-1（保留数据目录，重启后实际版本仍为 v4；svc-2 仍为旧版）');
  spawnNode(
    'src/service/service.ts',
    [
      '--id=svc-1',
      `--port=${BASE_SERVICE_PORT + 1}`,
      '--data-dir=data/gate-demo/svc-1',
      `--fetch-delay-ms=${FETCH_DELAY_MS['svc-1']!}`,
      `--fetch-concurrency=${FETCH_CONCURRENCY['svc-1']!}`,
    ],
    'svc-1',
  );
  await waitHttp(serviceUrl('svc-1'));

  // svc-1 可达后，门控等待原因应从“失联”切换为“svc-2 退回旧版”
  await waitFor('GATE_WAIT event for reverted node', async () => {
    const p = await getProgress(releaseId);
    return p.events.some((e) => e.type === 'GATE_WAIT' && e.message.includes('reverted'));
  });
  await sleep(1000);
  const pRevert = await getProgress(releaseId);
  check(
    '前批节点退回旧版时，后批继续等待（前批批次自动降级，切换门重新关上）',
    pRevert.batches[1]!.status === 'READY' && pRevert.batches[0]!.status !== 'EFFECTIVE',
    `batch-1=${pRevert.batches[0]!.status}, batch-2=${pRevert.batches[1]!.status}；事件：${pRevert.events.filter((e) => e.type === 'GATE_WAIT').slice(-1)[0]?.message ?? '∅'}`,
  );

  // 故障消除：把 svc-2 重新切回 v4，核对通过后按原顺序继续
  info('消除故障：svc-2 重新激活 v4');
  await httpJson('POST', serviceUrl('svc-2'), '/activate', { version: TARGET_VERSION });
  await waitFor('whole release completes in original order after recovery', async () =>
    (await getProgress(releaseId)).status === 'COMPLETE',
  );
  const pDone = await getProgress(releaseId);
  check(
    '核对通过后按原顺序继续，三批全部 EFFECTIVE',
    pDone.batches.every((b) => b.status === 'EFFECTIVE'),
    pDone.batches.map((b) => `${b.batch}=${b.status}`).join(' -> '),
  );
  await snapshotLine('故障恢复后');
  const gateEvents = pDone.events.filter((e) => e.type === 'GATE_WAIT');
  check(
    '两次阻碍均留下可读的 GATE_WAIT 事件（失联 + 退回旧版）',
    gateEvents.some((e) => e.message.includes('unreachable')) &&
      gateEvents.some((e) => e.message.includes('reverted')),
    gateEvents.map((e) => e.message).join(' | '),
  );

  // ------------------------------------------------------------------
  section('3. 暂停后控制器重启：暂停状态与已放行批次保留，恢复后按原顺序完成');
  // ------------------------------------------------------------------
  // 先回退到发布前版本，再发起一次新发布用于重启验证
  await httpJson('POST', CONTROLLER_URL, `/releases/${releaseId}/rollback`);
  await waitFor('rollback done', async () => (await getProgress(releaseId)).status === 'ROLLED_BACK');
  const afterRollback = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '回退后每台恢复发布前自己在用的版本',
    afterRollback.services.every((s: any, i: number) => s.activeVersion === initial.services[i]!.activeVersion),
    afterRollback.services.map((s: any) => `${s.serviceId}=${s.activeVersion}`).join(', '),
  );

  const created2 = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: plan.targetVersion,
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid2 = created2.releaseId;
  await waitFor('second release batch-1 admitted', async () =>
    (await getProgress(rid2)).batches[0]!.admitted,
  );
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/pause`);
  await waitFor('second release paused', async () => (await getProgress(rid2)).paused === true);
  info(`release #${rid2} 暂停中，杀掉控制器进程…`);
  await kill(controllerProc);
  await sleep(600);
  controllerProc = spawnNode(
    'src/cli/controller.ts',
    ['--port=8090', '--data-dir=data/gate-demo/controller', `--source=${SOURCE_URL}`, '--registry=config/gate-services.json'],
    'controller',
  );
  await waitHttp(CONTROLLER_URL);
  const restarted = await getProgress(rid2);
  check(
    '控制器重启后保留暂停状态',
    restarted.status === 'PAUSED' && restarted.paused === true,
    `status=${restarted.status}, paused=${restarted.paused}`,
  );
  check(
    '已放行/未放行批次进度随库保留（batch-1 已放行，batch-3 未放行）',
    restarted.batches[0]!.admitted && !restarted.batches[2]!.admitted,
    restarted.batches.map((b) => `${b.batch}: admitted=${b.admitted} ${b.status}`).join('；'),
  );

  // 重启后保持暂停：等若干 tick，batch-2 仍不得被放行；已放行的 batch-1 可继续推进
  await sleep(1000);
  const stillPaused = await getProgress(rid2);
  check(
    '重启后未恢复前，未放行批次继续等待；已放行批次可以完成',
    !stillPaused.batches[1]!.admitted && !stillPaused.batches[2]!.admitted,
    `batch-1=${stillPaused.batches[0]!.status}（已放行可推进），batch-2 admitted=${stillPaused.batches[1]!.admitted}`,
  );

  await httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/resume`);
  await waitFor('second release completes after restart', async () =>
    (await getProgress(rid2)).status === 'COMPLETE',
  );
  const finalProgress = await getProgress(rid2);
  check(
    '恢复后按原顺序推进至全部 EFFECTIVE',
    finalProgress.batches.every((b) => b.status === 'EFFECTIVE'),
    finalProgress.batches.map((b) => `${b.batch}=${b.status}`).join(' -> '),
  );
  await snapshotLine('最终');

  // 收尾：回退到发布前版本，让演示结束时现场状态干净可解释
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/rollback`);
  await waitFor('final rollback done', async () => (await getProgress(rid2)).status === 'ROLLED_BACK');

  // ------------------------------------------------------------------
  section('结果汇总');
  const passed = results.filter((r) => r.ok).length;
  for (const r of results) {
    process.stdout.write(`  ${r.ok ? '✅' : '❌'} ${r.name}\n`);
  }
  process.stdout.write(`\n  ${passed}/${results.length} checks passed\n\n`);
  clearTimeout(overallDeadline);
  for (const child of children) void kill(child);
  setTimeout(() => process.exit(passed === results.length ? 0 : 1), 500);
}

main().catch((err) => {
  console.error('\nFATAL:', err);
  for (const child of children) void kill(child);
  process.exit(1);
});
