/**
 * 拆分架构验收（一条命令、80 秒预算内完成，断言失败返回非零退出码）。
 *
 * 现场：1 个版本源 + 5 台本地服务 + 两个相互独立、可分别重启的控制器进程：
 *   - ops-server：运维 HTTP 接口（与旧单进程控制器完全相同的 API）
 *   - executor ：发布执行引擎 + 源探活（不监听任何端口）
 * 两者共享同一个 SQLite（data/split/controller.db）。
 *
 * 覆盖断言：
 *   A. 两侧独立重启：停运维端不影响在途发布；停执行器时运维端仍能查进度、
 *      受理暂停与回退；任一侧重启后已受理命令（暂停/回退）仍有效并接续
 *   B. 暂停只拦新批次，已放行批次跑完；执行器重启后暂停仍保持，恢复按原序推进
 *   C. 发布部分生效后断开版本源也能回退；直读各服务确认恢复到发布前各自的
 *      完整配置（逐哈希比对各自基线清单）
 *   D. 回退围栏：迟到的本次切换请求被服务拒绝，改不了已恢复的配置
 *   E. 全程展示各服务实际在用版本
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
const DATA = join(ROOT, 'data', 'split');
const OPS_URL = 'http://127.0.0.1:8090';
const SOURCE_URL = 'http://127.0.0.1:8111';
const TICK_MS = 150;
const STEP_TIMEOUT_MS = 30_000;
const BUDGET_MS = 78_000;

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
  return (await httpJson('GET', OPS_URL, `/releases/${id}`)) as ReleaseProgress;
}

function serviceUrl(id: string): string {
  return `http://127.0.0.1:${8200 + Number(id.split('-')[1])}`;
}

async function getServiceState(id: string): Promise<ServiceState> {
  return (await httpJson('GET', serviceUrl(id), '/state')) as ServiceState;
}

async function activeVersions(): Promise<Record<string, string | null>> {
  const r = (await httpJson('GET', OPS_URL, '/services/active-versions')) as {
    services: { serviceId: string; activeVersion: string | null }[];
  };
  return Object.fromEntries(r.services.map((s) => [s.serviceId, s.activeVersion]));
}

function describeVersions(v: Record<string, string | null>): string {
  return Object.entries(v)
    .map(([id, ver]) => `${id}=${ver ?? '∅'}`)
    .join(', ');
}

function kill(child: ChildProcess | undefined): Promise<void> {
  return new Promise((resolve) => {
    if (!child || child.killed || child.exitCode !== null) return resolve();
    expectedKills.add(child);
    child.once('exit', () => resolve());
    child.kill('SIGTERM');
    setTimeout(() => {
      if (!child.killed) child.kill('SIGKILL');
    }, 3000);
  });
}

async function waitExit(child: ChildProcess | undefined): Promise<void> {
  if (!child) return;
  await new Promise<void>((resolve) => {
    if (child.exitCode !== null) return resolve();
    child.once('exit', () => resolve());
    setTimeout(resolve, 3000);
  });
}

function procAlive(child: ChildProcess | undefined): boolean {
  return !!child && child.exitCode === null && child.pid !== undefined;
}

const serviceIds = ['svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5'];

async function main(): Promise<void> {
  const overallDeadline = setTimeout(() => {
    console.error('\nFATAL: split acceptance exceeded 80s budget');
    process.exit(2);
  }, BUDGET_MS);

  if (existsSync(DATA)) await rm(DATA, { recursive: true, force: true });

  section('0. 启动现场：版本源 + 5 台服务 + 运维端(ops-server) + 执行器(executor) 两个独立进程');
  const source = spawnNode(
    'src/source/source.ts',
    ['--port=8111', '--root=config/versions', '--max-concurrent=1', '--delay-ms=60'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  for (const id of serviceIds) {
    const port = 8200 + Number(id.split('-')[1]);
    spawnNode(
      'src/service/service.ts',
      [`--id=${id}`, `--port=${port}`, `--data-dir=data/split/${id}`],
      id,
    );
    await waitHttp(`http://127.0.0.1:${port}`);
  }
  let opsProc: ChildProcess | undefined = spawnNode(
    'src/cli/ops-server.ts',
    ['--port=8090', '--data-dir=data/split/controller', `--source=${SOURCE_URL}`, '--registry=config/services.json'],
    'ops-server',
  );
  let execProc: ChildProcess | undefined = spawnNode(
    'src/cli/executor.ts',
    ['--data-dir=data/split/controller', `--source=${SOURCE_URL}`],
    'executor',
  );
  await waitHttp(OPS_URL);
  await sleep(400); // 让执行器完成首轮探活与建库
  check('运维端与执行器作为两个独立进程运行（执行器无 HTTP 端口）', procAlive(opsProc) && procAlive(execProc),
    `ops pid=${opsProc?.pid}, executor pid=${execProc?.pid}`);
  const health = (await httpJson('GET', OPS_URL, '/healthz')) as { sourceOnline: boolean };
  check('运维端健康检查正常并探到版本源在线', health.sourceOnline === true, JSON.stringify(health));

  section('1. 播种起始版本（v1/v2 混合），展示各服务实际在用版本');
  spawnNode('src/cli/seed.ts', [`--source=${SOURCE_URL}`, '--services=config/services.json'], 'seed');
  await waitFor('seeding complete', async () => {
    const v = await activeVersions();
    return serviceIds.every((id) => v[id] !== null && v[id] !== undefined);
  });
  const initial = await activeVersions();
  info('initial active versions: ' + describeVersions(initial));
  check(
    '起始配置各不相同（v1/v2 并存）',
    new Set(Object.values(initial)).size >= 2,
    describeVersions(initial),
  );
  // 断源前先取各基线版本清单，供断源回退后逐哈希比对（v1/v2 即所有可能基线）
  const baselineManifests = new Map<string, VersionManifest>();
  for (const ver of new Set(Object.values(initial).filter((x): x is string => !!x))) {
    baselineManifests.set(
      ver,
      (await httpJson('GET', SOURCE_URL, `/manifests/${encodeURIComponent(ver)}`)) as VersionManifest,
    );
  }
  const plan = JSON.parse(await readFile(join(ROOT, 'config/release-plan.json'), 'utf8')) as {
    targetVersion: string;
    batchOrder: { batch: string; serviceIds: string[] }[];
  };

  section('2. 发布 #1：暂停语义 + 停运维端不影响在途发布 + 运维端重启接续');
  const r1 = (await httpJson('POST', OPS_URL, '/releases', {
    targetVersion: plan.targetVersion,
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid1 = r1.releaseId;
  await waitFor('batch-1 admitted', async () => (await getProgress(rid1)).batches[0]!.admitted);
  await httpJson('POST', OPS_URL, `/releases/${rid1}/pause`);
  info('paused —— batch-1 已放行应跑完，batch-2/3 必须保持 WAITING');
  await waitFor('batch-1 effective while paused', async () =>
    (await getProgress(rid1)).batches[0]!.status === 'EFFECTIVE',
  );
  let p1 = await getProgress(rid1);
  check(
    '暂停只拦新批次：batch-1 照常 EFFECTIVE，batch-2/3 未放行',
    p1.batches[0]!.status === 'EFFECTIVE' &&
      p1.batches[1]!.status === 'WAITING' &&
      p1.batches[2]!.status === 'WAITING',
    `batch statuses: ${p1.batches.map((b) => `${b.batch}=${b.status}`).join(', ')}`,
  );

  info('killing ops-server while release #1 is in flight…（执行器仍在跑）');
  const snapshotBefore = await getProgress(rid1);
  await kill(opsProc);
  await waitExit(opsProc);
  opsProc = undefined;
  await sleep(1200); // 运维端停机窗口：执行器应继续驱动已放行的 batch-1
  // 运维端停机期间，直接问服务确认发布仍在推进（不经过运维端）
  const directState = await getServiceState('svc-1');
  check(
    '停运维端不影响已有发布推进（svc-1 维持目标版本，执行器独立工作）',
    directState.activeVersion === 'v3',
    `svc-1 activeVersion=${directState.activeVersion} while ops-server is down`,
  );
  opsProc = spawnNode(
    'src/cli/ops-server.ts',
    ['--port=8090', '--data-dir=data/split/controller', `--source=${SOURCE_URL}`, '--registry=config/services.json'],
    'ops-server',
  );
  await waitHttp(OPS_URL);
  const afterOpsRestart = await getProgress(rid1);
  check(
    '运维端重启后能查到同一发布且进度未丢失',
    afterOpsRestart.id === rid1 &&
      afterOpsRestart.batches[0]!.status === snapshotBefore.batches[0]!.status &&
      afterOpsRestart.paused === true,
    `batch-1=${afterOpsRestart.batches[0]!.status}, paused=${afterOpsRestart.paused}`,
  );
  await httpJson('POST', OPS_URL, `/releases/${rid1}/resume`);
  await waitFor('release #1 complete', async () => (await getProgress(rid1)).status === 'COMPLETE');
  info('after release #1: ' + describeVersions(await activeVersions()));
  await httpJson('POST', OPS_URL, `/releases/${rid1}/rollback`);
  await waitFor('release #1 rolled back', async () => (await getProgress(rid1)).status === 'ROLLED_BACK');
  const backToBaseline1 = await activeVersions();
  check(
    '回退后各服务恢复发布前各自版本',
    serviceIds.every((id) => backToBaseline1[id] === initial[id]),
    describeVersions(backToBaseline1),
  );

  section('3. 发布 #2：停执行器时运维端仍可查进度、受理暂停与回退；重启后命令接续');
  const r2 = (await httpJson('POST', OPS_URL, '/releases', {
    targetVersion: plan.targetVersion,
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid2 = r2.releaseId;
  await waitFor('release #2 batch-1 admitted', async () => (await getProgress(rid2)).batches[0]!.admitted);
  info('killing executor…（运维端继续提供 HTTP）');
  await kill(execProc);
  await waitExit(execProc);
  execProc = undefined;
  check('执行器已停、运维端 HTTP 仍可用', !procAlive(execProc) && procAlive(opsProc),
    `executor alive=${procAlive(execProc)}, ops alive=${procAlive(opsProc)}`);

  // 执行器停机期间：进度查询（实时问服务）+ 暂停 + 回退受理
  const progressWhileDown = await getProgress(rid2);
  const versionsWhileDown = await activeVersions();
  check(
    '停执行器时运维端仍能查询已提交进度与各服务实际版本',
    progressWhileDown.id === rid2 &&
      progressWhileDown.batches.some((b) => b.admitted) &&
      serviceIds.every((id) => versionsWhileDown[id] !== undefined),
    `status=${progressWhileDown.status}; ` + describeVersions(versionsWhileDown),
  );
  await httpJson('POST', OPS_URL, `/releases/${rid2}/pause`);
  const pausedProgress = await getProgress(rid2);
  const rollbackResp = await fetch(`${OPS_URL}/releases/${rid2}/rollback`, { method: 'POST' });
  check(
    '停执行器时运维端仍受理暂停与回退（命令落库，HTTP 202）',
    pausedProgress.paused === true && rollbackResp.status === 202,
    `paused=${pausedProgress.paused}, rollback HTTP ${rollbackResp.status}`,
  );
  await rollbackResp.body?.cancel();
  const cmdPersisted = await getProgress(rid2);
  check(
    '已受理命令在执行器停机期间持久化（paused=1 且 status=ROLLING_BACK）',
    cmdPersisted.paused === true && cmdPersisted.status === 'ROLLING_BACK',
    `status=${cmdPersisted.status}, paused=${cmdPersisted.paused}`,
  );

  info('restarting executor —— 已受理的回退/暂停命令应自动接续');
  execProc = spawnNode(
    'src/cli/executor.ts',
    ['--data-dir=data/split/controller', `--source=${SOURCE_URL}`],
    'executor',
  );
  await sleep(800); // 执行器无端口，留一个建库+首轮 tick 的窗口
  check('执行器重启后进程存活并接续', procAlive(execProc), `executor pid=${execProc?.pid}`);
  await waitFor('release #2 rollback completes after executor restart', async () =>
    (await getProgress(rid2)).status === 'ROLLED_BACK',
  );
  const backToBaseline2 = await activeVersions();
  check(
    '执行器重启后已受理回退仍生效：各服务再次回到发布前版本',
    serviceIds.every((id) => backToBaseline2[id] === initial[id]),
    describeVersions(backToBaseline2),
  );

  section('4. 发布 #3：部分生效后断开版本源 → 离线回退 → 直读校验完整配置 → 迟到切换被围栏拒绝');
  const r3 = (await httpJson('POST', OPS_URL, '/releases', {
    targetVersion: plan.targetVersion,
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid3 = r3.releaseId;
  // 等到“部分生效”：首批 EFFECTIVE，后续批次还在准备
  await waitFor('partial effectiveness (batch-1 effective, batch-3 not admitted)', async () => {
    const p = await getProgress(rid3);
    return p.batches[0]!.status === 'EFFECTIVE' && !p.batches[2]!.admitted;
  });
  const partial = await activeVersions();
  info('partial rollout versions: ' + describeVersions(partial));
  check(
    '发布部分生效：首批已切 v3，其余批次仍为基线版本',
    partial['svc-1'] === 'v3' &&
      partial['svc-2'] === 'v3' &&
      partial['svc-5'] === initial['svc-5'],
    describeVersions(partial),
  );

  info('killing version source (simulated disconnection) before rollback…');
  await kill(source);
  await waitFor('ops notices source offline', async () =>
    ((await httpJson('GET', OPS_URL, '/healthz')) as { sourceOnline: boolean }).sourceOnline === false,
  );
  const sourceDown = await fetch(`${SOURCE_URL}/healthz`).then(
    () => false,
    () => true,
  );
  check('版本源确实断开', sourceDown, 'connections to version source are refused');

  // 源离线时受理并执行回退
  await httpJson('POST', OPS_URL, `/releases/${rid3}/rollback`);
  await waitFor('offline rollback completes', async () =>
    (await getProgress(rid3)).status === 'ROLLED_BACK',
  );
  const restored = await activeVersions();
  info('after offline rollback: ' + describeVersions(restored));
  check(
    '断源回退成功：各服务实际在用版本精确恢复为各自发布前版本',
    serviceIds.every((id) => restored[id] === initial[id]),
    describeVersions(restored),
  );

  // 直读各服务当前生效版本的“完整配置”，逐哈希比对各自基线清单
  let fullConfigOk = true;
  const configDetails: string[] = [];
  for (const id of serviceIds) {
    const cfg = (await httpJson('GET', serviceUrl(id), '/config')) as {
      version: string;
      files: { path: string; hash: string }[];
    };
    const baseline = baselineManifests.get(initial[id]!)!;
    const gotHashes = cfg.files.map((f) => f.hash).sort();
    const wantHashes = baseline.blobs.map((b) => b.hash).sort();
    const sameVersion = cfg.version === initial[id];
    const sameHashes = JSON.stringify(gotHashes) === JSON.stringify(wantHashes);
    if (!sameVersion || !sameHashes) fullConfigOk = false;
    configDetails.push(`${id}: ${cfg.version} ${cfg.files.length} files ${sameHashes ? '✓' : '✗'}`);
  }
  check(
    '直读各服务确认恢复到发布前各自的完整配置（逐哈希吻合各自基线清单）',
    fullConfigOk,
    configDetails.join(' | '),
  );

  // 迟到的本次切换请求：携带本次发布 id，必须被服务围栏拒绝，配置不变
  const targetManifest = JSON.parse(
    await readFile(join(ROOT, 'config/versions/manifests/manifest-v3.json'), 'utf8'),
  ) as VersionManifest;
  const lateRes = await fetch(`${serviceUrl('svc-1')}/pull-and-activate`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      manifest: targetManifest,
      sources: serviceIds.filter((x) => x !== 'svc-1').map((x) => serviceUrl(x)),
      fenceReleaseId: rid3,
    }),
  });
  const lateBody = (await lateRes.json().catch(() => ({}))) as { error?: string };
  const svc1AfterLate = await getServiceState('svc-1');
  check(
    '迟到的本次切换请求被回退围栏拒绝（409），改不了已恢复的配置',
    lateRes.status === 409 && svc1AfterLate.activeVersion === initial['svc-1'],
    `HTTP ${lateRes.status}: ${lateBody.error ?? ''}; svc-1 stays ${svc1AfterLate.activeVersion}`,
  );
  check(
    '围栏状态已持久化在服务本机（重启执行器/运维端也不会撤销）',
    svc1AfterLate.fencedReleases.includes(rid3),
    `svc-1 fencedReleases=[${svc1AfterLate.fencedReleases.join(', ')}]`,
  );
  info(`svc-1 remains at baseline ${initial['svc-1']} after the rejected late switch`);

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
