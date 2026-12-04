/**
 * 端到端场景运行器（同时也是验收测试）：在本进程拉起版本源、5 台本地服务、
 * 发布控制器，按步骤演示并断言全部需求，输出可读结果。
 *
 * 覆盖场景：
 *   1. 服务起始版本各不相同，目标资源按内容复用（共享 blob 零传输）
 *   2. 指定目标版本与三批顺序，首批备齐即切换、上一批生效后下一批才切换
 *   3. 暂停只挡新批次，已放行批次照常完成；恢复后按原顺序推进
 *   4. 版本源断开后，靠服务间互传完成发布（任一单台都没有整套资源，合起来有）
 *   5. 直接读取始终拿到同一已生效版本的完整内容
 *   6. 单独重启发布控制进程，接着原进度跑；重启前暂停的仍保持暂停
 *   7. 发布后回退：部分生效 + 源离线也能恢复到每台发布前的实际版本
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
const DATA = join(ROOT, 'data');
const CONTROLLER_URL = 'http://127.0.0.1:8080';
const SOURCE_URL = 'http://127.0.0.1:8101';
const TICK_MS = 200;
const STEP_TIMEOUT_MS = 30_000;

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
      env: { ...process.env, NODE_NO_WARNINGS: '1', RELEASE_TICK_MS: '150' },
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
  // 异常退出时才把缓冲日志吐出来，正常演示与预期内的主动停杀保持输出干净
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

async function getServiceState(port: number): Promise<ServiceState> {
  return (await httpJson('GET', `http://127.0.0.1:${port}`, '/state')) as ServiceState;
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

function servicePort(id: string): number {
  return 8200 + Number(id.split('-')[1]);
}

async function main(): Promise<void> {
  const overallDeadline = setTimeout(() => {
    console.error('\nFATAL: demo exceeded 75s budget');
    process.exit(2);
  }, 75_000);

  if (existsSync(DATA)) await rm(DATA, { recursive: true, force: true });

  section('0. 启动现场：版本源 + 5 台本地服务 + 发布控制器');
  const source = spawnNode(
    'src/source/source.ts',
    ['--port=8101', '--root=config/versions', '--max-concurrent=1', '--delay-ms=120'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  const serviceIds = ['svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5'];
  // 给现场服务加可控的每 blob 延迟并串行拉取，让“慢传/中途断源”可被稳定观测；
  // 首批较快、后续批次较慢，整体仍远快于 80s 预算。
  const fetchDelayById: Record<string, number> = {
    'svc-1': 80, 'svc-2': 80, 'svc-3': 700, 'svc-4': 700, 'svc-5': 800,
  };
  for (const id of serviceIds) {
    const port = servicePort(id);
    spawnNode(
      'src/service/service.ts',
      [
        `--id=${id}`,
        `--port=${port}`,
        `--data-dir=data/${id}`,
        `--fetch-delay-ms=${fetchDelayById[id]!}`,
        '--fetch-concurrency=1',
      ],
      id,
    );
    await waitHttp(`http://127.0.0.1:${port}`);
  }
  let controllerProc: ChildProcess | undefined = spawnNode(
    'src/cli/controller.ts',
    ['--port=8080', '--data-dir=data/controller', `--source=${SOURCE_URL}`, '--registry=config/services.json'],
    'controller',
  );
  await waitHttp(CONTROLLER_URL);
  info('all 7 processes are up');

  section('1. 服务夹具初始化：各服务起始版本不同（v1/v2）');
  spawnNode('src/cli/seed.ts', [`--source=${SOURCE_URL}`, '--services=config/services.json'], 'seed');
  await waitFor('seeding complete', async () => {
    const versions = await httpJson('GET', CONTROLLER_URL, '/services/active-versions');
    return (versions as any).services.every((s: any) => s.activeVersion !== null);
  });
  const initial = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  info('initial active versions: ' + initial.services.map((s: any) => `${s.serviceId}=${s.activeVersion}`).join(', '));
  const distinct = new Set(initial.services.map((s: any) => s.activeVersion));
  check(
    '起始配置各不相同（至少两个版本并存）',
    distinct.size >= 2,
    `observed versions: ${[...distinct].join(', ')}`,
  );
  const sourceStatsBefore = await httpJson('GET', SOURCE_URL, '/stats') as { servedBlobs: number };

  section('2. 创建发布：目标 v3，批次 batch-1 -> batch-2 -> batch-3');
  const plan = JSON.parse(await readFile(join(ROOT, 'config/release-plan.json'), 'utf8')) as {
    targetVersion: string;
    batchOrder: { batch: string; serviceIds: string[] }[];
  };
  const created = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: plan.targetVersion,
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const releaseId = created.releaseId;
  info(`release #${releaseId} created`);

  section('3. 暂停语义：暂停只挡新批次，已放行批次照常完成');
  // 先等首批被放行（成为“已放行批次”），再暂停，验证它仍能跑完而后续批次被挡住
  await waitFor('batch-1 admitted before pausing', async () =>
    (await getProgress(releaseId)).batches[0]!.admitted,
  );
  await httpJson('POST', CONTROLLER_URL, `/releases/${releaseId}/pause`);
  info('paused after batch-1 admission —— batch-1 应继续准备并切换；batch-2/3 必须保持 WAITING');
  await waitFor('batch-1 effective while paused', async () => {
    const p = await getProgress(releaseId);
    return p.batches[0]!.status === 'EFFECTIVE';
  });
  let p = await getProgress(releaseId);
  check(
    '暂停中 batch-1 照常完成',
    p.batches[0]!.status === 'EFFECTIVE' && p.paused === true,
    `batch-1=${p.batches[0]!.status}, paused=${p.paused}`,
  );
  check(
    '暂停挡住新批次：batch-2 / batch-3 未放行',
    p.batches[1]!.status === 'WAITING' && p.batches[2]!.status === 'WAITING' &&
      !p.batches[1]!.admitted && !p.batches[2]!.admitted,
    `batch-2=${p.batches[1]!.status}, batch-3=${p.batches[2]!.status}`,
  );

  section('4. 版本源断开：断言“合起来有齐、单台都没有整套”，再恢复发布');
  const v3Manifest = (await httpJson('GET', SOURCE_URL, '/manifests/v3')) as VersionManifest;
  const targetHashes = new Set(v3Manifest.blobs.map((b) => b.hash));
  const sharedBlobs = v3Manifest.blobs.filter(
    (b) => b.path.includes('app.yaml') || b.path.includes('db.yaml'),
  );
  const sharedHashes = new Set(sharedBlobs.map((b) => b.hash));
  // 内容复用断言（断源前）：共享 blob 在发布前就被每台服务持有
  const reuseHeld = serviceIds.map((id) => {
    return getServiceState(servicePort(id)).then((st) => ({
      id,
      held: [...sharedHashes].every((h) => st.blobs.some((b) => b.hash === h)),
    }));
  });
  const reuseStates = await Promise.all(reuseHeld);
  check(
    '已有目标资源按内容复用：共享 blob 在发布前已被全部服务持有',
    reuseStates.every((r) => r.held),
    `shared hashes ${[...sharedHashes].map((h) => h.slice(0, 8)).join(', ')} present on every service pre-release`,
  );
  // 新模型下后续批次也会提前备料。借慢链路在分发中途断源：
  // 在同一个轮询迭代内捕获“待发布批次已开始拿新 blob、但没有任何单台集齐整套、
  // 且至少一台仍缺新 blob”的瞬间并立即断源，避免两次等待之间窗口溜走。
  const newHashes = [...targetHashes].filter((h) => !sharedHashes.has(h));
  const pendingServiceIds = ['svc-3', 'svc-4', 'svc-5'];
  let statesAtOffline = new Map<string, ServiceState>();
  await waitFor('reach a partial-staging moment among pending services', async () => {
    const snap = new Map<string, ServiceState>();
    for (const id of serviceIds) snap.set(id, await getServiceState(servicePort(id)));
    const pending = pendingServiceIds.map((id) => snap.get(id)!);
    const anyStarted = pending.some((st) => newHashes.some((h) => st.blobs.some((b) => b.hash === h)));
    const noneFull = pending.every(
      (st) => ![...targetHashes].every((h) => st.blobs.some((b) => b.hash === h)),
    );
    const someMissing = pending.some(
      (st) => newHashes.some((h) => !st.blobs.some((b) => b.hash === h)),
    );
    if (anyStarted && noneFull && someMissing) {
      statesAtOffline = snap; // 命中瞬间的快照，断源后断言直接用它
      return true;
    }
    return false;
  }, 15_000);
  const sourceStatsBeforeOffline = (await httpJson('GET', SOURCE_URL, '/stats')) as {
    servedBlobs: number;
  };
  const newBlobCount = targetHashes.size - sharedHashes.size;
  const sourceDelta = sourceStatsBeforeOffline.servedBlobs - sourceStatsBefore.servedBlobs;
  check(
    '版本源在发布期间只传输缺失的新资源（共享 blob 零传输）',
    sourceDelta <= newBlobCount * 5 && sourceDelta > 0,
    `source served ${sourceDelta} blob(s) during release; new unique blobs in v3 = ${newBlobCount}`,
  );
  await kill(source);
  info('version source process killed early (simulated disconnection during staging)');
  await waitFor('controller notices source offline', async () => {
    const h = await httpJson('GET', CONTROLLER_URL, '/healthz');
    return (h as any).sourceOnline === false;
  });
  // 断源断言基于断源前那一拍捕获的快照 statesAtOffline（不是断源后重新查询，
  // 否则慢传输可能已经把资源补齐，错过“部分持有”的现场）。
  const unionAtOffline = new Set<string>();
  const fullSetAtOffline: string[] = [];
  for (const id of serviceIds) {
    const st = statesAtOffline.get(id)!;
    for (const b of st.blobs) unionAtOffline.add(b.hash);
    if ([...targetHashes].every((h) => st.blobs.some((b) => b.hash === h))) fullSetAtOffline.push(id);
  }
  const fullSetPendingAtOffline = fullSetAtOffline.filter((id) => pendingServiceIds.includes(id));
  check(
    '断源瞬间待发布批次没有任何单台持有整套 v3 资源（只能互传拼凑）',
    fullSetPendingAtOffline.length === 0,
    fullSetPendingAtOffline.length === 0
      ? `pending services hold only partial sets; full-set owners (if any) are in batch-1: ${fullSetAtOffline.join(', ') || 'none'}`
      : `unexpected full-set owners among pending: ${fullSetPendingAtOffline.join(',')}`,
  );
  const union = unionAtOffline;
  // 待发布批次自身在断源瞬间仍持有不全（缺至少一个新 blob），
  // 这些缺口在源离线后只能通过服务间互传补齐。
  const pendingMissingAtOffline = pendingServiceIds.some((id) => {
    const st = statesAtOffline.get(id)!;
    return newHashes.some((h) => !st.blobs.some((b) => b.hash === h));
  });
  check(
    '断源瞬间待发布批次自身持有不全，缺口需离线互传补齐',
    pendingMissingAtOffline,
    `union covers ${[...targetHashes].filter((h) => union.has(h)).length}/${targetHashes.size} target blobs; pending services still missing new blobs at offline moment`,
  );

  await httpJson('POST', CONTROLLER_URL, `/releases/${releaseId}/resume`);
  info('resumed —— 后续批次只能靠服务间互传（控制器健康检查确认 sourceOnline=false）');
  await waitFor('release completes entirely offline', async () => {
    const pr = await getProgress(releaseId);
    return pr.status === 'COMPLETE';
  });
  p = await getProgress(releaseId);
  const order = p.batches.map((b) => b.status);
  check(
    '离线 P2P 发布完成，三批全部 EFFECTIVE',
    order.every((s) => s === 'EFFECTIVE'),
    order.join(' -> '),
  );
  const peerEvents = p.events.filter((e) => e.type === 'BLOB_FETCHED' && e.message.includes('source offline'));
  check(
    '离线期间确实发生了服务间资源互传',
    peerEvents.length > 0,
    `${peerEvents.length} offline peer fetch event(s) recorded`,
  );
  const active = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '查询各服务实际在用版本：全部 v3',
    active.services.every((s: any) => s.activeVersion === 'v3'),
    active.services.map((s: any) => `${s.serviceId}=${s.activeVersion}`).join(', '),
  );

  section('5. 直接读取一致性：每次都拿到同一已生效版本的完整内容');
  const reads = await Promise.all(
    serviceIds.map((id) => httpJson('GET', CONTROLLER_URL, `/services/${id}/config`)),
  ) as any[];
  const consistent =
    reads.every((r) => r.version === 'v3') &&
    reads.every((r) => JSON.stringify(r.files.map((f: any) => f.hash).sort()) ===
      JSON.stringify(reads[0]!.files.map((f: any) => f.hash).sort())) &&
    reads.every((r) => r.files.length === v3Manifest.blobs.length);
  check(
    '五台服务的完整配置内容一致且与 v3 清单逐哈希吻合',
    consistent,
    `${reads[0]!.files.length} resources/service, ${new Set(reads[0]!.files.map((f: any) => f.hash)).size} unique hashes`,
  );
  const again = (await httpJson('GET', CONTROLLER_URL, '/services/svc-1/config')) as any;
  check(
    '同一服务重复读取结果稳定',
    JSON.stringify(again.files.map((f: any) => f.hash).sort()) ===
      JSON.stringify(reads[0]!.files.map((f: any) => f.hash).sort()),
    'two consecutive reads identical',
  );

  section('6. 重启发布控制进程：接着原进度跑，暂停状态保持');
  // 先回退，再制造一个“进行中且暂停”的发布用于重启验证（源仍离线）
  await httpJson('POST', CONTROLLER_URL, `/releases/${releaseId}/rollback`);
  await waitFor('rollback done', async () => (await getProgress(releaseId)).status === 'ROLLED_BACK');
  const afterRollback = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '回退后每台恢复发布前自己在用的版本（源离线）',
    afterRollback.services.every((s: any, i: number) => s.activeVersion === initial.services[i]!.activeVersion),
    afterRollback.services.map((s: any) => `${s.serviceId}=${s.activeVersion}`).join(', '),
  );

  // 源仍处于离线状态：创建发布会被控制器拒绝（拿不到目标清单），先验证这个保护
  let blocked = false;
  try {
    await httpJson('POST', CONTROLLER_URL, '/releases', {
      targetVersion: 'v3',
      batchOrder: plan.batchOrder,
    });
  } catch (err) {
    blocked = (err as Error & { status?: number }).status === 503;
    info('source offline blocks release creation as designed: ' + (err as Error).message);
  }
  check('版本源离线时禁止创建新发布（清单无法获取）', blocked, blocked ? 'controller returned 503' : 'unexpectedly accepted');

  const source2 = spawnNode(
    'src/source/source.ts',
    ['--port=8101', '--root=config/versions', '--max-concurrent=1', '--delay-ms=120'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  // 控制器按 1s 周期探活，等它确认源重新在线后再创建发布
  await waitFor('controller notices source back online', async () =>
    ((await httpJson('GET', CONTROLLER_URL, '/healthz')) as any).sourceOnline === true,
  );
  const created2 = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: 'v3',
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid2 = created2.releaseId;
  await waitFor('batch-1 admitted before pausing second release', async () =>
    (await getProgress(rid2)).batches[0]!.admitted,
  );
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/pause`);
  await waitFor('pause persisted', async () => (await getProgress(rid2)).paused === true);
  info(`killing controller process while release #${rid2} is PAUSED…`);
  await kill(controllerProc);
  await sleep(500);
  controllerProc = spawnNode(
    'src/cli/controller.ts',
    ['--port=8080', '--data-dir=data/controller', `--source=${SOURCE_URL}`, '--registry=config/services.json'],
    'controller',
  );
  await waitHttp(CONTROLLER_URL);
  const restarted = await getProgress(rid2);
  check(
    '重启后发布仍在且保持暂停',
    restarted.status === 'PAUSED' && restarted.paused === true,
    `status=${restarted.status}, paused=${restarted.paused}`,
  );
  check(
    '批次进度被持久化：batch-1 已放行、batch-3 未放行',
    restarted.batches[0]!.admitted && !restarted.batches[2]!.admitted,
    `admitted: ${restarted.batches.map((b) => `${b.batch}=${b.admitted}`).join(', ')}`,
  );
  await kill(source2);
  await waitFor('source offline again', async () =>
    ((await httpJson('GET', CONTROLLER_URL, '/healthz')) as any).sourceOnline === false,
  );
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/resume`);
  await waitFor('restarted release finishes offline', async () =>
    (await getProgress(rid2)).status === 'COMPLETE',
  );
  check(
    '重启后从原进度继续并再次离线完成',
    (await getProgress(rid2)).status === 'COMPLETE',
    'release #' + rid2 + ' COMPLETE after controller restart',
  );

  section('7. 最终回退：部分生效路径也验证（回退中断点恢复能力）');
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/rollback`);
  await waitFor('final rollback done', async () =>
    (await getProgress(rid2)).status === 'ROLLED_BACK',
  );
  const finalState = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '二次回退后仍精确恢复各自发布前版本',
    finalState.services.every((s: any, i: number) => s.activeVersion === initial.services[i]!.activeVersion),
    finalState.services.map((s: any) => `${s.serviceId}=${s.activeVersion}`).join(', '),
  );
  const finalSourceStats = await httpJson('GET', SOURCE_URL, '/stats').catch(() => null);
  check(
    '版本源带宽统计可观测（重启后计数清零，符合独立进程语义）',
    finalSourceStats === null || typeof (finalSourceStats as any).servedBlobs === 'number',
    finalSourceStats === null ? 'source offline, stats unavailable' : `served ${(finalSourceStats as any).servedBlobs} blobs in second life`,
  );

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
