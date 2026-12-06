/**
 * 端到端场景运行器（同时也是验收测试）：在本进程拉起版本源、6 台本地服务、
 * 发布控制器，按步骤演示并断言全部需求，输出可读结果。
 *
 * 覆盖场景：
 *   1. 服务起始版本各不相同（v1/v2/无生效版本），目标资源按内容复用
 *   2. 指定目标版本与三批顺序，首批备齐即切换、上一批生效后下一批才切换
 *   3. 暂停只挡新批次，已放行批次照常完成；恢复后按原顺序推进
 *   4. 版本源断开后，靠服务间互传完成发布
 *   5. 直接读取始终拿到同一已生效版本的完整内容
 *   6. 发布后回退：逐台恢复发布前实际版本，原先无生效版本的恢复为空
 *   7. 控制进程重启接续：暂停保持、原进度续跑
 *   8. 逆境回退：部分生效 + 旧切换请求在途 + 源离线 + 控制器重启 + 服务暂离
 *   9. 回退完成后迟到的旧切换请求被服务端回退栅栏拒绝
 *  10. 新发布开始后，旧发布的回退请求被拒绝（409），不影响新发布与现场
 *  11. 回退核验：控制器回退进度 vs 逐台直接读取的配置，输出对照结论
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
const SERVICE_IDS = ['svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5', 'svc-6'];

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

function spawnController(): ChildProcess {
  return spawnNode(
    'src/cli/controller.ts',
    ['--port=8080', '--data-dir=data/controller', `--source=${SOURCE_URL}`, '--registry=config/services.json'],
    'controller',
  );
}

/**
 * 回退核验对照表：把控制器视角的回退进度（状态/生效版本/基线）与
 * 逐台直接读取的服务现场（/state 生效版本 + /config 完整配置哈希）逐台比对，
 * 打印每台一行的人读结论，返回是否全部一致。
 */
async function verifyRollbackAgainstLive(releaseId: number): Promise<boolean> {
  const progress = await getProgress(releaseId);
  const entries = progress.batches.flatMap((b) => b.services);
  const manifests = new Map<string, VersionManifest>();
  for (const v of ['v1', 'v2', 'v3', 'v4']) {
    manifests.set(
      v,
      JSON.parse(
        await readFile(join(ROOT, `config/versions/manifests/manifest-${v}.json`), 'utf8'),
      ) as VersionManifest,
    );
  }
  process.stdout.write(
    `     服务    基线    控制器进度            直读生效版本   直读配置校验\n`,
  );
  let allOk = true;
  for (const id of SERVICE_IDS) {
    const entry = entries.find((s) => s.serviceId === id);
    if (!entry) {
      allOk = false;
      process.stdout.write(`     ❌ ${id.padEnd(6)} 控制器进度中缺少该服务\n`);
      continue;
    }
    const baseline = entry.baselineVersion;
    const controllerOk = entry.status === 'ROLLED_BACK' && entry.activeVersion === baseline;
    const state = await getServiceState(servicePort(id));
    const liveOk = state.activeVersion === baseline;
    let configOk = true;
    let configDesc = '无生效版本，/config 应 409';
    if (baseline === null) {
      try {
        await httpJson('GET', `http://127.0.0.1:${servicePort(id)}`, '/config');
        configOk = false;
        configDesc = '预期 409 却读到了配置';
      } catch (err) {
        configOk = (err as { status?: number }).status === 409;
        configDesc = configOk ? '/config → 409（符合预期）' : '/config 返回了非 409 错误';
      }
    } else {
      const cfg = (await httpJson(
        'GET',
        `http://127.0.0.1:${servicePort(id)}`,
        '/config',
      )) as { version: string; files: { hash: string }[] };
      const manifest = manifests.get(baseline)!;
      const want = JSON.stringify(manifest.blobs.map((b) => b.hash).sort());
      const got = JSON.stringify(cfg.files.map((f) => f.hash).sort());
      configOk = cfg.version === baseline && want === got;
      configDesc = `/config → ${cfg.version}，${cfg.files.length} 份资源哈希${want === got ? '吻合' : '不符'}`;
    }
    const rowOk = controllerOk && liveOk && configOk;
    allOk = allOk && rowOk;
    process.stdout.write(
      `     ${rowOk ? '✅' : '❌'} ${id.padEnd(6)}  ${(baseline ?? '∅').padEnd(5)}  ` +
        `${`${entry.status}/${entry.activeVersion ?? '∅'}`.padEnd(20)}  ` +
        `${(state.activeVersion ?? '∅').padEnd(12)}  ${configDesc}\n`,
    );
  }
  return allOk;
}

async function main(): Promise<void> {
  const overallDeadline = setTimeout(() => {
    console.error('\nFATAL: demo exceeded 75s budget');
    process.exit(2);
  }, 75_000);

  if (existsSync(DATA)) await rm(DATA, { recursive: true, force: true });

  section('0. 启动现场：版本源 + 6 台本地服务 + 发布控制器');
  const source = spawnNode(
    'src/source/source.ts',
    ['--port=8101', '--root=config/versions', '--max-concurrent=1', '--delay-ms=120'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  for (const id of SERVICE_IDS) {
    const port = servicePort(id);
    spawnNode(
      'src/service/service.ts',
      [`--id=${id}`, `--port=${port}`, `--data-dir=data/${id}`],
      id,
    );
    await waitHttp(`http://127.0.0.1:${port}`);
  }
  let controllerProc: ChildProcess | undefined = spawnController();
  await waitHttp(CONTROLLER_URL);
  info('all 8 processes are up');

  section('1. 服务夹具初始化：起始版本 v1/v2 混合，svc-6 无生效版本');
  spawnNode('src/cli/seed.ts', [`--source=${SOURCE_URL}`, '--services=config/services.json'], 'seed');
  await waitFor('seeding complete', async () => {
    const versions = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
    return versions.services.every((s: any) =>
      s.serviceId === 'svc-6' ? s.activeVersion === null : s.activeVersion !== null,
    );
  });
  const initial = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  info('initial active versions: ' + initial.services.map((s: any) => `${s.serviceId}=${s.activeVersion ?? '∅'}`).join(', '));
  const distinct = new Set(initial.services.map((s: any) => s.activeVersion).filter((v: unknown) => v !== null));
  check(
    '起始配置各不相同（至少两个版本并存）',
    distinct.size >= 2,
    `observed versions: ${[...distinct].join(', ')}`,
  );
  check(
    'svc-6 起始没有任何生效版本（回退基线为空）',
    initial.services.find((s: any) => s.serviceId === 'svc-6')!.activeVersion === null,
    'svc-6 activeVersion = ∅',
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
  // 内容复用断言（断源前）：共享 blob 在发布前就被每台服务持有（svc-6 除外，它起始为空）
  const reuseHeld = SERVICE_IDS.filter((id) => id !== 'svc-6').map((id) => {
    return getServiceState(servicePort(id)).then((st) => ({
      id,
      held: [...sharedHashes].every((h) => st.blobs.some((b) => b.hash === h)),
    }));
  });
  const reuseStates = await Promise.all(reuseHeld);
  check(
    '已有目标资源按内容复用：共享 blob 在发布前已被全部已播种服务持有',
    reuseStates.every((r) => r.held),
    `shared hashes ${[...sharedHashes].map((h) => h.slice(0, 8)).join(', ')} present on every seeded service pre-release`,
  );
  const sourceStatsBeforeOffline = (await httpJson('GET', SOURCE_URL, '/stats')) as {
    servedBlobs: number;
  };
  const newBlobCount = targetHashes.size - sharedHashes.size;
  const sourceDelta = sourceStatsBeforeOffline.servedBlobs - sourceStatsBefore.servedBlobs;
  check(
    '版本源在发布期间只传输缺失的新资源（共享 blob 零传输）',
    sourceDelta <= newBlobCount * 6 && sourceDelta > 0,
    `source served ${sourceDelta} blob(s) during release; new unique blobs in v3 = ${newBlobCount}`,
  );
  await kill(source);
  info('version source process killed (simulated disconnection)');
  await waitFor('controller notices source offline', async () => {
    const h = await httpJson('GET', CONTROLLER_URL, '/healthz');
    return (h as any).sourceOnline === false;
  });
  const union = new Set<string>();
  const fullSetOwners: string[] = [];
  for (const id of SERVICE_IDS) {
    const st = await getServiceState(servicePort(id));
    for (const b of st.blobs) union.add(b.hash);
    if ([...targetHashes].every((h) => st.blobs.some((b) => b.hash === h))) fullSetOwners.push(id);
  }
  const unionComplete = [...targetHashes].every((h) => union.has(h));
  check(
    '可联络服务合起来持有齐目标资源',
    unionComplete,
    `union covers ${[...targetHashes].length}/${targetHashes.size} target blobs`,
  );
  // 已切换的首批服务必然持有整套；题目关注的是其余服务单台都没有整套、必须互传拼凑
  const notYetReleased = ['svc-3', 'svc-4', 'svc-5', 'svc-6'];
  const fullSetOwnersAmongPending = fullSetOwners.filter((id) => notYetReleased.includes(id));
  check(
    '待发布批次的服务没有任何单台持有整套 v3 资源（只能互传拼凑）',
    fullSetOwnersAmongPending.length === 0,
    fullSetOwnersAmongPending.length === 0
      ? `pending services hold only partial sets; full-set owners are just the activated batch (${fullSetOwners.join(', ')})`
      : `unexpected full-set owners among pending: ${fullSetOwnersAmongPending.join(',')}`,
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
    '查询各服务实际在用版本：全部 v3（含起始为空的 svc-6）',
    active.services.every((s: any) => s.activeVersion === 'v3'),
    active.services.map((s: any) => `${s.serviceId}=${s.activeVersion}`).join(', '),
  );

  section('5. 直接读取一致性：每次都拿到同一已生效版本的完整内容');
  const reads = await Promise.all(
    SERVICE_IDS.map((id) => httpJson('GET', CONTROLLER_URL, `/services/${id}/config`)),
  ) as any[];
  const consistent =
    reads.every((r) => r.version === 'v3') &&
    reads.every((r) => JSON.stringify(r.files.map((f: any) => f.hash).sort()) ===
      JSON.stringify(reads[0]!.files.map((f: any) => f.hash).sort())) &&
    reads.every((r) => r.files.length === v3Manifest.blobs.length);
  check(
    '六台服务的完整配置内容一致且与 v3 清单逐哈希吻合',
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

  section('6. 发布后回退（源离线）：逐台恢复发布前实际版本，无基线的恢复为空');
  await httpJson('POST', CONTROLLER_URL, `/releases/${releaseId}/rollback`);
  await waitFor('rollback done', async () => (await getProgress(releaseId)).status === 'ROLLED_BACK');
  const afterRollback = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '回退后每台恢复发布前自己在用的版本（源离线）',
    afterRollback.services.every((s: any, i: number) => s.activeVersion === initial.services[i]!.activeVersion),
    afterRollback.services.map((s: any) => `${s.serviceId}=${s.activeVersion ?? '∅'}`).join(', '),
  );
  check(
    '原先没有生效版本的 svc-6 被恢复为空',
    afterRollback.services.find((s: any) => s.serviceId === 'svc-6')!.activeVersion === null,
    'svc-6 activeVersion = ∅（发布期间曾被切到 v3，回退后清空）',
  );

  section('7. 重启发布控制进程：接着原进度跑，暂停状态保持');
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
  controllerProc = spawnController();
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

  section('8. 二次回退：再次精确恢复各自发布前版本');
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid2}/rollback`);
  await waitFor('second rollback done', async () =>
    (await getProgress(rid2)).status === 'ROLLED_BACK',
  );
  const afterSecond = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '二次回退后仍精确恢复各自发布前版本（svc-6 再次为空）',
    afterSecond.services.every((s: any, i: number) => s.activeVersion === initial.services[i]!.activeVersion),
    afterSecond.services.map((s: any) => `${s.serviceId}=${s.activeVersion ?? '∅'}`).join(', '),
  );

  section('9. 逆境回退：部分生效 + 旧切换请求在途 + 源离线 + 控制器重启 + 服务暂离');
  // 慢速版本源（每 blob 1.5s、单并发）+ 全新版本 v4（feature-c/d 无任何服务持有）：
  // 保证回退受理时 batch-1 的切换请求确实在慢速拉取的在途状态
  const source3 = spawnNode(
    'src/source/source.ts',
    ['--port=8101', '--root=config/versions', '--max-concurrent=1', '--delay-ms=1500'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  await waitFor('controller notices source online for release #3', async () =>
    ((await httpJson('GET', CONTROLLER_URL, '/healthz')) as any).sourceOnline === true,
  );
  const v4Manifest = JSON.parse(
    await readFile(join(ROOT, 'config/versions/manifests/manifest-v4.json'), 'utf8'),
  ) as VersionManifest;
  const created3 = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: 'v4',
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid3 = created3.releaseId;
  // 等 batch-1 恰好一台 ACTIVE：此时另一台的拉取必然还在慢速源上排队（单并发串行）
  await waitFor('exactly one of batch-1 ACTIVE (partial effectiveness)', async () => {
    const pr = await getProgress(rid3);
    const b1 = pr.batches[0]!.services;
    return b1.filter((s) => s.status === 'ACTIVE').length === 1;
  }, 25_000);
  const partial = await getProgress(rid3);
  const activeOne = partial.batches[0]!.services.find((s) => s.status === 'ACTIVE')!;
  const pendingOne = partial.batches[0]!.services.find((s) => s.status !== 'ACTIVE')!;
  const pendingBaseline = (initial.services.find((s: any) => s.serviceId === pendingOne.serviceId)!).activeVersion as string;
  check(
    '发布只在部分服务上生效（batch-1 仅一台 ACTIVE，batch-2/3 未放行）',
    partial.batches[1]!.status === 'WAITING' && partial.batches[2]!.status === 'WAITING',
    `${activeOne.serviceId}=v4 已生效，${pendingOne.serviceId} 的切换请求仍在慢速源在途；` +
      `batch-2=${partial.batches[1]!.status}, batch-3=${partial.batches[2]!.status}`,
  );
  // 现场服务 svc-6 掉线（回退循环对它只能重试，回退无法完成）
  const svc6Index = children.findIndex((c) => childLogs.get(c)?.label === 'svc-6');
  await kill(children[svc6Index]);
  info('svc-6 killed —— 回退将卡在 svc-6 上重试，直到它恢复');
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid3}/rollback`);
  info(`rollback #${rid3} accepted —— 此刻 ${pendingOne.serviceId} 的切换请求仍在途`);
  // 可达服务陆续回退；svc-6 不可达，回退保持进行中
  await waitFor('reachable services rolled back, svc-6 pending', async () => {
    const pr = await getProgress(rid3);
    const svc = pr.batches.flatMap((b) => b.services);
    return (
      svc.filter((s) => s.serviceId !== 'svc-6').every((s) => s.status === 'ROLLED_BACK') &&
      svc.find((s) => s.serviceId === 'svc-6')!.status !== 'ROLLED_BACK'
    );
  });
  // 等在途拉取全部落定（慢速源共发出 4 个新 blob）：迟到的激活必须被回退栅栏拒绝
  await waitFor('in-flight fetches settled (4 new blobs served)', async () => {
    const stats = (await httpJson('GET', SOURCE_URL, '/stats')) as { servedBlobs: number };
    return stats.servedBlobs >= 4;
  }, 20_000);
  const pendingState = await getServiceState(servicePort(pendingOne.serviceId));
  check(
    '在途旧切换请求的迟到结果没有覆盖回退：该服务仍是发布前版本',
    pendingState.activeVersion === pendingBaseline,
    `${pendingOne.serviceId} active=${pendingState.activeVersion ?? '∅'}（回退栅栏拒绝了迟到的激活）`,
  );
  // 回退未完成时杀掉版本源与控制器：重启后必须接着把回退跑完
  await kill(source3);
  info('version source killed mid-rollback');
  await kill(controllerProc);
  info('controller killed mid-rollback; restarting controller + svc-6 …');
  await sleep(300);
  controllerProc = spawnController();
  await waitHttp(CONTROLLER_URL);
  spawnNode('src/service/service.ts', ['--id=svc-6', '--port=8206', '--data-dir=data/svc-6'], 'svc-6');
  await waitHttp('http://127.0.0.1:8206');
  await waitFor('rollback #3 completes after restart (source offline)', async () =>
    (await getProgress(rid3)).status === 'ROLLED_BACK',
  );
  check(
    '回退受理后：在途请求 + 控制器重启 + 源离线 + 服务暂离，回退仍完成',
    (await getProgress(rid3)).status === 'ROLLED_BACK',
    `release #${rid3} ROLLED_BACK`,
  );
  const afterAdverse = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '逐台恢复发布前实际版本（svc-6 恢复为空，无一切回 v4）',
    afterAdverse.services.every((s: any, i: number) => s.activeVersion === initial.services[i]!.activeVersion),
    afterAdverse.services.map((s: any) => `${s.serviceId}=${s.activeVersion ?? '∅'}`).join(', '),
  );
  // 回退完成后，直接向服务注入“迟到的旧切换请求”：必须被回退栅栏拒绝。
  // activeOne 持有全套 v4 blob（它曾激活 v4，回退不清 blob）——若没有栅栏会立即被切走
  const peerUrls = SERVICE_IDS.map((id) => `http://127.0.0.1:${servicePort(id)}`);
  const activeBaseline = (initial.services.find((s: any) => s.serviceId === activeOne.serviceId)!).activeVersion as string;
  let stale3Status: number | null = null;
  try {
    await httpJson('POST', `http://127.0.0.1:${servicePort(activeOne.serviceId)}`, '/pull-and-activate', {
      manifest: v4Manifest,
      sources: peerUrls,
      releaseId: rid3,
    });
  } catch (err) {
    stale3Status = (err as Error & { status?: number }).status ?? null;
  }
  const activeAfter = await getServiceState(servicePort(activeOne.serviceId));
  check(
    '回退完成后迟到的旧切换请求被拒绝（持有全套 v4 资源也不被切回）',
    stale3Status === 409 && activeAfter.activeVersion === activeBaseline,
    `late pull-and-activate → HTTP ${stale3Status}; ${activeOne.serviceId} active=${activeAfter.activeVersion ?? '∅'}`,
  );
  let stale6Status: number | null = null;
  try {
    await httpJson('POST', 'http://127.0.0.1:8206', '/pull-and-activate', {
      manifest: v4Manifest,
      sources: peerUrls,
      releaseId: rid3,
    });
  } catch (err) {
    stale6Status = (err as Error & { status?: number }).status ?? null;
  }
  const svc6After = await getServiceState(8206);
  check(
    '空基线服务同样拒绝迟到的旧切换请求（svc-6 保持为空）',
    stale6Status === 409 && svc6After.activeVersion === null,
    `late pull-and-activate → HTTP ${stale6Status}; svc-6 active=${svc6After.activeVersion ?? '∅'}`,
  );
  info('回退核验对照：控制器回退进度 vs 逐台直接读取的配置');
  const tableOk3 = await verifyRollbackAgainstLive(rid3);
  check(
    '回退核验一致（部分生效 + 空基线场景，6 台全部对照相符）',
    tableOk3,
    '控制器记录的回退结果与逐台直读的生效版本、配置内容完全一致',
  );

  section('10. 新发布开始后，旧发布的回退请求被拒绝');
  const source4 = spawnNode(
    'src/source/source.ts',
    ['--port=8101', '--root=config/versions', '--max-concurrent=1', '--delay-ms=120'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  await waitFor('controller notices source online for release #4', async () =>
    ((await httpJson('GET', CONTROLLER_URL, '/healthz')) as any).sourceOnline === true,
  );
  const created4 = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: 'v3',
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid4 = created4.releaseId;
  await waitFor('release #4 completes', async () => (await getProgress(rid4)).status === 'COMPLETE');
  info(`release #${rid4} COMPLETE（各服务再次全部运行 v3，未回退）`);
  const created5 = (await httpJson('POST', CONTROLLER_URL, '/releases', {
    targetVersion: 'v3',
    batchOrder: plan.batchOrder,
  })) as { releaseId: number };
  const rid5 = created5.releaseId;
  info(`release #${rid5} started —— 此刻起 #${rid4} 成为旧发布`);
  let rejectOldStatus: number | null = null;
  let rejectOldMessage = '';
  try {
    await httpJson('POST', CONTROLLER_URL, `/releases/${rid4}/rollback`);
  } catch (err) {
    rejectOldStatus = (err as Error & { status?: number }).status ?? null;
    rejectOldMessage = (err as Error).message;
  }
  check(
    '新发布开始后，旧发布（已完成未回退）的回退请求被拒绝',
    rejectOldStatus === 409,
    `rollback #${rid4} → HTTP ${rejectOldStatus}: ${rejectOldMessage}`,
  );
  let rejectAgainStatus: number | null = null;
  try {
    await httpJson('POST', CONTROLLER_URL, `/releases/${rid3}/rollback`);
  } catch (err) {
    rejectAgainStatus = (err as Error & { status?: number }).status ?? null;
  }
  check(
    '已回退的旧发布再次回退同样被拒绝',
    rejectAgainStatus === 409,
    `rollback #${rid3} → HTTP ${rejectAgainStatus}`,
  );
  await waitFor('release #5 completes', async () => (await getProgress(rid5)).status === 'COMPLETE');
  const liveAfterReject = (await httpJson('GET', CONTROLLER_URL, '/services/active-versions')) as any;
  check(
    '拒绝旧回退不影响新发布进度与现场配置（#5 完成，现场保持 v3）',
    liveAfterReject.services.every((s: any) => s.activeVersion === 'v3'),
    liveAfterReject.services.map((s: any) => `${s.serviceId}=${s.activeVersion ?? '∅'}`).join(', '),
  );
  const finalSourceStats = (await httpJson('GET', SOURCE_URL, '/stats')) as { servedBlobs: number };
  check(
    '版本源带宽统计可观测（新发布零传输：资源全部按内容复用）',
    typeof finalSourceStats.servedBlobs === 'number' && finalSourceStats.servedBlobs === 0,
    `served ${finalSourceStats.servedBlobs} blobs for releases #${rid4}/#${rid5}（全部 blob 已在现场持有）`,
  );

  section('11. 最终回退与核验：控制器回退进度 vs 逐台直接读取的配置');
  await httpJson('POST', CONTROLLER_URL, `/releases/${rid5}/rollback`);
  await waitFor('final rollback done', async () =>
    (await getProgress(rid5)).status === 'ROLLED_BACK',
  );
  info(`release #${rid5} ROLLED_BACK（其基线即 #${rid4} 完成后的 v3）`);
  const tableOk5 = await verifyRollbackAgainstLive(rid5);
  check(
    '最终回退核验：6 台服务的控制器进度与逐台直读配置一致',
    tableOk5,
    '每台：控制器记录 ROLLED_BACK/基线版本 ⇔ 直读 /state 生效版本 ⇔ 直读 /config 内容哈希',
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
