/**
 * 同名版本名“配置修订”端到端验证命令（验收脚本，一条命令，预算 80 秒）。
 *
 * 运行：npm run verify  （或 node --no-warnings src/cli/verify-revisions.ts）
 *
 * 在隔离的 data/revision-verify/ 目录与动态端口上拉起 1 个版本源 + 5 台服务 +
 * 1 个控制器，使用自带夹具构造“同一个版本名 v3 的两份修订 r1 / r2”，逐项报告：
 *   1. 半途更换清单：创建发布时锁定 v3@r1，源端随后把 manifest-v3.json 原地换成
 *      v3@r2（含路径改名但哈希不变的资源 + 一个新资源）；本次发布始终应用锁定 r1。
 *   2. 重启接续：发布暂停在 batch-1 已生效、batch-2/3 未放行时杀死控制器，
 *      用同一 data-dir 重启，断言锁定清单、修订键、暂停位、批次进度全部接续。
 *   3. 逐台切换：轮询每台服务的真实 /state，记录 5 台服务按
 *      batch-1{svc-1,svc-2} -> batch-2{svc-3,svc-4} -> batch-3{svc-5}
 *      的顺序各自切换到 v3@r1 的时间线；暂停窗口内只有首批两台切换。
 *   4. 断源回退：杀死版本源后回退，逐台比对“发布前直读快照”，每台都精确恢复
 *      自己发布前实际生效的完整清单（v1@rev-v1 / v2@rev-v2，含全部文件内容）。
 * 附加验证：之后源端在线提供 r2，再发布一次同名 v3 修订，证明 SHA-256 跨路径
 * 复用（改名资源零新增传输）、服务按实际修订判断是否切换/是否已生效、直读每次
 * 返回一份完整生效清单。
 *
 * 全部断言通过退出码 0，否则 1；78 秒硬预算退出码 2。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { rm, writeFile, mkdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createServer } from 'node:net';
import { httpJson } from '../shared/http.ts';
import { sleep, sha256Buffer } from '../shared/util.ts';
import type { ReleaseProgress, ServiceState, VersionManifest } from '../shared/protocol.ts';

const ROOT = join(import.meta.dirname, '..', '..');
const WORK = join(ROOT, 'data', 'revision-verify');
const VROOT = join(WORK, 'versions');
const BLOB_DIR = join(VROOT, 'blobs');
const MANIFEST_DIR = join(VROOT, 'manifests');
const REGISTRY_FILE = join(WORK, 'services.json');
const PLAN_FILE = join(WORK, 'release-plan.json');

const TICK_POLL_MS = 100;
const STEP_TIMEOUT_MS = 25_000;
const HARD_BUDGET_MS = 78_000;
const VERBOSE = process.env.VERBOSE === '1';

const SERVICE_IDS = ['svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5'];
const BATCH_ORDER = [
  { batch: 'batch-1', serviceIds: ['svc-1', 'svc-2'] },
  { batch: 'batch-2', serviceIds: ['svc-3', 'svc-4'] },
  { batch: 'batch-3', serviceIds: ['svc-5'] },
];
const INITIAL_VERSION: Record<string, string> = {
  'svc-1': 'v1',
  'svc-2': 'v2',
  'svc-3': 'v1',
  'svc-4': 'v2',
  'svc-5': 'v1',
};

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}
interface FullConfig {
  version: string;
  revision: string;
  manifestKey?: string;
  effective?: boolean;
  files: { path: string; hash: string; size: number; content: string }[];
}

const results: CheckResult[] = [];
const children: ChildProcess[] = [];
const childLogs = new Map<ChildProcess, { label: string; buf: string }>();
const expectedKills = new WeakSet<ChildProcess>();

function section(title: string): void {
  process.stdout.write(`\n${'═'.repeat(80)}\n  ${title}\n${'═'.repeat(80)}\n`);
}

function check(name: string, ok: boolean, detail: string): void {
  results.push({ name, ok, detail });
  process.stdout.write(`  ${ok ? '✅' : '❌'} ${name}\n     ${detail}\n`);
}

function info(message: string): void {
  process.stdout.write(`  ▸ ${message}\n`);
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const port = (srv.address() as { port: number }).port;
      srv.close(() => resolve(port));
    });
    srv.on('error', reject);
  });
}

function spawnNode(script: string, args: string[], label: string): ChildProcess {
  const child = spawn(process.execPath, [join(ROOT, script), ...args], {
    cwd: ROOT,
    env: { ...process.env, NODE_NO_WARNINGS: '1', RELEASE_TICK_MS: '120' },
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
      process.stdout.write(
        `     \x1b[31m[${label}] exited ${code}${signal ? `/${signal}` : ''}, last logs:\x1b[0m\n`,
      );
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
    await sleep(TICK_POLL_MS);
  }
  throw new Error(`timeout waiting for: ${description}${lastErr ? ` (${String(lastErr)})` : ''}`);
}

function kill(child: ChildProcess | undefined): Promise<void> {
  return new Promise((resolve) => {
    if (!child || child.killed) return resolve();
    expectedKills.add(child);
    child.once('exit', () => resolve());
    child.kill('SIGTERM');
    setTimeout(() => {
      if (child && !child.killed) child.kill('SIGKILL');
    }, 3000);
  });
}

// ---------------------------------------------------------------------------
// 夹具：构造 v1/v2 起始清单与 v3 的两份同名修订
// ---------------------------------------------------------------------------
function blobContent(name: string, body: string, size: number): Buffer {
  const header = `# resource: ${name}\n# generated by verify-revisions.ts\n\n${body}\n`;
  const padding = '\n'.repeat(Math.max(0, Math.ceil((size - header.length) / 1)));
  return Buffer.from((header + padding).slice(0, size));
}

const APP_YAML = blobContent(
  'app.yaml',
  'service:\n  name: field-app\n  shared: true\n  log_level: info\n',
  4096,
);
const DB_YAML = blobContent(
  'db.yaml',
  'database:\n  driver: sqlite\n  pool: 8\n  shared: true\n',
  4096,
);
const V1_NOTE = blobContent('v1-note.txt', 'only present in version v1\n', 2048);
const V2_NOTE = blobContent('v2-note.txt', 'only present in version v2\n', 2048);
const FEATURE_A = blobContent(
  'feature-a.conf',
  'feature:\n  id: A\n  enabled: true\n  rollout: batch\n',
  16_384,
);
const FEATURE_B = blobContent(
  'feature-b.conf',
  'feature:\n  id: B\n  enabled: true\n  requires: [feature-a]\n',
  16_384,
);
const FEATURE_C = blobContent(
  'feature-c.conf',
  'feature:\n  id: C\n  enabled: true\n  revision: r2\n',
  8192,
);

function makeManifest(version: string, revision: string, files: [string, Buffer][]): VersionManifest {
  const blobs = files.map(([path, data]) => ({
    path,
    hash: sha256Buffer(data),
    size: data.length,
  }));
  blobs.sort((a, b) => a.path.localeCompare(b.path));
  return { version, revision, blobs };
}

const M_V1 = makeManifest('v1', 'rev-v1', [
  ['config/app.yaml', APP_YAML],
  ['config/db.yaml', DB_YAML],
  ['v1-note.txt', V1_NOTE],
]);
const M_V2 = makeManifest('v2', 'rev-v2', [
  ['config/app.yaml', APP_YAML],
  ['config/db.yaml', DB_YAML],
  ['v2-note.txt', V2_NOTE],
]);
/** 发布 R1 创建时源端提供的 v3 修订 r1（锁定对象） */
const M_V3_R1 = makeManifest('v3', 'r1', [
  ['config/app.yaml', APP_YAML],
  ['config/db.yaml', DB_YAML],
  ['features/feature-a.conf', FEATURE_A],
  ['features/feature-b.conf', FEATURE_B],
]);
/** 半途更新后源端同名 manifest-v3.json 的修订 r2：feature-a 改路径、内容哈希不变，新增 feature-c */
const M_V3_R2 = makeManifest('v3', 'r2', [
  ['config/app.yaml', APP_YAML],
  ['config/db.yaml', DB_YAML],
  ['features/renamed/feature-a.conf', FEATURE_A],
  ['features/feature-b.conf', FEATURE_B],
  ['features/feature-c.conf', FEATURE_C],
]);

const H_FA = sha256Buffer(FEATURE_A);
const H_FC = sha256Buffer(FEATURE_C);
const R1_KEY = 'v3@r1';
const R2_KEY = 'v3@r2';

async function writeManifestFile(m: VersionManifest): Promise<void> {
  await writeFile(join(MANIFEST_DIR, `manifest-${m.version}.json`), JSON.stringify(m, null, 2) + '\n');
}

function configSignature(cfg: FullConfig): string {
  return JSON.stringify({
    version: cfg.version,
    revision: cfg.revision,
    files: cfg.files
      .map((f) => [f.path, f.hash, f.size, f.content])
      .sort((a, b) => String(a[0]).localeCompare(String(b[0]))),
  });
}

async function getProgress(controllerUrl: string, id: number): Promise<ReleaseProgress> {
  return (await httpJson('GET', controllerUrl, `/releases/${id}`)) as ReleaseProgress;
}

async function getConfig(baseUrl: string): Promise<FullConfig> {
  return (await httpJson('GET', baseUrl, '/config')) as FullConfig;
}

async function main(): Promise<void> {
  const startedAt = Date.now();
  const deadlineTimer = setTimeout(() => {
    console.error('\nFATAL: verify exceeded 78s hard budget');
    for (const c of children) void kill(c);
    process.exit(2);
  }, HARD_BUDGET_MS);

  // ---- 0. 准备隔离夹具目录与动态端口 -------------------------------------
  await rm(WORK, { recursive: true, force: true });
  await mkdir(BLOB_DIR, { recursive: true });
  await mkdir(MANIFEST_DIR, { recursive: true });
  const sourcePort = await freePort();
  const controllerPort = await freePort();
  const servicePorts = await Promise.all(SERVICE_IDS.map(() => freePort()));
  const sourceUrl = `http://127.0.0.1:${sourcePort}`;
  const controllerUrl = `http://127.0.0.1:${controllerPort}`;
  const serviceUrl = (i: number): string => `http://127.0.0.1:${servicePorts[i]}`;

  const contentByHash = new Map<string, Buffer>();
  for (const data of [APP_YAML, DB_YAML, V1_NOTE, V2_NOTE, FEATURE_A, FEATURE_B, FEATURE_C]) {
    contentByHash.set(sha256Buffer(data), data);
  }
  for (const [hash, data] of contentByHash) {
    await writeFile(join(BLOB_DIR, hash), data);
  }
  await writeManifestFile(M_V1);
  await writeManifestFile(M_V2);
  await writeManifestFile(M_V3_R1); // 初始同名清单 = r1

  const registry = SERVICE_IDS.map((id, i) => ({
    id,
    baseUrl: serviceUrl(i),
    initialVersion: INITIAL_VERSION[id],
    dataDir: join(WORK, `svc-${i + 1}`),
  }));
  await writeFile(REGISTRY_FILE, JSON.stringify(registry, null, 2) + '\n');
  await writeFile(PLAN_FILE, JSON.stringify({ targetVersion: 'v3', batchOrder: BATCH_ORDER }, null, 2) + '\n');
  info(`isolated workspace: ${WORK}`);
  info(`ports: source=${sourcePort} controller=${controllerPort} services=${servicePorts.join(',')}`);

  // ---- 1. 拉起 7 个进程并播种 v1/v2 混合起始状态 --------------------------
  section('0/5 启动现场：版本源(r1) + 5 台服务 + 控制器');
  let sourceProc = spawnNode(
    'src/source/source.ts',
    [`--port=${sourcePort}`, `--root=${VROOT}`, '--max-concurrent=4', '--delay-ms=40'],
    'source',
  );
  await waitHttp(sourceUrl);
  for (let i = 0; i < SERVICE_IDS.length; i++) {
    const id = SERVICE_IDS[i]!;
    spawnNode(
      'src/service/service.ts',
      [`--id=${id}`, `--port=${servicePorts[i]}`, `--data-dir=${join(WORK, `svc-${i + 1}`)}`],
      id,
    );
    await waitHttp(serviceUrl(i));
  }
  let controllerProc: ChildProcess | undefined = spawnNode(
    'src/cli/controller.ts',
    [`--port=${controllerPort}`, `--data-dir=${join(WORK, 'controller')}`, `--source=${sourceUrl}`, `--registry=${REGISTRY_FILE}`],
    'controller',
  );
  await waitHttp(controllerUrl);
  info('7 processes are up');

  spawnNode('src/cli/seed.ts', [`--source=${sourceUrl}`, `--services=${REGISTRY_FILE}`], 'seed');
  await waitFor('seed completed', async () => {
    const av = (await httpJson('GET', controllerUrl, '/services/active-versions')) as {
      services: { activeVersion: string | null }[];
    };
    return av.services.every((s) => s.activeVersion !== null);
  });
  const initialActive = (await httpJson('GET', controllerUrl, '/services/active-versions')) as {
    services: { serviceId: string; activeVersion: string | null; activeRevision: string | null }[];
  };
  info(
    'initial active revisions: ' +
      initialActive.services.map((s) => `${s.serviceId}=${s.activeVersion}@${s.activeRevision}`).join(', '),
  );
  check(
    '起始为 v1/v2 混合、且每台都有明确修订身份',
    new Set(initialActive.services.map((s) => s.activeVersion)).size >= 2 &&
      initialActive.services.every((s) => Boolean(s.activeRevision)),
    initialActive.services.map((s) => `${s.serviceId}:${s.activeVersion}@${s.activeRevision}`).join(', '),
  );

  // 发布前每台服务“实际生效的完整清单”直读快照（回退比对基准）
  const baselineConfigs: FullConfig[] = [];
  for (let i = 0; i < SERVICE_IDS.length; i++) {
    const cfg = await getConfig(serviceUrl(i));
    baselineConfigs.push(cfg);
  }
  check(
    '发布前直读快照完整（每台返回完整文件列表与修订）',
    baselineConfigs.every((c) => c.files.length >= 3 && Boolean(c.revision) && c.effective === true),
    baselineConfigs.map((c, i) => `${SERVICE_IDS[i]}=${c.version}@${c.revision}/${c.files.length}files`).join(', '),
  );
  const baselineKeyById = new Map(
    initialActive.services.map((s) => [s.serviceId, `${s.activeVersion}@${s.activeRevision}`]),
  );

  // ---- 切换时间线轮询（逐台切换证据，直连每台服务 /state） ---------------
  // 直连服务而不经控制器：控制器重启窗口内时间线也不中断。
  const timeline: { serviceId: string; key: string; atMs: number }[] = [];
  const seenR1 = new Set<string>();
  const releaseCreatedAt = Date.now();
  const timelineTimer = setInterval(() => {
    void (async () => {
      const outcomes = await Promise.allSettled(
        SERVICE_IDS.map(async (id, i) => {
          const st = (await httpJson('GET', serviceUrl(i), '/state')) as ServiceState;
          return { id, key: st.activeManifestKey };
        }),
      );
      const atMs = Date.now() - releaseCreatedAt;
      // allSettled 按 SERVICE_IDS 顺序返回，同一轮观测按注册表顺序记录
      outcomes.forEach((outcome) => {
        if (outcome.status !== 'fulfilled') return;
        const { id, key } = outcome.value;
        if (key === R1_KEY && !seenR1.has(id)) {
          seenR1.add(id);
          timeline.push({ serviceId: id, key: R1_KEY, atMs });
        }
      });
    })();
  }, 100);
  timelineTimer.unref?.();

  // ---- 2. 创建发布 R1：锁定 v3@r1 ----------------------------------------
  section('1/5 创建发布并锁定清单：目标版本名 v3，锁定修订 r1');
  const created = (await httpJson('POST', controllerUrl, '/releases', {
    targetVersion: 'v3',
    batchOrder: BATCH_ORDER,
  })) as { releaseId: number };
  const rid1 = created.releaseId;
  info(`release #${rid1} created against source currently serving ${R1_KEY}`);
  const locked1 = (await httpJson('GET', controllerUrl, `/releases/${rid1}/manifest`)) as {
    targetVersion: string;
    targetRevision: string;
    targetManifestKey: string;
    manifest: VersionManifest;
  };
  check(
    '创建发布即锁定本次清单：进度与锁定接口都记录 v3@r1',
    locked1.targetVersion === 'v3' &&
      locked1.targetRevision === 'r1' &&
      locked1.targetManifestKey === R1_KEY &&
      (await getProgress(controllerUrl, rid1)).targetManifestKey === R1_KEY,
    `locked=${locked1.targetManifestKey}, resources=${locked1.manifest.blobs.length}, ` +
      `paths=[${locked1.manifest.blobs.map((b) => b.path).join(', ')}]`,
  );

  // ---- 3. 暂停窗口：首批逐台切换，后续批次不动 ----------------------------
  section('2/5 暂停语义 + 逐台切换（首批 batch-1）');
  await waitFor('batch-1 admitted', async () => (await getProgress(controllerUrl, rid1)).batches[0]!.admitted);
  await httpJson('POST', controllerUrl, `/releases/${rid1}/pause`);
  await waitFor('batch-1 effective while paused', async () => {
    return (await getProgress(controllerUrl, rid1)).batches[0]!.status === 'EFFECTIVE';
  });
  let p = await getProgress(controllerUrl, rid1);
  check(
    '暂停中 batch-1 照常切换生效，batch-2/3 保持 WAITING',
    p.paused === true &&
      p.batches[0]!.status === 'EFFECTIVE' &&
      p.batches[1]!.status === 'WAITING' &&
      p.batches[2]!.status === 'WAITING' &&
      !p.batches[1]!.admitted &&
      !p.batches[2]!.admitted,
    p.batches.map((b) => `${b.batch}=${b.status}${b.admitted ? '(admitted)' : ''}`).join(' / '),
  );
  const midActive = (await httpJson('GET', controllerUrl, '/services/active-versions')) as {
    services: { serviceId: string; activeManifestKey: string | null }[];
  };
  const keyAtPause = new Map(midActive.services.map((s) => [s.serviceId, s.activeManifestKey]));
  check(
    '逐台切换第 1 段：仅 svc-1/svc-2 已到 v3@r1，其余 3 台仍是发布前修订',
    keyAtPause.get('svc-1') === R1_KEY &&
      keyAtPause.get('svc-2') === R1_KEY &&
      keyAtPause.get('svc-3') === baselineKeyById.get('svc-3') &&
      keyAtPause.get('svc-4') === baselineKeyById.get('svc-4') &&
      keyAtPause.get('svc-5') === baselineKeyById.get('svc-5'),
    SERVICE_IDS.map((id) => `${id}=${keyAtPause.get(id) ?? '∅'}`).join(', '),
  );

  // ---- 4. 半途更换同名清单：源端原地更新为 r2 -----------------------------
  section('3/5 半途更换清单：源端 manifest-v3.json 由 r1 原地更新为 r2');
  await writeManifestFile(M_V3_R2);
  const sourceNow = (await httpJson('GET', sourceUrl, '/manifests/v3')) as VersionManifest;
  const sourceHasRename = sourceNow.blobs.some((b) => b.path === 'features/renamed/feature-a.conf' && b.hash === H_FA);
  const sourceHasC = sourceNow.blobs.some((b) => b.hash === H_FC);
  check(
    '源端同名清单已更新为 r2（同版本名 v3：路径改名复用 H_FA + 新增 H_FC）',
    sourceNow.version === 'v3' && sourceNow.revision === 'r2' && sourceHasRename && sourceHasC,
    `source now serves v3@${sourceNow.revision} with ${sourceNow.blobs.length} resources; ` +
      `renamed-path hash=${H_FA.slice(0, 8)} (unchanged content), new hash=${H_FC.slice(0, 8)}`,
  );
  await sleep(500); // 让若干编排 tick 经过，确认引擎不会回头重读源端
  const lockedAfterSwap = (await httpJson('GET', controllerUrl, `/releases/${rid1}/manifest`)) as {
    targetRevision: string;
    manifest: VersionManifest;
  };
  const progressAfterSwap = await getProgress(controllerUrl, rid1);
  check(
    '发布锁定不受源端换清单影响：R1 仍是 v3@r1 与旧路径集合',
    lockedAfterSwap.targetRevision === 'r1' &&
      progressAfterSwap.targetManifestKey === R1_KEY &&
      lockedAfterSwap.manifest.blobs.some((b) => b.path === 'features/feature-a.conf') &&
      !lockedAfterSwap.manifest.blobs.some((b) => b.path === 'features/renamed/feature-a.conf') &&
      !lockedAfterSwap.manifest.blobs.some((b) => b.hash === H_FC),
    `locked paths=[${lockedAfterSwap.manifest.blobs.map((b) => b.path).join(', ')}]`,
  );

  // ---- 5. 控制器重启：按原清单 + 批次进度接续 -----------------------------
  section('4/5 控制器重启接续（同一 data-dir，发布仍暂停在原进度）');
  info('killing controller process while release #' + rid1 + ' is PAUSED at batch-1 EFFECTIVE…');
  await kill(controllerProc);
  await sleep(300);
  controllerProc = spawnNode(
    'src/cli/controller.ts',
    [`--port=${controllerPort}`, `--data-dir=${join(WORK, 'controller')}`, `--source=${sourceUrl}`, `--registry=${REGISTRY_FILE}`],
    'controller',
  );
  await waitHttp(controllerUrl);
  const afterRestart = await getProgress(controllerUrl, rid1);
  const lockedRestart = (await httpJson('GET', controllerUrl, `/releases/${rid1}/manifest`)) as {
    targetManifestKey: string;
  };
  check(
    '重启后发布、暂停位、锁定修订与批次进度全部从 SQLite 恢复',
    afterRestart.status === 'PAUSED' &&
      afterRestart.paused === true &&
      afterRestart.targetManifestKey === R1_KEY &&
      lockedRestart.targetManifestKey === R1_KEY &&
      afterRestart.batches[0]!.status === 'EFFECTIVE' &&
      afterRestart.batches[0]!.admitted === true &&
      afterRestart.batches[1]!.admitted === false &&
      afterRestart.batches[2]!.admitted === false,
    `status=${afterRestart.status} paused=${afterRestart.paused} target=${afterRestart.targetManifestKey}; ` +
      `admitted=[${afterRestart.batches.map((b) => b.admitted ? 1 : 0).join(',')}]`,
  );
  await waitFor('restarted controller sees source still online', async () => {
    const h = (await httpJson('GET', controllerUrl, '/healthz')) as { sourceOnline: boolean };
    return h.sourceOnline === true;
  });
  check(
    '重启后没有重新拉取源端新清单：锁定接口仍是 r1（源端当前已是 r2）',
    lockedRestart.targetManifestKey === R1_KEY,
    `source serves ${R2_KEY} now; release lock remains ${lockedRestart.targetManifestKey}`,
  );

  // ---- 6. 恢复：按原顺序应用锁定 r1，五台逐台切换 --------------------------
  section('5/5a 恢复发布：各批按原顺序应用锁定的 v3@r1');
  await httpJson('POST', controllerUrl, `/releases/${rid1}/resume`);
  await waitFor('R1 complete applying locked r1', async () => (await getProgress(controllerUrl, rid1)).status === 'COMPLETE', 30_000);
  p = await getProgress(controllerUrl, rid1);
  check(
    'R1 三批全部 EFFECTIVE，且进度始终保留版本名 v3 + 修订 r1',
    p.status === 'COMPLETE' &&
      p.targetVersion === 'v3' &&
      p.targetRevision === 'r1' &&
      p.batches.every((b) => b.status === 'EFFECTIVE') &&
      p.batches.every((b) => b.services.every((s) => s.activeRevision === 'r1')),
    p.batches.map((b) => `${b.batch}=${b.status}`).join(' / '),
  );

  const finalActive = (await httpJson('GET', controllerUrl, '/services/active-versions')) as {
    services: { serviceId: string; activeVersion: string | null; activeRevision: string | null; activeManifestKey: string | null }[];
  };
  check(
    '五台服务实际在用修订全部为 v3@r1（同名 v3 与源端当前 r2 明确区分）',
    finalActive.services.every((s) => s.activeVersion === 'v3' && s.activeManifestKey === R1_KEY),
    finalActive.services.map((s) => `${s.serviceId}=${s.activeVersion}@${s.activeRevision}`).join(', '),
  );

  // 时间线顺序断言：等轮询器把 5 台的首次 r1 切换都观测到（避免 COMPLETE 刚可见时
  // 轮询尚未采样到最后一台的竞态），再按首次观测时间排序后核对批次秩。
  await waitFor('timeline watcher observed all five R1 switches', () => seenR1.size === SERVICE_IDS.length, 10_000);
  timeline.sort(
    (a, b) => a.atMs - b.atMs || SERVICE_IDS.indexOf(a.serviceId) - SERVICE_IDS.indexOf(b.serviceId),
  );
  const batchRank = (serviceId: string): number =>
    BATCH_ORDER.findIndex((b) => b.serviceIds.includes(serviceId));
  const ranked = timeline.map((t) => batchRank(t.serviceId));
  const seq = timeline.map((t) => t.serviceId);
  const seqOk =
    timeline.length === SERVICE_IDS.length &&
    ranked.every((r, i) => i === 0 || r >= ranked[i - 1]!) &&
    seq.slice(0, 2).sort().join(',') === ['svc-1', 'svc-2'].sort().join(',') &&
    seq[4] === 'svc-5';
  process.stdout.write('     逐台切换时间线（直连各服务 /state，首次观测到 v3@r1，毫秒相对创建）:\n');
  for (const t of timeline) {
    process.stdout.write(`       +${String(t.atMs).padStart(5)}ms  ${t.serviceId} -> ${t.key} (batch-${batchRank(t.serviceId) + 1})\n`);
  }
  check(
    '逐台切换顺序符合批次门：batch-1{svc-1,svc-2} → batch-2{svc-3,svc-4} → batch-3{svc-5}',
    seqOk,
    `observed order: ${seq.join(' -> ')}; batch ranks: [${ranked.join(',')}]`,
  );

  // 配置直读：每台一份完整的 r1 清单，与锁定内容逐路径/哈希/内容一致
  const r1Readings: FullConfig[] = [];
  let readsOk = true;
  const readDetails: string[] = [];
  for (let i = 0; i < SERVICE_IDS.length; i++) {
    const cfg = await httpJson('GET', controllerUrl, `/services/${SERVICE_IDS[i]}/config`) as FullConfig;
    r1Readings.push(cfg);
    const expectedMap = new Map(M_V3_R1.blobs.map((b) => [b.path, b.hash]));
    const actualMap = new Map(cfg.files.map((f) => [f.path, f.hash]));
    const ok =
      cfg.version === 'v3' &&
      cfg.revision === 'r1' &&
      cfg.manifestKey === R1_KEY &&
      cfg.files.length === M_V3_R1.blobs.length &&
      [...expectedMap].every(([path, hash]) => actualMap.get(path) === hash) &&
      !actualMap.has('features/renamed/feature-a.conf') &&
      !actualMap.has('features/feature-c.conf');
    if (!ok) readsOk = false;
    readDetails.push(`${SERVICE_IDS[i]}:${cfg.version}@${cfg.revision}/${cfg.files.length}files`);
  }
  check(
    '配置直读保留原版本名并区分同名修订：5 次直读均返回完整且与锁定 r1 逐哈希吻合的清单',
    readsOk,
    readDetails.join(', '),
  );
  const again = await getConfig(serviceUrl(0));
  check(
    '同一服务重复直读结果稳定（每次都是同一份完整生效清单）',
    configSignature(again) === configSignature(r1Readings[0]!),
    'two consecutive /config reads on svc-1 identical',
  );

  // ---- 7. 断源回退：每台恢复发布前实际生效的完整清单 -----------------------
  section('5/5b 断源回退：杀死版本源，逐台恢复发布前自己的完整清单');
  await kill(sourceProc);
  sourceProc = undefined as unknown as ChildProcess;
  info('version source killed; waiting for controller to mark it offline');
  await waitFor('controller notices source offline', async () => {
    const h = (await httpJson('GET', controllerUrl, '/healthz')) as { sourceOnline: boolean };
    return h.sourceOnline === false;
  }, 8_000);
  await httpJson('POST', controllerUrl, `/releases/${rid1}/rollback`);
  await waitFor('R1 rollback complete offline', async () => (await getProgress(controllerUrl, rid1)).status === 'ROLLED_BACK', 25_000);
  const rbProgress = await getProgress(controllerUrl, rid1);
  const rollbackEvents = rbProgress.events.filter((e) => e.type === 'SERVICE_ROLLED_BACK');
  check(
    '回退在版本源断开下完成，且逐台事件记录了各自基线修订',
    rbProgress.status === 'ROLLED_BACK' && rollbackEvents.length === 5 &&
      rollbackEvents.every((e) => /v[12]@rev-v[12]/.test(e.message)),
    rollbackEvents.map((e) => e.message.split(';')[0]!.replace(/^.*restored /, '')).join(' | '),
  );
  let rollbackAllExact = true;
  for (let i = 0; i < SERVICE_IDS.length; i++) {
    const id = SERVICE_IDS[i]!;
    const restored = (await httpJson('GET', controllerUrl, `/services/${id}/config`)) as FullConfig;
    const base = baselineConfigs[i]!;
    const exact = configSignature(restored) === configSignature(base);
    if (!exact) rollbackAllExact = false;
    check(
      `回退精确恢复 ${id} 发布前实际生效的完整清单（${base.version}@${base.revision}）`,
      exact && restored.version === base.version && restored.revision === base.revision && restored.files.length === base.files.length,
      exact
        ? `restored ${restored.version}@${restored.revision}, ${restored.files.length} file(s) path/hash/content identical to pre-release snapshot`
        : `mismatch: got ${restored.version}@${restored.revision} ${restored.files.length} files vs baseline ${base.version}@${base.revision} ${base.files.length}`,
    );
  }
  const afterRollbackActive = (await httpJson('GET', controllerUrl, '/services/active-versions')) as {
    services: { serviceId: string; activeVersion: string | null; activeRevision: string | null }[];
  };
  check(
    '回退后 active-versions 与发布前快照逐台一致（版本名 + 修订）',
    afterRollbackActive.services.every((s) => `${s.activeVersion}@${s.activeRevision}` === baselineKeyById.get(s.serviceId)),
    afterRollbackActive.services.map((s) => `${s.serviceId}=${s.activeVersion}@${s.activeRevision}`).join(', '),
  );

  // ---- 8. 附加：同名修订 r2 的正式发布 + 跨路径 SHA-256 复用 --------------
  section('附加验证 A：源端恢复在线并提供 r2，用同一版本名 v3 再发一次修订');
  const source2 = spawnNode(
    'src/source/source.ts',
    [`--port=${sourcePort}`, `--root=${VROOT}`, '--max-concurrent=4', '--delay-ms=20'],
    'source-r2',
  );
  await waitHttp(sourceUrl);
  await waitFor('controller notices source back online', async () => {
    const h = (await httpJson('GET', controllerUrl, '/healthz')) as { sourceOnline: boolean };
    return h.sourceOnline === true;
  }, 8_000);

  // 记录 R2 前每台持有的哈希集合（R1 后 r1 全部资源都在本机，回退不删 blob）
  const heldBeforeR2: Set<string>[] = [];
  for (let i = 0; i < SERVICE_IDS.length; i++) {
    const st = (await httpJson('GET', serviceUrl(i), '/state')) as ServiceState;
    heldBeforeR2.push(new Set(st.blobs.map((b) => b.hash)));
  }

  const created2 = (await httpJson('POST', controllerUrl, '/releases', {
    targetVersion: 'v3',
    batchOrder: BATCH_ORDER,
  })) as { releaseId: number };
  const rid2 = created2.releaseId;
  const locked2 = (await httpJson('GET', controllerUrl, `/releases/${rid2}/manifest`)) as {
    targetRevision: string;
    targetManifestKey: string;
    manifest: VersionManifest;
  };
  check(
    '同一版本名 v3 可再次发布配置修订：R2 锁定 v3@r2，与 R1 的 v3@r1 并存可区分',
    rid2 > rid1 && locked2.targetRevision === 'r2' && locked2.targetManifestKey === R2_KEY &&
      locked2.manifest.blobs.some((b) => b.path === 'features/renamed/feature-a.conf') &&
      locked2.manifest.blobs.some((b) => b.hash === H_FC),
    `release #${rid1}=${R1_KEY} (rolled back), release #${rid2}=${R2_KEY} (new); r2 has ${locked2.manifest.blobs.length} resources`,
  );
  await waitFor('R2 (same version name, revision r2) completes', async () => {
    return (await getProgress(controllerUrl, rid2)).status === 'COMPLETE';
  }, 30_000);

  // 每台新增的 blob 必须恰好只有 r2 唯一新内容 H_FC；改名资源 H_FA 因哈希不变被复用
  const reuseDetails: string[] = [];
  let reuseOk = true;
  for (let i = 0; i < SERVICE_IDS.length; i++) {
    const st = (await httpJson('GET', serviceUrl(i), '/state')) as ServiceState;
    const nowHas = new Set(st.blobs.map((b) => b.hash));
    const added = [...nowHas].filter((h) => !heldBeforeR2[i]!.has(h));
    const faHeldOnce = st.blobs.filter((b) => b.hash === H_FA).length === 1;
    const ok = added.length === 1 && added[0] === H_FC && faHeldOnce;
    if (!ok) reuseOk = false;
    reuseDetails.push(
      `${SERVICE_IDS[i]}+[${added.map((h) => h.slice(0, 8)).join(',') || 'none'}]`,
    );
  }
  check(
    '资源继续按 SHA-256 复用：路径变化但内容相同的 feature-a(H_FA) 零新增，仅补齐新资源 feature-c(H_FC)',
    reuseOk,
    `new blobs per service during R2: ${reuseDetails.join('; ')} (expected only ${H_FC.slice(0, 8)})`,
  );

  let r2ReadOk = true;
  const r2Details: string[] = [];
  for (let i = 0; i < SERVICE_IDS.length; i++) {
    const cfg = (await httpJson('GET', controllerUrl, `/services/${SERVICE_IDS[i]}/config`)) as FullConfig;
    const expectedMap = new Map(M_V3_R2.blobs.map((b) => [b.path, b.hash]));
    const actualMap = new Map(cfg.files.map((f) => [f.path, f.hash]));
    const ok =
      cfg.version === 'v3' &&
      cfg.revision === 'r2' &&
      cfg.files.length === M_V3_R2.blobs.length &&
      [...expectedMap].every(([path, hash]) => actualMap.get(path) === hash);
    if (!ok) r2ReadOk = false;
    r2Details.push(`${SERVICE_IDS[i]}=${cfg.version}@${cfg.revision}/${cfg.files.length}f`);
  }
  check(
    'R2 直读：五台都返回 v3@r2 的完整生效清单（含改名路径与 feature-c）',
    r2ReadOk,
    r2Details.join(', '),
  );

  // 服务按“实际修订”判断是否需要切换 / 是否已生效
  section('附加验证 B：服务按实际修订判定切换（同名 v3 的 r1/r2）');
  const svc1 = serviceUrl(0);
  const idempotentR2 = (await httpJson('POST', svc1, '/pull-and-activate', {
    manifest: M_V3_R2,
    sources: [],
  })) as { switched: boolean; activeManifestKey: string };
  check(
    '已是 r2 时重复下发 r2：服务判定无需切换（switched=false，幂等）',
    idempotentR2.switched === false && idempotentR2.activeManifestKey === R2_KEY,
    `response switched=${idempotentR2.switched}, active=${idempotentR2.activeManifestKey}`,
  );
  const toR1 = (await httpJson('POST', svc1, '/pull-and-activate', {
    manifest: M_V3_R1,
    sources: [],
  })) as { switched: boolean; activeManifestKey: string };
  const cfgOnR1 = await getConfig(svc1);
  check(
    '同版本名 v3 下发旧修订 r1：按实际修订键判定需要切换并真的切回，直读随之返回 r1 完整清单',
    toR1.switched === true &&
      toR1.activeManifestKey === R1_KEY &&
      cfgOnR1.revision === 'r1' &&
      cfgOnR1.files.some((f) => f.path === 'features/feature-a.conf') &&
      !cfgOnR1.files.some((f) => f.path === 'features/renamed/feature-a.conf'),
    `switched=${toR1.switched} -> ${toR1.activeManifestKey}; config reads ${cfgOnR1.revision} with ${cfgOnR1.files.length} files`,
  );
  const idempotentR1 = (await httpJson('POST', svc1, '/pull-and-activate', {
    manifest: M_V3_R1,
    sources: [],
  })) as { switched: boolean };
  const backToR2 = (await httpJson('POST', svc1, '/pull-and-activate', {
    manifest: M_V3_R2,
    sources: [],
  })) as { switched: boolean; activeManifestKey: string };
  const cfgBackR2 = await getConfig(svc1);
  check(
    'r1 重复下发不切换；再下发 r2 切回，直读恢复 r2 的改名后完整清单',
    idempotentR1.switched === false &&
      backToR2.switched === true &&
      backToR2.activeManifestKey === R2_KEY &&
      cfgBackR2.revision === 'r2' &&
      cfgBackR2.files.some((f) => f.path === 'features/renamed/feature-a.conf' && f.hash === H_FA),
    `r1 re-push switched=${idempotentR1.switched}; r2 re-push switched=${backToR2.switched}; ` +
      `final config revision=${cfgBackR2.revision}, renamed path hash=${(cfgBackR2.files.find((f) => f.path === 'features/renamed/feature-a.conf')?.hash ?? '').slice(0, 8)}`,
  );

  clearInterval(timelineTimer);

  // ---- 9. 汇总与四项需求报告 ---------------------------------------------
  clearTimeout(deadlineTimer);
  const elapsedMs = Date.now() - startedAt;
  const budgetOk = elapsedMs < 80_000;
  check(
    `验证命令在 80 秒预算内完成（实际 ${(elapsedMs / 1000).toFixed(1)}s）`,
    budgetOk,
    `elapsed=${(elapsedMs / 1000).toFixed(2)}s, hard guard=78s / requirement=80s`,
  );

  const passed = results.filter((r) => r.ok).length;
  const failed = results.length - passed;

  section('结果汇总');
  for (const r of results) {
    process.stdout.write(`  ${r.ok ? '✅' : '❌'} ${r.name}\n`);
  }

  const headline = [
    {
      key: '半途更换清单',
      ok: results.some((r) => r.name.includes('源端同名清单已更新为 r2') && r.ok) &&
        results.some((r) => r.name.includes('发布锁定不受源端换清单影响') && r.ok),
    },
    {
      key: '重启接续',
      ok: results.some((r) => r.name.includes('重启后发布、暂停位、锁定修订与批次进度全部从 SQLite 恢复') && r.ok) &&
        results.some((r) => r.name.includes('重启后没有重新拉取源端新清单') && r.ok),
    },
    {
      key: '逐台切换',
      ok: results.some((r) => r.name.includes('逐台切换顺序符合批次门') && r.ok) &&
        results.some((r) => r.name.includes('逐台切换第 1 段') && r.ok),
    },
    {
      key: '断源回退',
      ok:
        results.filter((r) => r.name.startsWith('回退精确恢复')).length === SERVICE_IDS.length &&
        results.filter((r) => r.name.startsWith('回退精确恢复')).every((r) => r.ok) &&
        results.some((r) => r.name.includes('回退在版本源断开下完成') && r.ok) &&
        results.some((r) => r.name.includes('回退后 active-versions 与发布前快照逐台一致') && r.ok),
    },
  ];
  section('题目四项要求报告');
  for (const h of headline) {
    process.stdout.write(`  ${h.ok ? '✅' : '❌'} ${h.key}\n`);
  }

  const headlineOk = headline.every((h) => h.ok);
  process.stdout.write(`\n  ${passed}/${results.length} checks passed, ${failed} failed; elapsed ${(elapsedMs / 1000).toFixed(1)}s\n`);
  process.stdout.write(`  四项要求: ${headline.map((h) => `${h.key}=${h.ok ? 'PASS' : 'FAIL'}`).join('  ')}\n\n`);

  for (const child of children) child.kill('SIGTERM');
  setTimeout(() => process.exit(passed === results.length && headlineOk && budgetOk ? 0 : 1), 800);
}

main().catch((err) => {
  console.error('\nFATAL:', err instanceof Error ? err.stack : err);
  for (const child of children) {
    try {
      child.kill('SIGTERM');
    } catch {
      /* ignore */
    }
  }
  setTimeout(() => process.exit(1), 500);
});
