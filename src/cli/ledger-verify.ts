/**
 * 来源台账三场景验收（一条命令，预算 80 秒内完成）：
 *
 *   1. 来源回退：候选同伴 / 版本源失败时，台账只记录“最终提供且通过
 *      sha256 校验”的来源，并完整保留候选失败链；同时覆盖
 *      本地复用(local) / 具体同伴(peer) / 版本源(source) 三类。
 *   2. 断点补账：资源已落盘、/pull-and-activate 回包被故障注入丢弃、
 *      控制器随后重启 —— 重启后的修复扫描从服务端持久化凭据补齐全部账行；
 *      每次发布 × 每台服务 × 每份资源恰好一条；同版本再次发布独立记账。
 *   3. 离线查询：归档并回收热表明细后，杀掉版本源与全部现场服务
 *      （含故障候选替身），控制器仍能从本地归档/热库查到完整旧账；
 *      运维 CLI（只连控制器）同样可查、可归档。
 *
 * 拓扑（全部为本地回环端口，数据落在 data/ledger-verify/，自动重建）：
 *   8311 版本源        8301 svc-bad   （/blobs 对 feature 哈希注入 500）
 *   8302 svc-good     （/blobs 对 feature-b 注入 500）
 *   8303 svc-tgt      （v1 播种，发布目标）
 *   8304 svc-gap      （pull 提交后丢弃响应，用于断点场景）
 *   8305 svc-broken   （本进程内的故障候选替身：/state 声称持有，/blobs 全失败）
 *   8380 控制器
 *
 * 用法：node --no-warnings src/cli/ledger-verify.ts [--keep]
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer, type Server } from 'node:http';
import { rm, mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { httpJson, listen, sendJson } from '../shared/http.ts';
import { sleep, parseArgs } from '../shared/util.ts';
import { Store } from '../shared/store.ts';
import type { LedgerDocument, VersionManifest } from '../shared/protocol.ts';

const ROOT = join(import.meta.dirname, '..', '..');
const DATA = join(ROOT, 'data', 'ledger-verify');
const CTRL_DB = join(DATA, 'controller', 'controller.db');

const SOURCE_URL = 'http://127.0.0.1:8311';
const CTRL_URL = 'http://127.0.0.1:8380';
const BROKEN_PORT = 8305;
const URLS = {
  bad: 'http://127.0.0.1:8301',
  good: 'http://127.0.0.1:8302',
  tgt: 'http://127.0.0.1:8303',
  gap: 'http://127.0.0.1:8304',
  broken: `http://127.0.0.1:${BROKEN_PORT}`,
};

const TICK_MS = 120;
const STEP_TIMEOUT_MS = 20_000;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

const results: CheckResult[] = [];
const children: ChildProcess[] = [];
const expectedKills = new WeakSet<ChildProcess>();
const args = parseArgs(process.argv.slice(2));
const KEEP = args.keep === true;
const startedAt = Date.now();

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

function spawnNode(
  script: string,
  cliArgs: string[],
  label: string,
  extraEnv: Record<string, string> = {},
): ChildProcess {
  const child = spawn(process.execPath, [join(ROOT, script), ...cliArgs], {
    cwd: ROOT,
    env: {
      ...process.env,
      NODE_NO_WARNINGS: '1',
      RELEASE_TICK_MS: String(TICK_MS),
      ...extraEnv,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let buf = '';
  const absorb = (d: Buffer): void => {
    buf += d.toString();
    if (buf.length > 24_000) buf = buf.slice(-24_000);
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
        buf
          .split('\n')
          .filter(Boolean)
          .slice(-18)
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
    await sleep(80);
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
      if (!child.killed) child.kill('SIGKILL');
    }, 3000);
  });
}

async function getLedger(releaseId: number): Promise<LedgerDocument> {
  return (await httpJson('GET', CTRL_URL, `/releases/${releaseId}/ledger`)) as LedgerDocument;
}

async function putBlob(baseUrl: string, hash: string): Promise<void> {
  const data = await readFile(join(ROOT, 'config', 'versions', 'blobs', hash));
  const res = await fetch(`${baseUrl}/blobs/${hash}`, {
    method: 'PUT',
    body: new Uint8Array(data),
  });
  if (!res.ok) throw new Error(`PUT /blobs/${hash} -> ${res.status}`);
}

/** 进程内故障候选替身：/state 声称持有全部目标哈希，/blobs 一律 500 */
function startBrokenPeer(hashes: string[]): Promise<Server> {
  const server = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://localhost');
    if (req.method === 'GET' && url.pathname === '/healthz') {
      sendJson(res, 200, { ok: true, id: 'svc-broken' });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/state') {
      sendJson(res, 200, {
        id: 'svc-broken',
        activeVersion: 'v3',
        blobs: hashes.map((h) => ({ hash: h, size: 16384, refs: 1 })),
        activeBlobs: [],
      });
      return;
    }
    if (req.method === 'GET' && url.pathname.startsWith('/blobs/')) {
      sendJson(res, 500, { error: 'injected broken-peer failure' });
      return;
    }
    sendJson(res, 404, { error: 'not found on broken peer double' });
  });
  return listen(server, BROKEN_PORT).then(() => server);
}

function runOpsCli(cliArgs: string[]): Promise<{ code: number | null; stdout: string; stderr: string }> {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [join(ROOT, 'src', 'cli', 'ops.ts'), ...cliArgs], {
      cwd: ROOT,
      env: { ...process.env, NODE_NO_WARNINGS: '1', CONTROLLER: CTRL_URL },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout?.on('data', (d: Buffer) => (stdout += d.toString()));
    child.stderr?.on('data', (d: Buffer) => (stderr += d.toString()));
    child.on('exit', (code) => resolve({ code, stdout, stderr }));
  });
}

async function main(): Promise<void> {
  const overall = setTimeout(() => {
    console.error('\nFATAL: ledger-verify exceeded 70s budget');
    void cleanup();
    process.exit(2);
  }, 70_000);

  await rm(DATA, { recursive: true, force: true });
  await mkdir(DATA, { recursive: true });
  await writeFile(
    join(DATA, 'registry-phase1.json'),
    JSON.stringify(
      [
        { id: 'svc-bad', baseUrl: URLS.bad },
        { id: 'svc-broken', baseUrl: URLS.broken },
        { id: 'svc-good', baseUrl: URLS.good },
        { id: 'svc-tgt', baseUrl: URLS.tgt },
      ],
      null,
      2,
    ),
    'utf8',
  );

  section('1. 启动专用拓扑：版本源 + 3 台真实服务 + 1 个故障候选替身 + 控制器');
  const source = spawnNode(
    'src/source/source.ts',
    ['--port=8311', '--root=config/versions', '--max-concurrent=8', '--delay-ms=0'],
    'source',
  );
  await waitHttp(SOURCE_URL);
  const manifestV3 = (await httpJson('GET', SOURCE_URL, '/manifests/v3')) as VersionManifest;
  const byPath = new Map(manifestV3.blobs.map((b) => [b.path, b]));
  const H_APP = byPath.get('config/app.yaml')!.hash;
  const H_DB = byPath.get('config/db.yaml')!.hash;
  const H_A = byPath.get('features/feature-a.conf')!.hash;
  const H_B = byPath.get('features/feature-b.conf')!.hash;
  info(`v3 hashes: app=${H_APP.slice(0, 8)} db=${H_DB.slice(0, 8)} a=${H_A.slice(0, 8)} b=${H_B.slice(0, 8)}`);

  const brokenServer = await startBrokenPeer([H_APP, H_DB, H_A, H_B]);
  await waitHttp(URLS.broken);
  info('faulty candidate double svc-broken listening on 8305 (claims all hashes, always 500)');

  const bad = spawnNode(
    'src/service/service.ts',
    ['--id=svc-bad', '--port=8301', '--data-dir=data/ledger-verify/svc-bad'],
    'svc-bad',
    // feature-a / feature-b 的出口请求始终注入 500（次数给足，覆盖重试）
    { FAULT_BLOB_FAIL: `${H_A}:99;${H_B}:99` },
  );
  const good = spawnNode(
    'src/service/service.ts',
    ['--id=svc-good', '--port=8302', '--data-dir=data/ledger-verify/svc-good'],
    'svc-good',
    { FAULT_BLOB_FAIL: `${H_B}:99` },
  );
  const tgt = spawnNode(
    'src/service/service.ts',
    ['--id=svc-tgt', '--port=8303', '--data-dir=data/ledger-verify/svc-tgt'],
    'svc-tgt',
  );
  await Promise.all([waitHttp(URLS.bad), waitHttp(URLS.good), waitHttp(URLS.tgt)]);

  // svc-tgt 按真实发布路径播种到 v1（持有共享的 app/db，体现跨版本内容复用）
  const manifestV1 = (await httpJson('GET', SOURCE_URL, '/manifests/v1')) as VersionManifest;
  await httpJson('POST', URLS.tgt, '/pull-and-activate', {
    manifest: manifestV1,
    sources: [{ url: SOURCE_URL, kind: 'source', ref: 'version-source' }],
  });
  // 两台“同伴”在发布前就经夹具出口持有全部 v3 资源（可仍跑旧版本），
  // 用于构造候选来源链；这些资源在它们自己的台账里按本地复用记账。
  for (const h of [H_APP, H_DB, H_A, H_B]) {
    await putBlob(URLS.bad, h);
    await putBlob(URLS.good, h);
  }
  info('svc-tgt seeded at v1; svc-bad/svc-good pre-staged with all v3 blobs (active version untouched)');

  // 首个控制器关闭周期修复（只保留启动即扫），以便在断点场景制造确定的补账窗口
  let controllerProc = spawnNode(
    'src/cli/controller.ts',
    [
      '--port=8380',
      '--data-dir=data/ledger-verify/controller',
      `--source=${SOURCE_URL}`,
      `--registry=${join(DATA, 'registry-phase1.json')}`,
    ],
    'controller',
    { LEDGER_REPAIR_MS: '60000' },
  );
  await waitHttp(CTRL_URL);
  info('controller up on 8380 (periodic ledger repair disabled for the breakpoint window)');

  section('2. 来源回退：候选失败 -> 最终通过校验的提供者入账（三类来源齐备）');
  const plan1 = {
    targetVersion: 'v3',
    batchOrder: [
      { batch: 'b1', serviceIds: ['svc-bad', 'svc-broken', 'svc-good'] },
      { batch: 'b2', serviceIds: ['svc-tgt'] },
    ],
  };
  const created1 = (await httpJson('POST', CTRL_URL, '/releases', plan1)) as { releaseId: number };
  const rid1 = created1.releaseId;
  info(`release #${rid1} created`);
  await waitFor('release #1 COMPLETE', async () => {
    const p = (await httpJson('GET', CTRL_URL, `/releases/${rid1}`)) as { status: string };
    return p.status === 'COMPLETE';
  });
  const ledger1 = await getLedger(rid1);
  const entries1 = ledger1.entries;
  const keyOf = (e: LedgerDocument['entries'][number]): string => `${e.serviceId}|${e.path}`;
  const keys1 = new Set(entries1.map(keyOf));
  check(
    '发布 #1 台账覆盖 4 台服务 × 4 份目标资源 = 16 条',
    ledger1.entryCount === 16 && entries1.length === 16,
    `entryCount=${ledger1.entryCount}`,
  );
  check(
    '每台服务每份资源恰好一条（唯一键无重复）',
    keys1.size === 16,
    `distinct service|path keys=${keys1.size}`,
  );
  check(
    '全部账目均为 RECORDED 且通过哈希校验',
    entries1.every((e) => e.status === 'RECORDED' && e.verified),
    entries1.filter((e) => e.status !== 'RECORDED' || !e.verified).length + ' 条未完成',
  );

  const tgtEntry = (path: string) => entries1.find((e) => e.serviceId === 'svc-tgt' && e.path === path)!;
  const appRow = tgtEntry('config/app.yaml');
  const dbRow = tgtEntry('config/db.yaml');
  check(
    '本地复用类：svc-tgt 的共享 app.yaml/db.yaml 记为 local（发布前已持有）',
    appRow.sourceKind === 'local' && appRow.sourceRef === 'svc-tgt' &&
      dbRow.sourceKind === 'local' && dbRow.sourceRef === 'svc-tgt',
    `app=${appRow.sourceKind}/${appRow.sourceRef}, db=${dbRow.sourceKind}/${dbRow.sourceRef}`,
  );

  const aRow = tgtEntry('features/feature-a.conf');
  const aFailUrls = aRow.attempts.filter((x) => !x.ok).map((x) => x.url);
  const aWin = aRow.attempts.find((x) => x.ok);
  check(
    '同伴回退：feature-a 的首个候选 svc-bad 注入 500、故障替身 svc-broken 失败后，由具体同伴 svc-good 提供并校验通过',
    aRow.sourceKind === 'peer' && aRow.sourceRef === 'svc-good' &&
      aRow.hash === H_A &&
      aFailUrls.includes(URLS.bad) && aFailUrls.includes(URLS.broken) &&
      aWin?.url === URLS.good && aWin.ok === true,
    `winner=${aRow.sourceKind}/${aRow.sourceRef}; chain=${aRow.attempts
      .map((x) => `${x.ref ?? x.url.replace('http://127.0.0.1:', ':')}:${x.ok ? 'ok' : x.status ?? 'fail'}`)
      .join(' -> ')}`,
  );

  const bRow = tgtEntry('features/feature-b.conf');
  const bFailUrls = bRow.attempts.filter((x) => !x.ok).map((x) => x.url);
  const bWin = bRow.attempts.find((x) => x.ok);
  check(
    '版本源兜底：feature-b 的三个同伴候选（svc-bad/svc-broken/svc-good）全部失败后，由版本源提供并校验通过',
    bRow.sourceKind === 'source' && bRow.sourceRef === 'version-source' &&
      bRow.sourceUrl === SOURCE_URL &&
      bFailUrls.includes(URLS.bad) && bFailUrls.includes(URLS.broken) && bFailUrls.includes(URLS.good) &&
      bWin?.url === SOURCE_URL && bWin.ok === true,
    `winner=${bRow.sourceKind}/${bRow.sourceRef}; chain=${bRow.attempts
      .map((x) => `${x.ref ?? x.url.replace('http://127.0.0.1:', ':')}:${x.ok ? 'ok' : x.status ?? 'fail'}`)
      .join(' -> ')}`,
  );

  const tally: Record<string, number> = { local: 0, peer: 0, source: 0 };
  for (const e of entries1) tally[e.sourceKind ?? ''] = (tally[e.sourceKind ?? ''] ?? 0) + 1;
  check(
    '三类来源在同一次发布中可区分且数量符合路径事实（14 local / 1 peer / 1 source）',
    tally.local === 14 && tally.peer === 1 && tally.source === 1,
    JSON.stringify(tally),
  );
  check(
    '被候选失败的同伴自身资源仍按本地复用记账（svc-bad/svc-good 发布前已持全量）',
    ['svc-bad', 'svc-good', 'svc-broken'].every((id) =>
      entries1.filter((e) => e.serviceId === id).every((e) => e.sourceKind === 'local'),
    ),
    '12 条同伴/替身账目全部 local',
  );

  section('3. 断点补账：回包丢失 + 控制器重启后补齐，且同版本再发布独立记账');
  const gap = spawnNode(
    'src/service/service.ts',
    ['--id=svc-gap', '--port=8304', '--data-dir=data/ledger-verify/svc-gap'],
    'svc-gap',
    { FAULT_DROP_PULL_RESPONSE: '1' },
  );
  await waitHttp(URLS.gap);
  await httpJson('POST', CTRL_URL, '/registry', [
    { id: 'svc-gap', baseUrl: URLS.gap },
  ]);
  info('svc-gap joined registry with drop-response fault armed (empty local store)');

  const plan2 = {
    targetVersion: 'v3', // 同版本再次发布
    batchOrder: [
      { batch: 'b1', serviceIds: ['svc-bad', 'svc-good', 'svc-broken', 'svc-tgt'] },
      { batch: 'b2', serviceIds: ['svc-gap'] },
    ],
  };
  const created2 = (await httpJson('POST', CTRL_URL, '/releases', plan2)) as { releaseId: number };
  const rid2 = created2.releaseId;
  check(
    '同版本 v3 再次发布获得独立发布编号（与 #1 分离记账）',
    rid2 === rid1 + 1,
    `release #${rid1} -> release #${rid2}`,
  );

  // 等待故障调用“资源已落盘且已切换”（响应被丢弃，控制器收不到结果）
  await waitFor('svc-gap landed v3 blobs and activated despite lost response', async () => {
    try {
      const st = (await httpJson('GET', URLS.gap, '/state')) as {
        activeVersion: string | null;
        blobs: { hash: string }[];
      };
      const held = new Set(st.blobs.map((b) => b.hash));
      return st.activeVersion === 'v3' && [H_APP, H_DB, H_A, H_B].every((h) => held.has(h));
    } catch {
      return false;
    }
  }, 15_000);
  info('svc-gap 已落盘全部 4 份资源并切换 v3，但 pull 回包已被故障丢弃');

  // 直接读控制器库：重启前 svc-gap 的 4 条账仍为 PENDING（断点确实存在）
  const dbBefore = new Store(CTRL_DB);
  const pendingGap = dbBefore.get<{ n: number }>(
    "SELECT COUNT(*) AS n FROM ledger_entries WHERE release_id = ? AND service_id = 'svc-gap' AND status = 'PENDING'",
    rid2,
  )?.n ?? 0;
  const totalR2Before = dbBefore.get<{ n: number }>(
    'SELECT COUNT(*) AS n FROM ledger_entries WHERE release_id = ?',
    rid2,
  )?.n ?? 0;
  dbBefore.close();
  check(
    '断点窗口确认：资源落盘但台账未补，svc-gap 的 4 条账仍 PENDING（共 20 行已预建）',
    pendingGap === 4 && totalR2Before === 20,
    `pendingGap=${pendingGap}, release#${rid2} rows=${totalR2Before}`,
  );

  info('killing controller (SIGTERM) and restarting with the same data dir…');
  await kill(controllerProc);
  controllerProc = spawnNode(
    'src/cli/controller.ts',
    [
      '--port=8380',
      '--data-dir=data/ledger-verify/controller',
      `--source=${SOURCE_URL}`,
      `--registry=${join(DATA, 'registry-phase1.json')}`,
    ],
    'controller-restart',
    { LEDGER_REPAIR_MS: '400' },
  );
  await waitHttp(CTRL_URL);

  await waitFor('ledger #2 gap entries repaired after controller restart', async () => {
    const doc = await getLedger(rid2);
    const gapRows = doc.entries.filter((e) => e.serviceId === 'svc-gap');
    return gapRows.length === 4 && gapRows.every((e) => e.status === 'RECORDED' && e.verified);
  }, 15_000);
  const ledger2 = await getLedger(rid2);
  const gapRows = ledger2.entries.filter((e) => e.serviceId === 'svc-gap').sort((a, b) => a.path.localeCompare(b.path));

  const dbAfter = new Store(CTRL_DB);
  const sqlCount = dbAfter.get<{ n: number }>(
    'SELECT COUNT(*) AS n FROM ledger_entries WHERE release_id = ?',
    rid2,
  )?.n ?? 0;
  const sqlDistinct = dbAfter.get<{ n: number }>(
    'SELECT COUNT(DISTINCT service_id || char(1) || path) AS n FROM ledger_entries WHERE release_id = ?',
    rid2,
  )?.n ?? 0;
  const repairedEvent = dbAfter.get<{ n: number }>(
    "SELECT COUNT(*) AS n FROM events WHERE type = 'LEDGER_REPAIRED'",
  )?.n ?? 0;
  dbAfter.close();

  check(
    '重启补账完成：发布 #2 共 20 条（5 服务 × 4 资源）全部 RECORDED',
    ledger2.entryCount === 20 && ledger2.entries.every((e) => e.status === 'RECORDED' && e.verified),
    `entryCount=${ledger2.entryCount}`,
  );
  check(
    '唯一性在数据库层成立：每发布×每服务×每资源仅一条',
    sqlCount === 20 && sqlDistinct === 20,
    `rows=${sqlCount}, distinct keys=${sqlDistinct}`,
  );
  check(
    '重启后的修复扫描留下 LEDGER_REPAIRED 事件',
    repairedEvent >= 1,
    `${repairedEvent} LEDGER_REPAIRED event(s)`,
  );

  const gapExpect: Record<string, { kind: string; ref: string; winnerUrl: string; failRefs: string[] }> = {
    'config/app.yaml': { kind: 'peer', ref: 'svc-bad', winnerUrl: URLS.bad, failRefs: [] },
    'config/db.yaml': { kind: 'peer', ref: 'svc-bad', winnerUrl: URLS.bad, failRefs: [] },
    'features/feature-a.conf': {
      kind: 'peer',
      ref: 'svc-good',
      winnerUrl: URLS.good,
      failRefs: ['svc-bad', 'svc-broken'],
    },
    'features/feature-b.conf': {
      kind: 'peer',
      ref: 'svc-tgt',
      winnerUrl: URLS.tgt,
      failRefs: ['svc-bad', 'svc-broken', 'svc-good'],
    },
  };
  let gapAttributionOk = true;
  const gapDetails: string[] = [];
  for (const row of gapRows) {
    const exp = gapExpect[row.path]!;
    const winner = row.attempts.find((a) => a.ok);
    const failRefs = row.attempts.filter((a) => !a.ok).map((a) => a.ref ?? a.url);
    const ok =
      row.sourceKind === exp.kind &&
      row.sourceRef === exp.ref &&
      winner?.url === exp.winnerUrl &&
      exp.failRefs.every((r) => failRefs.includes(r));
    if (!ok) gapAttributionOk = false;
    gapDetails.push(
      `${row.path}: ${row.sourceKind}/${row.sourceRef} chain=[${row.attempts
        .map((a) => `${a.ref ?? a.url.replace('http://127.0.0.1:', ':')}${a.ok ? '✓' : '✗'}`)
        .join('→')}]`,
    );
  }
  check(
    '补账来源与服务端持久化凭据一致（含失败候选链；断点后仍精确到具体同伴）',
    gapAttributionOk,
    gapDetails.join('；\n     '),
  );
  check(
    '两次发布的台账相互独立：#1 归档前仍为 16 条、#2 为 20 条且 releaseId 不串账',
    ledger1.entryCount === 16 && ledger2.entryCount === 20 &&
      ledger2.entries.every((e) => e.releaseId === rid2) &&
      ledger1.entries.every((e) => e.releaseId === rid1),
    `#1=${ledger1.entryCount} rows, #2=${ledger2.entryCount} rows`,
  );

  section('4. 归档回收 + 全离线查询 + 运维 CLI');
  const archived1 = (await httpJson('POST', CTRL_URL, `/releases/${rid1}/archive`)) as LedgerDocument;
  const dbArch = new Store(CTRL_DB);
  const hotR1 = dbArch.get<{ n: number }>(
    'SELECT COUNT(*) AS n FROM ledger_entries WHERE release_id = ?',
    rid1,
  )?.n ?? 0;
  const archRow = dbArch.get<{ entry_count: number }>(
    'SELECT entry_count FROM ledger_archives WHERE release_id = ?',
    rid1,
  );
  dbArch.close();
  const archiveFile = join(DATA, 'controller', 'archives', `release-${rid1}-ledger.json`);
  const archiveFileExists = await readFile(archiveFile, 'utf8')
    .then((t) => {
      const parsed = JSON.parse(t) as LedgerDocument;
      return parsed.entryCount === 16;
    })
    .catch(() => false);
  check(
    '归档：完整台账写入归档表与归档文件，热表明细被回收（0 行）',
    archived1.archived === true && archived1.entryCount === 16 &&
      hotR1 === 0 && (archRow?.entry_count ?? 0) === 16 && archiveFileExists,
    `archive response=${archived1.entryCount} entries; hot rows=${hotR1}; archive table=${archRow?.entry_count ?? 0}; file=${archiveFileExists}`,
  );

  const servedArchived = await getLedger(rid1);
  const servedTgtA = servedArchived.entries.find(
    (e) => e.serviceId === 'svc-tgt' && e.path === 'features/feature-a.conf',
  )!;
  check(
    '归档后按发布编号仍能查到完整旧账，且来源回退结论原样保留',
    servedArchived.archived === true && servedArchived.entryCount === 16 &&
      servedTgtA.sourceKind === 'peer' && servedTgtA.sourceRef === 'svc-good' &&
      servedTgtA.attempts.some((a) => !a.ok && a.url === URLS.bad),
    `archived=${servedArchived.archived}, entries=${servedArchived.entryCount}, tgt/feature-a=${servedTgtA.sourceRef}`,
  );

  info('bringing version source and every field service (incl. faulty double) fully offline…');
  await brokenServer.close();
  await kill(source);
  await kill(bad);
  await kill(good);
  await kill(tgt);
  await kill(gap);
  await waitFor('controller reports version source offline', async () => {
    const h = (await httpJson('GET', CTRL_URL, '/healthz').catch(() => null)) as
      | { sourceOnline?: boolean }
      | null;
    return h?.sourceOnline === false;
  }, 8_000);

  const offline1 = await getLedger(rid1);
  const offline2 = await getLedger(rid2);
  const manifestHashes = new Set(manifestV3.blobs.map((b) => b.hash));
  check(
    '现场服务与版本源全离线：归档旧账 #1 仍完整可查（16 条，哈希全部属于 v3 清单）',
    offline1.archived === true && offline1.entryCount === 16 &&
      offline1.entries.every((e) => manifestHashes.has(e.hash) && e.status === 'RECORDED'),
    `offline query #1: ${offline1.entryCount} entries from archive`,
  );
  check(
    '现场服务与版本源全离线：热库旧账 #2 仍完整可查（20 条）',
    offline2.archived === false && offline2.entryCount === 20 &&
      offline2.entries.every((e) => manifestHashes.has(e.hash)),
    `offline query #2: ${offline2.entryCount} entries from hot store`,
  );
  const alias = (await httpJson('GET', CTRL_URL, `/ledger?releaseId=${rid1}`)) as LedgerDocument;
  check(
    'GET /ledger?releaseId= 别名查询在全离线时同样可用',
    alias.entryCount === 16 && alias.archived === true,
    `alias returned ${alias.entryCount} entries`,
  );

  const cliLedger = await runOpsCli(['ledger', `--id=${rid1}`]);
  check(
    '运维一条 CLI 按发布编号查账（只连控制器，上游全离线）且输出三类来源与回退链',
    cliLedger.code === 0 &&
      cliLedger.stdout.includes(`release #${rid1}`) &&
      cliLedger.stdout.includes('svc-tgt') &&
      cliLedger.stdout.includes('feature-a.conf') &&
      cliLedger.stdout.includes('svc-good') &&
      cliLedger.stdout.includes('具体同伴') &&
      cliLedger.stdout.includes('版本源') &&
      cliLedger.stdout.includes('候选失败'),
    cliLedger.code === 0
      ? 'ops ledger rendered grouped table with fallback chain'
      : `exit=${cliLedger.code} stderr=${cliLedger.stderr.slice(-300)}`,
  );

  const cliArchive2 = await runOpsCli(['archive', `--id=${rid2}`]);
  const cliLedger2 = await runOpsCli(['ledger', `--id=${rid2}`]);
  check(
    '运维 CLI 可归档 #2 并在回收热明细后继续查到完整旧账',
    cliArchive2.code === 0 && cliArchive2.stdout.includes('archived') &&
      cliLedger2.code === 0 && cliLedger2.stdout.includes('archived=yes') &&
      cliLedger2.stdout.includes('entries=20'),
    cliArchive2.code === 0
      ? 'archive + ledger via ops CLI succeeded offline'
      : `archive exit=${cliArchive2.code}: ${cliArchive2.stderr.slice(-200)}; ledger exit=${cliLedger2.code}`,
  );

  const elapsedMs = Date.now() - startedAt;
  check(
    '整条验证命令在 80 秒预算内完成',
    elapsedMs < 80_000,
    `elapsed ${(elapsedMs / 1000).toFixed(1)}s`,
  );

  section('结果汇总');
  const passed = results.filter((r) => r.ok).length;
  for (const r of results) {
    process.stdout.write(`  ${r.ok ? '✅' : '❌'} ${r.name}\n`);
  }
  process.stdout.write(`\n  ${passed}/${results.length} checks passed in ${(elapsedMs / 1000).toFixed(1)}s\n\n`);
  clearTimeout(overall);
  await cleanup();
  setTimeout(() => process.exit(passed === results.length ? 0 : 1), 400);
}

async function cleanup(): Promise<void> {
  for (const child of children) {
    await kill(child);
  }
}

main().catch((err) => {
  console.error('\nFATAL ledger-verify:', err);
  void cleanup().finally(() => process.exit(1));
});
