/**
 * 运维操作 CLI：封装控制器 HTTP API。
 *
 * 用法：
 *   node src/cli/ops.ts registry --file=config/services.json
 *   node src/cli/ops.ts release --target=v3 --plan=config/release-plan.json
 *   node src/cli/ops.ts progress --id=1
 *   node src/cli/ops.ts active
 *   node src/cli/ops.ts config --service=svc-1
 *   node src/cli/ops.ts pause   --id=1
 *   node src/cli/ops.ts resume  --id=1
 *   node src/cli/ops.ts rollback --id=1
 *   node src/cli/ops.ts ledger  --id=1 [--json]   按发布编号查每台服务每份资源的来源
 *   node src/cli/ops.ts archive --id=1             归档台账并回收热表明细
 *   node src/cli/ops.ts archives                   列出已归档台账
 *   node src/cli/ops.ts releases
 *
 * 可用 CONTROLLER 环境变量覆盖控制器地址（默认 http://127.0.0.1:8080）。
 */
import { readFile } from 'node:fs/promises';
import { httpJson } from '../shared/http.ts';
import { parseArgs } from '../shared/util.ts';
import type { LedgerDocument, LedgerEntry, ReleaseProgress } from '../shared/protocol.ts';

const CONTROLLER = process.env.CONTROLLER ?? 'http://127.0.0.1:8080';

const KIND_LABEL: Record<string, string> = {
  local: '本地复用',
  peer: '具体同伴',
  source: '版本源',
};

function shortHash(h: string): string {
  return h.slice(0, 10);
}

/** 渲染单条账目的来源与回退链 */
function renderEntry(e: LedgerEntry): string[] {
  const kind = e.sourceKind ? `[${KIND_LABEL[e.sourceKind] ?? e.sourceKind}]` : '[待补账]';
  const who =
    e.sourceKind === 'local'
      ? `本机 ${e.serviceId}`
      : e.sourceKind === 'peer'
        ? `同伴 ${e.sourceRef ?? '?'}`
        : e.sourceKind === 'source'
          ? `版本源 ${e.sourceRef ?? 'version-source'}`
          : '来源待定';
  const lines = [
    `    ${kind.padEnd(10)} ${e.path.padEnd(28)} ${shortHash(e.hash)}  ${who}`,
  ];
  const failed = e.attempts.filter((a) => !a.ok);
  if (failed.length > 0) {
    for (const a of failed) {
      lines.push(
        `        ↳ 候选失败 ${a.url.replace('http://127.0.0.1:', ':')} ` +
          `${a.status ?? 'network'}: ${(a.error ?? '').slice(0, 60)}`,
      );
    }
    const winner = e.attempts.find((a) => a.ok);
    if (winner) {
      lines.push(
        `        ↳ 最终提供并通过校验: ${winner.url.replace('http://127.0.0.1:', ':')} ` +
          `(${winner.kind}${winner.ref ? `/${winner.ref}` : ''}, sha256 ✓)`,
      );
    }
  }
  return lines;
}

function renderLedger(doc: LedgerDocument): string {
  const lines: string[] = [];
  lines.push(
    `ledger release #${doc.releaseId} target=${doc.targetVersion} ` +
      `archived=${doc.archived ? `yes (${doc.archivedAt ?? ''})` : 'no'} entries=${doc.entryCount}`,
  );
  const byService = new Map<string, LedgerEntry[]>();
  for (const e of doc.entries) {
    const list = byService.get(e.serviceId) ?? [];
    list.push(e);
    byService.set(e.serviceId, list);
  }
  for (const [serviceId, entries] of [...byService.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
    const recorded = entries.filter((e) => e.status === 'RECORDED').length;
    lines.push(`  ${serviceId} (${recorded}/${entries.length} 已记账)`);
    for (const e of entries.sort((a, b) => a.path.localeCompare(b.path))) {
      lines.push(...renderEntry(e));
    }
  }
  const pending = doc.entries.filter((e) => e.status !== 'RECORDED').length;
  if (pending > 0) lines.push(`  ⚠ ${pending} 条账目仍待补账（修复扫描会自动补齐）`);
  return lines.join('\n');
}

function renderProgress(p: ReleaseProgress): string {
  const lines: string[] = [];
  lines.push(
    `release #${p.id} target=${p.targetVersion} status=${p.status} paused=${p.paused}`,
  );
  for (const batch of p.batches) {
    lines.push(
      `  ${batch.batch} [${batch.order + 1}] ${batch.status}${batch.admitted ? '' : ' (not admitted)'}`,
    );
    for (const s of batch.services) {
      lines.push(
        `    - ${s.serviceId.padEnd(6)} ${s.status.padEnd(11)} active=${s.activeVersion ?? '∅'} ` +
          `missing=${s.missingHashes.length}`,
      );
    }
  }
  const tail = p.events.slice(-6);
  if (tail.length > 0) {
    lines.push('  recent events:');
    for (const e of tail) lines.push(`    ${e.ts.slice(11, 19)} ${e.type}: ${e.message}`);
  }
  return lines.join('\n');
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const command = args._[0] ?? '';
  const out = (obj: unknown): void => console.log(JSON.stringify(obj, null, 2));

  switch (command) {
    case 'registry': {
      if (!args.file) throw new Error('--file=... required');
      const entries = JSON.parse(await readFile(String(args.file), 'utf8')) as unknown[];
      out(await httpJson('POST', CONTROLLER, '/registry', entries));
      break;
    }
    case 'release': {
      const target = String(args.target ?? '');
      const plan = args.plan
        ? (JSON.parse(await readFile(String(args.plan), 'utf8')) as {
            batchOrder: { batch: string; serviceIds: string[] }[];
          })
        : undefined;
      if (!plan) throw new Error('--plan=... required');
      const created = (await httpJson('POST', CONTROLLER, '/releases', {
        targetVersion: target,
        batchOrder: plan.batchOrder,
      })) as { releaseId: number; progress: ReleaseProgress };
      console.log(renderProgress(created.progress));
      break;
    }
    case 'progress': {
      const id = Number(args.id);
      console.log(renderProgress((await httpJson('GET', CONTROLLER, `/releases/${id}`)) as ReleaseProgress));
      break;
    }
    case 'releases':
      out(await httpJson('GET', CONTROLLER, '/releases'));
      break;
    case 'active':
      out(await httpJson('GET', CONTROLLER, '/services/active-versions'));
      break;
    case 'config': {
      if (!args.service) throw new Error('--service=... required');
      out(await httpJson('GET', CONTROLLER, `/services/${encodeURIComponent(String(args.service))}/config`));
      break;
    }
    case 'pause':
      console.log(renderProgress((await httpJson('POST', CONTROLLER, `/releases/${Number(args.id)}/pause`)) as ReleaseProgress));
      break;
    case 'resume':
      console.log(renderProgress((await httpJson('POST', CONTROLLER, `/releases/${Number(args.id)}/resume`)) as ReleaseProgress));
      break;
    case 'rollback':
      console.log(renderProgress((await httpJson('POST', CONTROLLER, `/releases/${Number(args.id)}/rollback`)) as ReleaseProgress));
      break;
    case 'ledger': {
      if (!args.id) throw new Error('--id=<发布编号> required');
      const doc = (await httpJson(
        'GET',
        CONTROLLER,
        `/releases/${Number(args.id)}/ledger`,
      )) as LedgerDocument;
      if (args.json) out(doc);
      else console.log(renderLedger(doc));
      break;
    }
    case 'archive': {
      if (!args.id) throw new Error('--id=<发布编号> required');
      const doc = (await httpJson(
        'POST',
        CONTROLLER,
        `/releases/${Number(args.id)}/archive`,
      )) as LedgerDocument;
      console.log(
        `release #${doc.releaseId} (${doc.targetVersion}) ledger archived: ` +
          `${doc.entryCount} entries stored in archive and reclaimed from hot store`,
      );
      break;
    }
    case 'archives':
      out(await httpJson('GET', CONTROLLER, '/ledger/archives'));
      break;
    default:
      console.error(
        'commands: registry | release | progress | releases | active | config | pause | resume | rollback | ledger | archive | archives',
      );
      process.exit(1);
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exit(1);
});
