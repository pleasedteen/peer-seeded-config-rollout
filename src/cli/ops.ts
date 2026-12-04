/**
 * 运维操作 CLI：封装控制器 HTTP API。
 *
 * 用法：
 *   node src/cli/ops.ts registry --file=config/services.json
 *   node src/cli/ops.ts release --target=v3 --plan=config/release-plan.json
 *   node src/cli/ops.ts progress --id=1
 *   node src/cli/ops.ts active
 *   node src/cli/ops.ts config --service=svc-1
 *   node src/cli/ops.ts pause --id=1
 *   node src/cli/ops.ts resume --id=1
 *   node src/cli/ops.ts rollback --id=1
 *   node src/cli/ops.ts releases
 *
 * 可用 CONTROLLER 环境变量覆盖控制器地址（默认 http://127.0.0.1:8080）。
 */
import { readFile } from 'node:fs/promises';
import { httpJson } from '../shared/http.ts';
import { parseArgs } from '../shared/util.ts';
import type { ReleaseProgress } from '../shared/protocol.ts';

const CONTROLLER = process.env.CONTROLLER ?? 'http://127.0.0.1:8080';

function renderProgress(p: ReleaseProgress): string {
  const lines: string[] = [];
  lines.push(
    `release #${p.id} target=${p.targetVersion}@${p.targetRevision} (locked ${p.targetManifestKey}) status=${p.status} paused=${p.paused}`,
  );
  for (const batch of p.batches) {
    lines.push(
      `  ${batch.batch} [${batch.order + 1}] ${batch.status}${batch.admitted ? '' : ' (not admitted)'}`,
    );
    for (const s of batch.services) {
      lines.push(
        `    - ${s.serviceId.padEnd(6)} ${s.status.padEnd(11)} active=${(s.activeVersion ?? '∅') + '@' + (s.activeRevision ?? '?')} ` +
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
    default:
      console.error(
        'commands: registry | release | progress | releases | active | config | pause | resume | rollback',
      );
      process.exit(1);
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exit(1);
});
