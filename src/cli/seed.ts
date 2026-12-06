/**
 * 服务夹具初始化：让每台本地服务从版本源拉取自己的起始版本并激活。
 * 走的是和正式发布完全相同的 /pull-and-activate 路径，只是来源只有版本源。
 *
 * 用法：node src/cli/seed.ts --source=http://127.0.0.1:8101 --services=config/services.json
 */
import { readFile } from 'node:fs/promises';
import { httpJson } from '../shared/http.ts';
import { parseArgs, log } from '../shared/util.ts';
import type { ServiceRegistryEntry, VersionManifest } from '../shared/protocol.ts';

interface SeedEntry extends ServiceRegistryEntry {
  initialVersion: string | null;
  dataDir: string;
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const source = String(args.source ?? 'http://127.0.0.1:8101');
  const services = JSON.parse(
    await readFile(String(args.services ?? 'config/services.json'), 'utf8'),
  ) as SeedEntry[];

  for (const svc of services) {
    if (!svc.initialVersion) {
      // 起始没有生效版本的服务：保持为空，用于验证回退时恢复为空
      log('seed', `${svc.id} left without an active version (baseline ∅)`);
      continue;
    }
    const manifest = (await httpJson(
      'GET',
      source,
      `/manifests/${encodeURIComponent(svc.initialVersion)}`,
    )) as VersionManifest;
    await httpJson('POST', svc.baseUrl, '/pull-and-activate', {
      manifest,
      sources: [source],
    });
    const state = await httpJson('GET', svc.baseUrl, '/state');
    log(
      'seed',
      `${svc.id} seeded at ${svc.initialVersion} (${(state as any).blobs.length} blobs held)`,
    );
  }
  log('seed', 'all services initialized');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
