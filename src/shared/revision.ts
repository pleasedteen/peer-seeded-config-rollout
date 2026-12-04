import { sha256Buffer } from './util.ts';
import type { VersionManifest } from './protocol.ts';

/**
 * 同名版本名（version）下的“配置修订”身份。
 *
 * 一份清单的修订标识：
 *  - 清单自带非空 `revision` 时直接使用（夹具/源端显式标注，例如 r1、r2）；
 *  - 否则按清单实际内容派生：把 version 与全部资源的 `路径\0哈希\0大小`
 *    排序后做 SHA-256，取前 12 位，得到 `rev-xxxxxxxxxxxx`。
 *
 * 这样即使源端原地更新了 `manifest-v3.json`（version 仍是 v3），
 * 只要资源集合/路径有变化，修订身份就不同；而内容相同（哪怕路径改了、
 * 哈希不变）的资源仍按哈希复用。
 */
export function manifestRevision(manifest: VersionManifest): string {
  const explicit = manifest.revision?.trim();
  if (explicit) return explicit;
  const canon = JSON.stringify({
    v: manifest.version,
    b: manifest.blobs
      .map((b) => `${b.path}\u0000${b.hash}\u0000${b.size}`)
      .sort(),
  });
  return `rev-${sha256Buffer(Buffer.from(canon, 'utf8')).slice(0, 12)}`;
}

/** 一份具体修订清单的稳定键：`版本名@修订`，例如 `v3@r1` */
export function manifestKey(manifest: VersionManifest): string {
  return `${manifest.version}@${manifestRevision(manifest)}`;
}

/** 由版本名与修订标识拼出稳定键 */
export function keyOf(version: string, revision: string): string {
  return `${version}@${revision}`;
}

/** 解析 `version@revision` 键（修订本身不含 @） */
export function parseManifestKey(key: string): { version: string; revision: string } {
  const at = key.indexOf('@');
  if (at < 0) return { version: key, revision: '' };
  return { version: key.slice(0, at), revision: key.slice(at + 1) };
}
