import type { Store } from './store.ts';

/**
 * 控制器侧编排库的建表语句。
 *
 * 拆成两个独立进程后，运维 HTTP 进程（ops-server）与发布执行器（executor）
 * 会以各自的 DatabaseSync 连接打开同一个 SQLite 文件（WAL 模式支持多进程
 * 并发读写），因此两边都必须保证表结构存在；旧版单进程控制器留下的库
 * 直接用 CREATE TABLE IF NOT EXISTS 升级，已有数据与接口保持可用。
 */
export function initControllerSchema(store: Store): void {
  store.exec(`
    CREATE TABLE IF NOT EXISTS registry (
      id TEXT PRIMARY KEY,
      base_url TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS releases (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      target_version TEXT NOT NULL,
      status TEXT NOT NULL,
      paused INTEGER NOT NULL DEFAULT 0,
      manifest_body TEXT NOT NULL,
      baseline_body TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS batches (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      release_id INTEGER NOT NULL REFERENCES releases(id),
      batch_name TEXT NOT NULL,
      ord INTEGER NOT NULL,
      status TEXT NOT NULL,
      admitted INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS release_services (
      release_id INTEGER NOT NULL REFERENCES releases(id),
      service_id TEXT NOT NULL,
      batch_id INTEGER NOT NULL REFERENCES batches(id),
      baseline_version TEXT,
      status TEXT NOT NULL,
      active_version TEXT,
      PRIMARY KEY (release_id, service_id)
    );
    CREATE TABLE IF NOT EXISTS events (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      release_id INTEGER NOT NULL,
      ts TEXT NOT NULL,
      type TEXT NOT NULL,
      message TEXT NOT NULL
    );
  `);
}
