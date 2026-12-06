import { openSync, closeSync, existsSync, rmSync, writeFileSync, readFileSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { Store } from './store.ts';

/**
 * 多进程共享同一个 SQLite 文件时的“建库引导锁”。
 *
 * 背景：node:sqlite 的 DatabaseSync 在构造后立刻执行
 * `PRAGMA journal_mode=WAL`，而 busy_timeout 要在其后才生效。两个进程
 * 同时打开一个尚不存在的库文件时，WAL 初始化会互相撞锁（database is
 * locked，底层甚至可能 SIGBUS），该错误发生在 busy_timeout 生效之前，
 * 无法靠重试连接解决。
 *
 * 方案：用 O_EXCL 锁文件把“创建库文件 + WAL + 建表”这段引导过程串行化。
 * 抢到锁的进程完成初始化后放锁；其余进程等锁释放、库文件就绪后再以
 * WAL 模式打开——此时多进程并发读写本就是 SQLite WAL 支持的常规场景。
 * 锁内只做一次性引导，正常情况下等待方在百毫秒内即可继续。
 */

const STALE_LOCK_MS = 10_000;
const WAIT_TIMEOUT_MS = 20_000;

interface LockContents {
  pid: number;
  bornAt: number;
}

function tryAcquire(lockPath: string): boolean {
  try {
    const fd = openSync(lockPath, 'wx'); // O_CREAT | O_EXCL
    writeFileSync(fd, JSON.stringify({ pid: process.pid, bornAt: Date.now() } satisfies LockContents));
    closeSync(fd);
    return true;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'EEXIST') throw err;
    return false;
  }
}

function readLock(lockPath: string): LockContents | undefined {
  try {
    return JSON.parse(readFileSync(lockPath, 'utf8')) as LockContents;
  } catch {
    return undefined;
  }
}

/** 判断持锁进程是否仍存活（同机 PID 探测） */
function pidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    // ESRCH = 进程不存在；EPERM = 存在但无权发信号，都说明锁已失效或需等待
    return (err as NodeJS.ErrnoException).code === 'EPERM';
  }
}

function waitForBootstrap(lockPath: string, dbPath: string): void {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  while (Date.now() < deadline) {
    if (!existsSync(lockPath) && existsSync(dbPath)) return;
    if (existsSync(lockPath)) {
      const lock = readLock(lockPath);
      const stale =
        !!lock &&
        Date.now() - lock.bornAt > STALE_LOCK_MS &&
        !pidAlive(lock.pid);
      if (stale) {
        try {
          rmSync(lockPath, { force: true });
        } catch {
          /* 别的等待方可能已抢先清理，下一轮再判 */
        }
      }
    }
    const waitMs = 50;
    const end = Date.now() + waitMs;
    while (Date.now() < end) {
      // 忙等很短，配合 Atomics 让出事件循环
      const sab = new Int32Array(new SharedArrayBuffer(4));
      Atomics.wait(sab, 0, 0, waitMs);
    }
  }
  throw new Error(`timed out waiting for database bootstrap lock: ${lockPath}`);
}

/**
 * 以进程安全的方式打开（必要时创建并初始化）一个共享 SQLite 库。
 * initSchema 在锁保护下执行，应使用 CREATE TABLE IF NOT EXISTS 保持幂等。
 *
 * 关键：抢到锁的创建方在放锁前会做一次 WAL checkpoint 并“关闭连接”。
 * node:sqlite 的多进程 WAL 在“两个进程同时附加到一个刚创建、尚未稳定的
 * WAL 库”时存在冷启动竞争：后到进程的 WAL-index（-shm 共享内存）视图可能
 * 冻结在旧快照，导致它长期读不到另一进程已提交的写入。让创建方在放锁前
 * 把 WAL 全部回灌进主库并干净关闭，等待方拿到锁后看到的就是一个完整、
 * 稳定的库文件，再各自正常打开——这是 SQLite 支持的常规多进程 WAL 场景。
 */
export function openSharedStore(dbPath: string, initSchema: (store: Store) => void): Store {
  mkdirSync(dirname(dbPath), { recursive: true });
  const lockPath = `${dbPath}.bootstrap.lock`;

  if (tryAcquire(lockPath)) {
    let store: Store | undefined;
    try {
      store = new Store(dbPath);
      initSchema(store);
      // 将 WAL 内容回灌主库并截断，保证放锁时磁盘上是自洽的完整库
      store.exec('PRAGMA wal_checkpoint(TRUNCATE);');
      store.close();
      store = undefined;
    } finally {
      if (store !== undefined) store.close();
      rmSync(lockPath, { force: true });
    }
  } else {
    waitForBootstrap(lockPath, dbPath);
  }

  // 库文件已由持锁进程建好、checkpoint 并干净关闭；双方在此常规打开即可
  const store = new Store(dbPath);
  initSchema(store); // IF NOT EXISTS，幂等；与对端的写靠 busy_timeout 排队
  return store;
}
