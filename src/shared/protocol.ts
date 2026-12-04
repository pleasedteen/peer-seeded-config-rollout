/**
 * 组件之间（控制器 / 版本源 / 本地服务）共用的协议类型。
 *
 * 资源采用内容寻址（SHA-256）：版本清单（manifest）只记录资源的
 * 逻辑路径、内容哈希与大小。同一份内容全组只算一种资源，天然支持
 * “按内容复用”。
 */

/** 版本清单中的单份资源 */
export interface BlobInfo {
  /** 资源在版本内的逻辑路径，例如 config/db.yaml */
  path: string;
  /** 资源内容的 sha256（hex），同时也是存储 key */
  hash: string;
  size: number;
}

/**
 * 一个版本的完整描述，文件本身按 manifest-<version>.json 存放于版本源。
 *
 * 同一个版本名（version，例如 v3）下可以连续发布多份“配置修订”：源端会原地
 * 更新 manifest-<version>.json，但每份清单用 revision 区分（显式标注，或缺省时
 * 由清单内全部资源的 路径+哈希+大小 派生稳定指纹）。发布创建时控制器把当时的
 * 整份清单锁定进 SQLite，之后源端再更新同名文件也不影响本次发布。
 */
export interface VersionManifest {
  /** 版本名（可重复出现在多份修订中），例如 v3 */
  version: string;
  /** 同名版本名下的修订标识，例如 r1 / r2；省略时按清单内容派生 */
  revision?: string;
  blobs: BlobInfo[];
}

/** 本地服务对外报告的状态 */
export interface ServiceState {
  id: string;
  /** 当前已生效版本名；尚未激活任何版本时为 null */
  activeVersion: string | null;
  /** 当前已生效的同名修订标识（与 activeVersion 共同定位一份完整清单） */
  activeRevision: string | null;
  /** 当前生效清单的稳定键 `version@revision` */
  activeManifestKey: string | null;
  /** 已持有（按内容哈希去重）的资源 */
  blobs: { hash: string; size: number; refs: number }[];
  /** 与当前生效版本修订清单对应的完整内容（逻辑路径 -> 哈希） */
  activeBlobs: { path: string; hash: string }[];
}

/** 发布中的服务状态（控制器视角） */
export type ReleaseServiceStatus =
  | 'PREPARING' // 资源尚未备齐
  | 'READY' // 目标版本资源已全部持有，等待切换
  | 'ACTIVE' // 目标版本已生效
  | 'ROLLED_BACK'; // 已回退到发布前自己在用的版本

/** 批次状态 */
export type BatchStatus =
  | 'WAITING' // 尚未放行
  | 'PREPARING' // 已放行，资源准备中
  | 'READY' // 批次内所有服务资源已备齐，等待切换门
  | 'EFFECTIVE'; // 批次内所有服务均已切换生效

export type ReleaseStatus =
  | 'RUNNING'
  | 'PAUSED'
  | 'COMPLETE'
  | 'ROLLING_BACK'
  | 'ROLLED_BACK';

export interface ReleaseProgress {
  id: number;
  /** 目标版本名（同名修订期间保持不变） */
  targetVersion: string;
  /** 本次发布创建时锁定的清单修订标识 */
  targetRevision: string;
  /** 本次发布锁定的清单稳定键 `targetVersion@targetRevision` */
  targetManifestKey: string;
  status: ReleaseStatus;
  paused: boolean;
  batchOrder: string[];
  batches: {
    batch: string;
    order: number;
    status: BatchStatus;
    admitted: boolean;
    services: {
      serviceId: string;
      status: ReleaseServiceStatus;
      /** 服务当前实际生效的版本名 */
      activeVersion: string | null;
      /** 服务当前实际生效的修订标识（区分同名修订） */
      activeRevision: string | null;
      missingHashes: string[];
    }[];
  }[];
  events: { ts: string; type: string; message: string }[];
  createdAt: string;
  updatedAt: string;
}

/** 服务注册项（控制器持久化） */
export interface ServiceRegistryEntry {
  id: string;
  baseUrl: string;
}
