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

/** 一个版本的完整描述，文件本身按 manifest-<version>.json 存放于版本源 */
export interface VersionManifest {
  version: string;
  blobs: BlobInfo[];
}

/** 本地服务对外报告的状态 */
export interface ServiceState {
  id: string;
  /** 当前已生效版本；尚未激活任何版本时为 null */
  activeVersion: string | null;
  /** 已持有（按内容哈希去重）的资源 */
  blobs: { hash: string; size: number; refs: number }[];
  /** 与当前生效版本清单对应的完整内容（逻辑路径 -> 哈希） */
  activeBlobs: { path: string; hash: string }[];
  /**
   * 已被“回退围栏”挡下的发布 id 列表：这些发布的迟到切换请求会被服务拒绝，
   * 保证回退完成后的生效版本不会再被本次发布的在途请求改掉。
   */
  fencedReleases: number[];
}

/** 控制器 -> 服务的拉取并切换请求（fenceReleaseId 用于回退围栏，缺省视为旧客户端） */
export interface PullActivateRequest {
  manifest: VersionManifest;
  sources: string[];
  fenceReleaseId?: number;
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
  targetVersion: string;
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
      activeVersion: string | null;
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
