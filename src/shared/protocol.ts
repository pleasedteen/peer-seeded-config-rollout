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

/**
 * 发布台账中一份目标资源的最终来源类别：
 *  - local：发布时该内容已在服务本地，按 sha256 内容复用，零传输
 *  - peer：由某个具体的现场同伴服务点对点提供（sourceRef 为同伴服务 id）
 *  - source：由项目自带版本源提供（sourceRef 为 'version-source'）
 */
export type LedgerSourceKind = 'local' | 'peer' | 'source';

/** 控制器下发给服务的候选来源（带身份，便于台账记录“具体同伴 / 版本源”） */
export interface SourceCandidate {
  url: string;
  kind?: 'peer' | 'source' | 'candidate';
  /** kind=peer 时为同伴服务 id；kind=source 时为 'version-source' */
  ref?: string;
}

/** 一次候选来源尝试的留痕（失败候选也保留，用于还原来源回退链） */
export interface SourceAttempt {
  url: string;
  kind: string;
  ref?: string;
  ok: boolean;
  status?: number;
  error?: string;
  at: string;
}

/** 服务端为某个哈希持久化的首次成功获取凭据（断点补账的证据源） */
export interface BlobProvenance {
  hash: string;
  sourceKind: LedgerSourceKind | 'push' | 'unknown';
  sourceRef: string;
  sourceUrl: string | null;
  /** 落盘前是否通过 sha256 校验 */
  verified: boolean;
  attempts: SourceAttempt[];
  acquiredAt: string;
}

/** /pull-and-activate 响应中，每份目标资源的来源结论 */
export interface ResourceProvenanceReport {
  path: string;
  hash: string;
  /** 发起本次调用时该哈希是否已在服务本地持有 */
  alreadyHeld: boolean;
  sourceKind: LedgerSourceKind;
  /** 本地复用时为服务自身 id；peer 时为具体同伴 id；source 时为 version-source */
  sourceRef: string;
  sourceUrl: string | null;
  verified: boolean;
  attempts: SourceAttempt[];
}

/** 台账单行：每次发布 × 每台服务 × 每份目标资源唯一一条 */
export interface LedgerEntry {
  releaseId: number;
  serviceId: string;
  batchId: number | null;
  /** 资源在版本清单中的逻辑路径 */
  path: string;
  hash: string;
  size: number;
  /** 最终提供且通过校验的来源类别；PENDING 时为 null */
  sourceKind: LedgerSourceKind | null;
  sourceRef: string | null;
  sourceUrl: string | null;
  verified: boolean;
  /** 候选来源尝试链（含失败候选） */
  attempts: SourceAttempt[];
  /** PENDING=尚未记成最终来源；RECORDED=已有通过校验的最终来源 */
  status: 'PENDING' | 'RECORDED';
  /** 发布创建时该资源是否已被服务持有（决定是否属于本地复用） */
  initialHeld: boolean;
  createdAt: string;
  recordedAt: string | null;
  updatedAt: string;
}

/** 按发布编号查询的完整台账文档（热表或归档） */
export interface LedgerDocument {
  releaseId: number;
  targetVersion: string;
  /** true=明细已归档并从热表回收，当前数据来自归档 */
  archived: boolean;
  archivedAt?: string;
  entryCount: number;
  entries: LedgerEntry[];
}
