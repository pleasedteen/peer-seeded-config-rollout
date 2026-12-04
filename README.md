# 分批发布工具（Batch Release Tool）

面向一组独立运行的本地服务的分批发布系统。版本源从项目自带的本地目录提供配置，
资源按内容（SHA-256）寻址；支持服务间互传补齐、批次门控、暂停/恢复、控制进程
重启接续，以及版本源离线时的发布与回退。

运行时**零第三方依赖**：仅使用 Node.js 内置能力（`node:http`、`node:sqlite`、
原生 TypeScript 类型擦除）。`node_modules` 里只有类型检查用的 TypeScript。

## 需求与实现对照

| 需求 | 实现方式 |
| --- | --- |
| 版本源从项目自带本地目录提供配置，每版本多份资源 | `src/source/source.ts` 直接只读 `config/versions/`（清单 + 内容寻址 blob） |
| 指定目标版本和批次顺序 | `POST /releases`，请求体含 `targetVersion` 与 `batchOrder`；示例见 `config/release-plan.json` |
| 查询发布进度、各服务实际在用版本 | `GET /releases/:id`、`GET /services/active-versions`（实时向服务读取，不看缓存） |
| 已有目标资源按内容复用，持有资源的服务可在跑其他版本 | blob 以 sha256 为 key；服务拉取前先查本地持有表，命中即零拷贝复用，与当前生效版本无关 |
| 缺少的资源版本源给全组各传一份 | 缺失 blob 由服务按需拉取，每台每 blob 至多一次（服务端并发去重） |
| 版本源断开时，能联络到的服务合起来有齐资源即可继续 | 控制器探活发现源离线后，候选来源只包含可达的其它服务；按缺失哈希逐 blob 选择持有者 |
| 后续批次在前批生效前就能直传备料 | 备料（`/prepare`）对所有批次一视同仁，与放行/门控/暂停无关；放行只决定能否切换 |
| 备料/等候放行期间直接读取仍是旧版完整配置 | `/prepare` 只拉 blob、存清单，绝不改 `active` 行；`GET /config` 始终读当前生效版本 |
| 首批备齐即可切换，即使后批仍在慢传 | 首批无切换门前置；慢备料在引擎后台在途，不阻塞批次汇总与切换门 |
| 后批切换前重新核对前批各节点实际版本 | 切换门在“任何激活之前”采一次实时快照逐节点核对；失联或退回旧版即 `GATE_WAIT` 等待 |
| 退回旧版的批次不被强制重激活 | 批次 `was_effective` 落库；曾生效后退回的批次只观察、不自动激活，等节点自行回到目标版本 |
| 上一批全部生效后下一批才能切换 | 引擎切换门：前一批实时核对通过后才按原顺序激活下一批 |
| 直接读取始终拿到同一已生效版本的完整内容 | 切换是单行原子更新；`GET /config` 按当前版本清单逐 blob 重读并校验哈希，不存在半切换视图 |
| 暂停只挡新批次，已放行批次可完成 | 暂停位只作用于“放行”步骤；已放行批次的准备与切换循环照常运行 |
| 恢复后按原顺序推进 | 批次顺序持久化（`ord` 列），恢复后仍按序放行/切换 |
| 控制进程重启后接着原进度跑 | 全部编排状态在 SQLite；引擎循环无状态，重启后从库中重建并继续 |
| 重启前暂停的仍保持暂停 | `paused` 落库，重启不重置 |
| 下次发布前可回退；部分生效、源离线也能回退 | 每台服务记录发布前实际版本为基线；回退只在本机切回旧清单，blob 不 GC，全程不访问版本源 |

## 目录结构

```
config/
  versions/
    manifests/manifest-<v>.json   版本清单（逻辑路径 + sha256 + 大小，含 v1~v4）
    blobs/<sha256>                内容寻址的资源文件
  services.json                   现场服务注册表（5 台，起始 v1/v2 混合，端口 8201-8205）
  gate-services.json              门控演示专用注册表（端口 8211-8215，独立 data 目录）
  release-plan.json               示例目标版本 v3 与三批顺序
  gate-plan.json                  门控演示目标版本 v4 与三批顺序
src/
  shared/                         协议类型、HTTP 工具、SQLite 封装、发布引擎
  source/source.ts                版本源进程（带宽受限的目录 HTTP 服务）
  service/service.ts              本地服务进程（持有 blob、P2P、备料/激活分离、原子切换、一致读取）
  cli/
    controller.ts                 发布控制进程（API + 引擎装配 + 源探活）
    generate-fixtures.ts          生成 config/ 下的夹具
    seed.ts                       按 services.json 初始化各服务起始版本
    ops.ts                        运维操作 CLI
    demo.ts                       端到端演示/验收测试（离线 P2P、回退、重启接续）
    gate-demo.ts                  门控语义演示（慢传、前批退回旧版/失联、暂停后重启）
data/                             运行期 SQLite 与 blob（gitignore，自动生成）
```

## 环境要求

- Node.js ≥ 22.5（用到内置 `node:sqlite` 与 `.ts` 直接执行；开发机验证版本 v22.23）
- 依赖安装（仅类型检查需要，可离线跳过）：`npm install`

## 一条命令跑测试/演示

```bash
npm install        # 可选，仅类型检查依赖；运行演示本身不需要
npm test           # 等价于 node --no-warnings src/cli/demo.ts
```

该命令在本机约 **10 秒**完成（预算 80 秒，依赖安装时间另计），自动：

1. 生成夹具并拉起 1 个版本源 + 5 台服务 + 1 个控制器（7 个进程）
2. 播种为 v1/v2 混合起始状态
3. 创建指向 v3 的三批发布，先放行首批再暂停，验证暂停语义
4. 杀死版本源，验证“合起来有齐、单台没有整套”，离线靠服务互传完成发布
5. 校验完整配置读取的一致性与可重复性
6. 离线回退到各自发布前版本
7. 验证源离线时拒绝创建发布、控制器重启后保持暂停并接续完成、再次回退
8. 输出 19 项 `✅/❌` 检查与汇总，全部通过退出码为 0

子进程日志默认静默（仅异常退出时打印尾部日志）；需要观察逐 blob 传输等
细节时加 `VERBOSE=1 npm test`。

## 一条命令看门控语义（慢传 / 前批退回旧版 / 暂停后重启）

```bash
npm run gate-demo   # 等价于 node --no-warnings src/cli/gate-demo.ts
```

该命令在本机约 **45~55 秒**完成（预算 80 秒），使用独立端口与 `data/gate-demo/`
目录，不与 `npm test` 冲突。它拉起 1 个版本源 + 5 台服务（后批为串行慢链路）
+ 1 个控制器，围绕 v4（10 个资源、8 个新增 blob）的三批发布演示并断言：

1. **慢传 + 提前备料**：后续批次在前一批生效前就通过现有现场服务/版本源直传
   备料；首批备齐即切换时后批仍在慢传；备料与等候放行期间直接读取始终返回该
   服务原有版本的完整配置（备料 `/prepare` 与切换 `/activate` 是两个独立步骤）
2. **暂停只挡新批次放行**：已放行批次照常完成，未放行批次保持 `WAITING`，
   暂停期间备料继续但版本不切换
3. **后批切换前实时复核前批**：先杀掉前批节点（失联），后批保持 `READY` 等待并
   留下 `GATE_WAIT` 事件；再让存活节点退回旧版，前批批次自动降级、切换门重新
   关上；故障消除、核对通过后按原顺序继续到全部 `EFFECTIVE`
4. **暂停后控制器重启**：暂停位与已放行/未放行批次进度全部随 SQLite 保留，
   重启后保持暂停；已放行批次可以完成，未放行批次继续等恢复，恢复后按序完成
5. 输出 15 项 `✅/❌` 检查与汇总，全部通过退出码为 0；`VERBOSE=1` 可看逐 blob 传输

## 手工启动与操作

```bash
# 0. 生成项目自带配置（config/ 已随仓库提供，可重新生成）
npm run fixtures

# 1. 版本源（--max-concurrent/--delay-ms 模拟有限带宽）
node --no-warnings src/source/source.ts --port=8101 --root=config/versions \
  --max-concurrent=1 --delay-ms=120

# 2. 五台本地服务（各用独立 data 目录）
for i in 1 2 3 4 5; do
  node --no-warnings src/service/service.ts --id=svc-$i --port=820$i --data-dir=data/svc-$i &
done

# 3. 发布控制器（--registry 可直接载入项目自带注册表）
node --no-warnings src/cli/controller.ts --port=8080 \
  --data-dir=data/controller --source=http://127.0.0.1:8101 \
  --registry=config/services.json

# 4. 播种起始版本（v1/v2）
node --no-warnings src/cli/seed.ts --source=http://127.0.0.1:8101 \
  --services=config/services.json
```

运维操作（也可直接用 curl 调同名 HTTP API）：

```bash
# 创建发布（目标版本 + 批次顺序）
node --no-warnings src/cli/ops.ts release --target=v3 --plan=config/release-plan.json

# 进度与实际在用版本
node --no-warnings src/cli/ops.ts progress --id=1
node --no-warnings src/cli/ops.ts active

# 读取某服务当前已生效版本的完整配置
node --no-warnings src/cli/ops.ts config --service=svc-1

# 暂停 / 恢复 / 回退
node --no-warnings src/cli/ops.ts pause   --id=1
node --no-warnings src/cli/ops.ts resume  --id=1
node --no-warnings src/cli/ops.ts rollback --id=1
```

控制器重启（同一 `--data-dir` 即自动接续；用 `RELEASE_TICK_MS` 可调编排周期，默认 300ms）：

```bash
node --no-warnings src/cli/controller.ts --port=8080 \
  --data-dir=data/controller --source=http://127.0.0.1:8101
```

## HTTP API 摘要

| 方法与路径 | 说明 |
| --- | --- |
| `GET  /healthz` | 控制器健康状态，含版本源在线标志 |
| `POST /registry` / `GET /registry` | 注册/查看现场服务 |
| `GET  /services/active-versions` | 实时查询各服务实际在用版本 |
| `GET  /services/:id/config` | 透传读取服务当前生效版本的完整配置 |
| `POST /releases` | 创建发布 `{targetVersion, batchOrder:[{batch, serviceIds}]}` |
| `GET  /releases` / `GET /releases/:id` | 发布列表 / 详细进度（含事件流与实时缺失哈希） |
| `POST /releases/:id/pause` `/resume` `/rollback` | 暂停、恢复、回退 |
| 服务端 `POST /prepare` | 只备料：给清单+候选来源，服务补齐 blob、存清单，但**不改生效版本**（幂等） |
| 服务端 `POST /activate` | 只切换：原子激活已存清单的版本（备料与切换解耦后的切换入口，也用于回退） |
| 服务端 `POST /pull-and-activate` | 备料+激活合一的兼容入口（播种夹具使用，正式编排走 `/prepare` + `/activate`） |
| 服务端 `GET  /blobs/:hash` | P2P 资源出口 |
| 版本源 `GET /manifests/:version`、`GET /blobs/:hash`、`GET /stats` | 清单、资源、带宽统计 |

服务进程支持 `--fetch-delay-ms=<毫秒>`（每个 blob 拉取前的额外延迟）与
`--fetch-concurrency=<n>`（拉取并发度，`1` 即串行），用于在演示中模拟慢链路。

## 关键设计说明

- **内容寻址与复用**：资源身份是 sha256。v1/v2/v3 共享的 `app.yaml`、`db.yaml`
  在所有服务上早已持有，发布到 v3 时这两份 blob 零传输；版本源 `/stats` 可验证。
- **P2P 补源顺序**：控制器每轮先探测可达服务及其持有集合，只把“确实持有缺失
  blob”的服务列为候选，版本源作为最后兜底；源离线时候选列表自动只剩 P2P。
- **备料与切换解耦**：`/prepare` 只拉 blob、存清单，完全不碰 `active` 行；`/activate`
  才做单行原子切换。因此备料和等候放行期间，外部读取始终拿到该服务原有版本的完整配置。
- **全批次提前备料 + 非阻塞引擎**：备料对所有批次一视同仁，不受放行/门控/暂停限制。
  慢链路的 `/prepare` 可能很久才返回，引擎用每服务在途锁（`prepareInFlight`）“发起即走”，
  状态推进交给每轮基于服务真实 `/state` 的 reconcile，批次汇总与切换门不会被慢传拖住。
- **批次门**：批次有 `WAITING/PREPARING/READY/EFFECTIVE` 四态。放行只决定能否切换，
  资源准备与放行无关；暂停只关闭放行，不回收已放行批次。
- **切换前实时复核**：每个 tick 的切换门在“任何激活之前”采一次全量实时快照，后批切换
  前逐节点核对前批实际版本；节点失联或退回旧版就 `GATE_WAIT` 等待，原因变化（失联→退回）
  会产生新事件。同 tick 内的激活不会让复核提前通过。
- **退回保护**：批次首次 `EFFECTIVE` 时落 `was_effective=1`；之后若任一成员退回旧版，
  批次自动降级且控制器不会强制重激活，等待节点自行回到目标版本（运维修复/带数据重启），
  避免把人为退回在同一轮静默撤销。
- **一致性读取**：服务端激活只更新 `active` 表一行（SQLite 原子），读取路径枚举
  清单并逐文件校验哈希，任何时刻读到的都是某个完整版本。
- **重启接续**：引擎不保留内存态进度，每轮 tick 以服务真实 `/state` 为准做
  reconcile，因此控制器被杀/重启后行为与未中断一致，暂停位、`was_effective` 也从库中恢复。
- **离线回退**：发布创建时逐台记录基线版本；服务不做 blob GC，旧版本清单与资源
  一直在本机。回退路径不需要版本源，部分生效时未切换的服务切回基线、已切换的
  同样切回，最终每台都恢复发布前自己实际在用的版本。

## 类型检查

```bash
npm run typecheck   # tsc --noEmit，strict + noUncheckedIndexedAccess
```
