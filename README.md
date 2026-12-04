# 分批发布工具（Batch Release Tool）

面向一组独立运行的本地服务的分批发布系统。版本源从项目自带的本地目录提供配置，
资源按内容（SHA-256）寻址；支持服务间互传补齐、批次门控、暂停/恢复、控制进程
重启接续，以及版本源离线时的发布与回退。**支持用同一个版本名发布多份配置修订**：
创建发布时锁定当时的整份清单与修订身份，源端随后原地更新同名清单不影响本次发布；
服务按 `版本名@修订` 判断是否需要切换、是否已生效，进度与配置直读都保留版本名并
区分同名修订，回退时每台精确恢复发布前实际生效的那份完整清单。

运行时**零第三方依赖**：仅使用 Node.js 内置能力（`node:http`、`node:sqlite`、
原生 TypeScript 类型擦除）。`node_modules` 里只有类型检查用的 TypeScript。

## 需求与实现对照

| 需求 | 实现方式 |
| --- | --- |
| 版本源从项目自带本地目录提供配置，每版本多份资源 | `src/source/source.ts` 直接只读 `config/versions/`（清单 + 内容寻址 blob），清单每次请求现读文件，源端原地更新同名清单立即生效 |
| **同一版本名发布配置修订：创建时锁定本次清单，源端随后更新同名清单，各批仍按原顺序应用锁定内容** | 清单含可选 `revision` 字段（缺省由清单内容派生稳定指纹，见 `src/shared/revision.ts`）；创建发布时整份清单 JSON 存入 `releases.manifest_body`，并持久化 `target_revision/target_manifest_key`；引擎每轮只解析库里的锁定清单，从不回源重读 |
| **服务按实际修订判断是否需要切换、是否已生效** | 服务 `active` 表原子指针记录 `version+revision`；`/pull-and-activate` 比较 `version@revision` 键，相同则 `switched:false` 幂等，同名不同修订才切换；控制器 reconcile/ACTIVATE 一律按修订键判定 |
| **发布进度和配置直读保留原版本名并区分同名修订；每次直读返回一份完整生效清单** | `GET /releases/:id` 返回 `targetVersion/targetRevision/targetManifestKey` 与每服务 `activeRevision`；`GET /services/active-versions` 带修订键；服务 `GET /config` 返回 `version/revision/manifestKey` + 逐文件重读校验的完整内容 |
| 指定目标版本和批次顺序 | `POST /releases`，请求体含 `targetVersion` 与 `batchOrder`；示例见 `config/release-plan.json` |
| 查询发布进度、各服务实际在用版本 | `GET /releases/:id`、`GET /services/active-versions`（实时向服务读取，不看缓存） |
| 已有目标资源按内容复用，持有资源的服务可在跑其他版本；**路径变化但内容相同也可复用** | blob 以 sha256 为 key，与逻辑路径无关；服务拉取前先查本地持有表，命中即零拷贝复用；修订里文件改名但哈希不变仍只复用同一 blob，与当前生效版本无关 |
| 缺少的资源版本源给全组各传一份 | 缺失 blob 由服务按需拉取，每台每 blob 至多一次（服务端并发去重） |
| 版本源断开时，能联络到的服务合起来有齐资源即可继续 | 控制器探活发现源离线后，候选来源只包含可达的其它服务；按缺失哈希逐 blob 选择持有者 |
| 首批备齐就切换；后续批次继续准备 | 首批无前置门；后续批次资源准备不依赖前一批完成，只是“切换”被门控 |
| 上一批全部生效后下一批才能切换 | 引擎切换门：仅前一批 `EFFECTIVE` 后才激活下一批；批次顺序持久化（`ord` 列） |
| 直接读取始终拿到同一已生效修订的完整内容 | 切换是单行原子更新；`GET /config` 按当前修订清单逐 blob 重读并校验哈希，不存在半切换视图 |
| 暂停只挡新批次，已放行批次可完成 | 暂停位只作用于“放行”步骤；已放行批次的准备与切换循环照常运行 |
| 恢复后按原顺序推进 | 批次顺序持久化（`ord` 列），恢复后仍按序放行/切换 |
| 控制进程重启后接着原进度跑 | 全部编排状态在 SQLite；引擎循环无状态，重启后从库中重建并继续；锁定清单与修订键一并恢复 |
| 重启前暂停的仍保持暂停 | `paused` 落库，重启不重置 |
| 下次发布前可回退；部分生效、源离线也能回退；**每台恢复发布前实际生效的完整清单（含同名修订场景）** | 发布创建时逐台记录基线 `baseline_version+baseline_revision`；服务按 `version@revision` 逐份保存所有清单修订且 blob 不 GC；回退只在本机 `POST /activate {version,revision}` 精确切回基线修订，全程不访问版本源 |

## 目录结构

```
config/
  versions/
    manifests/manifest-<v>.json   版本清单（逻辑路径 + sha256 + 大小；可选 revision 修订号）
    blobs/<sha256>                内容寻址的资源文件
  services.json                   现场服务注册表（5 台，起始 v1/v2 混合）
  release-plan.json               示例目标版本与三批顺序
data/                             运行期 SQLite 与 blob（gitignore，自动生成）
  revision-verify/                npm run verify 的隔离夹具、端口与各服务数据（每次重建）
src/
  shared/                         协议类型、HTTP 工具、SQLite 封装、发布引擎、修订身份
    revision.ts                   version@revision 身份：显式 revision 或清单内容派生指纹
  source/source.ts                版本源进程（带宽受限的目录 HTTP 服务，清单现读文件）
  service/service.ts              本地服务进程（持有 blob、按修订存清单、P2P、原子切换、一致读取）
  cli/
    controller.ts                 发布控制进程（API + 引擎装配 + 源探活）
    generate-fixtures.ts          生成 config/ 下的夹具
    seed.ts                       按 services.json 初始化各服务起始版本
    ops.ts                        运维操作 CLI
    demo.ts                       端到端回归演示/验收测试（npm test，19 项检查，约 10 秒）
    verify-revisions.ts           同名修订专项验收命令（npm run verify，28 项检查，约 6 秒）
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

## 同名修订验证命令（本次需求的一条命令，约 6 秒，预算 80 秒）

```bash
npm run verify        # 等价于 node --no-warnings src/cli/verify-revisions.ts
```

该命令在**隔离目录** `data/revision-verify/`（每次启动清空重建）与**动态端口**
上自带夹具拉起 1 个版本源 + 5 台服务 + 1 个控制器，构造同一版本名 `v3` 的两份
修订 `r1`（4 份资源）与 `r2`（把 `features/feature-a.conf` 改名为
`features/renamed/feature-a.conf` 但内容 SHA-256 不变，并新增 `feature-c`），
输出 28 项 `✅/❌` 检查、逐台切换时间线和“题目四项要求报告”，全部通过退出码 0。
实测本机约 **5–6 秒**完成（硬预算 78 秒守护，超过即退出码 2；脚本自身还会把
“耗时 < 80s”作为一项断言）。它逐项报告：

1. **半途更换清单**：创建 R1 时锁定 `v3@r1`（`GET /releases/:id/manifest` 可查
   锁定体）；随后把源端 `manifest-v3.json` 原地换成 `v3@r2`，断言源端已服务 r2
   而发布锁定接口/进度仍是 r1，R1 最终五台全部应用锁定的 r1 旧路径集合。
2. **重启接续**：R1 暂停在 `batch-1 EFFECTIVE / batch-2、3 WAITING` 时杀死控制器，
   用同一 `--data-dir` 重启；断言暂停位、`target=v3@r1` 锁定键、批次 admitted/
   状态全部恢复，且重启后没有回源重新拉取已被换成 r2 的同名清单；恢复后按
   batch-1 → batch-2 → batch-3 原顺序完成。
3. **逐台切换**：一个 100ms 轮询器直连每台服务 `/state`（控制器重启期间也不中断），
   记录 5 台首次观测到 `v3@r1` 的毫秒时间线；暂停窗口内只有 `svc-1/svc-2` 切换，
   其余 3 台保持发布前修订；恢复后 `svc-3/svc-4` 再到 `svc-5`，批次秩单调。
4. **断源回退**：杀死版本源并确认控制器 `sourceOnline=false` 后回退 R1；逐台把
   `GET /services/:id/config` 的完整响应（版本名、修订、每个文件路径/哈希/大小/
   内容）与发布前直读快照做严格比对，5 台分别精确恢复 `svc-1/3/5 → v1@rev-v1`、
   `svc-2/4 → v2@rev-v2`，全程不访问版本源。

附加断言还覆盖：源端恢复后用同一版本名 `v3` 再发 R2 锁定 `v3@r2`；R2 期间每台
新增 blob 恰好只有 r2 的新内容 `feature-c`，改名的 `feature-a`（同哈希）零新增
即按 SHA-256 跨路径复用；五台直读均返回 r2 完整清单；对 `svc-1` 直接重复下发
r2 返回 `switched=false`、下发旧 r1 返回 `switched=true` 并切回、再次 r1 幂等、
再下发 r2 切回——证明服务按实际修订判断切换与生效。需要看子进程逐传输日志：
`VERBOSE=1 npm run verify`。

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
| `GET  /services/active-versions` | 实时查询各服务实际在用版本名与修订（`activeVersion/activeRevision/activeManifestKey`） |
| `GET  /services/:id/config[?version=&revision=]` | 透传读取服务当前生效修订的完整配置（默认原子指针指向的那份；可按修订精确读本机存过的清单），响应含 `version/revision/manifestKey/files` |
| `POST /releases` | 创建发布 `{targetVersion, batchOrder:[{batch, serviceIds}]}`；创建时从源取清单并锁定（源须在线），响应进度含 `targetRevision/targetManifestKey` |
| `GET  /releases` / `GET /releases/:id` | 发布列表 / 详细进度（含锁定修订、每服务实际修订、事件流与实时缺失哈希） |
| `GET  /releases/:id/manifest` | 查看该发布**创建时锁定**的完整清单与修订键（源端同名更新不影响此响应） |
| `POST /releases/:id/pause` `/resume` `/rollback` | 暂停、恢复、回退（回退按各服务基线 `version@revision` 精确恢复） |
| 服务端 `POST /pull-and-activate` | 给清单+候选来源，服务自行补 blob 并按修订键原子激活（幂等；返回 `switched` 与实际修订） |
| 服务端 `POST /activate` | `{version, revision?}`：回退激活本机存过的指定修订清单 |
| 服务端 `GET  /config`、`GET /manifests/:version?revision=`、`GET /blobs/:hash` | 完整一致读取 / 修订清单查询 / P2P 资源出口 |
| 版本源 `GET /manifests/:version`、`GET /blobs/:hash`、`GET /stats` | 清单（现读文件，同名原地更新即时可见）、资源、带宽统计 |

## 关键设计说明

- **同名版本与修订身份**：版本名（`version`，如 v3）只是对外稳定的发布名；
  一份具体配置由修订标识 `revision` 区分——清单可显式标注（r1/r2），未标注时
  `src/shared/revision.ts` 用 `version + 全部(路径,哈希,大小)` 的规范化 JSON 做
  SHA-256 派生 `rev-xxxxxxxxxxxx`。全局身份键是 `version@revision`：控制器发布行、
  服务清单表（`manifest_key` 主键）、服务 `active` 原子指针、进度与直读响应都用它。
- **创建即锁定**：`POST /releases` 只在创建时向源拉一次清单，整份 body 与
  `target_manifest_key` 落库；引擎每 tick 从 `releases.manifest_body` 解析，
  不缓存源端地址之外的任何“当前清单”。源端之后原地改写 `manifest-v3.json`
  （version 不变、revision/内容变化）对在途发布完全不可见，批次顺序与锁定内容
  不受影响；`GET /releases/:id/manifest` 可随时核对锁定体。
- **按实际修订判定切换**：服务收到 `/pull-and-activate` 后计算目标键并与
  `active` 指针比较：键相同即 `switched:false`（资源补齐与清单保存仍幂等执行），
  键不同（包括“版本名相同、修订不同”）才做单行原子 UPSERT。控制器 reconcile、
  准备完成判定、切换门结果核对全部比较修订键，因此源端换过同名清单后，正在跑旧
  修订的服务不会被误判为“目标已生效”。
- **内容寻址与跨路径复用**：资源身份始终是 sha256，清单里的 `path` 只是该修订内
  的逻辑位置。修订把 `features/feature-a.conf` 改名为
  `features/renamed/feature-a.conf` 而内容不变时，哈希相同，服务本地 blob 表命中、
  零传输；引用计数按“每份新修订清单”累加，blob 永不因路径变化重复存储。
- **P2P 补源顺序**：控制器每轮先探测可达服务及其持有集合，只把“确实持有缺失
  blob”的服务列为候选，版本源作为最后兜底；源离线时候选列表自动只剩 P2P。
- **批次门**：批次有 `WAITING/PREPARING/READY/EFFECTIVE` 四态。放行决定资源准备
  何时开始，切换门决定何时激活；暂停只关闭放行，不回收已放行批次。
- **一致性读取**：服务端激活只更新 `active` 表一行（SQLite 原子），读取路径枚举
  当前生效修订的清单并逐文件校验哈希，任何时刻读到的都是某个完整修订。
- **重启接续**：引擎不保留内存态进度，每轮 tick 以服务真实 `/state`（含修订键）
  为准做 reconcile，因此控制器被杀/重启后行为与未中断一致，暂停位、批次 ord、
  锁定清单与修订键都从库中恢复；旧版数据库（无修订列/按 version 主键的清单表）
  启动时自动迁移并回填。
- **离线精确回退**：发布创建时逐台读取真实 `/state`，记录基线 `baseline_version`
  与 `baseline_revision`。服务按 `version@revision` 保存收到过的每一份清单
  （同名多修订互不覆盖），blob 不做 GC；回退路径只调用本机 `POST /activate`
  精确切回基线修订并校验 blob 存在，不需要版本源。部分生效时未切换的服务切回
  基线、已切换的同样切回，最终每台都恢复发布前自己实际在用的那份完整清单。

## 类型检查

```bash
npm run typecheck   # tsc --noEmit，strict + noUncheckedIndexedAccess
```
