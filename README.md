# 分批发布工具（Batch Release Tool）

面向一组独立运行的本地服务的分批发布系统。版本源从项目自带的本地目录提供配置，
资源按内容（SHA-256）寻址；支持服务间互传补齐、批次门控、暂停/恢复、**控制器
两侧（运维 HTTP 端 / 发布执行器）独立重启接续**，以及版本源离线时的发布与回退。

运行时**零第三方依赖**：仅使用 Node.js 内置能力（`node:http`、`node:sqlite`、
原生 TypeScript 类型擦除）。`node_modules` 里只有类型检查用的 TypeScript。

## 进程拆分：运维端与执行器可独立重启

控制器侧拆成两个**独立进程**，共享同一个 SQLite 文件（`controller.db`，WAL 多进程
并发）：

| 进程 | 入口 | 职责 | 是否监听 HTTP |
| --- | --- | --- | --- |
| 运维端 ops-server | `src/cli/ops-server.ts` | 全部运维 HTTP 接口；写命令只落库 | 是（端口同旧控制器，默认 8080） |
| 执行器 executor | `src/cli/executor.ts` | 源探活 + 无状态编排引擎，读库驱动各服务 | 否（无端口） |

- **停运维端不影响在途发布**：编排全在执行器，运维端只是命令入口与查询视图。
- **停执行器时运维端仍可用**：进度查询实时直读各服务；暂停/回退只写库即可受理，
  执行器重启后从库里接续，已受理命令不丢、不重放出错（幂等）。
- **任一侧重启后已受理命令仍有效**：创建/暂停/恢复/回退都是持久化状态位，引擎
  每轮 tick 以库与服务真实状态 reconcile，循环本身无内存态。
- **原单进程方式继续可用**：`src/cli/controller.ts` 在同一进程里装配两边，CLI 参数、
  HTTP 接口、SQLite 文件位置与旧版完全一致，已有 `data/` 数据直接打开即用。
- **多进程冷启动安全**：两个进程同时打开一个全新库时，`src/shared/db.ts` 用文件
  引导锁把“建库 + 建表 + WAL checkpoint + 干净关闭”串行化，规避 node:sqlite
  多进程同时附加全新 WAL 库时的快照冻结竞争（详见 `db.ts` 注释）。

### 回退围栏（迟到切换改不了已恢复配置）

执行器驱动回退时，先对每台服务调用 `POST /fence` 再切回基线版本。围栏持久化在
服务本机 `fenced_releases` 表；此后该发布任何迟到的 `pull-and-activate`（携带同一
`fenceReleaseId`）都会在触碰任何状态前被服务以 409 拒绝。因此发布部分生效后即使
断开版本源也能回退，且在途/迟到的本次切换无法把已恢复的配置再改掉。

## 需求与实现对照

| 需求 | 实现方式 |
| --- | --- |
| 版本源从项目自带本地目录提供配置，每版本多份资源 | `src/source/source.ts` 直接只读 `config/versions/`（清单 + 内容寻址 blob） |
| 指定目标版本和批次顺序 | `POST /releases`，请求体含 `targetVersion` 与 `batchOrder`；示例见 `config/release-plan.json` |
| 查询发布进度、各服务实际在用版本 | `GET /releases/:id`、`GET /services/active-versions`（实时向服务读取，不看缓存） |
| 已有目标资源按内容复用，持有资源的服务可在跑其他版本 | blob 以 sha256 为 key；服务拉取前先查本地持有表，命中即零拷贝复用，与当前生效版本无关 |
| 缺少的资源版本源给全组各传一份 | 缺失 blob 由服务按需拉取，每台每 blob 至多一次（服务端并发去重） |
| 版本源断开时，能联络到的服务合起来有齐资源即可继续 | 控制器探活发现源离线后，候选来源只包含可达的其它服务；按缺失哈希逐 blob 选择持有者 |
| 首批备齐就切换；后续批次继续准备 | 首批无前置门；后续批次资源准备不依赖前一批完成，只是“切换”被门控 |
| 上一批全部生效后下一批才能切换 | 引擎切换门：仅前一批 `EFFECTIVE` 后才激活下一批 |
| 直接读取始终拿到同一已生效版本的完整内容 | 切换是单行原子更新；`GET /config` 按当前版本清单逐 blob 重读并校验哈希，不存在半切换视图 |
| 暂停只挡新批次，已放行批次可完成 | 暂停位只作用于“放行”步骤；已放行批次的准备与切换循环照常运行 |
| 恢复后按原顺序推进 | 批次顺序持久化（`ord` 列），恢复后仍按序放行/切换 |
| 控制进程重启后接着原进度跑 | 全部编排状态在 SQLite；引擎循环无状态，重启后从库中重建并继续 |
| 运维端与执行器拆成可独立重启的进程 | `ops-server.ts`（HTTP/命令落库）与 `executor.ts`（引擎/探活，无端口）共享一个 WAL 库，经 `db.ts` 引导锁冷启动 |
| 停运维端不影响在途发布；停执行器仍可查进度、受理暂停/回退 | 编排只在执行器；运维端查询直读服务、命令只写库，执行器重启后接续已受理命令 |
| 重启前暂停的仍保持暂停 | `paused` 落库，重启不重置 |
| 下次发布前可回退；部分生效、源离线也能回退 | 每台服务记录发布前实际版本为基线；回退只在本机切回旧清单，blob 不 GC，全程不访问版本源 |
| 迟到的本次切换改不了已恢复配置 | 回退围栏 `POST /fence` 持久化在服务本机，围栏后同发布的 `pull-and-activate` 一律 409 |

## 目录结构

```
config/
  versions/
    manifests/manifest-<v>.json   版本清单（逻辑路径 + sha256 + 大小）
    blobs/<sha256>                内容寻址的资源文件
  services.json                   现场服务注册表（5 台，起始 v1/v2 混合）
  release-plan.json               示例目标版本与三批顺序
src/
  shared/                         协议类型、HTTP 工具、SQLite 封装、发布引擎
    db.ts                         多进程共享库的引导锁（冷启动安全）
    schema.ts                     控制器侧建表（ops-server/executor/controller 共用）
    source-watcher.ts             版本源探活（执行器后台循环 / 运维端按需缓存探活）
    release-commands.ts           创建/暂停/恢复/回退命令与进度视图（运维端落库）
    release-engine.ts             无状态编排引擎（执行器运行，含回退围栏）
    ops-api.ts                    与旧控制器完全相同的运维 HTTP 路由工厂
  source/source.ts                版本源进程（带宽受限的目录 HTTP 服务）
  service/service.ts              本地服务进程（持有 blob、P2P、原子切换、围栏、一致读取）
  cli/
    ops-server.ts                 运维 HTTP 进程（独立可重启）
    executor.ts                   发布执行器进程（无端口，独立可重启）
    controller.ts                 单进程兼容模式（同进程装配上面两者，旧启动方式）
    generate-fixtures.ts          生成 config/ 下的夹具
    seed.ts                       按 services.json 初始化各服务起始版本
    ops.ts                        运维操作 CLI
    demo.ts                       单进程端到端演示/验收测试（一条命令）
    demo-split.ts                 拆分架构验收测试（独立重启、命令接续、断源回退）
data/                             运行期 SQLite 与 blob（gitignore，自动生成）
```

## 环境要求

- Node.js ≥ 22.5（用到内置 `node:sqlite` 与 `.ts` 直接执行；开发机验证版本 v22.23）
- 依赖安装（仅类型检查需要，可离线跳过）：`npm install`

## 一条命令跑测试/演示

```bash
npm install          # 可选，仅类型检查依赖；运行演示本身不需要
npm test             # 单进程架构：node --no-warnings src/cli/demo.ts
npm run test:split   # 拆分架构：node --no-warnings src/cli/demo-split.ts
```

`npm run test:split` 在本机约 **8–12 秒**完成（预算 80 秒），自动：

1. 生成/复用夹具并拉起 1 个版本源 + 5 台服务 + **运维端 + 执行器两个独立进程**（8 个进程）
2. 播种为 v1/v2 混合起始状态，展示各服务实际在用版本
3. 创建指向 v3 的三批发布，验证“暂停只拦新批次、已放行批次跑完”
4. **停运维端**验证在途发布不受影响，再重启运维端确认进度不丢、恢复后按原顺序完成
5. **停执行器**验证运维端仍能查进度、受理暂停与回退（命令落库）；重启执行器后已受理命令接续
6. 制造“部分生效”后杀死版本源，离线回退到各服务发布前各自版本
7. 直读各服务完整配置，逐哈希比对各自基线清单；验证迟到切换被回退围栏 409 拒绝
8. 输出 19 项 `✅/❌` 检查与汇总，全部通过退出码为 0，任一断言失败退出码非 0

子进程日志默认静默（仅异常退出时打印尾部日志）；需要观察细节时加 `VERBOSE=1`。

## 手工启动与操作

### 拆分模式（推荐，两侧可独立重启）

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

# 3a. 运维 HTTP 进程（端口、API 与旧控制器一致）
node --no-warnings src/cli/ops-server.ts --port=8080 \
  --data-dir=data/controller --source=http://127.0.0.1:8101 \
  --registry=config/services.json

# 3b. 发布执行器进程（无 HTTP 端口；与运维端打开同一个 --data-dir）
node --no-warnings src/cli/executor.ts \
  --data-dir=data/controller --source=http://127.0.0.1:8101

# 4. 播种起始版本（v1/v2）
node --no-warnings src/cli/seed.ts --source=http://127.0.0.1:8101 \
  --services=config/services.json
```

两个进程都可单独 `kill` 后用相同 `--data-dir` 重启；先启动任一侧都行（引导锁保证
冷启动安全），另一侧到位后系统自然恢复完整能力。

### 单进程兼容模式（旧启动方式，行为不变）

```bash
node --no-warnings src/cli/controller.ts --port=8080 \
  --data-dir=data/controller --source=http://127.0.0.1:8101 \
  --registry=config/services.json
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
| `POST /releases/:id/pause` `/resume` `/rollback` | 暂停、恢复、回退（命令落库即可受理，执行器不在线也不丢） |
| 服务端 `POST /pull-and-activate` | 给清单+候选来源，服务自行补 blob 并原子激活（幂等；带 `fenceReleaseId` 时受围栏约束） |
| 服务端 `POST /fence` | 回退围栏：标记某发布已回退，此后其迟到切换一律 409（持久化、幂等） |
| 服务端 `POST /activate` | 回退到本机已存的旧版本（不访问版本源） |
| 服务端 `GET  /blobs/:hash` | P2P 资源出口 |
| 版本源 `GET /manifests/:version`、`GET /blobs/:hash`、`GET /stats` | 清单、资源、带宽统计 |

## 关键设计说明

- **内容寻址与复用**：资源身份是 sha256。v1/v2/v3 共享的 `app.yaml`、`db.yaml`
  在所有服务上早已持有，发布到 v3 时这两份 blob 零传输；版本源 `/stats` 可验证。
- **P2P 补源顺序**：控制器每轮先探测可达服务及其持有集合，只把“确实持有缺失
  blob”的服务列为候选，版本源作为最后兜底；源离线时候选列表自动只剩 P2P。
- **批次门**：批次有 `WAITING/PREPARING/READY/EFFECTIVE` 四态。放行决定资源准备
  何时开始，切换门决定何时激活；暂停只关闭放行，不回收已放行批次。
- **一致性读取**：服务端激活只更新 `active` 表一行（SQLite 原子），读取路径枚举
  清单并逐文件校验哈希，任何时刻读到的都是某个完整版本。
- **重启接续**：引擎不保留内存态进度，每轮 tick 以服务真实 `/state` 为准做
  reconcile，因此执行器或运维端被杀/重启后行为与未中断一致，暂停位也从库中恢复。
  写命令与执行引擎分处两个进程、只经 SQLite 耦合，故任一侧重启都不影响另一侧。
- **离线回退与围栏**：发布创建时逐台记录基线版本；服务不做 blob GC，旧版本清单与
  资源一直在本机。回退先立持久化围栏再切回基线，全程不访问版本源：部分生效时未
  切换的服务切回基线、已切换的同样切回，最终每台都恢复发布前自己实际在用的版本，
  且该发布的迟到切换请求会被围栏拒绝，无法再次改动配置。
- **多进程冷启动引导**：ops-server 与 executor 共享一个 WAL 库，`openSharedStore`
  用 `O_EXCL` 锁文件串行化首次建库，持锁方建表后 `wal_checkpoint(TRUNCATE)` 并干净
  关闭再放锁，规避两个进程同时附加全新 WAL 库时的快照冻结；之后的并发读写交给
  SQLite WAL + `busy_timeout` 处理。

## 类型检查

```bash
npm run typecheck   # tsc --noEmit，strict + noUncheckedIndexedAccess
```
