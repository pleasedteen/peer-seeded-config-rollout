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
| 首批备齐就切换；后续批次继续准备 | 首批无前置门；后续批次资源准备不依赖前一批完成，只是“切换”被门控 |
| 上一批全部生效后下一批才能切换 | 引擎切换门：仅前一批 `EFFECTIVE` 后才激活下一批 |
| 直接读取始终拿到同一已生效版本的完整内容 | 切换是单行原子更新；`GET /config` 按当前版本清单逐 blob 重读并校验哈希，不存在半切换视图 |
| 暂停只挡新批次，已放行批次可完成 | 暂停位只作用于“放行”步骤；已放行批次的准备与切换循环照常运行 |
| 恢复后按原顺序推进 | 批次顺序持久化（`ord` 列），恢复后仍按序放行/切换 |
| 控制进程重启后接着原进度跑 | 全部编排状态在 SQLite；引擎循环无状态，重启后从库中重建并继续 |
| 重启前暂停的仍保持暂停 | `paused` 落库，重启不重置 |
| 单台服务请求卡住时暂停仍及时返回 | 控制器到服务的所有调用带超时（`RELEASE_PROBE_TIMEOUT_MS`/`RELEASE_HTTP_TIMEOUT_MS`）；暂停/回退只写库，立即受理 |
| 源断开且旧切换在途也能回退；不可达服务待处理 | 回退逐台切换；不可达服务标 `PENDING_ROLLBACK`，发布保持 `ROLLING_BACK`，恢复可达后继续 |
| 迟到/重送的旧切换不能覆盖已确认回退 | 服务端持久化切换栅栏（fence），回退用更高栅栏；旧请求被 409 拒绝，跨重启仍有效 |
| 回退完成后可再次发布同一目标版本 | 栅栏按发布单调递增，新发布拿到更大的栅栏并按批次切换 |
| 下次发布前可回退；部分生效、源离线也能回退 | 每台服务记录发布前实际版本为基线；回退只在本机切回旧清单，blob 不 GC，全程不访问版本源 |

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
  source/source.ts                版本源进程（带宽受限的目录 HTTP 服务）
  service/service.ts              本地服务进程（持有 blob、P2P、原子切换、一致读取）
  cli/
    controller.ts                 发布控制进程（API + 引擎装配 + 源探活）
    generate-fixtures.ts          生成 config/ 下的夹具
    seed.ts                       按 services.json 初始化各服务起始版本
    ops.ts                        运维操作 CLI
    demo.ts                       端到端演示/验收测试（一条命令）
    fault-demo.ts                 故障交错复现（卡住/断源/重启/迟到重送，一条命令）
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

### 故障交错复现（一条命令，80 秒内）

```bash
npm run faults     # 等价于 node --no-warnings src/cli/fault-demo.ts
```

该命令用一个进程内的**故障注入代理**控制控制器到各服务的请求，约 13 秒完成，
自动复现并断言以下交错故障（每一步都打印带时间戳的 ⚡ 注入记录）：

1. 整台 svc-2 卡住（所有请求被代理 hang）时，`POST /pause` 仍在 1 秒内返回；
   暂停只拦未放行批次，已放行的 batch-1 照常完成；恢复后 batch-3 只在
   batch-2 生效后才被放行。
2. 版本源断开、且 svc-2 的旧切换请求仍卡在代理里时发起回退：`POST /rollback`
   在 20ms 内受理。可达服务各自切回发布前实际版本；被 kill 的 svc-5 标为
   `PENDING_ROLLBACK`，发布维持 `ROLLING_BACK`；svc-5 用原数据重启后继续回退并完成。
3. 迟到的旧切换（解除卡住后补投）被服务栅栏拒绝；控制器与服务各自用原数据
   重启后，重送同一份真实截获的旧切换仍是 `409 stale fence`，五台仍是发布前版本。
4. 回退完成后再次发布同一目标版本，三批依次 EFFECTIVE。

所有“实际生效版本核对”都**绕过故障代理、直连真实服务端口**读取
`/state` 与 `/config`，以表格打印（版本、`/config` 版本、持久化 fence、可达性）。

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
| 服务端 `POST /pull-and-activate` | 给清单+候选来源，服务自行补 blob 并原子激活（幂等） |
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
  reconcile，因此控制器被杀/重启后行为与未中断一致，暂停位也从库中恢复。
- **切换栅栏（fence）**：每次发布分配递增栅栏值，所有切换请求都携带它；回退用
  比所属发布更大的栅栏，服务端把栅栏持久化在本地库（`fence` 表），任何更小栅栏的
  请求一律 `409` 拒绝。因此请求迟到、重送，或控制器/服务各自重启后旧请求才到达，
  都无法覆盖已确认的回退。回退完成后再发布同目标版本会拿到更大的栅栏，正常生效。
- **回退待处理态**：回退逐台进行。不可达服务标为 `PENDING_ROLLBACK`，发布保持
  `ROLLING_BACK` 而不是提前宣称完成；服务恢复可达后下一轮 tick 继续切换，直到
  五台都确认回到发布前实际版本才置为 `ROLLED_BACK`。
- **超时隔离**：控制器对服务的探活/切换调用均有超时，且暂停/回退只写库。单台
  服务卡住（连接不返回）时对外接口仍及时响应，不会被一个 hang 的请求拖死。
- **离线回退**：发布创建时逐台记录基线版本；服务不做 blob GC，旧版本清单与资源
  一直在本机。回退路径不需要版本源，部分生效时未切换的服务切回基线、已切换的
  同样切回，最终每台都恢复发布前自己实际在用的版本。

## 类型检查

```bash
npm run typecheck   # tsc --noEmit，strict + noUncheckedIndexedAccess
```
