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
| 下次发布前可回退；部分生效、源离线也能回退 | 每台服务记录发布前实际版本为基线；回退只在本机切回旧清单，blob 不 GC，全程不访问版本源 |
| 大资源传输中断后切到持有同一哈希的现场服务续传 | blob 按 4 MiB 分块用 Range 拉取，已收前缀落盘 `.part-<hash>`；任一来源断连即切到来源列表里下一个同哈希持有者，从真实落盘偏移续传 |
| 单次断线额外重传 ≤ 4 MiB | 续传起点是文件真实大小，已完整落盘的字节对应区间永不重发；最坏只补发中断那一块的尾部（≤ 4 MiB） |
| 未收齐 / 哈希失败的资源不对外声明持有、不可拉取或激活 | 半成品只存在于 `.part`，不进持有表、不在 P2P 出口；收齐后流式哈希校验通过才 rename 入库，失败即删除并换源重拉 |
| 续传完成按原哈希入库，可发布可复用 | 入库 key 仍是 sha256，与正常拉取的 blob 无差别，可被其它服务按哈希拉取、纳入发布并激活 |
| 并发两路 128 MiB 传输峰值 RSS 增量 ≤ 64 MiB | 收发两端均流式（`createReadStream` + 原生 http 流动模式 + 显式偏移落盘），内存只保留小块缓冲，不整份缓冲资源 |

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

## 一条命令验证大资源断线换源续传

```bash
npm run resume-test   # 等价 node --no-warnings src/cli/resume-demo.ts
```

该命令在本机约 **12–15 秒**完成（预算 80 秒），自动生成两份各 **128 MiB**、
哈希不同的资源，并拉起版本源、正常 holder、故障 holder 与多台接收服务，
输出 15 项 `✅/❌` 检查，覆盖：

1. **两路并发**：两台接收进程各自同时拉两份 128 MiB（全组两路大资源并发）
2. **块中途断线 + 换源**：版本源在每条连接发出 1.25 MiB（非 4 MiB 块对齐）后
   主动断连，接收端切到持有同一哈希的 holder，从真实落盘偏移续传完成
3. **多次断线链**：来源顺序 `故障源 → 故障 holder → 正常 holder`，连续两次
   换源仍按原哈希收齐，证明每次断线都受限，而非只有第一次
4. **额外重传字节**：服务端按“实际写入响应体的字节”统计（`/stats` 的
   `servedBytesByHash`），接收端按“实收字节 − 资源大小”核算，断言每次断线
   额外重传 ≤ **4 MiB**（当前实现断点前缀零重发，实测为 0 B）
5. **门控**：传输中 `.part` 半成品不进持有表、`/state` 不声明持有、P2P 出口
   返回 404、不能激活；哈希损坏来源的内容被拒绝并换源取回正确副本
6. **入库与复用**：收齐后流式哈希校验通过才按原哈希 rename 入库，可激活、
   可被第三台服务按哈希拉取复用
7. **峰值 RSS**：用 `/proc/<pid>/status` 的 `VmHWM` 相对空闲基线测量版本源与
   每个参与收发的服务进程，断言增量 ≤ **64 MiB**（实测接收端约 36 MiB）

### 续传协议要点

- 客户端把资源按固定 `CHUNK_SIZE = 4 MiB` 分块，用 `Range: bytes=a-b` 拉取，
  响应体经原生 `node:http` 流动模式小块写入 `.part-<hash>` 的**显式偏移**
  （`FileHandle.write(.., offset)`），不在内存聚合整份资源
- 连接中断（含对端 `destroy` 触发的 `aborted`/未完成 `close`）立即作为错误上
  抛，已落盘字节保留；该来源不再重试，直接切换来源列表中下一个同哈希持有者
- 续传起点永远是 part 文件的真实大小，因此已收区间不会被重复请求；收齐后
  `sha256` 流式校验，通过才入库，失败删除 part 并从偏移 0 换源重拉
- 版本源与现场服务的 blob 出口都支持 Range（206）与整文件（200），共用
  `serveBlobFile`；`--fail-after-bytes=N` 可让出口在发出 N 字节后主动断连，
  用于确定性地制造断线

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
| 服务端 `POST /pull-and-activate` | 给清单+候选来源，服务自行分块续传补齐 blob 并原子激活（幂等） |
| 服务端 `GET  /blobs/:hash` | P2P 资源出口，支持 `Range`（206）续传，半成品哈希返回 404 |
| 服务端 `GET  /stats` | 收发字节统计：`servedBytesByHash`（实发）、`receivedBytesByHash`（实收，含重传） |
| 版本源 `GET /manifests/:version`、`GET /blobs/:hash`、`GET /stats` | 清单、资源（支持 Range）、按哈希带宽统计；`--fail-after-bytes` 可注入确定性断线 |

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
- **离线回退**：发布创建时逐台记录基线版本；服务不做 blob GC，旧版本清单与资源
  一直在本机。回退路径不需要版本源，部分生效时未切换的服务切回基线、已切换的
  同样切回，最终每台都恢复发布前自己实际在用的版本。

## 类型检查

```bash
npm run typecheck   # tsc --noEmit，strict + noUncheckedIndexedAccess
```
