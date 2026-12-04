# 分批发布工具（Batch Release Tool）

面向一组独立运行的本地服务的分批发布系统。版本源从项目自带的本地目录提供配置，
资源按内容（SHA-256）寻址；支持服务间互传补齐、批次门控、暂停/恢复、控制进程
重启接续，以及版本源离线时的发布与回退。

在此之上提供**发布资源来源台账**：运维可按发布编号查询每台服务的每份目标资源，
逐条区分 `local`（本地内容复用）、`peer`（具体同伴，精确到服务 id）、`source`
（版本源），并保留候选来源失败链与“最终提供且通过 SHA-256 校验”的胜出者；
回包丢失 / 控制器重启后自动补账，每发布×每服务×每资源唯一一条，同版本再次发布
独立记账；台账可归档并回收热明细，现场服务与版本源全离线时控制器仍能查到完整旧账。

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
| 按发布编号查每台服务每份目标资源的来源，区分本地复用/具体同伴/版本源 | 控制器 `ledger_entries` 表以 `(release_id, service_id, path)` 唯一建账；`GET /releases/:id/ledger` 与 `ops ledger --id` 输出 `local/peer/source`、具体同伴 id、哈希与候选尝试链 |
| 候选来源失败时，记录最终提供且通过校验的来源 | 服务逐候选拉取，网络错误/非 200/SHA-256 不符都记为该候选失败并继续回退；只有落盘哈希校验通过的胜出者写入 `blob_acquisitions` 并随响应回报，控制器落账 |
| 资源已落盘、回包丢失、控制器重启后补齐记录 | 服务端持久化每哈希获取凭据；控制器启动即扫 + 周期 `LEDGER_REPAIR_MS` 修复扫描，经 `GET /services` 侧 `/provenance` 补 PENDING 账行；同一唯一键 upsert，不产生重复 |
| 每发布每服务每资源只记一条；同版本再发布独立记账 | `UNIQUE(release_id, service_id, path)` + `ON CONFLICT` upsert；再次发布是新 `release_id`，账行天然分离 |
| 归档后回收明细，现场服务与版本源全离线仍可查完整旧账 | `POST /releases/:id/archive` 导出完整台账到 `ledger_archives` 表与 `data/controller/archives/` 文件并删除热表行；台账查询只读控制器本地库/归档，不发起任何出站请求 |

## 目录结构

```
config/
  versions/
    manifests/manifest-<v>.json   版本清单（逻辑路径 + sha256 + 大小）
    blobs/<sha256>                内容寻址的资源文件
  services.json                   现场服务注册表（5 台，起始 v1/v2 混合）
  release-plan.json               示例目标版本与三批顺序
src/
  shared/                         协议类型、HTTP 工具、SQLite 封装、发布引擎、来源台账
    ledger.ts                     控制器侧台账存储：唯一账行、落账/补账/归档
  source/source.ts                版本源进程（带宽受限的目录 HTTP 服务）
  service/service.ts              本地服务进程（持有 blob、P2P、原子切换、一致读取、获取凭据）
  cli/
    controller.ts                 发布控制进程（API + 引擎装配 + 源探活 + 台账修复/归档）
    generate-fixtures.ts          生成 config/ 下的夹具
    seed.ts                       按 services.json 初始化各服务起始版本
    ops.ts                        运维操作 CLI（含 ledger / archive / archives）
    demo.ts                       端到端演示/验收测试（26 项检查，一条命令）
    ledger-verify.ts              台账三场景专项验收（23 项检查，故障注入，约 3 秒）
    verify-all.ts                 `npm test` 总入口：依次跑 demo + ledger-verify（80 秒预算）
data/                             运行期 SQLite、blob 与归档（gitignore，自动生成）
  controller/archives/            归档台账 JSON（release-<id>-ledger.json）
  ledger-verify/                  台账专项验收的独立拓扑数据（端口 8301-8380）
```

## 环境要求

- Node.js ≥ 22.5（用到内置 `node:sqlite` 与 `.ts` 直接执行；开发机验证版本 v22.23）
- 依赖安装（仅类型检查需要，可离线跳过）：`npm install`

## 一条命令跑测试/演示（80 秒内）

```bash
npm install        # 可选，仅类型检查依赖；运行演示本身不需要
npm test           # 等价于 node --no-warnings src/cli/verify-all.ts
```

该命令在本机约 **14 秒**完成（硬预算 80 秒），顺序执行两套验收，全部通过退出码为 0：

1. `src/cli/demo.ts`（**26 项 ✅/❌ 检查**，约 10 秒）：生成夹具并拉起 1 个版本源 +
   5 台服务 + 1 个控制器（7 个进程），播种 v1/v2 混合起始状态，创建指向 v3 的三批
   发布并验证暂停语义、断源后离线 P2P 补齐、一致性读取、控制器重启接续、离线回退，
   最后校验真实发布产生的来源台账（三类来源计数）、归档与全离线查询、运维 CLI。
2. `src/cli/ledger-verify.ts`（**23 项 ✅/❌ 检查**，约 3 秒，独立端口/数据目录）：
   用确定性故障注入专项验证题目要求的三件事——
   - **来源回退**：`svc-bad` 对目标哈希注入 500、故障候选替身 `svc-broken` 全失败、
     `svc-good` 对 feature-b 注入 500；断言 feature-a 最终由具体同伴 `svc-good`
     提供、feature-b 经三个同伴失败后由版本源提供，台账完整保留失败链与 SHA-256
     校验通过的胜出者；同场覆盖 `local/peer/source` 三类与 16 条唯一账行。
   - **断点补账**：新服务 `svc-gap` 在 `/pull-and-activate` 提交（落盘+切换+凭据）
     后被注入“丢弃响应”，脚本先确认控制器库中 4 条账仍 `PENDING`，再杀掉并重启
     控制器（同一 `--data-dir`）；启动修复扫描经服务 `/provenance` 补齐全部 20 条
     （5 服务 × 4 资源），数据库层断言每发布×每服务×每路径仅一条，且同版本 v3
     再次发布是独立的 release #2。
   - **离线查询**：归档 release #1（归档表 + `data/controller/archives/` 文件，
     热明细回收为 0 行），随后关闭故障替身并杀掉版本源与全部 4 台服务；控制器
     仍通过 `GET /releases/:id/ledger` 与 `ops ledger` 返回完整旧账，CLI 归档
     release #2 后同样可查。

也可以单独运行某一套：`npm run demo` 或 `npm run ledger-verify`（后者支持
`--keep` 保留进程与数据目录便于手工排查）。子进程日志默认静默（仅异常退出时打印
尾部日志）；需要观察逐 blob 传输/故障细节时加 `VERBOSE=1 npm run demo`。

台账专项验收使用的故障钩子仅在显式环境变量下生效，正常手工启动不受影响：

```bash
FAULT_BLOB_FAIL="<sha256前缀>:<失败次数>[;...]"  # 服务 /blobs 出口对匹配哈希返回 500
FAULT_DROP_PULL_RESPONSE=1                      # /pull-and-activate 提交后断开不回包
LEDGER_REPAIR_MS=500                            # 控制器台账修复扫描周期（默认 500ms）
```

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

# 来源台账：按发布编号查每台服务的每份目标资源（默认人类可读，--json 输出原始文档）
node --no-warnings src/cli/ops.ts ledger  --id=1
node --no-warnings src/cli/ops.ts ledger  --id=1 --json

# 归档台账（导出归档表+文件并回收热明细）/ 列出归档
node --no-warnings src/cli/ops.ts archive  --id=1
node --no-warnings src/cli/ops.ts archives
```

`ops ledger` 每行标注来源类别（`本地复用` / `具体同伴:<服务id>` / `版本源`）、
哈希与最终提供者；存在失败候选时额外打印 `↳ 候选失败 ...` 链与
`↳ 最终提供并通过校验 ... (sha256 ✓)`。该命令只访问控制器，因此现场服务与
版本源全部离线时仍可查询（包括已归档的发布）。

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
| `GET  /releases/:id/ledger`（或 `GET /ledger?releaseId=`） | 按发布编号查来源台账：每服务每资源一条，含 `sourceKind/sourceRef/verified/attempts` 与 `archived` 标志；纯控制器本地读取 |
| `POST /releases/:id/archive` | 归档完整台账到 `ledger_archives` 表 + `data/controller/archives/release-<id>-ledger.json`，并回收热表 `ledger_entries` 明细 |
| `GET  /ledger/archives` / `GET /ledger/archives/:id` | 归档列表 / 指定发布的归档台账 |
| 服务端 `POST /pull-and-activate` | 给清单+候选来源（支持 `string` 或 `{url,kind,ref}` 描述符与 `releaseId`），服务自行补 blob、逐候选回退、哈希校验、原子激活（幂等）；响应 `resources[]` 逐资源给出来源结论与尝试链 |
| 服务端 `GET  /provenance?hashes=h1,h2` | 返回服务持久化的各哈希首次成功获取凭据（胜出者+候选链），供控制器断点补账 |
| 服务端 `GET  /blobs/:hash` | P2P 资源出口（支持 `FAULT_BLOB_FAIL` 故障注入） |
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
- **离线回退**：发布创建时逐台记录基线版本；服务不做 blob GC，旧版本清单与资源
  一直在本机。回退路径不需要版本源，部分生效时未切换的服务切回基线、已切换的
  同样切回，最终每台都恢复发布前自己实际在用的版本。
- **来源台账（三类来源与唯一账行）**：台账在控制器 SQLite `ledger_entries`，
  唯一键 `(release_id, service_id, path)`。发布创建时按各服务 `/state` 的真实持有
  集合预建账行——发布前已持有的目标哈希直接记 `local`（内容复用，与它最初由谁
  分发无关）；发布期间新获取的哈希以服务回报的胜出凭据为准，记 `peer`（`source_ref`
  为具体同伴 id）或 `source`（`source_ref=version-source`）。候选来源以带身份的
  描述符下发，服务对每个候选的网络/状态/哈希校验结果逐条留痕，只有通过 SHA-256
  校验的胜出者才会把账置为 `RECORDED`。
- **断点补账**：服务在 `blob_acquisitions` 表持久化每个哈希“首个通过校验的提供者”
  与完整候选链；控制器在拉取响应正常时即时落账，另有启动即扫 + 周期修复扫描
  （`LEDGER_REPAIR_MS`，默认 500ms）对 `PENDING` 账行向服务 `GET /provenance`
  补账。因此“资源已落盘但回包丢失”或“控制器在落账前被杀并重启”都能收敛，
  且所有写入都是同一唯一键上的 upsert，重跑/重试不会产生第二条。
- **归档与离线旧账**：归档把整份台账文档写入 `ledger_archives` 并落一份 JSON 文件，
  随后删除热表明细（回收）；`GET /releases/:id/ledger` 与 `ops ledger` 优先读热表、
  热表为空则读归档，全程只访问控制器自己的 SQLite/文件，不依赖任何现场服务或版本源。
  归档是按发布编号独立的，同版本多次发布各自有完整旧账。

## 类型检查

```bash
npm run typecheck   # tsc --noEmit，strict + noUncheckedIndexedAccess
```
