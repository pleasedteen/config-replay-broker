# 单机规则消息服务（TypeScript + Node.js + SQLite）

面向渲染工作进程的规则分发服务。新启动或断线重连的工作进程先装载一份完整基线，
再按**全局同一提交顺序**逐条追上后续变更；多个管理进程可以并发覆盖或删除规则。
所有状态持久化在一个 SQLite 文件里，服务进程终止重启后已成功的发布与确认仍然有效。

零运行时第三方依赖：数据库使用 Node.js 22 内置的 `node:sqlite`，仅 TypeScript 为开发依赖。

## 1. 快速开始

```bash
npm install
npm run verify      # 编译并跑端到端验证（约 23 秒，预算 80 秒），输出逐条可读结果
```

启动服务：

```bash
npm run build
npm start           # 默认 http://127.0.0.1:8080，数据在 ./data/rules.db
```

可用环境变量：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `HOST` / `PORT` | `127.0.0.1` / `8080` | 监听地址（`PORT=0` 表示随机端口） |
| `DATA_DIR` | `./data` | SQLite 文件目录，主文件 `rules.db` |
| `RETENTION` | `8` | 维护时保留的最近增量条数 |
| `BASELINE_PAGE_SIZE` | `10` | 基线默认每页条数，开轮时可按轮次覆盖 |

命令行客户端（`BASE_URL` 环境变量可改服务地址）：

```bash
npm run client -- publish <key> <文件>     # 发布/覆盖规则，正文为文件原始字节
npm run client -- delete  <key>            # 删除规则
npm run client -- open    <轮次id> [每页条数]
npm run client -- status  <轮次id>
npm run client -- pull-baseline <轮次id>   # 拉下一页基线（正文 base64）
npm run client -- ack-baseline  <轮次id> <页码>
npm run client -- pull-delta    <轮次id>   # 拉下一条增量
npm run client -- ack-delta     <轮次id> <序号>
npm run client -- maintain [留存条数]       # 留存裁剪 + GC + 空间回收
npm run client -- health
```

## 2. HTTP 接口

规则正文以原始字节收发（`application/octet-stream`），错误统一为
`{ "error": "CODE", "message": "..." }`。

### 管理面

| 方法与路径 | 说明 |
| --- | --- |
| `POST /rules?key=<k>` | 发布/覆盖规则，请求体即正文；返回提交序号 `seq` |
| `DELETE /rules?key=<k>` | 删除规则；key 不存在返回 `404 KEY_NOT_FOUND` |
| `POST /maintain` | 维护，body 可带 `{"retention": n}` 改留存条数 |
| `GET /health` | 头序号、规则数、blob 占用、轮次数等统计 |

### 订阅面（每个订阅者各自开轮、各自推进）

| 方法与路径 | 说明 |
| --- | --- |
| `POST /rounds/<id>/open?pageSize=n` | 以当前完整已提交状态为基线开一轮 |
| `GET  /rounds/<id>` | 查询轮次游标（阶段、已确认页/序号） |
| `DELETE /rounds/<id>` | 关闭轮次 |
| `POST /rounds/<id>/baseline/pull` | 拉基线的下一页；未确认则原样重投同一页 |
| `POST /rounds/<id>/baseline/ack` | body `{"page": n}`，逐页确认；最后一页确认完自动进入增量阶段 |
| `POST /rounds/<id>/delta/pull` | 拉基线之后的下一条变更；未确认则重投同一条；无新变更返回 `caughtUp` |
| `POST /rounds/<id>/delta/ack` | body `{"seq": n}`，严格按提交顺序确认 |

典型订阅流程：

```text
open -> 循环 { baseline/pull, baseline/ack } 直到 phase=delta
      -> 循环 { delta/pull, delta/ack } 直到 caughtUp
      -> 之后按需继续 delta/pull 追新
```

## 3. 语义与保证

- **统一提交顺序**：每次发布/删除在一个 `BEGIN IMMEDIATE` 写事务里分配严格递增的
  `seq`。多进程并发由 SQLite 库级写锁串行化，所有订阅者看到的是同一条全序日志。
- **基线优先**：每轮以开轮时刻的完整已提交状态为基线，按订阅者指定的每页条数分页、
  逐页确认；基线全部确认前调用增量接口返回 `409 BASELINE_NOT_DONE`。
- **可续传与重投**：轮次游标（已确认页码、已确认序号）随事务落盘。
  未确认的页或变更再次拉取时**原样重投**；乱序确认返回 `400 OUT_OF_ORDER_ACK`。
- **重启有效**：WAL + `synchronous=FULL`，已返回成功的发布和确认在服务进程
  终止（含 `SIGKILL`）重启后仍然有效，轮次从已确认处继续。
- **留存与慢订阅者解耦**：维护只按配置保留最近 N 条增量，不因为某个订阅者落后而延长。
  轮次所需增量或基线快照已被回收时，拉取明确返回
  `410 ROUND_NEEDS_REBUILD`（带 `missingSeq` 或 `missingSnapshot`），
  订阅者另开一轮获取新基线即可。
- **基线分页流式下载，内存与页大小无关**：基线页不再整页物化。拉取时先取条目
  元数据并**钉住**其引用的正文，正文按 3 MiB 分块从 SQLite 读出（`substr` 增量
  读页）、编码、冲刷，响应 JSON 结构（页码、条目顺序、`bodyBase64`）与确认方式
  完全不变。客户端暂停读取时传输靠 TCP 背压自然停住，事件循环照常处理
  发布/健康/维护请求；即使维护随后回收了快照与提交，已开始传输的页面仍完整
  返回开轮版本，传完或断开后解钉，无引用正文下一轮维护即可回收。
- **空间回收**：正文按 SHA-256 内容寻址去重，快照只存 blob 引用不复制正文；
  维护用引用计数 GC 删除无任何引用（且未被下载连接钉住）的 blob，再做
  `wal_checkpoint(TRUNCATE)`；没有基线页在传输时才 `VACUUM` 把空闲页归还
  文件系统（全文件重建会瞬时物化最大 blob 行，故避开下载高峰，响应中以
  `vacuumDeferred` 标明本轮是否推迟）。

## 4. 数据模型（`rules.db`）

| 表 | 作用 |
| --- | --- |
| `blob` | 内容寻址正文（`sha256` 为主键），同字节只存一份 |
| `commit_log` | 全序提交日志（seq、key、upsert/delete、blob 引用） |
| `current_state` | 每个 key 的当前已提交状态 |
| `snapshot` / `snapshot_entry` | 某 seq 上的完整基线，条目只引用 blob |
| `round` | 各订阅者的轮次游标，并固化基线总页数/总条数 |

历史序号类字段刻意不加指向 `commit_log` 的外键：留存裁剪必须能删除落后轮次仍引用的
旧提交，缺失检测在应用层完成。启动时带一次性迁移，自动把旧版带外键/缺列的表重建为新结构。

## 5. 自带验证（`npm run verify`，src/verify.ts）

验证数据全部运行时生成，不依赖外部文件：21 条 4 KiB 小规则、1 条 **32 MiB 随机
（不可压缩）**规则、8 个版本的 4 KiB 目标规则、同页 4 条各 32 MiB 随机规则。
覆盖 8 组共 60 项断言：

- A. 基线分页、未确认原样重投、乱序确认拒绝、完整基线一致性、增量按序、删除语义；
- B. 6 个**独立 OS 进程**并发发布（含同 key 覆盖），序号全局唯一、胜出版本确定；
- C. 写入 32 MiB 规则后第一次维护并记录数据目录大小；
- D. 连续 8 次各替换一条 4 KiB 规则，每次替换后开一轮、八轮基线均不确认；
- E. 两次重启（含维护前后），八轮全部从已确认处续传并追平，且
  **第二次维护后数据目录比第一次维护后只增加约 0.04 MiB（要求 ≤ 32 MiB）**；
- F. 留存到期：增量缺口与基线快照缺口都明确返回 `ROUND_NEEDS_REBUILD`，
  另开一轮即可获得新基线；
- G. 删除 32 MiB 规则并维护后，数据目录回缩约 32 MiB（blob 与文件空间都被回收）；
- H. 同页 4×32 MiB 基线下载：两个**同时暂停**的下载连接不阻塞发布/健康/留存裁剪；
  裁剪回收快照后，已开始传输的页面仍完整返回开轮版本（逐条 SHA-256 校验），
  传完/断开后无引用正文被回收，过窗轮次仍返回 `ROUND_NEEDS_REBUILD`；全程
  **服务峰值 RSS 较同库空闲基线增加 ≤ 96 MiB**（读 `/proc/<pid>/status` 的
  `VmHWM` 对比重启后同库空闲 `VmRSS`）。

验证会在 `.verify-data/` 下建独立数据目录并在每次运行前清空，不影响 `./data`。
