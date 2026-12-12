# BSON 1.1 持久卷归档服务

Python 3.11 标准库实现的持久化 `.bson` 归档 HTTP API。面向「合入 BSON 1.1
备份并脱敏」场景：不经过 JSON 中转，因此 **int32/int64 位宽、二进制子类型、
字段键序与原始字节全部保留**；流式解析与落盘使坏流/超长流不会撑爆内存；
不可变版本段 + 快照钉选 + 压实回收保证慢导出期间并发写/删/压实不断流，
`kill -9` 重启后已回执状态与版号连续。

## 启动（Docker Compose，推荐）

```bash
docker compose up --build -d
docker compose ps
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/api/v1/info
```

- 服务监听容器内 `8080`，宿主机映射 `8080`（可用 `HOST_PORT=xxxx` 覆盖）。
- 数据保存在命名卷 `bson-archive-data`（容器内 `/data`），删除容器不丢数据。
- 健康检查：`GET /healthz`。
- 构建仅使用 `python:3.11-slim`，**无第三方依赖、无需 pip 安装**。

修改端口/限制（`docker-compose.yml` 的 `environment`）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 持久卷根目录 |
| `HOST` | `0.0.0.0` | 监听地址 |
| `LISTEN_PORTS` / `PORT` | `8080` | 监听端口（逗号分隔可多端口） |
| `MAX_DOC_BYTES` | `16777216` | 单文档声明/实际长度上限（16 MiB） |
| `MAX_DEPTH` | `64` | 子文档嵌套深度上限（顶层为 0） |
| `COMPACT_EVERY` | `24` | 每多少个提交版本触发一次后台压实步骤 |
| `MAINT_INTERVAL_SECONDS` | `2` | 维护/GC 线程轮询间隔 |
| `COMPACT_STEP_MIB` / `COMPACT_STEP_BYTES` | `4` | 单次后台压实步骤（及手动排空的每个分块）最多写出的载荷字节，默认 4 MiB |
| `COMPACT_SMALL_FILE_BYTES` | `262144` | 不超过该尺寸的 `segments/v*.bson` 视为小增量段，可在一个有界步骤内合并 |

本地直接运行（无需 Docker，Python ≥ 3.11）：

```bash
DATA_DIR=./.data LISTEN_PORTS=8080 python3 -m bsonarchive.server
```

## API 概览

所有响应为 JSON（导出与单文档读取除外，它们返回原始 `application/bson`）。
`/api/v1` 前缀与不带前缀、`/api` 前缀的别名均可使用（如 `/stats`、
`/api/stats`、`/api/v1/stats` 等价）。浏览器打开 `http://localhost:8080/`
有中文交互说明页。

### 单号（幂等键）

写请求（上传、删字段）必须/建议携带单号，支持三种传递方式：

- 请求头 `X-Request-Id`（兼容 `X-Request-No`、`Request-Id`、
  `Idempotency-Key`、`X-Idempotency-Key`、`X-Ticket`）；
- 查询参数 `?request_id=...`（兼容 `request_no`、`ticket`、
  `idempotency_key` 等）；
- JSON 体中的 `request_id` 字段（删除/信封接口）。

语义：

- 同一单号 + **完全相同的请求字节**重交：返回首次提交的**原递增版号**，
  响应 `"idempotent": true`，不产生新版本、不改状态；
- 同一单号 + 不同载荷：`409 request_id_conflict`，响应附 `original_version`；
- 不带单号时服务端生成 `srv-<uuid>` 并在响应中回传（`ticket_generated`），
  客户端可用该单号继续做幂等重交。

### 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 存活探针（含当前版号） |
| GET | `/api/v1/info` | 限制、允许类型码、单号约定、端点清单 |
| GET | `/api/v1/stats` | `version`、`documents`、`live_bytes`、`volume_bytes`、压实/钉选状态、累计与单次最大压实写出字节（`compaction.write_bytes_total` / `write_bytes_max` 及顶层 `compaction_write_bytes_total` / `..._max` 等别名）与两套盘占预算判定 |
| POST/PUT | `/api/v1/bson` | 原始 BSON 流整批上传（也接受 `/upload`、`/write`、`/import` 等别名；JSON base64 信封见下） |
| GET | `/api/v1/export[.bson]` | 流式导出锁定起始版的全部文档原始字节；`?version=N` 尝试导出指定版（已压实回收则 409） |
| GET | `/api/v1/documents` | 文档清单（`_id`、字节数、所在段文件） |
| GET | `/api/v1/documents/{_id}` | 取单篇文档的原始 BSON |
| POST | `/api/v1/delete` | JSON 批量点路径删字段 |
| DELETE | `/api/v1/documents/{_id}/fields?path=a.b.c` | 单文档点路径删字段（也支持 JSON 体 `{"path":"..."}`） |
| POST | `/api/v1/compact` | 压实 + GC；默认同步完成并返回最新 stats；`?async=1` 后台调度（202） |
| GET | `/api/v1/compact` | 压实状态 |
| GET | `/api/v1/receipts/{ticket}` | 查单号回执（版号、种类、载荷 SHA-256、条目） |
| GET | `/samples/{name}` | 读取仓库附带样本（`nested_valid.bson`、`malformed/*.bson`、`MANIFEST.json`） |

#### 上传

请求体是**拼接的 BSON 文档流**（一个请求可含多篇文档，即一次备份/一批）。
Content-Type 建议 `application/bson`。也支持 JSON 信封
`POST /api/v1/upload`：

```json
{"request_id":"T-1","bson_base64":"<base64 的 BSON 流>"}
```

校验白名单（严格按任务要求）：

- `0x02` 字符串（严格 UTF-8、含 `0x00` 结尾）
- `0x03` 子文档（递归，受深度限制）
- `0x05` 二进制（保留 length 与 **subtype** 字节）
- `0x08` 布尔（值必须是 `0x00/0x01`）
- `0x10` int32、`0x12` int64（宽度原样保留；普通整数按范围自动选宽）

其余类型（double `0x01`、array `0x04`、ObjectId、datetime、regex 等）一律
`unsupported_type` 拒收。顶层必须有非空字符串 `_id`。

批内同一 `_id` 出现多次时**取最后一条**；跨请求同 `_id` 整文档覆盖。

成功响应：

```json
{"ok":true,"request_id":"T-1","version":1,"kind":"write",
 "idempotent":false,"documents_in_batch":3,"distinct_ids":3,
 "documents_total":3,"live_bytes":1610,"body_sha256":"..."}
```

#### 点路径删字段

```bash
curl -X POST http://localhost:8080/api/v1/delete \
  -H 'Content-Type: application/json' -H 'X-Request-Id: D-1' \
  -d '{"operations":[{"_id":"root-001","path":"meta.level1.level2.value"}]}'
```

- 路径以 `.` 分段；禁止删除顶层 `_id`（`400 forbidden_top_level_id_delete`）。
- 字段不存在 → `400 field_not_found`；中间段不是子文档 →
  `400 path_segment_not_document`；目标 `_id` 不存在 → `404 document_not_found`
  （带 `op_index`）。
- 整批原子：任一条失败则全部不提交、版号不增、原态不变。
- 重写采用**字节拼接**：被删元素的类型字节、键、其余值字节与所有保留字段
  的原始字节逐字节不动，键序不变；仅移除目标元素跨度，并重算被编辑文档及
  每个受影响嵌套祖先的总长前缀。

#### 错误格式

所有拒收返回 4xx/5xx JSON：

```json
{"ok":false,"error":"duplicate_key","code":"duplicate_key",
 "reason":"duplicate BSON key 'a' ...","offset":25}
```

`offset` 是相对请求流（样本文件）起始的零基字节偏移；校验类错误整批拒收、
不改原态，服务进程继续存活（每连接一线程，异常被捕获并返回 500 JSON）。

错误码：`empty_stream`、`unsupported_type`、`bad_boolean`、`bad_utf8`、
`missing_terminator`、`duplicate_key`、`missing_id`、`empty_id`、
`bad_id_type`、`truncated`、`document_too_large`、`depth_exceeded`、
`bad_document_length`、`bad_string_length`、`length_mismatch`、
`bad_dot_path`、`field_not_found`、`path_segment_not_document`、
`forbidden_top_level_id_delete`、`request_id_conflict`、`document_not_found`、
`version_unavailable`。

## 一致性与存储设计

```
/data
├── tmp/                 # 上传落盘暂存 / 删除重写暂存 / 压实分块临时文件（原子 rename；重启清空）
├── segments/vNNNNNNNNNN.bson   # 每个提交版本的不可变增量段（写入的获胜文档原始字节）
├── compact/cGGGGGGGGGG.bson    # 后台有界合并块（单个 ≤ COMPACT_STEP_BYTES 的写出单元）
├── compact/cGGGGGGGGGG-NNNN.bson # 手动排空（POST /compact）全量代的多个有界分块
└── meta/
    ├── vNNNNNNNNNN.json # 版本提交记录 = 单号回执（ticket/sha256/entries/结果）
    └── cGGGGGGGGGG.json # 压实清单（generation/kind=merge|drain/version/entries/v 版本栅栏/units/written_bytes）
```

1. **写入持久化**：请求体先以 64 KiB 块流式落 `tmp/` 并算 SHA-256；
   解析校验通过后，在状态锁内分配递增版号，`rename` 为 `segments/vN.bson`，
   fsync 文件与目录，再原子写 `meta/vN.json` 并 fsync，最后更新内存索引。
   响应在所有 fsync 之后发出 → 已回执态在 `kill -9`/掉电后不丢。
2. **重启恢复**：先按版本号重放全部 `vN.json` 重建 `_id -> Loc` 与每篇
   文档的最新提交版本，再按 generation 顺序叠加全部压实清单（后台
   `merge` 块与手动 `drain` 全量代）；每条压实条目带 `v`（复制时该文档的
   提交版本），仅当 `v` 不旧于提交日志视图时才覆盖，因此压实期间被更新
   提交超越的块不会把已回执内容回退。单号回执从全部 `vN.json` 加载；版号
   取最大提交号，**只增不复用**；清空 `tmp/`，并删除没有任何清单引用的
   `segments/v*.bson`、`compact/c*.bson` 半成品。
3. **导出钉版本**：导出开始时在锁内复制当前索引（或重放指定版），得到
   排序的 `(_id, Loc)` 列表，并对所有引用的不可变数据文件加引用计数钉。
   响应头 `X-Export-Version` 即锁定版；正文按 `Content-Length` 分块流式
   写出。并发写只新增版本段、改内存索引；压实只切换索引到新块文件；
   GC 与压实共用同一把可重入锁且跳过仍被钉选的文件。导出结束释放钉。
   因此慢导出期间写/删/压实不断流、正文与起始版逐字节一致。
4. **有界增量压实与盘占**：后台回收不再每 N 版重写全部活数据。维护线程
   每个轮询周期（以及 `COMPACT_EVERY` 唤醒后）只执行**一个有界步骤**：
   从当前索引按文件聚合，仅挑选 `segments/` 下「小增量段」（≤
   `COMPACT_SMALL_FILE_BYTES`）或「含大量已失效字节的共享批段」
   （垃圾占比 ≥ 50% 且其中活字节 ≤ 步长预算），把这些文件中**当前获胜**
   的文档原文流式打包进一个 `compact/cG.bson`，单块载荷严格 ≤
   `COMPACT_STEP_BYTES`（默认 4 MiB；超大单文档自成一块）。清单原子落盘
   后才在锁内切换索引，并按 `v` 栅栏跳过写块期间被新提交超越的文档；
   随后在同一把锁内 GC，删除索引不可达且无钉的源段/旧块。`compact/`
   分层在后台不重复合并，因此每篇搅动字节在后台至多被复制一次，
   32 MiB 活数据上 2000 篇 4 KiB 随机覆写（新提交 ≈ 8 MiB）时，
   后台压实累计写出远低于 `10 × 新提交字节`，单次 ≤ 4 MiB；
   无导出钉时卷字节全程满足 `volume_bytes ≤ 1.2 × live_bytes + 8 MiB`
   （`/stats` 的 `disk_budget.within_background_budget` 与
   `compaction.write_bytes_total/max` 实时报告；计数在重启后由压实清单
   的 `written_bytes/units` 重建）。
   手动 `POST /compact` 执行**排空**：把全部当前活文档按 ≤ 步长切成多个
   分块写入一个 `kind=drain,full=true` 的新一代（每个分块同样 ≤ 4 MiB），
   发布单一清单、切换索引、重放期间尾部提交并 GC；排空（含导出钉释放）后
   卷内数据 ≈ `live_bytes` 加小型 JSON 元数据，满足更紧的
   `volume_bytes ≤ 1.2 × live_bytes + 2 MiB`
   （`disk_budget.within_budget` 实时判定）。压实中途 `kill -9`：
   已回执提交的「数据 rename+fsync → 版本清单原子写+fsync → 响应」顺序
   不变，未发布清单的块在重启时作为孤儿被清扫，`tmp/` 被清空，
   已回执文档内容、单号回执与版号均不回退。
5. **内存有界**：BSON 解析器使用固定小缓冲，绝不按声明长度预分配；
   长度前缀先与单文档上限/父文档边界校验；请求体与大批量不进内存；
   删除重写一次只持有一篇文档（≤ `MAX_DOC_BYTES`）；导出 64 KiB 分块。
   自测中连续上传 96 MB / 12000 篇文档后服务 RSS 约 32 MiB，且不随总量
   线性增长；声明 2 GiB 长度的畸形头在偏移 0 立即拒绝。

## 样本

- `samples/nested_valid.bson`：3 篇拼接文档，含深层嵌套（4 层）、全部允许
  类型、int32/int64 位宽对照（含小值以 int64 编码）、多种二进制 subtype
  （0x00/0x04/0x05/0x80）、布尔、非 ASCII UTF-8。
- `samples/deep_at_limit.bson`：恰好 `MAX_DEPTH=64` 层嵌套（应接受）。
- `samples/malformed/*.bson`：15 个畸形/边界样本，覆盖空流、坏类型
  （double）、坏布尔字节、键/值坏 UTF-8、缺 0x00 结尾、同层重键、
  缺 `_id`、空 `_id`、`_id` 类型错、越界截断、声明超长、非法长度、
  超深嵌套、第二批文档畸形（偏移为流内绝对偏移）。
- `samples/MANIFEST.json`：由 `tools/make_samples.py` 用本仓库 codec
  实际校验生成，记录每个样本期望的 `code` 与 `offset`。

重新生成：

```bash
python3 -I tools/make_samples.py
```

## 自测

```bash
python3 -I tools/selftest.py
```

约 2–3 分钟，全部使用标准库，覆盖：

1. 功能/单号幂等/冲突/别名/JSON 信封；
2. 15 个畸形样本的状态码、错误码、偏移与 MANIFEST 一致，整批拒收且
   version/docs/receipts 不变；
3. 同批末条胜出、跨请求覆盖、点路径删除的字节级保留审计（类型码、键序、
   原始跨度、嵌套长度重算）、原子批失败；
4. 导出字节与上传逐字节相同；导出回灌空仓后再导出逐字节一致；
5. 慢速导出（16 KiB 读取 + 节流）期间 12 并发写、批量删、两次压实，
   导出正文与起始版快照**逐字节相同**；排空压实后盘占预算；
6. 40 次覆盖产生的垃圾段在压实后全部回收且满足 1.2×+2MiB；
7. 3 轮 `kill -9`（进程组 SIGKILL）+ 同卷重启：版号续增、旧单号原样
   重交回原版号、压实边界恢复、删除持久；
8. 96 MB / 12000 文档流式上传的 RSS 边界与声明超长攻击；
9. 路由别名、样本 HTTP 读取、路径穿越拦截、回执查询。

最近一次在最终代码上连续运行的结果：**`CHECKS: 133  FAILURES: 0 — ALL SELF-TESTS PASSED`**
（含 3 轮 SIGKILL 重启、96 MB 流式内存、并发钉选一致性与盘占预算）。

针对本次回收改进的独立 workload 校验（约 3–6 分钟，起真实子进程服务）：

```bash
python3 -I tools/verify_compaction.py     # 或 make verify-compact
```

它按任务口径执行：单次批写入 8000 篇 ~4 KiB 文档造出 ~32 MiB 活数据，
再逐篇随机覆写 2000 篇 4 KiB 文档（新提交 ≈ 8 MiB），期间高频轮询
`/stats` 与数据目录，断言：后台压实累计写出 ≤ 10 × 新提交字节、
单个压实写出单元 ≤ 4 MiB、无导出时卷字节全程 ≤ 1.2×live + 8 MiB、
`/stats` 累计/单次最大计数器正确；随后 `POST /compact` 排空并断言
≤ 1.2×live + 2 MiB 且全部文档字节一致；最后做 6 轮写风暴中 SIGKILL
重启与一次「64 KiB 分块排空中途强停」，校验版号/单号回执/文档内容不回退、
`tmp/` 与无清单块在重启后被清扫。

最近一次在最终代码上运行 `python3 -I tools/verify_compaction.py` 的结果：
**`VERIFY CHECKS: 70  FAILURES: 0 — COMPACTION VERIFICATION PASSED`**。
关键实测（本机 Python 3.11）：新提交 8,264,000 字节，后台压实累计写出
8,264,000 字节（**1.00×**，上限 10×），最大单个压实写出单元 185,940 字节
（上限 4 MiB，代码对每个写出单元硬封顶）；风暴期 `/stats` 与目录扫描的
卷峰值 40.98 MiB，低于 `1.2×live(31.52 MiB) + 8 MiB = 45.83 MiB`；
手动排空后卷 35,511,926 字节 ≤ `1.2×live + 2 MiB = 41,764,352`；
6 轮 SIGKILL 风暴重启后版号恰为 1201、1200 篇覆写文档与全部回执逐字节/
原样恢复；排空中途强停后重启导出与种子流逐字节一致、孤儿块即时清扫。
同一最终代码上 `python3 -I tools/selftest.py` 仍为
**`CHECKS: 133  FAILURES: 0 — ALL SELF-TESTS PASSED`**。

## 目录

```
bsonarchive/
  bson.py      # BSON 1.1 流式校验解析器、字节拼接点路径删除、writer/decoder
  store.py     # 持久化 MVCC 段存储、钉选快照、压实/GC、恢复、回执
  server.py    # ThreadingHTTPServer + 路由 + 流式上传/导出
  config.py    # 环境变量配置
tools/
  make_samples.py  # 生成样本与 MANIFEST
  selftest.py      # 端到端自测（133 项）
  verify_compaction.py  # 32 MiB / 2000 覆写的有界压实 + 强停恢复 workload 校验
samples/           # 嵌套有效样本 + 畸形样本 + MANIFEST
Dockerfile  docker-compose.yml  .dockerignore
```
