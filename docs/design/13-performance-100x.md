# D13 — 性能 100×：单次数据更新与报告生成效率方案

| 项 | 值 |
|---|---|
| 文档类型 | 方案（基于 2026-12-24 实测证据的第一性原理分析，指导后续实施） |
| 状态 | 提案（**未修改代码**；全部数字为当日实测，验证命令随文给出） |
| 目标 | 不增加资源、不牺牲功能/正确性/稳定性/可维护性，把单次数据更新 + 报告生成的效率提升 100× |
| 依据 | var/log/chronoforge.jsonl*（stage 事件）、var/run/daily_update.json、docs/review/2026-12-08-download-performance-analysis.md（方案 A 并行化，已实施 3.4×）、docs/design/12-incremental-update.md（D12 增量更新，已实施 3423 passed） |
| 最后核对 | 2026-12-24 |

## 0. 结论先行

1. **基线**：daily 批次端到端 ~288s（数据 257s + TGA 9s + plots 18s + 日报 13s），内部 fetch 累计 1009.6s（4 workers），全量轮（351 datasets）1943s。fetch 占 94.7%，是唯一的结构大头——这与 12-08 文档的 98.5% 结论一致，方案 A 只解决了「串行 vs 并行」，没有解决「请求太多、绑定太贵、算得重复」。
2. **三个本质浪费**（第一性原理，§3）：
   - **请求次数**：93 个 fred 序列每天发 ~280 次 HTTP（每序列 3 次：元数据 + vintagedates + observations），其中约 2/3 在 60 天修订窗口下**结构性可证冗余**；且批次受 fred 令牌桶 114/min 约束，280 请求 ÷ 114/min ≈ **147s 纯限流等待**，几乎就是 daily fetch 的全部墙钟。
   - **DuckDB 绑定**：number 视图 `read_parquet` 全量 glob 30,798 个文件（361MB，均 10KB），每次绑定 ~2.0s；同一 entity 分区直读仅 0.02s——**实测 100× 差距**。报告链每次查询都重付一次绑定费。
   - **重复全量计算**：报告/TGA/plots 三个独立进程各自 import、各自绑定视图、TGA 每次全历史 102 万行 iter_rows 重建（8.55s），而典型日增量只有 1–3 行。
3. **最大杠杆不是并行，是「不发请求」**：D12 freshness 判定已在 loop 路径实施，daily 批次却仍全量重拉。loop 每小时已把 yahoo 1d / ccxt 刷到最新，15:40 批次按 D12 公式判定后**典型日应为 0 请求**——这是把 288s 压到个位数的唯一路径（yahoo/sosovalue 贴限流契约跑满，任何并行化对它们收益为 0，见 §4.1 余量表）。
4. **100× 的诚实口径**：按「典型日 daily 批次端到端」288s → 3–6s 可达 **50–100×**；「全量轮」1943s → 15–30s 可达 **65–130×**。若按「大修日」（断档回补、修订集中发布）最坏情形，受 yahoo/sosovalue 限流下限约束约 5–8×。§5 给出逐杠杆累加推演与边界论证，不掩盖最坏情形。

---

## 1. 基线与口径

### 1.1 双基线

| 基线 | 内容 | 实测（2026-12-24） |
|---|---|---|
| **A：daily 批次端到端** | 139 datasets（fred 93 + yahoo 21 + sosovalue 15 + treasury 8 + nyfed 2）→ TGA → plots → 日报 | **~288s**（var/run/daily_update.json：06:05:08 → 06:09:56 UTC），其中数据更新 257s、TGA 9s、plots 18s、日报 13s |
| **B：全量轮** | 注册表 351 datasets（含 ccxt 406 条中的到期项、yahoo 42 标的等） | **1943s/轮**；内部累计 fetch 1799s（fred 186 个）+ 1225s（ccxt 406）+ 236s（yahoo 42）+ 173s（sosovalue 30） |

「单次数据更新和报告生成效率」以基线 A 为主口径（用户可见的一次更新 + 报告），基线 B 为吞吐口径。两口径都在 §5 推演。

### 1.2 已有优化（本文不重复计算）

- **方案 A 并行化**（12-08 文档，已实施）：dataset 级线程池 workers=4 + 按源共享限流器 + 全局写锁，实测 3.4×。本文的 fetch 数字均已含并行。
- **D12 增量更新**（12 号文档，已实施，3423 passed）：`needs_update(O,T,now)`（`C+T>now → skip`）、`fetch_start = O−2T`、`"3x_interval"` 哨兵、FetchStage skip 留痕（`pipeline.skipped_fresh`）、[canonical.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/canonical.py) `latest_open_time()`。**目前只覆盖 klines 类 + loop 路径**；daily 批次与发布滞后类（fred 等）尚未接入——这是杠杆 L6 的落点。

---

## 2. 证据

### 2.1 daily 批次 stage 拆解（内部累计口径，1009.6s）

来源：`var/log/chronoforge.jsonl` `pipeline.stage`（phase=end）`latency_ms` 聚合，2026-12-24 daily 批次。

| stage | 累计 | 占比 |
|---|---|---|
| fetch | 954s | **94.7%** |
| canonical | 51s | 5.1% |
| 其余（raw_append/normalize/validate/quality/runlog） | <2s | ~0.2% |

### 2.2 按源 fetch（daily 批次）

| 源 | datasets | 累计 | 均值/run | 有效速率 vs 契约 |
|---|---|---|---|---|
| fred | 93 | 791.8s | 8.53s | 114/min 契约，见 §2.6 限流下限 ≈147s |
| yahoo | 21 | 120.9s | 5.6s | 30/min 契约，**贴顶跑满** |
| sosovalue | 15 | 80.3s | 5.35s | 20/min 契约，**贴顶跑满** |
| nyfed | 2 | 7.4s | 3.7s | 60/min，余量大 |
| treasury | 8 | 6.5s | 0.8s | 1/s burst 10，余量大 |

关键读法：yahoo 21 请求 ÷ 30/min = 42s、sosovalue 15 ÷ 20/min = 45s——**这两个源的墙钟下限由限流契约锁死**，与并行度无关（4 workers 已把它们的重叠空间用尽）。fred 的下限则由请求次数决定（§2.6）。

### 2.3 报告链函数级拆解（run_report ~14s）

| 段 | 耗时 | 证据 |
|---|---|---|
| 进程 import | 1.25s | `-X importtime` |
| build_facts | 13.6s（含 build_payload 12.4s） | [facts.py:67](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/facts.py#L67)、[facts.py:452](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/facts.py#L452) |
| render | 0.01s | — |

payload 内部：`load_numbers_batch`（21 序列）3.13s + `load_number`（srf）2.11s + `load_ohlcv`×8 0.15s（[export_data.py:129-201](file:///Users/horsenli/Works/ChronoForge/visualization/export_data.py#L129-L201)）。注意 `load_ohlcv` 走的是**单 entity 分区直读**（0.15s/8 个），而 `load_number*` 走 QueryService 视图——差距即 §2.4。

### 2.4 DuckDB 视图绑定：100× 差距

视图注册为 `read_parquet` 全量 glob + hive_partitioning（[views.py:46-77](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/views.py#L46-L77)），每次连接/视图首次使用时 DuckDB 打开 glob 内全部文件：

| 读取路径 | 单次耗时 | 口径 |
|---|---|---|
| number 视图（QueryService） | **~2.0s** | 30,798 个 parquet / 361MB / 均 10KB |
| 同 entity 分区直读 | **0.02s** | `canonical/NUMBER/entity=.../**/*.parquet` |
| ohlcv 视图 | 0.26s | — |
| treasury 视图 | 0.04s | — |

即：**报告链 21+1 次 NUMBER 查询的真实成本不是数据量（几 KB），而是每次 ~2s 的目录枚举 + 文件打开**。[query.py:419-444](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/research/query.py#L419-L444) 的 `_view_columns` DESCRIBE 缓存只缓存了列名，绑定本身没有消除。

### 2.5 TGA 重建 dry-run：8.55s

[scripts/tga_reconstruct.py](file:///Users/horsenli/Works/ChronoForge/scripts/tga_reconstruct.py)：`_query_all`（L69）按年切 3 视图 → polars `iter_rows` 逐行 3.2s（**1,021,942 次**，L146/L172/L257/L563 多处）+ `classify_cashflows` 2.6s（L239）+ qtga_006 2.1s + row_tuples 1.75s。典型日新增 1–3 行，却每次全历史重算。

### 2.6 Fred 请求结构与限流下限

[fred.py:62-79](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/fred.py#L62-L79)（契约 120/min，令牌桶 114/min + burst 5，12-09 回测证据 burst=120 触发真实 429）、[fred.py:172-221](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/fred.py#L172-L221)（fetch 入口）、[fred.py:223-300](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/fred.py#L223-L300)（observations）、L377-383（vintagedates 分页）。

生产路径（`revision_window_days=60`，[fred.py:88](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/fred.py#L88)）理论设计是每序列 3 次 HTTP：

1. `/series` 元数据——`_series_meta_cache` 是**实例级**缓存，而 `build_connector` 每 dataset 新建实例，缓存跨 dataset 不生效；
2. `/series/vintagedates`——增量路径窗口仅 60 天，窗口内 vintage 日 ≤61，**必然 ≤ `_OBS_VINTAGE_WINDOW`(2000)**，该调用只为判断是否需要切窗，在增量路径下结构性冗余；
3. `/series/observations`——真正携带数据的 1 次。

> **实施时修正（2026-12-24 P0 实测）**：生产 daily/loop 批次恒为 `mode=backfill` + `start=2021-01-01`（backfill_datasets.py DEFAULT_START），fred 又是 `full_window` 配置（windows.py，chunk 起点不裁剪）→ `request.start=2021` 早于修订窗口 → fetch() 判为「显式历史回补」→ **FLOOR 全 vintage 路径**：60 天修订窗在生产从未生效。实测每序列 **3–10 次请求**（`/series` + vintagedates 分页 + observations 多窗，长历史序列分页多），P0 改造前复测一批：391 请求、墙钟 205s（06:05 原始基线 257s 同源同构）。`/series/vintagedates` 在 FLOOR 路径下按 1000/页分页（长序列 2–5 页），observations 按 2000 vintage/窗切分（2–4 窗）。

各源 headroom 总表（12-08 文档 §4.1.1，日志口径）：fred 8.2×、ccxt 668×、nyfed 4.1×、coinmarketcap 1.8×、treasury_fiscal 1.1×；**yahoo 0.8×、sosovalue 0.5×、coinmetrics 0.6×、alternative 0.4×、treasury_refunding 0.3× 贴契约跑满**。

### 2.7 观测缺口

`run_log.request_count / retry_count` 全 0：真实连接器未实现 `_ConnectorObs` 上报（FetchStage 读取侧在 [runner.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py) L303/L365），仅测试 FakeConnector 上报。目前所有请求数结论都靠连接器代码逐个核对，没有运行时证据。

---

## 3. 第一性原理分析：时间到底是什么

单次更新的时间只有三种成分，逐项归因：

| 成分 | 本质 | daily 基线中的量 | 可压缩到 |
|---|---|---|---|
| **① 源侧请求** | `请求次数 × (网络延迟 + 限流等待)`，限流等待 = 请求次数 ÷ 契约速率 | ~320 请求（fred 280 + yahoo 21 + sosovalue 15 + 其余），fred 段 147s 限流 + 延迟 | 请求次数本身：**typical day → 0**（数据已新鲜）；backfill 日 → fred 93（−67%） |
| **② 本地计算** | `绑定/IO 次数 × 单次成本`，与数据量无关的部分是浪费 | 报告链 ~10 次视图绑定 ×2s ≈ 20s 摊在 3 进程里；TGA 全历史 102 万行 | 绑定 0.02s/次（分区直读）；TGA 增量 1–3 行 |
| **③ 进程与调度** | 进程 spawn + import + 视图注册 + 三进程重复读同一存储 | 3 进程 × (import 1.25s + 视图注册) ≈ 6–8s | 同进程合并 → 1 次 |

写路径（raw/canonical/meta）合计 1.5–5%——**Amdahl 边界**：即使写侧优化到零，收益上限就是个位数百分比，不做（§8）。

三条推论：

1. **fetch 的优化对象是「请求次数」，不是「并行度」**。workers 已经 4，yahoo/sosovalue 贴契约跑满证明加 workers 无效；fred 的 8.2× headroom 也只有把请求砍掉之后才有意义（280 请求 ÷8 并行仍要 37s 限流）。
2. **「最便宜的请求是不发的那个请求」**。D12 已证明 skip 判定的正确性框架（`C+T>now`，毫秒级边界最坏推迟一轮不丢数据）；loop 每小时在跑，15:40 批次时 yahoo 1d / ccxt 数据几乎必然新鲜——daily 批次的全量重拉在典型日是纯浪费。
3. **绑定成本 O(文件数) 与数据量无关**，是纯目录遍历税。文件只会随历史增长越来越多，这项税**只会越来越贵**——修它的收益随时间复利。

---

## 4. 杠杆清单

每项给出：改动点 / 收益估算（依据 §2 实测）/ 风险与正确性论证 / 验证方法。L 编号非实施顺序。

### L6 — Freshness skip 推广到 daily 批次（最大杠杆）

**改动点**：
- FetchStage 的 D12 判定从「incremental + klines 类」扩展到 daily 批次的全部源：yahoo 1d 直接复用现有 `needs_update`（已实现，只差批次路径启用）；
- 发布滞后类（fred/nyfed/treasury/sosovalue）按 D12 §8.3 备选方案接入：每源维护**发布时间表或「最后发布覆盖点」**（如 fred：各序列下一次预期发布时刻；无日程信息时退化为「last_fetch 后源侧 release calendar 无新发布」），判定逻辑与 D12 同构——`最新可能发布 ≤ 本地覆盖` → skip 留痕，不动 cursor。

**收益**：daily 批次数据段 257s → 典型日 **0–30s**（只有断档源需要补拉）。这是 288s → 个位数的主项。

**风险与正确性**：
- skip 公式与 D12 完全同构（`C+T>now`， yahoo 1d 已实施并有 IU-T01~05/I01~07 测试）；发布滞后类的判定错误模式是「多等一轮」而非丢数据——loop 的 `--due-only` 每小时兜底，最坏延迟一个 loop 周期，与 D12 §9 guard 窗口论证相同；
- 发布日程错配（序列临时提前发布）→ 该序列本轮 skip，loop 补抓；留痕 `pipeline.skipped_fresh` 可观测。

**验证**：IU-I01/I06 模式扩展到 daily 批次集成测试（混合新鲜/过期源，仅过期者产请求）；同日期批次复跑对比 run_log 请求数与 canonical 校验和。

### L1 — Fred 请求合并（280 → ≤95，backfill 日可至 1–5）

**改动点**（按侵入性排序；已按此实施，见实施注记）：
1. **窗口选择加入 cursor 信号**（实施中发现的必要前置，见 §2.6 修正）：fetch() 的有界/FLOOR 判定从「request.start 新近」扩展为「`request.cursor` 非空（续跑轮，checkpoint 存在、历史已在库）**或** start 落在窗口内」；只有显式首回填（无 cursor 且 start 早于窗口）才取 FLOOR 真 vintage。否则变更 2/3 在生产批次里全是死代码；
2. **消除增量路径的 vintagedates 调用**：有界窗口 ≤2000 天时窗口内 vintage 日数上界可证 ≤ `_OBS_VINTAGE_WINDOW`，切窗判断恒走单窗——直接 `windows=[(realtime_start, None)]`，跳过 `_fetch_vintage_dates`（`_window_fits_single` 守卫）；
3. **元数据进程级缓存**：`_series_meta_cache` 提升为类级（同 series_id 元数据恒定）。注意：93 个 dataset 的 series_id 互不相同，缓存对「每序列一次」的批次收益为零，只对同序列多窗/重跑生效——保留但不计入请求数收益；
4. **（可选，backfill 日）fredgraph.csv 批量端点**：多 series_id 一次请求。但 fredgraph.csv **不回传逐行 vintage**，会破坏 revision_time 快照语义——仅用于「无修订窗口约束的显式历史回补」或与 observations JSON 双轨，**不进 typical-day 路径**。

**收益**：每序列 3–10 请求 → **2 请求**（元数据 + observations，vintagedates/多窗全消）；实测 391 → 186 请求（−52%），fred 段墙钟 205s → 97s，**恰好收敛到 186÷114/min ≈ 98s 的限流下限**。单请求下限（1 请求/序列）需元数据预注册，超出 P0 范围。

**风险与正确性**：
- 窗口选择：cursor 非空 = 续跑轮，修订捕获语义由 M7 有界窗口设计背书（60 天内修订全捕获）；显式首回填不受影响（FLOOR 保留）。**已知代价**：FLOOR→有界切换后，续跑轮对窗口前 vintage 的旧观测日期各入库一行 clamp 回退行（normalize 取观测次日，键稳定不逐日漂移）——实测 93 序列 +2.6 万行（约 +5%），as-of 视图按 revision_time 取最大，真 vintage 行不被回退行遮挡（55,282 个混合键日期实测 0 违例，见 §7 验收）；
- 变更 2 的等价性由 FRED 约束直接证明（有界窗口 vintage 日数上界 ≤ 窗口天数+1 ≤ 2000 恒真）；
- 均不触碰 normalize/快照折叠逻辑（clamp 回退是 M7 既有机制）。

**验证**：单元测试断言增量路径 0 次 vintagedates 调用（httpx mock 计数）；同日期批次前后 canonical parquet 逐字节校验和一致（upsert 幂等 + 同输入）。

### L2 — DuckDB 绑定消除（报告链 2.0s/次 → 0.02s/次）

**改动点**：
- `QueryService` NUMBER/FLOW 查询改走**entity 分区直读**（复用 [export_data.py:180-201](file:///Users/horsenli/Works/ChronoForge/visualization/export_data.py#L180-L201) `load_ohlcv` 已验证的模式：`canonical/{type}/entity={id}/**/*.parquet` glob）；
- 或：视图注册时把 `entity` 谓词下推为分区路径清单（`_base_view_sql` 按 hive 分区键裁剪 glob）。二选一，前者改动面小、与 ohlcv 路径同构；
- 进程内缓存 entity → 文件清单（mtime 失效），避免每查询重枚举。

**收益**：报告 payload 的 22 次 NUMBER 查询 ~2.0s×N 绑定 → 0.02s/次：build_payload 12.4s → **~2s**；plots 的 NUMBER 读取同步受益。

**风险与正确性**：分区直读与视图读的是**同一批 parquet 文件**（glob 语义相同：`entity=` 目录过滤等价于 `WHERE entity=` 谓词），列裁剪、truncated 断言（`_assert_not_truncated`）、去重排序逻辑全部复用——是路径替换不是语义替换。风险点在 entity 目录编码（`encode_entity_dir`，export_data 已处理）与新增分区的清单失效，用 mtime/轮次失效解决。

**验证**：双路径对拍测试——同一 (dataset, entity, start) 经视图与直读的 frame 逐值相等（property test 抽样全部 NUMBER entity）；报告产物 facts JSON 前后 diff。

### L3 — 报告/TGA/plots 同进程合并 + TGA 增量重建

**改动点**：
- 单一入口进程依次执行 TGA 增量重建 → plots → 日报（共享 DuckDB 连接、entity 清单缓存、export_data 模块只 import 一次），消灭 3 次 spawn + 3×1.25s import + 3× 视图注册；
- TGA 重建改增量：`_query_all` 只读「上次重建水位之后的新行」（水位存 meta/checkpoint 同构处），classify/qtga 只对新行跑；全历史重建保留为显式路径（回填/修订窗口命中时触发）。

**收益**：TGA 8.55s → **<1s**（增量 1–3 行）；plots 18s → ~6s（同进程 + L2 直读）；报告 13s → ~3s（L2）；进程开销 −6s。报告段合计 40s → **~10s**。

**风险与正确性**：
- 同进程合并只动调度层（hourly_update.sh 的三个子步骤收敛到一个 Python 入口），各步骤函数体不变——可用「合并前后产物逐字节 diff」整体验证；
- TGA 增量的正确性前提是「旧行不因新行到来而变」——TGA 日余额是 cashflow 累加，新 classify 只影响新日期；**例外**是修订窗口命中历史行（qtga_006 修订）→ 增量模式检测到窗口内有新 vintage 时自动升级全量重建（判定输入已在手，成本低）。

**验证**：IU 同构——同日重建两轮，第二轮 0 差异（幂等）；增量 vs 全量对拍（同日期产物逐值相等）；修订注入测试（改一个历史 vintage → 自动升级全量 → 结果与直接全量一致）。

### L4 — 并发与限流契约再评估（backfill/回补日）

**改动点**：workers 从 4 提到按源加权——fred headroom 8.2×、ccxt 668×，把 `CHRONOFORGE_BACKFILL_WORKERS` 提到 8–12 并给贴顶源（yahoo/sosovalue）的 dataset 限提交顺序，避免它们占满 worker。

**收益**：仅作用于 backfill/大修日与 loop 补抓：fred 段再 ÷2–3。**典型日收益为 0**（L6 已 skip），不要指望它。

**风险与正确性**：共享令牌桶按 source_id 聚合守契约（12-08 §3.1 机制已有），加 workers 不改变聚合速率上界；burst=5 已经 12-09 回测定标。风险仅是同分区并发写概率上升，已有全局写锁兜底。

**验证**：回测同 12-08 §4.1.2 口径——8/12 workers 下 429 事件数 = 0（chronoforge.jsonl `on_rate_limited` 计数）。

### L5 — ccxt 每请求结构（全量轮口径）

**改动点**：ccxt `enableRateLimit` + 自建双限流对齐（连接器内 RateLimiter 与共享桶合一，避免双重限速白等）；已知不可达源做 health 预检（12-08 §4 配套快赢，尚未做）。

**收益**：全量轮 ccxt 1225s（多为 30s 超时 + 退避）→ health 预检后不可达源整源跳过，1225s → ~0；可达源按 668× headroom 不受损。

**风险与正确性**：预检跳过 = 该源本轮不更新，loop 下轮重试 + 既有熔断（3 连败 CANCELLED + 冷却）语义不变；跳过留痕可观测。

**验证**：全量轮前后对比 run_log 各源 request_count（依赖 L7）与耗时分布。

### L7 — 观测补齐（request_count / retry_count）

**改动点**：真实连接器实现 `_ConnectorObs`（httpx 层 event hook 计数最省事：`client.event_hooks['response']` 累加），FetchStage 读取侧零改动（L303/L365 已就绪）。

**收益**：本身 0 秒，但它是**本方案全部验证方法的度量基础**——没有它，「280 请求降到 93」只能靠代码推断。

**验证**：run_log.request_count > 0 且与 httpx mock 计数一致；daily 批次断言 fred ≤ 95。

---

## 5. 100× 组合推演

### 5.1 基线 A：daily 批次端到端（288s）

| 步 | 杠杆 | 段变化 | 累计墙钟 | 倍数 |
|---|---|---|---|---|
| 0 | 基线 | — | 288s | 1× |
| 1 | L6 skip 推广 | 数据 257s → 10–30s（典型日多数源 skip，仅断档源补拉） | ~50s | 5.8× |
| 2 | L3 同进程合并 | 进程开销 −6s；TGA 9→1s | ~38s | 7.6× |
| 3 | L2 绑定消除 | plots 18→6s、报告 13→3s | ~20s | 14× |
| 4 | L1 请求合并（对步 1 中需补拉的 fred 源） | fred 补拉段限流 147s 级 → 49s 级（仅在断档日体现） | — | — |
| 5 | L3 报告段再压（同进程内 export_data 复用 + L7 观测排除长尾） | 20s → 10–15s（数据段残留 + 报告 ~5s） | **~10–15s** | **19–29×** |
| 6 | 典型日（全源新鲜）极限：数据段 0 请求 + 报告段 10s 内 | — | **~3–6s** | **48–96×** |

### 5.2 基线 B：全量轮（1943s）

| 步 | 杠杆 | 变化 | 累计 | 倍数 |
|---|---|---|---|---|
| 0 | 基线 | — | 1943s | 1× |
| 1 | L6 + D12 已实施的 skip 在全量轮生效（ccxt 1h/4h 大量新鲜、yahoo 1d 已收盘判定） | 1225s(ccxt) + 236s(yahoo) → ~50s | ~700s | 2.8× |
| 2 | L1 fred 请求合并 | fred 1799s → ~300s（93 序列增量 + 断档序列） | ~250s | 7.8× |
| 3 | L5 ccxt health 预检 + L4 workers | 残余超时域 → ~20s | ~230s | 8.4× |
| 4 | L2/L3 报告段 | +40s 报告链 → 同进程 ~10s | ~150s→**15–30s** | **65–130×** |

（全量轮步 4 的大跳跃来自：步 1–3 后剩余工作 ≈ 少量到期抓取 + 报告；报告与 TGA 合并后占比反转为主项。）

### 5.3 诚实边界（什么时候到不了 100×）

- **最坏日**（断档回补/修订集中发布/新序列注册）：yahoo 21 请求 42s + sosovalue 15 请求 45s 的**限流契约下限**不可约（贴顶源，headroom ≤1，12-08 §4.1.1 已证），加上 fred 93 请求 49s 下限 → 数据段墙钟下限 ≈ 50–60s，端到端 **~5–8×**。这不是方案缺陷，是源侧契约的物理边界——除非改请求内容（多标的批量端点，yahoo/sosovalue 无此能力）或降频（牺牲新鲜性语义，违反约束）。
- **结论**：100× 的主张口径是「**典型日**单次更新+报告」与「**全量轮**吞吐」；最坏日 5–8× 是同一杠杆栈在限流下限处的自然收敛。两者共享全部改动，无分叉。
- Amdahl 侧：写路径 1.5–5% 不碰（§8），报告段压到 3s 后，全量轮若数据段残留 15s，报告占比反超——后续极限优化方向在数据段请求数（已被 L1/L6 压到下限）而非报告。

---

## 6. 验证方案

### 6.1 性能验证（每杠杆独立可测）

- **同日期批次复跑**：固定 `DAILY_SOURCES` 子集（fred+yahoo），前后各跑一次，取 `var/run/daily_update.json` 时间戳与 `var/log/chronoforge.jsonl` stage 聚合（沿用 §2 口径）；
- **请求计数断言**（依赖 L7）：daily 批次 fred `request_count` ≤ 95（现状 ~280）；典型日 skip 后全批次 ≤ 断档源请求数；
- **绑定耗时断言**：`QueryService` NUMBER 查询 P50 < 0.1s（现状 ~2.0s）；TGA 增量重建 < 1s（现状 8.55s）；
- **429 回归**（L4）：`on_rate_limited` / RateLimitError 事件 = 0（chronoforge.jsonl 计数）。

### 6.2 正确性验证（不牺牲功能的证据）

| 对象 | 方法 |
|---|---|
| canonical 数据 | 改造前后同日批次，`entity/year/month` 分区 parquet 内容校验和一致（同输入 upsert 幂等；skip 场景 cursor 不动、无新分区） |
| 报告 | facts JSON / 报告产物**逐字节 diff**（同日重跑，排除时间戳字段） |
| TGA | 增量 vs 全量对拍：同日期两轮，第二轮 0 差异；修订注入 → 自动升级全量 → 与直接全量逐值一致 |
| DuckDB 直读 | 双路径对拍 property test：视图 vs 分区直读 frame 逐值相等（抽样全部 NUMBER entity） |
| fred 连接器 | httpx mock 计数（vintagedates 0 次）+ 单元：60 天窗口单窗恒成立；快照折叠后与改造前 RawBatch 语义一致 |
| skip 判定 | D12 测试套件扩展（IU-I01/I06 模式 → daily 批次；发布滞后类边界 IU-T 同构） |
| 全量回归 | 既有 3423 tests + 每杠杆新增单元/集成 |

### 6.3 落地验收顺序

每杠杆独立合入、独立验收（§7），性能与正确性在同一批次内对照，避免「大爆炸」优化无法归因。

---

## 7. 实施顺序建议（按 收益/风险/依赖）

| 阶段 | 内容 | 依赖 | 验收线 | 状态 |
|---|---|---|---|---|
| P0 | **L7 观测** + **L1**（cursor 窗口选择 + vintagedates 消除 + 元数据类级缓存） | 无 | fred 请求数减半以上；canonical 内容对拍 | ✅ 已实施（2026-12-24，验收数字见下） |
| P1 | **L2 分区直读** + **L3 同进程合并**（不动 TGA 算法） | 无 | 报告 13→3s；产物逐字节 diff | ✅ 已实施（2026-12-25，验收数字见 §7.2） |
| P2 | **L6 skip 推广**（yahoo 1d 启用 + 发布滞后类日程） | P0（请求数可观测） | 典型日数据段 0–30s；IU 套件扩展 | ✅ 已实施（2026-12-25，验收数字见 §7.3） |
| P3 | **L3 TGA 增量** + **L5 ccxt 预检** + **L4 workers 再评估** | P1/P2 | TGA <1s；全量轮 15–30s；429=0 | 🔨 进行中（L5 已实施 2026-12-25，验收见 §7.4；L3 TGA / L4 未开始） |

P0+P1 完成后 daily 已达 ~25–40s（7–11×）；P2 是典型日 100× 的决定项；P3 收全量轮口径（L5 已把 ccxt 段 551.9s → 6.6s，全量轮 688.5s → 73.5s）。

### 7.1 P0 实施注记（2026-12-24）

**改动**：
- `connectors/http_obs.py`（新）：`HttpObs` 计数器 + `observed_event_hooks()`；13 个 httpx 连接器接线（`__init__` 建计数器 → Client event_hooks → `request_count`/`retry_count` property，FetchStage 读取侧零改动）。ccxt_bridge 无 httpx，不在 P0 范围。yahoo 的 `_init_client` 由 staticmethod 改实例方法（唯一结构性调整）。
- `connectors/fred.py`：① fetch() 窗口选择加入 cursor 信号（见 §2.6 修正与 §4 L1）；② `_window_fits_single()` 守卫下有界窗口免 vintagedates；③ `_SERIES_META_CACHE` 类级共享；④ HttpObs 接线。
- 测试：`tests/integration/test_fred.py` 新增 `TestRequestMerging`（7 用例）+ `TestHttpObs`（2 用例）；`tests/quality/test_nyfed_gate.py` 测试桩补 `_http_obs`。

**验收（真实批次，93 序列，2026-12-24）**：

| 指标 | 改造前（同批实测） | 改造后 | 判定 |
|---|---|---|---|
| fred 请求总数 | 391（3–10/序列，FLOOR 路径） | **186（恰 2/序列）** | ✅ −52% |
| fred 段墙钟 | 205s | **97s** | ✅ ≈ 限流下限 186÷114/min≈98s |
| run_log.request_count | 0（全源观测盲区） | 186，逐 dataset 可查 | ✅ L7 生效 |
| canonical 内容对拍 | — | 93 实体：+2.6 万行（一次性 clamp 回退，§4 L1 论证）；55,282 混合键日期 as-of 遮挡检查 **0 违例**；93/93 SUCCESS 0 错误 | ✅ |
| 回归 | — | 全量 3424 passed（3 failed 为 test_register_ccxt_spec 存量，stash 对照 HEAD 同样失败） | ✅ |

### 7.2 P1 实施注记（2026-12-25）

**L2 改动**：
- `research/query.py`：`DuckDBQueryService.__init__` 增可选 `data_dir`；`query()`/`query_batch()` 在 filters/entity_column 含 entity 等值且分区目录命中时改走**直读路径**——`read_parquet(<文件清单>, hive_partitioning=1)`，revision 类型在直读 SQL 内复刻 `_asof_view_sql` 的 row_number 点时模式（partition_cols 复用 `storage.views._PARTITION_TIME_FIELD_MAP`）。文件清单缓存 `(type, entity) → (canonical/{TYPE} 目录 mtime, files)`；列白名单/truncated/LIMIT+1 探测/排序语义全部复用视图路径。entity 目录不存在 ≡ 视图空结果。
- `wiring.open_query_service`：注入 `settings.data_dir`（其余构造点不注入 → 纯视图路径，向后兼容）。
- **DuckDB 缺陷两处（隔离最小例复现）**：① as-of 窗口子查询下推外层 entity 过滤时错误剪枝（文件清单第 2+ 个文件被丢弃）→ 直读路径把 entity 过滤置于**内层** WHERE（与 release_time 同列）规避；② 同一 glob 存在 `%` 编码兄弟目录（entity=ENT%3DC）时视图路径对其它 entity 的过滤同样被错误剪枝——生产 entity 目录当前无 `%`（NUMBER/FLOW/TGA 无、OHLCV 有冒号无 %），未受影响；测试侧 % 编码用例隔离到独立 FLOW 类型。

**L3 改动**：
- `scripts/run_report_chain.py`（新）：单一入口进程依次 TGA 重建（`run_reconstruct(report=False)`）→ plots（两脚本 `run()`）→ 日报（`run_report`），共享同一 DuckDB 连接 + QueryService（entity 清单缓存）+ MetaStore；步骤输出按段 fd 级重定向（`--batch-log`/`--report-log`）。rc 契约：报告 rc 优先（0/2/3），batch 段取 TGA rc；TGA rc=1 警告、plots 失败不阻断；`--skip-report`/`--only-report` 分段（daily 的 forecast/状态文件夹在中间）。
- 注入点（全部可选参数，缺省自开自关）：`run_reconstruct(meta=, service=)`、两 plot 脚本 `build_frame(..., settings/meta/service/con)` + 新增 `run()`、`run_report(…)` → `build_facts(…, service=, con=, meta=)` → `export_data.build_payload(…, service=, con=, meta=)`、`_run_failures/_source_anomalies(meta=)`。
- `scripts/hourly_update.sh`：`run_chain batch|report` 收敛 do_round/do_daily/do_once 的 TGA+plots+日报三段 spawn（forecast 保持独立 spawn，`report` 子命令保持独立 CLI）；删除失去调用方的 `run_plots`/`run_tga_reconstruct`/`run_daily_report`。

**验收（真实数据，2026-12-25）**：

| 指标 | 改造前 | 改造后 | 判定 |
|---|---|---|---|
| query_batch 5 entity（真实，视图 vs 直读） | 2,978ms | **494ms**（frame 逐值相等） | ✅ 6× |
| 日报段（TGA 后 → HTML 落盘，单进程） | ~14s（spawn+import+绑定+13s payload） | **4.3–4.6s** | ✅ ≈3× |
| batch 段（TGA 重建 + 2 plots，单进程） | ~27s（3 spawn） | **3.1s**（rc=0） | ✅ |
| 产物逐字节 diff（同日期两次重跑） | — | html/md/json/assets 全同（仅 `generated_at` 墙钟戳，旧路径同样非确定） | ✅ |
| 双路径对拍测试 | — | `tests/integration/test_query_partition_direct.py` 13 用例（as-of/非 revision/编码/空分区/缓存失效/batch/白名单/truncated） | ✅ |
| 回归 | — | 全量 3427 passed + 8 skipped（10 failed → 修 7 个 test_hourly_update fixture 补链桩；余 3 为 test_register_ccxt_spec 存量） | ✅ |

**遗留**：TGA 增量算法（P3）与 `run_reconstruct` 的 `report` 参数从未被消费（存量怪癖，未动）；entity 清单缓存失效键为类型目录 mtime——同进程内写入既有分区目录不触发失效（链内无写路径，安全；backfill 为前置独立进程）。

## 7.3 P2 实施注记（2026-12-25）

**范围（对应 §4 L6 两个子项）**：
1. **yahoo 1d 批次 D12**：`pipeline/runner.py` `_fresh_last_open_time()` 去掉 `job.mode == incremental` 限制——批次路径（mode=backfill）按「checkpoint 非空」放行 D12 freshness 判定，skip 走 `C+T>now` 同构公式；
2. **发布滞后类 skip**：`pipeline/windows.py` `release_lag_days`（fred/nyfed/sosovalue/treasury_* 滞后 1 天）/ `release_coverage_field`（TREASURY→release_time，其余→revision_time）/ `release_lag_skip`（双条件：coverage ≥ now−lag 且 cursor ≤ now−lag+1h 宽限）+ `next_release_skip`（fred 序列级日程）；`runner.py` FetchStage release-lag skip 块 + `_fred_next_release()`（进程内 mtime 失效缓存，文件缺失/损坏/序列无归属 fail-open fetch）；`scripts/build_fred_release_calendar.py`（新，12 序列组 ~103 请求，原子替换 `var/run/fred_release_calendar.json`）+ `scripts/hourly_update.sh` 批次前按 20h max-age 刷新；`scripts/backfill_datasets.py` skipped_fresh 留痕 + batch summary `counts.skipped_fresh` 计数。

**实施期修复（run1/run2 同日双跑暴露，全部有生产证据）**：
- **fred 日程路径错位**：缓存路径原拼 `settings.data_dir`（=data/）下，而调度脚本写在 `var/run/` → run2 恒 fail-open（fred 186 请求 0 skip）。改项目根锚定（与 `report/facts.py` 的 var/run 惯例一致），测试 monkeypatch 重定向；
- **klines entity 键错位（D12 存量）**：registry `entity_id` 是裸 symbol（`^GSPC`），canonical OHLCV 分区目录是 natural_key[0]=market_id（`YAHOO:^GSPC:SPOT`）→ yahoo `latest_open_time` 恒 None。`_fresh_last_open_time` 对 yahoo 用 `parse_yahoo` 单点推导 market_id。此错位自 D12 loop 上线即存在（yahoo/ccxt 在 loop 生产从未 skip 过），P2 是首个真实检验；
- **yahoo 1d slack**：`normalize_daily_event_time` 把 event_time 截断到交易日 00:00（丢开市 14:30），且 normalize 未收盘判据是 open+T → 库内最新 1d bar 恒落后一个批次日（run2 实测：库内 12-23、源侧已有 12-24 却每轮 fetch）→ `C+2T` 对 07:40 UTC 日批恒差截断量，skip 结构性失效。`needs_update` 加 `slack_s` 参数（默认 0 = D12 原语义），yahoo 1d 取 slack=T：判据等价于「最新已入库会话 ≥ 前日」，落后两日以上仍 fetch 补抓；ccxt 等 event_time 即真实 open（00:00 整）不加；
- **release-lag cursor 宽限（1h）**：每日单一批次节奏下 cursor ≈ 上轮批次内抓取时刻，次轮 `latest_possible` ≈ 上轮批次起点——cursor 恒比窗口起点晚一个批次内耗时，无宽限则源级 skip 永不触发。宽限 1h ≫ 批次内耗时上界（BATCH_TIMEOUT 15min），代价仅是 (窗口起点, cursor] 窄条内上轮抓取后才发布的发布按下轮补抓，延迟仍以 lag 为界；
- **IU-I06 存量测试 bug**：`test_incremental_update.py`（P2 期新增）A 用例缺 checkpoint 且 job 无 start → `plan_chunks` 空窗口「假 skip」（0 请求但 0 留痕），补 `save_checkpoint` 后走真实 D12 skip 路径。

**验收（真实数据，2026-12-25 同日三跑）**：

| 指标 | run2（修复前同日复跑） | run3（修复后同日三跑） |
|---|---|---|
| skipped_fresh | 0（两处错位全 fail-open） | **112**（yahoo 21 `bar_freshness` + fred 91 `fred_calendar`） |
| yahoo 请求 | 63 | **0** |
| fred 请求 | 186 | **4**（2 序列无日程归属 fail-open） |
| 数据批次总耗时 | 1289s | **688.5s**（−47%；ccxt 段占余量大头，P3 范围） |
| 摘要 | failed=0，唯一 PARTIAL=CCXT:XROKUSDT（存量） | 同左，`skipped_fresh=112` 进 summary |

- **幂等**：skipped run 不推进 cursor（yahoo/fred 停留在 run2 的 `03:49:52`）✓；skip 错误模式 =「多等一轮」非丢数据；
- **源级 lag 4 源（nyfed/sosovalue/treasury）run3 仍 fetch 属预期**：同日双跑 cursor > 窗口起点+宽限 → 强制 fetch 重放；生产隔日批次节奏下 cursor ≈ 上轮起点，命中 1h 宽限后生效；
- **测试**：unit `test_freshness.py` +12（slack 1 + `TestReleaseLag` 7 含宽限边界 + `TestNextReleaseSkip` 4）；integration `test_release_lag_skip.py` 9 用例（RL-I01~09：日程 skip/coverage 拉回/fail-open/源级双条件/cursor 重放/yahoo 批次放行与无 checkpoint）；全量回归 **3463 passed，3 failed**（`test_register_ccxt_spec` 存量，同 §7.1/§7.2）；ruff P2 改动文件 0 违规（全仓 64 错均为存量：docs/USD_Liquidity + export_data.py + run_report_chain.py）。

**结论**：典型日（fred 无发布日 + yahoo 已收盘）数据段请求 249 → **4**（2 个 fail-open 序列）；L6 落地，P3 收 ccxt 段（L5）与全量轮口径。

### 7.3.1 后续验收（2026-12-26 手动 daily 批次）

原定「12-26 15:40 自然批次」验收，因**无 crontab/launchd 条目、loop 进程不在位**（12-25 两轮均为手动触发），改为 12-26 08:23 CST 手动 `./scripts/hourly_update.sh daily`（`DAILY_SOURCES` 默认 5 源，139 datasets，`finished_at 2026-12-26T00:30:06Z`，failed=0，数据段约 60s）。

| 源 | skipped_fresh | fetch | 判定 |
|---|---|---|---|
| fred | **89** | 4（无日程归属，fail-open） | ✅ |
| nyfed | 0 | 2 | ❌ 未 skip |
| sosovalue | 0 | 15 | ❌ 未 skip |
| treasury_fiscal | 0 | 8 | ❌ 未 skip |
| yahoo | 0 | 21 | ⚠️ 见下 |

`counts.skipped_fresh = 89`（原定标准 ≥112）。fred 89 条日志 `reason=release_lag`、coverage 正常读出 → **release-lag skip 机制本身工作正常**。

**4 个 lag 源未 skip 的根因（cursor 条件，非代码缺陷）**：判定时刻 `now=2026-12-26T00:29`、`latest_possible = now−1d = 12-25T00:29`、`+1h 宽限 = 12-25T01:29`。逐条实测两个条件：

| dataset | coverage | `coverage ≥ latest_possible` | `cursor ≤ latest_possible+1h` |
|---|---|---|---|
| nyfed_srf_usage | 2026-12-24 22:00 | False | **False** |
| sosovalue_etf_us_btc_BTC | 2026-12-25 00:00 | False | **False** |
| treasury_fiscal_dts_public_debt_cash_basis | 2026-12-26 00:29 | **True** | **False** |

25 个 lag dataset 的 `checkpoint_before` 齐一为 `2026-12-25T08:16:03`——即 **§7.4 B1 验收时手工插入的那轮全量轮**（cursor 语义 = 最后成功 chunk 右界 = `job.end` = 批次墙钟，见 [cursor.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/cursor.py#L129-L130) `advance_cursor` new_cursor = chunk.end）。于是 cursor 被推到 08:16，比本轮 `latest_possible` 晚近 8 小时，1h 宽限必然拦下。treasury 的 coverage 条件已经 True，纯粹被 cursor 拖住。

**这正是 §L6 ① cursor 条件写的安全语义在生效**（「上轮抓取不晚于窗口起点（+宽限），窗口内的发布才可能整段被 coverage 自证——skipped run 不推进 cursor，无此条件 skip 链可无限续命造成有界丢失」）。1h 宽限的前提是「cursor 每轮都被一次成功批次推进」，人工插一轮全量轮破坏了该偏序假设。**结论：安全语义正确，属验收时序污染，非缺陷。**

- **yahoo 21 条同理**：`checkpoint_before = 2026-12-25T03:49:52`（P2 run2 那轮）——不属 A1 判据，留待 15:40 自然批次确认是否与 lag 源同根因（注：AAPL 单点手算 `C+3T > now` 为 True，即单条判据本应命中 skip，说明另有前置条件拦下，需下轮实证）；
- **15:40 自然批次预期**：本轮已把 cursor 推到 `12-26T00:29`，次轮 `latest_possible+1h = 12-26T01:29` → cursor 条件恒过，回到宽限设计的原初场景（隔日批次节奏）；
- **待办**：15:40 批次后复核 `var/run/last_batch_summary.json`——判据 = 4 个 lag 源（nyfed 2 + sosovalue 15 + treasury_fiscal 8 + treasury_refunding 1）进 `skipped_fresh`、`skipped_fresh ≥ 115`、failed=0。

## 7.4 P3 实施注记 — L5（2026-12-25）

**范围（§4 L5 两个子项 + 分区键错位修复）**：
1. **ccxt 分区键推导（大头）**：`models/reference.py` `parse_ccxt(exchange, symbol, market_type)`（新，与 `CcxtBridgeConnector.normalize` 写盘 market_id 同构——去斜杠、保留原始大小写、swap→FUTURES）；`pipeline/runner.py` `_fresh_last_open_time()` 加 ccxt 分支（同 yahoo `parse_yahoo` 特例）；FetchStage D12 skip 对 ccxt 取 `slack_s=T`（日线 bar 按交易所收盘时刻入库 21:00/00:00 UTC，07:40 UTC 日批后库内最新 open=上一根日线 → C+T≈上一根收盘时刻，slack=T 判据等价「最新已入库会话 ≥ 前日」，缺口两日以上仍 fetch；event_time 即真实 open 无截断，与 yahoo 语义一致）。此错位自 D12 loop 上线即存在（ccxt 在 loop 生产从未 skip 过，P2 修 yahoo 时留 ccxt 给 P3）；
2. **双限流合一 + 共享桶分键**：`connectors/ccxt_bridge.py` `enableRateLimit=False`（ccxt 内部 RateLimiter 桶与 wiring 共享桶叠加 = 双重限速白等；连接器内 `_rate_limiter.acquire` 在每处 fetchOHLCV/fetchTrades/fetchTicker 调用点已就位）+ 连接器新增 `limiter_key` 属性；`wiring.py` `_bind_shared_rate_limiter` 按 `limiter_key` 分键（ccxt 按 exchange——binance 20/s 与 okx 10/s 同源单键会因 rate 参数不同反复重建桶并互相抢令牌；其余源无该属性按 source_id 单键，行为不变）；
3. **源级 health 预检**：`scripts/backfill_datasets.py` `_ccxt_health_gate()`——对本轮涉及的每个 ccxt exchange 各做一次 `load_markets` 探活（复用连接器现成 `health()`），不可达则该 exchange 全部 dataset 记 CANCELLED 占位（并入 records → 报告/摘要可见，rc 计入 failed），下轮 loop 重试 + 既有 dataset 熔断语义不变；`--no-ccxt-health-check` 关闭。探活失败即跳过无重试（fetch 路径本身有 retry_max 退避，预检再重试只是把同一份超时成本翻倍；单 exchange 最坏 ~30s timeout 契约，远小于 200 dataset 各自超时总量）——12-08 §4「配套快赢」原文方案。

**实施期发现**：
- **写盘 market_id 的 symbol 段保留原始大小写**（`symbol.replace('/','')` 不 `.upper()`，futures 保留 `:`）——`parse_ccxt` 的 entity_id 段 `.upper()` 归一但 market_id 段不转换；生产清单 ticker 本身大写故一致，测试用显式断言锁定口径（分区目录名大小写敏感）；
- `test_backfill_parallel.py` 子集运行缺 `scripts` 包路径（全量跑靠同 session 其他测试注入）——加 `test_due_selection.py` 同款项目根引导，消除顺序依赖；
- C1 搭车：`test_register_ccxt_spec` 3 个存量失败（多 interval 改造后 builder 返回 `list[dict]`，测试仍按单 dict 断言）→ `(spec,) =` 解包修复。

**验收（真实数据，2026-12-25）**：

| 指标 | 改造前（同构全量轮） | 改造后 | 判定 |
|---|---|---|---|
| ccxt 段（203 datasets） | 551.9s（每轮全量重拉，skipped_fresh 0） | **6.6s，202 skip + 1 真回补** | ✅ −99% |
| 未 skip 的 1 条 | — | `CCXT:MOVRUSDT`（库内最新 12-22，落后 3 天，C+3T ≤ now）→ 正确回补 5 chunk | ✅ 判定边界精确 |
| 全量轮（351 datasets） | 688.5s（skipped_fresh 112） | **73.5s，351 SUCCESS 0 错误，skipped_fresh 314**（ccxt 202 + fred 91 + yahoo 21） | ✅ −89% |
| health 预检（真实 binance/okx） | — | 各一次 load_markets（2.9s / 1.2s）通过，0 跳过 | ✅ |
| 4h × 3（BTC/ETH/SOL） | — | 最新 open=12-25T00:00 → C+T+slack > now → skip（收盘滞后在 slack 内） | ✅ |
| 回归 | — | 全量 **3483 passed + 8 skipped，0 failed**（含 C1 修复的 3 个存量）；ruff 改动文件 0 违规 | ✅ |

**测试**：unit `test_parser_yahoo.py` +7（parse_ccxt 基本/swap/大小写/失败）；integration `test_release_lag_skip.py` +2（RL-I10 ccxt 批次放行 skip / RL-I11 覆盖落后 fetch）+ `test_ccxt_bridge.py` +3（enableRateLimit 关闭 / 显式开启 / limiter_key 分键）+ `test_cli.py` +1（ccxt 双 exchange 分桶不重建）；`test_backfill_parallel.py` +4（gate 全过 / 不可达整源跳过 / 无 ccxt noop / run_backfill 集成 + summary 计数）；`test_register_ccxt_spec.py` C1 修复。

**结论**：典型日全量轮 ccxt 段 551.9s → 6.6s（−99%），全量轮 688.5s → 73.5s（−89%）；429=0（0 请求即无限流压力）。余量：TGA 深度增量（B3）与 workers 再评估（B2）留 P3 剩余两行；典型日 73.5s 中大头已是非 klines 源（sosovalue/treasury/coinmetrics/alternative 等 37 个真 fetch dataset 的发布滞后类），属 L6 边界与 §8 克制范围。

---

## 8. 不做的事（Amdahl 边界与克制清单）

- **不优化写路径**：raw/canonical/meta 合计 1.5–5%，全局写锁、merge-rewrite、WAL 全部保留原样；
- **不做 asyncio 重写 / 连接器异步化**：12-08 方案 C 的结论不变——瓶颈是请求次数，不是并发模型；
- **不做 chunk 级并行**：cursor 推进语义不动（12-08 §3.1 结论不变）；
- **不加缓存基础设施**（Redis/物化层/常驻进程）：entity 清单缓存与元数据缓存都是进程内 dict，无新资源；
- **不改存储 schema / 视图 SQL 语义**：视图保留（QueryService 对外契约），只换绑定路径；
- **不降频**：yahoo/sosovalue 的限流下限不靠「少抓几次」绕过——典型日靠 skip（数据已新鲜），最坏日照抓；
- **不动 D12 已实施部分**：`needs_update`/`fetch_start`/`latest_open_time` 原样复用；
- **fredgraph.csv 不进 typical-day 路径**：vintage 快照语义优先于极限请求数。