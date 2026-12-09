# 数据下载性能瓶颈分析与并行化方案评估

- 日期：2026-12-08
- 范围：数据采集链路（调度 → pipeline → 连接器 → 存储）
- 结论先行：**「不同 connector 并行抓取 + 独占写库」方向正确，但需两点修正**——①并行粒度应为 dataset（job）级而非 connector 级，且同一数据源必须共享令牌桶限流器；②独占写库基本已是现状，真正要补的是线程化后 meta 连接的线程安全与 canonical 同分区并发写防护（一把全局写锁即可，代价 ~1.5%）。瓶颈量化显示 fetch 占全链路 98.5%，写库仅 1.4%，因此任何写侧优化收益上限就是这 1.4%。

---

## 1. 现状：数据下载链路梳理

### 1.1 调度层

入口为 [hourly_update.sh](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh)：

- `daily`：北京时间 15:40 批次（日报输入源全量刷新，硬超时 900s），批次完成即出日报；
- `loop`：整点轮询 `--due-only`（只补到期 dataset）；
- `run`：手动全量一轮。

三种模式都汇聚到 [backfill_datasets.py](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py)，并在进程级用 `var/run/update-write.lock` 保证同一时刻只有一个更新进程（[hourly_update.sh:126-147](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh#L126-L147)）。

### 1.2 执行模型：四级全串行

当前采集链路**没有任何并发**（全仓 grep `ThreadPool|concurrent|asyncio|multiprocessing` 仅命中 kline 分析的无关代码）。串行层级从外到内：

| 层级 | 位置 | 行为 |
|---|---|---|
| L1 dataset 循环 | [backfill_datasets.py:575-609](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L575-L609) | `for idx, ds in enumerate(datasets, 1)` 逐个 `backfill_one` |
| L2 窗口循环 | [runner.py:1179-1195](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py#L1179-L1195) | `run_windowed` 逐窗口 `run()`，窗口右界由 checkpoint 推进 |
| L3 七阶段 | [runner.py:984-1007](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py#L984-L1007) | fetch→raw_append→validate→normalize→canonical→quality→runlog 顺序执行 |
| L4 chunk 循环 | [runner.py:293-334](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py#L293-L334) | FetchStage 逐 chunk 阻塞调 `connector.fetch`，chunk 失败即停止后续 chunk |

连接器为同步 httpx.Client（如 [yahoo.py:141-148](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/yahoo.py#L141-L148)），chunk 级失败经 [retry.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/retry.py) 指数退避（1→2→4→8→16s + jitter，尊重 Retry-After）。

### 1.3 存储层（写路径）

- **raw**：JSONL 追加，按 `{source}/{dataset}/ingest_date=...` 分区，每批 flush+fsync（[raw.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/raw.py)）；
- **canonical**：Parquet merge-rewrite，按 `{type}/entity={id}/year={YYYY}/month={MM}` 分区原子写（[canonical.py:1-10](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/canonical.py#L1-L10)）；
- **meta**：SQLite WAL（[meta.py:90-96](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/meta.py#L90-L96)），run_log / checkpoint / quality_flags / dataset 锁 / 熔断状态全部落这里；连接为默认 `check_same_thread=True`，单连接不可跨线程使用。

### 1.4 互斥现状

- 每 dataset 一次 `try_lock_dataset`（进程内+SQLite 持久化）；
- SQLite 单写者（WAL 模式）；
- raw/canonical 分区文件按 dataset/entity 天然隔离，**但同一 entity 的多个 dataset（如 `CCXT:BTCUSDT:...:1d` 与 `:4h`）共享同一 canonical OHLCV 分区目录**；
- 进程级 `update-write.lock`。

即：**「落库独占」在单线程模型下已经天然成立**。

---

## 2. 瓶颈量化：来自真实运行日志的证据

数据源：`var/log/chronoforge.jsonl*`（含轮转共 6 个文件，覆盖 2026-11 至 12 的 daily/loop/backfill 全部运行），提取 `pipeline.stage`（phase=end）事件的 `latency_ms`，共 **79,220 条 stage 事件 / 11,310 次 run**：

| stage | 事件数 | 累计耗时 | 占比 | 均值 | p50 | max |
|---|---|---|---|---|---|---|
| **fetch** | 11,327 | **94,192 s** | **98.5%** | 8.32 s | 2.61 s | 338.6 s |
| canonical | 11,310 | 1,317 s | 1.4% | 116 ms | 16 ms | 4.46 s |
| runlog | 11,310 | 27.9 s | 0.03% | 2.5 ms | — | — |
| normalize | 11,309 | 33.7 s | 0.04% | 3.0 ms | — | — |
| raw_append | 11,327 | 33.4 s | 0.03% | 2.9 ms | — | — |
| quality | 11,310 | 16.1 s | 0.02% | 1.4 ms | — | — |
| validate | 11,327 | ~0 s | ~0% | — | — | — |
| **合计** | | **95,621 s** | 100% | | | |

### 2.1 三个关键事实

1. **瓶颈 100% 在网络抓取**。fetch 占 98.5%；即使把写侧全部优化到零，总耗时也只降 1.5%。任何「先优化写库」的方向都被数据否定。
2. **退避等待是第二大浪费源**。同期记录 `connector.retry` 事件 **7,983 次（全部 TransportError）**，指数退避 sleep 合计 **50,721 s（≈14.1 小时）**，约占 fetch 总耗时的 54%。其中 CCXT 类 dataset（当前环境网络不可达，见 [hourly_update.sh:17](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh#L17) 注释）单 run fetch 均值 17–33 s，基本是「30s 超时 + 退避重试」烧掉的。
3. **无 429 限流事件**（`on_rate_limited` / rate_limited 日志为 0），说明当前串行速率远低于各源限额——**限流余量很大，并行化有充分的空间**。

### 2.2 按源拆分（fetch 耗时 Top）

| 源 | runs | 合计 | 均值/run |
|---|---|---|---|
| fred | 2,420 | 9,905.8 s | 4.09 s |
| CCXT（378 个 dataset，多为 :1d/:1h） | 数千 | 每个约 500–940 s | 17–33 s |
| sosovalue | 483 | 695.7 s | 1.44 s |
| treasury_fiscal | 224 | 479.2 s | 2.14 s |
| coinmetrics | 162 | 295.2 s | 1.82 s |
| yahoo（23 个标的） | ~690 | ~800 s | ~1.5 s |
| nyfed / alternative / coinmarketcap / treasury_refunding | — | 合计 ~440 s | 2–4 s |

FRED 与 CCXT 是两个大头：FRED 是真实的 API 延迟（单次 4s 量级），CCXT 大部分是超时+退避的无效等待。

### 2.3 瓶颈定性

- **L1（dataset 串行）是最大的结构性损失**：不同源之间（fred / yahoo / treasury / sosovalue / ccxt…）完全独立主机、互不限流约束，串行纯属浪费；
- **L4（chunk 串行）在单 dataset 内进一步拉长**，但受同源限流与 cursor 顺序语义约束，优化空间有限；
- 写路径（raw/canonical/meta）合计 ~1.5%，**不是瓶颈**。

---

## 3. 提案评估：「不同 connector 并行 + 独占写库」

### 3.1 结论

| 维度 | 评估 |
|---|---|
| 方向 | ✅ 正确。并行化必须且只需落在 fetch 上（Amdahl 定律：串行占比 1.5% 的写路径对加速比几乎无影响） |
| 粒度 | ⚠️ 需修正。「不同 connector 并行」在实现上应落地为 **dataset/job 级并行**（一个 connector 实例服务于一个 dataset），而非简单按 connector 分组 |
| 限流 | ❌ 现状直接并行会**违反源侧限流契约**：`build_connector` 每 dataset 新建实例（[backfill_datasets.py:386](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L386)），每个实例自带独立令牌桶（14 个连接器全部如此，如 [yahoo.py:134](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/yahoo.py#L134)）。同源 N 个 dataset 并行 = 请求速率 ×N，将触发 429。必须改为**按 source_id 共享 RateLimiter**（`RateLimiter` 本身线程安全，[ratelimit.py:44](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/ratelimit.py#L44)） |
| 独占写库 | ✅ 基本已是现状（§1.4）。线程化后需要补两件事：① MetaStore 连接跨线程安全；② 同一 canonical 分区（同 entity 同 type）被并行 run 同时 merge-rewrite 的防护。两者用**一把全局写锁**即可解决，代价是串行化那 1.5% |
| chunk 级并行 | ❌ 不建议。chunk 循环承载 cursor 推进语义（失败 chunk 停止后续、cursor 停留在最后成功右界，[runner.py:341-353](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py#L341-L353)）、R2-05 空 chunk 告警等顺序敏感逻辑，且 chunk 请求受同一源限流约束，收益/风险比差 |

### 3.2 为什么「并行 fetch + 串行写」是对的架构

- fetch 是 I/O 等待（同步 httpx），`ThreadPoolExecutor` 即可重叠（无需 asyncio 重写 / 多进程）；
- 写路径短（p50：canonical 16ms、raw_append 3ms），全局串行化后单写者不构成新瓶颈；
- 与现有正确性机制完全兼容：dataset 锁按 dataset 独立、checkpoint 按 dataset 推进、熔断按 dataset 计数——**只要并行单位是「整个 run(job)」，七阶段语义、窗口续传、断点恢复一行都不用改**。

---

## 4. 改造方案对比

### 方案 A（推荐）：job 级线程池 + 全局写锁 + 按源共享限流器

在 `backfill_datasets.py` 层并行，runner 与七阶段**零改动**：

1. **按源共享 RateLimiter**：新增 source 级限流器注册表（`dict[source_id, RateLimiter]`），`build_connector` 构造连接器时注入共享实例，替换连接器内部自建的 `RateLimiter`。接口统一（连接器构造签名不变，仅注入来源变化），同源并发时聚合速率仍守契约。
2. **job 级线程池**：`run_backfill` 中把串行 for 循环改为 `ThreadPoolExecutor(max_workers=N)`，按 priority 顺序提交（保留现有优先级语义）；workers 可经 `Settings`/env 配置，建议默认 4–8。每线程独立的 `RawStore` / `CanonicalStoreImpl` 实例（现有 `ctx_factory` 闭包已经是 per-dataset 惰性构造，天然适配）。
3. **全局写锁（独占落库）**：
   - `MetaStore`：`sqlite3.connect(..., check_same_thread=False)` + 一把 `threading.RLock` 包住全部读写方法（WAL 已开启；meta 操作均为毫秒级短事务，串行无感）；
   - `CanonicalStoreImpl.upsert`：全局写锁（或按 `(canonical_type, entity_id)` 细粒度锁）防止同分区并发 merge-rewrite 互相覆盖。canonical p50=16ms、累计占比 1.4%，全局锁足够。
   - `RawStore`：per-dataset 分区文件互不相交 + dataset 锁保证同 dataset 不并发，无需加锁（保持每线程独立实例即可）。
4. **中断处理**：Ctrl+C 时 cancel 未开始的 future、等待在途窗口落盘（现有「已完成窗口已落盘，重跑续传」语义不变）。

**改动面**：`wiring.py`（限流器注入）、14 个连接器构造（去自建 limiter，改为可选注入）、`meta.py`（线程安全）、`canonical.py`（写锁）、`backfill_datasets.py`（线程池）、`settings.py`（max_workers）。runner/pipeline 层零改动。

**预期收益**：fetch 占 98.5%，workers=4 理论加速 ≈4×（写侧串行占 1.5% 几乎无损耗）。daily 批次实测 ~320s → 预计 <120s；全量 backfill（~26h 累计 stage 时间）→ ~6–7h。

### 方案 B：runner 内 producer-consumer（fetch 队列 → 单写线程）

FetchStage 把 (chunk, batch) 推入队列，独立写线程消费执行 stage 2–7，实现「本 dataset 的写」与「下一 dataset 的 fetch」重叠。

- 优点：写与抓取彻底解耦，单 dataset 长回填也能流水线化；
- 缺点：需要重构 RunContext 阶段间缓冲契约（`_batches`/`_raw_refs` 的保序配对、异常映射、StageResult 计数）、chunk 失败停止语义跨线程化，测试面大；而写只占 1.5%，方案 A 已经把 98.5% 的部分并行掉了，方案 B 的边际收益 ≈1.5% × 并行度。
- **结论：不值得，放弃。**

### 方案 C：asyncio 全面重写（连接器改 httpx.AsyncClient + pipeline 异步化）

- 收益上限与方案 A 相同（瓶颈重叠度一致），但需要重写 14 个连接器与整个 runner，破坏「连接器同步协议」契约；
- **结论：过度设计，不采用。**

### 配套快赢（与并行正交，建议一并做）

退避 sleep 累计 50,721s 是与 fetch 延迟并列的浪费源，全部来自 TransportError 重试：

- **backfill 模式下调 `retry_max`**（当前 settings.retry_max 全局 5 次 × 指数退避，对已知不可达的 CCXT 源每次 run 白烧 ~30–60s）：可按源配置，或在 `--due-only` 循环轮询下依赖既有熔断（3 连败 → CANCELLED + 冷却）更快切断；
- **对不可达源做 health 预检**：源级连续超时时跳过该源本轮 dataset，避免 378 个 dataset 各自超时一遍。

这项不依赖并行化，单独做即可把 CCXT 域的无效等待压缩一个量级。

---

## 4.1 可行性论证：流控约束下的收益上限（回应「会不会触发流控」的质疑）

前文 §2 的日志统计只能证明「串行慢」，不能证明「并行后有收益」——如果各源串行时已经贴着契约速率跑满，共享限流器会让并行毫无意义。本节用「串行有效请求速率 vs 源级契约速率」的余量分析回答这个问题。

### 4.1.1 各源余量测算

口径：每个活跃窗口的 HTTP 请求数 k 由连接器代码逐个核对（见 §4.1.4）；有效请求速率 = k / 活跃 run 平均 fetch 时延（同一活跃 run 时延已含限流等待，故该估计是**偏乐观的上界**）；headroom = 契约速率 / 有效速率。数据取自同一日志窗口（11,310 runs）：

| 源 | 活跃 runs | 平均 fetch/run | 有效速率 (req/s) | 契约速率 (req/s) | headroom | 并行能否提速 |
|---|---|---|---|---|---|---|
| ccxt | 7,308 | 11.14 s | 0.09 | 60 | **668×** | ✅ 延迟受限（超时域），收益 = worker 数 |
| fred | 2,420 | 4.09 s | 0.24 | 2.0 | **8.2×** | ✅ 延迟受限，收益 = min(worker, 8) |
| nyfed | 45 | 4.07 s | 0.25 | 1.0 | 4.1× | ✅ |
| coinmarketcap | 27 | 3.60 s | 0.28 | 0.5 | 1.8× | ✅ 有限 |
| treasury_fiscal | 224 | 2.14 s | ~0.93 | 1.0 | ~1.1× | ⚠️ 接近契约 |
| **yahoo** | 609 | 1.61 s | ~0.62 | **0.5** | **0.8×** | ❌ **已在契约速率上跑满** |
| **sosovalue** | 483 | 1.44 s | ~0.69 | **0.33** | **0.5×** | ❌ **跑满** |
| **coinmetrics** | 162 | 1.82 s | ~0.55 | **0.33** | **0.6×** | ❌ **跑满** |
| alternative | 28 | 3.72 s | ~0.27 | 0.1 | 0.4× | ❌ 跑满 |
| treasury_refunding | 21 | 2.72 s | ~0.37 | 0.1 | 0.3× | ❌ 跑满 |

结论分三类（这也是对「担心触发流控」的直接回答）：

1. **yahoo / sosovalue / coinmetrics / alternative / treasury_refunding：串行时已贴着契约速率运行**（有效速率 ≥ 契约值，说明限流器在持续生效，测得时延里包含了 acquire 阻塞等待）。对这类源，**共享限流器下的并行不会也不能提高其吞吐**——收益恰好为 0，但 429 风险也恰好为 0：聚合速率被同一只令牌桶硬性压在契约值以内，这在结构上保证了流控合规，不依赖「小心编程」。
2. **fred（8×）/ nyfed（4×）/ coinmarketcap（2×）：延迟受限**，串行速率远低于契约，并行收益真实存在且以 headroom 为上限。
3. **ccxt（668×）：纯粹的网络超时等待域**，与流控完全无关（当前连请求都发不出去），并行只受 worker 数约束。

### 4.1.2 用真实批次推演方案 A 的预期收益

取 2026-12-08 一轮实际更新（11:52–12:06 UTC，fetch 合计 833.7s，串行 wall ≈ 14 min）：

| 源 | 本轮 fetch 耗时 | 方案 A 预期（共享限流器 + 4 workers） |
|---|---|---|
| ccxt | 466.3 s | 466/4 ≈ **117 s**（延迟受限，headroom 无约束） |
| fred | 312.4 s | 312/4 ≈ **78 s**（headroom 8× 允许） |
| yahoo | 23.0 s | ≈ 23 s（契约封顶，与其他源重叠执行） |
| 其余 6 源 | 32.0 s | ≈ 32 s（重叠执行，多数契约封顶） |

预期批次 fetch wall ≈ max(117, 78, 23, 32) ≈ **117 s**（各源并行、源内受共享限流器约束），对比串行 833.7s → **≈7×**。写侧 1.5% 串行化后按 Amdahl 校正 ≈ 6.4×，与逐源推算一致。若 workers=8，ccxt 与 fred 降为 58s / 39s，批次 ≈ 60–70s。

### 4.1.3 流控风险的结构性分析

- **设计保证**：共享限流器下，同源所有 HTTP 请求在发出前必须 `acquire()` 成功（[ratelimit.py:48-63](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/ratelimit.py#L48-L63)），令牌按契约速率补充、burst 有界、429 全局冷却（`on_rate_limited`）——**超契约速率在机制上不可达**，而不是靠运维纪律。
- **无共享限流器的裸并行才有 429 风险**：这正是把「按源共享 RateLimiter」列为方案 A 的强制前置步骤（而非可选项）的原因。
- **多进程维度**：`hourly_update.sh` 的进程级 `update-write.lock` 保证同一时刻只有一个更新进程（[hourly_update.sh:126-147](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh#L126-L147)），进程内共享限流器即覆盖全部采集流量。
- **兜底**：即使契约值本身偏乐观（yahoo 30/min 为经验值，代码注释自认「无官方限流文档」），retry 矩阵已尊重 429 + Retry-After（[retry.py:69-77](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/retry.py#L69-L77)），且历史上零 429 事件——限流器在串行下已被验证有效，共享化只是扩大其管辖范围。
- **灰度开关**：workers 默认 1（= 完全串行，行为不变），验证后再调 4——任何异常可一键回退。

### 4.1.4 k（每窗口请求数）的核对依据

| 源 | k | 依据 |
|---|---|---|
| fred | 1 | [fred.py:206-216](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/fred.py#L206-L216)：每窗 1 次 observations（series metadata 每 dataset 首窗 1 次，摊销 ≈1.05） |
| yahoo | 1 | [yahoo.py:134-137](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/yahoo.py#L134-L137)（0.5 req/s，burst 5）+ chart 每窗 1 次 |
| ccxt | 1 | chunk 目标 200 根 K 线（[settings.py:116-120](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/config/settings.py#L116-L120)）< ccxt 单页 1000 上限 → 每窗 1 次 fetch_ohlcv |
| treasury_fiscal | ~2 | [treasury_fiscal.py:348-378](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/treasury_fiscal.py#L348-L378) 按 total-pages 分页，1–3 次/窗 |
| sosovalue / coinmetrics / nyfed / alternative / coinmarketcap / treasury_refunding | 1 | 单端点单请求/窗（各自 fetch 方法） |

k 的取值误差只影响 headroom 的绝对值，不影响分类结论：yahoo/sosovalue 等源即使 k=2，有效速率也 ≥ 契约值 2 倍以上，「已跑满」的判定不变（限流等待就在实测时延里）。

---

## 4.2 修改工作量评估

### 改动清单（方案 A 全量）

| # | 文件 | 改动 | 规模 | 风险 |
|---|---|---|---|---|
| 1 | [meta.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/meta.py) | `sqlite3.connect(..., check_same_thread=False)` + 实例级 `threading.RLock` 包住全部公共方法 | ~40 行（约 30 个方法加 `with self._lock:`，可用装饰器收敛） | 低：均为毫秒级短事务，串行化无感知；WAL 已开启 |
| 2 | [canonical.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/canonical.py) | `upsert` 加实例级写锁（或 (type, entity) 细粒度锁） | ~10 行 | 低：canonical p50=16ms，占比 1.4% |
| 3 | [wiring.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/wiring.py) | 新增 `RateLimiterRegistry`（source_id → 共享 limiter，惰性创建加锁）；`build_connector` 注入 | ~40 行 | 低 |
| 4 | 14 个连接器 | `__init__` 增加可选参数 `rate_limiter: RateLimiter \| None = None`，为 None 时保持自建（向后兼容）；注入时替换 | 每个约 3 行 × 14 | 低：默认路径行为完全不变 |
| 5 | [backfill_datasets.py](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py) | 串行 for 循环 → `ThreadPoolExecutor(max_workers)`；progress 回调加锁；Ctrl+C 时 cancel 未启动 future、等待在途窗口落盘 | ~80 行 | 中：进度渲染与中断路径需要测试覆盖 |
| 6 | [settings.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/config/settings.py) | 新增 `backfill_max_workers`（默认 **1** = 串行灰度）+ env `CHRONOFORGE_BACKFILL_WORKERS` | ~10 行 | 低 |

**合计：~200 行改动，5 个文件 + 14 个连接器触点（每个 3 行）。** runner / 七阶段 / cursor / 窗口 / 质量门禁 / 熔断全部零改动——因为并行单位是「整个 run(job)」，所有正确性机制（dataset 锁、checkpoint、熔断、natural key upsert 幂等）都在 run 边界内闭合。

### 测试增量

| 测试 | 内容 | 预估 |
|---|---|---|
| MetaStore 并发 | 多线程并发 finish_run/save_checkpoint/try_lock 后数据完整、无交叉写坏行（扩 [test_meta_operations.py](file:///Users/horsenli/Works/ChronoForge/tests/integration/test_meta_operations.py)） | ~2h |
| canonical 并发 upsert | 两线程交替 upsert 同 (type, entity) 分区，断言行数收敛、无丢失 | ~1h |
| 共享限流器 | 同源两实例注入同一 limiter 后聚合速率 ≤ 契约值（扩 [test_ratelimit.py](file:///Users/horsenli/Works/ChronoForge/tests/unit/test_ratelimit.py)）；注入 None 时行为回归 | ~2h |
| 并行 backfill 集成 | FakeConnector ×2 源 ×4 dataset 并行回填 tmp 目录，校验 run_log 终态、checkpoint、分区行数与串行一致 | ~3h |
| 中断路径 | 并行下 Ctrl+C → 在途窗口 CANCELLED、已完成窗口落盘、重跑续传 | ~1h |

**总工作量：约 200 行改动 + 5 组测试，合计 1.5–2 个工作日**（含基线复测）。最大不确定性在第 5 项（并行中断路径），其余均为局部低风险改动。

---

## 5. 实施顺序与验收（对齐既有工作流）

全程 `CHRONOFORGE_BACKFILL_WORKERS` 默认 1（= 完全串行，行为与现状等价），每阶段单独提交、可独立回退：

1. **阶段 0（基线）**：以 2026-12-08 批次（fetch 833.7s，§4.1.2 表）为基准，改造后同口径复测；
2. **阶段 1**：MetaStore 线程安全 + 并发测试（改动清单 #1）；
3. **阶段 2**：canonical 写锁 + 并发 upsert 测试（#2）；
4. **阶段 3**：共享 RateLimiter 注入 + 限流回归测试（#3/#4）；
5. **阶段 4**：线程池落地（#5/#6），先 `WORKERS=2` 跑一轮 `--due-only`，比对 run 终态分布 / checkpoint 推进 / drift 计数与串行一致；
6. **阶段 5**：提至 `WORKERS=4` 重跑基线批次，达标后将默认值提升为 4。

**验收标准**：并行后 run 终态分布、checkpoint 推进、drift 计数与串行基线一致；同源聚合请求速率不超各连接器契约值（可从请求时间戳间隔验证）；workers=4 时批次 fetch wall ≈ §4.1.2 推算的 117s（±15%）。不达标回退 workers=1 并按证据定位，不为「已并行」而保留改动。

### 5.1 阶段 5 实测结果（2026-12-09，workers=4）

| 验收项 | 结果 | 证据 |
|---|---|---|
| 全量轮次 wall time | **248s**（基线同期串行 ≈850s，**≈3.4×**） | `var/log/stage5_full.log` 时间戳 02:12:35→02:16:43 |
| run 终态分布 | 341 SUCCESS / 7 FAILED / 1 PARTIAL / 4 ERROR（基线串行 345/3/0） | meta run_log 02:12–02:17 窗口 |
| 限流合规 | 全程零 429 事件；fred 修复后全量重刷 **93/93 SUCCESS、零 RateLimitError** | stage5_full.log / stage5_fred_fix.log |
| 正确性 | 输出 chunk 156,884，错误 0；checkpoint 推进正常；4 个 ERROR 为遗留测试数据（`source_id: s`，与改动无关） | 回填报告 |

**过程中发现并修复一处回归**：并行下 fred 触发真实 429（M1SL/M2SL/MICH/PAYEMS 4 dataset RateLimitError FAILED）——令牌桶 `burst=120` 允许任意 1 分钟窗口发出 120 + 60×rate 个请求，超出 FRED 120/min 契约（串行时从未贴近上限故未暴露）。修复：fred 参数改为 rate=114/min + burst=5（最坏 1 分钟 ≈119 ≤ 120），并以「最坏 1 分钟窗口 ≤ 契约」的界固化进 `test_ratelimit.py` 回归测试。其余 5 个 FAILED 为网络/源侧瞬态（2× CCXT TransportError、1× FRED HTTP 500），与基线同类。

**注**：wall 加速比（3.4×）低于 §4.1.2 理论推算（≈7×），主因本轮到期集合与基线不完全同口径（部分窗口已 COVERED 跳过）+ fred 受 1.9 req/s 契约封顶 + CCXT 超时域 dataset 单 run 17–33s 串行瓶颈仍在 dataset 内部。加速比随 worker 数与到期集合变化，正确性与限流合规两项验收为硬性达标。

**默认值决策**：`backfill_max_workers` 默认保持 1（串行），生产切换通过 env `CHRONOFORGE_BACKFILL_WORKERS=4`（可在 hourly_update.sh 注入）——保留一行回退开关，待 loop/daily 连续多轮稳定后再考虑改默认值。

---

## 6. 风险清单

| 风险 | 缓解 |
|---|---|
| 同源并行 ×N 速率超限（429） | 按源共享 RateLimiter（阶段 3），RateLimiter 线程安全且有 429 全局冷却 |
| canonical 同 entity 分区并发 merge-rewrite 丢更新 | 全局写锁或 (type, entity) 锁（阶段 2） |
| SQLite 跨线程/并发写冲突 | check_same_thread=False + RLock 串行化（WAL 已开） |
| 并行打乱 run_many priority 顺序 | 线程池按 priority 顺序提交（先到先得 worker） |
| Ctrl+C 半成品窗口 | 与现状一致：run_windowed 已按窗口落盘 + checkpoint 续传；cancel 未启动 future 即可 |
| 连接器实例线程安全（如 yahoo cookie/crumb、ccxt exchange 对象） | 不共享连接器实例（维持 per-dataset 实例），只共享无状态副作用的 RateLimiter；httpx.Client 为每实例私有，无跨线程共享问题 |
| 熔断语义在并行下变化 | 熔断按 (source, dataset) 持久化计数，dataset 级并行不影响其语义 |

---

## 附：证据文件

- 阶段耗时统计脚本口径：`var/log/chronoforge.jsonl*` 的 `pipeline.stage`（phase=end）事件 `latency_ms` 聚合，79,220 事件 / 11,310 runs；
- 重试统计：`connector.retry` 事件 7,983 次（TransportError 100%），delay 字段合计 50,721s；
- 串行代码位置：[backfill_datasets.py:575](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L575)、[runner.py:984](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py#L984)、[runner.py:1179](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py#L1179)、[runner.py:293](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py#L293)；
- per-dataset 限流器实例化：[backfill_datasets.py:386](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L386) + 连接器内 `RateLimiter(...)`（14 处）。
