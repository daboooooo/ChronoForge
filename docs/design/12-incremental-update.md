# D12 — 增量更新与 Freshness 判定设计

| 项 | 值 |
|---|---|
| 文档类型 | 设计（D12，增量更新判定契约，指导代码修改与验证） |
| 状态 | 已实施（变更 1-6 落地，变更 7 MPQMonitor 接入后置；§8 默认决策按缺省方案执行） |
| 依据 | pipeline/windows.py（WINDOW_CONFIG / plan_chunks）、pipeline/runner.py（FetchStage）、storage/meta.py（checkpoint）、connectors/ccxt_bridge.py / yahoo.py / deribit.py / binance_spot.py（未收盘判定）、timeutil.py |
| 适用范围 | ChronoForge 与 MPQMonitor 共用的获取/更新规则（OHLCV/klines 为主，时间序列类见 §8.3） |
| 最后核对 | 2026-12-24 |

## 1. 目标

每个 (symbol, timeframe) 在每轮更新执行时，按以下契约决定**是否下载、从哪下载、如何覆盖**：

1. **更新判定**：先用本地已存储数据的最后时间戳判断是否可能产生新数据；不可能则**跳过下载**，直接判定下一个 symbol（不发任何源侧请求）。
2. **三周期回看**：需要更新时，下载起点向回多取 **3 根本 timeframe 的 bar**，连同新 bar 一起重下。
3. **对比覆盖**：重下的 bar 按 natural key（symbol + timeframe + open_time）upsert 覆盖本地值，捕获「刚收盘 bar 的定稿值」与「源侧对最近几根的修正」。

规则 2 与 3 配套：正因为多下 3 根，覆盖才有意义——只下新 bar 的话，上一轮未收盘/刚收盘 bar 的修正值会永久丢失。

## 2. 术语与形式化

对每个 (symbol, timeframe)，全链路 UTC naive（D04 §1 约定，经 timeutil 换算）：

| 记号 | 定义 | 来源 |
|---|---|---|
| `T` | 单根 bar 秒数，由 `interval` 字符串解析（1m→60 … 1w→604800） | dataset 注册参数 `params.interval` |
| `O` | 本地最后一根 bar 的 open_time = `max(open_time)` | 本地存储（canonical parquet / DuckDB） |
| `C` | 推算 close_time = `O + T` | **推算，不读源侧字段**（§4） |
| `now` | 本次执行时刻 | `timeutil.utcnow_naive()` |

### 判定规则

```text
对每个 symbol：
    O = 本地 max(open_time)
    T = interval_to_seconds(params.interval)
    C = O + T

    if O is None:            → 全量 backfill（首次）
    elif C + T > now:        → SKIP：最后一根收盘 bar 之后尚无新 bar 收盘
    else:                    → FETCH(symbol, start = C − 3T, end = now)
                               按 natural key upsert 覆盖
```

判定依据：bar 按 `open_time + T` 收盘。本地最后一根已收盘（normalize 跳过未收盘 bar，前提见 §4.3），其收盘时刻 `C ≤ now`；下一根新 bar 在 `C + T` 收盘。故 `C + T > now` 时**到判定时刻为止没有新 bar 收盘**，跳过不会漏数据——即使判定后毫秒级跨过收盘边界，该 bar 也只会推迟一轮被抓，不会丢。

## 3. 现状对照与缺口

| 本设计要求 | 现状 | 缺口 |
|---|---|---|
| 回看 3 根本 timeframe 的 bar | `WINDOW_CONFIG` 固定秒数 `overlap_seconds`，klines 一律 3600s（windows.py#L120-L199） | **非 bar 数语义**：1m 回看 60 根（过度）；**1d/4h 回看不足一根 bar**（3600s < 86400s），最近收盘 bar 的修正抓不全 |
| skip 判定（规则 1） | `plan_chunks` 中 `start = cursor − overlap`，overlap > 0 时 `start < now` 恒成立（windows.py#L368-L398）→ 每次 run 每个 symbol 必发请求 | **无 freshness 前置判定**，1d/周线类 symbol 每小时也空拉一遍 |
| 统一的 close_time 推算 | 未收盘判定散落在 ccxt_bridge.py#L797-L807、yahoo.py#L533-L544、deribit.py#L670-L677 各自实现；binance_spot/futures 用 REST 响应第 6 列 closeTime（binance_spot.py#L242-L243、L446-L454） | 判定逻辑三处重复；interval→秒数表 `_INTERVAL_BAR_SECONDS` 仅覆盖 1h/4h/1d（windows.py#L214-L218） |
| natural key upsert 覆盖 | 已实现（CanonicalStage，D03 §3） | 无缺口，直接复用 |
| 未收盘 bar 跳过入库 | 已实现（normalize 显式跳过并留痕 `unclosed_bar`） | 无缺口，是 §2 skip 公式的前提 |

## 4. close_time 推算语义

### 4.1 推算而非读取

源侧通常不返回 close_time（Binance REST 例外）。统一按 `C = O + T` 推算：

- `O` 是源侧自己给的 open_time，即使 bar 网格不是 UTC epoch 对齐（Yahoo 日线按交易所本地日期、个别交易所边界不规则），**逐根 `open + T` 依然正确**——唯一前提是单根时长均匀，对 klines 恒成立。
- 不引入「bar 必须对齐 epoch 网格」的假设。

### 4.2 interval 解析通用化

新增唯一的 `interval_to_seconds(interval: str) -> int`（建议放 timeutil.py 或 pipeline 内新模块）：

- 正则解析 `数字 + 单位`：`s/m/h/d/w`（如 `1m→60`、`15m→900`、`4h→14400`、`1d→86400`、`1w→604800`）；非法值 `ValueError`。
- **三处共用同一函数**：连接器的未收盘判定、D12 freshness 判定、bar 数 overlap 计算。现有 `_INTERVAL_BAR_SECONDS`（仅 1h/4h/1d）保留作 chunk 放大档位或收敛到同一实现。

### 4.3 前提声明

skip 公式 `C + T > now → SKIP` 依赖**本地最后一根是已收盘 bar**（现状由 normalize 跳过未收盘 bar 保证）。代码中以注释/断言固化该前提：若将来改为「未收盘 bar 也入库」，`C` 成为进行中 bar 的 close（可 > now），skip 判定恒真而失效，届时须改为「最后一根已收盘 bar 的 close_time」。

## 5. 与 plan_chunks / 窗口机制的整合

- **回看窗口改为 bar 数语义**：klines 类数据集 `overlap` 表达为 `3 × T`（按 dataset 自身 interval 换算成秒），替代固定 3600s。非 bar 对齐类（fred/sec/nyfed 等发布滞后序列）维持现有秒数/全窗口配置不变（§8.3）。
- **skip 判定前置于 plan_chunks**：FetchStage 计算窗口前先做 freshness 判定；判定为 SKIP 的 dataset 本轮不产生 Chunk（记录 `skipped_fresh` 留痕，run_log 可观测），不推进也不回退 cursor。
- **cursor 语义不变**：`plan_chunks` 的 `start = cursor − overlap` 路径保留；D12 的 `C − 3T` 与 `overlap = 3T` 换算结果一致，两条路径收敛到同一起点。
- **interval 感知 chunk 放大不受影响**：`_effective_chunk_size`（windows.py#L309-L325）只改 chunk 拆分，不改窗口起点。

## 6. 变更清单（代码修改指引）

| # | 位置 | 变更 |
|---|---|---|
| 1 | timeutil.py（或新模块） | 新增 `interval_to_seconds()`，通用 `数字+单位` 解析 |
| 2 | pipeline/（新函数） | 新增 `needs_update(last_open_time, interval_seconds, now) -> bool` 与 `fetch_start(last_open_time, interval_seconds) -> datetime`（= O − 2T，即 C − 3T） |
| 3 | pipeline/windows.py | `WINDOW_CONFIG` klines 类 overlap 改为 bar 数语义（`3 bars`，经 interval 换算）；`get_config` 回退分支同步 |
| 4 | pipeline/runner.py FetchStage | plan_chunks 前接入 freshness 判定；SKIP → 不产 Chunk、留痕、不动 cursor |
| 5 | storage 读取路径 | 提供 `max(open_time)` 查询（canonical parquet / DuckDB），供 per-symbol 判定；O 从存储读，不从 cursor 推算 |
| 6 | connectors/ccxt_bridge.py、yahoo.py、deribit.py | 未收盘判定改用 `interval_to_seconds()` + `C = O + T` 共用实现（binance 系保留 REST closeTime 快路径，行为等价即可） |
| 7 | MPQMonitor | 同规则接入（共用 #1/#2 的实现或同构复制，约定见 §8.4） |

> 存储层不改：parquet 分区 schema 与 natural key upsert 均已满足，本设计只动「判定与窗口计算」层。

### 实施注记（2026-12-24）

- 变更 1 复用 `models/market.py::interval_seconds()`（三连接器未收盘判定已共用，windows.py 收敛后四处同函数），未新建模块。
- 变更 2 落在 `pipeline/windows.py`：`needs_update()` / `fetch_start()` / `overlap_bars()`。
- 变更 3 以哨兵值表达：`overlap_seconds: "3x_interval"`，`plan_chunks` 经 `params.interval` 换算；interval 缺失/非法回退固定 3600s（保持既有语义与测试）。
- 变更 4 落在 `FetchStage`：仅 incremental run + bar 数 overlap 类查询；registry 行提供 canonical_type/entity_id，SKIP 时 0 chunk、`warning_count + 1` 与结构化日志 `pipeline.skipped_fresh` 留痕、cursor 不动。
- 变更 5 落在 `storage/canonical.py::latest_open_time()`：扫 entity 分区只读时间列，interval 过滤支持同 entity 多 timeframe。
- 变更 6 由现状满足（连接器已用 `interval_seconds`，binance 系保留 REST closeTime 快路径）。变更 7（MPQMonitor）后置。
- 验证落点：`tests/unit/test_freshness.py`（IU-T01~05 + overlap 哨兵 + latest_open_time）、`tests/integration/test_incremental_update.py`（IU-I01~07）、IU-R01~04 由既有回归覆盖（test_windows/test_pipeline/连接器留痕用例）。

## 7. 验证方案（测试用例）

### 7.1 单元

| ID | 用例 | 断言 |
|---|---|---|
| IU-T01 | `interval_to_seconds` 全档位 | `1m→60, 5m→300, 15m→900, 1h→3600, 4h→14400, 1d→86400, 1w→604800` |
| IU-T02 | `interval_to_seconds` 非法输入 | `""`/`"abc"`/`"1x"` → ValueError |
| IU-T03 | needs_update 边界 | `C + T > now` → False（skip）；`C + T == now` → True（fetch，边界取 ≥）；`C + T < now` → True |
| IU-T04 | fetch_start | `O` 已知时恒等于 `C − 3T = O − 2T`（对 1m/1h/1d 各验一组） |
| IU-T05 | close 推算自洽性 | 非 epoch 对齐的 O（如 `2026-12-24 21:37:00`，4h）→ `C = O + 4h`，不做网格取整 |

### 7.2 集成

| ID | 场景 | 断言 |
|---|---|---|
| IU-I01 | 本地数据新鲜（`C + T > now`） | 该 symbol **0 次源侧请求**，cursor 不变，run_log 记 `skipped_fresh` |
| IU-I02 | 本地数据过期 | 请求窗口 `start == C − 3T`（对 1m/1d 两种 interval 各验） |
| IU-I03 | 修正覆盖 | fixture：最近 3 根中第 2 根源侧返回值被修正 → upsert 后 canonical 该行等于源侧新值；其余行不变 |
| IU-I04 | 刚收盘 bar 定稿 | 上一轮为未收盘被跳过的最后一根，本轮重下后以收盘值入库 |
| IU-I05 | 幂等重入 | IU-I03 场景连续执行两轮，第二轮 0 差异（upsert 幂等） |
| IU-I06 | 多 symbol 混合 | symbol A 新鲜、B 过期 → 仅 B 产生请求，A 留痕跳过 |
| IU-I07 | 首次（O 为 None） | 走全量 backfill 路径，不走 skip/fetch-start 逻辑 |

### 7.3 回归

| ID | 用例 | 断言 |
|---|---|---|
| IU-R01 | 区间拼接律 property test（D09 TC-PROP-002） | overlap 改 bar 数语义后仍成立 |
| IU-R02 | interval 感知 chunk 放大 | 1h/4h/1d chunk = 200 根 × 单根秒数，行为不变 |
| IU-R03 | 未收盘跳过留痕 | ccxt/yahoo/deribit 三个连接器 `unclosed_bar` 计数与改造前一致 |
| IU-R04 | 发布滞后类数据集 | fred/sec/nyfed/sosovalue 等 overlap 配置与窗口行为不变（不受 bar 数语义影响） |

## 8. 决策项（默认值已给出，待确认）

| # | 决策点 | 默认方案 | 备选 |
|---|---|---|---|
| 8.1 | 停牌/下架 symbol：`C + T < now` 恒成立，每轮空下 3 根 | **接受浪费**（3 根请求成本极低，不加退避状态机） | 连续 N 轮 0 新 bar 后拉长检查间隔 |
| 8.2 | 「对比覆盖」程度 | **无条件 upsert**（幂等，现状机制直接复用） | 逐值比对、有差异才写并留 revision 痕 |
| 8.3 | 发布滞后类时间序列（FRED/NY Fed/SoSoValue：时间戳新 ≠ 无新发布） | **不纳入 skip 公式**，维持全窗口 diff / 固定回看语义 | 按各源发布日程建 release schedule 后纳入 |
| 8.4 | bar 数 overlap 适用范围 | **仅 klines/OHLCV 类**；`WINDOW_CONFIG` overlap 对 klines 类支持 `N bars` 语义，非 bar 对齐类保留秒数/全窗口 | 全部数据集统一 N 周期 |

## 9. 不做的事

- 不改存储 schema（parquet 分区、natural key、upsert 均复用）。
- 不改 cursor/checkpoint 语义（D03 §1 推导规则不变）。
- 不改 chunk 拆分与放大档位逻辑。
- 不引入 guard 窗口（判定→请求间的毫秒级窗口漏抓的 bar 推迟一轮被抓，不丢数据；如需更干净的 skip 语义可后续加 `now + 60s` guard，非必需）。