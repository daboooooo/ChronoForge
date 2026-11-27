# D01 — 项目结构与公共约定

| 项 | 值 |
|---|---|
| 文档类型 | 设计（D01，结构与公共约定基线） |
| 状态 | 生效（§1 目录树、§2 依赖、§4 全局约定已按实现校准） |
| 依据 | src/chronoforge/ 与 src/kline_analysis/ 文件实况、pyproject.toml、chronoforge/exceptions.py |
| 最后核对 | 2026-11-27（对照 HEAD=410d3a8；台账 C1） |

依据：架构 01/02/06。本文档定义包结构、依赖清单、公共类型与错误层级，是所有模块实施的基线。

## 1. 目录结构

```
ChronoForge/
├── pyproject.toml             # 包含 chronoforge + kline_analysis 双包
├── .env.example
├── .importlinter              # 与 09-testing-plan.md §2 一致（wiring/report 已入 layers）
├── src/chronoforge/
│   ├── __init__.py            # __version__
│   ├── wiring.py              # 顶层组合根：build_connector/build_runner（原 cli/_wiring.py）
│   ├── exceptions.py          # 错误层级真身（§3；connectors/errors.py 为兼容 re-export，审计 SR-05）
│   ├── logging.py             # structlog + EVENT_VOCABULARY（见 D08 §3）
│   ├── timeutil.py            # UTC naive 时间工具
│   ├── ui.py                  # 终端渲染（rich 封装）
│   ├── models/                # Canonical Schema（零业务依赖）
│   │   ├── base.py            # BaseRecord / provenance / 枚举
│   │   ├── enums.py           # CanonicalType / QualityStatus
│   │   ├── identity.py        # natural_key / REVISION_TYPES / 三级 ID（冻结契约真身）
│   │   ├── quality.py         # QualityReport / QualityFinding 载体
│   │   ├── market.py          # TICKER/TRADE/OHLCV/ORDERBOOK/FUNDING/OI + Interval
│   │   ├── derivatives.py     # OPTION/IV/GREEKS/LIQUIDATION_*
│   │   ├── macro.py           # NUMBER/FLOW/MACRO_EVENT
│   │   ├── treasury.py        # TREASURY_* 5 类型（TGA 契约变更）
│   │   ├── fundamental.py     # FUNDAMENTAL/FILING/DOCUMENT
│   │   ├── positioning.py     # POSITION/POSITION_AGGREGATE
│   │   ├── prediction.py      # PREDICTION_MARKET/PREDICTION_PRICE
│   │   ├── text.py            # TEXT_MESSAGE/TEXT_EVENT
│   │   ├── reference.py       # ENTITY/INSTRUMENT + parse_binance/deribit/yahoo
│   │   └── derived.py         # DERIVED/FEATURE
│   ├── config/
│   │   ├── settings.py        # Settings（见 D08）
│   │   └── update_schedule.py # Treasury 发布日历（release_time ESTIMATED 依据）
│   ├── connectors/            # 14 源（DEFAULT_SOURCES）+ 基础设施
│   │   ├── base.py            # DataConnector 协议 / RawBatch / FetchRequest
│   │   ├── ratelimit.py       # 令牌桶限流器
│   │   ├── retry.py           # 重试/退避实现
│   │   ├── errors.py          # 兼容 re-export（真身顶层 exceptions.py）
│   │   ├── normalize_stats.py # note_skip 行级跳过计数 + LEGIT_SKIP_REASONS（D06 §3）
│   │   ├── binance_spot.py / binance_futures.py / deribit.py / ccxt_bridge.py
│   │   ├── yahoo.py / fred.py / sec_edgar.py / sosovalue.py
│   │   ├── alternative.py / coinmetrics.py / coinmarketcap.py
│   │   ├── treasury_fiscal.py / treasury_refunding.py / nyfed.py
│   ├── storage/
│   │   ├── base.py            # CanonicalStore 协议 / UpsertStats / DriftFinding
│   │   ├── raw.py             # JSONL 分区写
│   │   ├── canonical.py       # Parquet + merge-rewrite
│   │   ├── meta.py            # MetaStore 具体类（SQLite，含迁移/锁/checkpoint/熔断）
│   │   ├── consistency.py     # cleanup_orphans / release_stale_locks 协同（审计 M2）
│   │   ├── migrations/        # 0001_init … 0006_config_hash_v2
│   │   └── views.py           # DuckDB 视图注册
│   ├── quality/
│   │   ├── rules.py           # 规则引擎（Q-xx-nnn，22 条，见 D06）
│   │   ├── report.py          # QualityReport
│   │   ├── continuity.py      # continuity_model gap 判定
│   │   └── calendar.py        # 配置化 NYSE 假日表
│   ├── registry/
│   │   └── service.py         # DEFAULT_SOURCES 14 条 / bootstrap_defaults
│   ├── pipeline/
│   │   ├── runner.py          # PipelineRunner / 七阶段编排
│   │   ├── state.py           # RunStatus 状态机
│   │   ├── replay.py          # canonical 重放；derived 层 NotImplementedError
│   │   ├── windows.py         # 窗口/overlap 语义表（WINDOW_CONFIG，D05 §5.2）
│   │   └── cursor.py          # cursor 推进/回退防护
│   ├── features/
│   │   ├── engine.py          # FeatureEngine 协议 + FeatureRegistry
│   │   └── builtin.py         # 5 个内置特征（D07 §2）
│   ├── research/
│   │   ├── query.py           # DuckDBQueryService
│   │   └── snapshot.py        # ResearchSnapshot
│   ├── report/                # 每日流动性简报（events/facts/metrics/render/pipeline… 15 模块）
│   ├── security/
│   │   ├── redact.py          # REDACT_KEYS + redact()（D08 §4）
│   │   └── secret.py          # SecretStr 辅助
│   └── cli/
│       ├── main.py            # typer app
│       ├── pipeline_cmd.py / dataset_cmd.py / query_cmd.py
│       ├── quality_cmd.py / registry_cmd.py / research_cmd.py
├── src/kline_analysis/        # 独立技术分析包（analyzer/indicators/patterns/signals/structure；
│                              # 依赖单向 chronoforge → kline_analysis，.importlinter 第三契约）
├── tests/
│   ├── unit/  ├── integration/  ├── quality/  ├── e2e/  ├── architecture/
│   └── fixtures/{source}/{endpoint}/*.json
├── data/   # 运行时生成（raw/canonical/derived/features），.gitignore
└── meta/chronoforge.db        # 运行时生成，.gitignore
```

> 设计期原树中 `storage/derived.py` 与 `storage/base.py::DerivedStore` 协议未实现——派生数据存储由 `scripts/tga_store.py::DerivedStore` 与 `scripts/reserve_forecast.py` 承载（`data/derived/`）；`models/quality.py`、`connectors/retry.py`、`quality/{continuity,calendar}.py`、`pipeline/{cursor,windows}.py`、顶层 `report/`、`security/` 为原树未列出的实际增量。

## 2. 依赖清单（pyproject.toml，对应架构 06 决策表）

| 依赖 | 版本约束 | 用途 |
|---|---|---|
| python | >=3.12 | D1 |
| pydantic | ^2.x | Canonical Schema（D4） |
| pydantic-settings | ^2.x | 配置（D4/约束 §25） |
| duckdb | ^1.x | OLAP 查询（D2） |
| pyarrow | ^17+ | Parquet 读写 |
| httpx | ^0.27+ | HTTP client（D5） |
| ccxt | ^4.x | 交易所抽象层（D6） |
| typer | ^0.12+ | CLI（D7） |
| pandas / polars | 两者均锁版本 | 研究 / 批量（约束 §35） |
| structlog | ^24+ | 结构化日志（实施基线，如冲突改 stdlib JSON） |
| rich | ^15 | 终端渲染（日志/表格/进度统一入口） |
| matplotlib | >=3.8 | 研究绘图（scripts/ 可视化脚本） |
| pyyaml | ^6 | TGA taxonomy/calendar/scenarios YAML 配置 |
| numpy / scipy | >=1.24 / >=1.10 | kline_analysis 数值计算与拟合优化 |
| playwright | >=1.65 | treasury_refunding HTML/PDF 采集辅助 |

dev 组：pytest、pytest-cov、hypothesis（D09 TC-PROP）、import-linter、ruff、mypy、pip-audit。可选组 `kline-accel`（numba JIT，缺省回退纯 Python）。锁定 lock file（uv）。

> 依赖锁定的权威出处：`pyproject.toml`（约束注释直接引用本文档 §2）。新增行与原表 ^ 区间为实际约束（如 `pydantic>=2.7,<3`）。

## 3. 公共类型与错误层级

```python
# chronoforge/exceptions.py —— 架构 08 §1 的错误分类，全部继承 ChronoForgeError
# （审计 SR-05：真身上移至顶层 exceptions.py 零依赖模块；connectors/errors.py
#   为兼容 re-export 壳，另提供 map_http_status。下列类名与层级不变。）
class ChronoForgeError(Exception): ...
class TransportError(ChronoForgeError): ...      # 重试
class RateLimitError(TransportError): ...        # 重试 + 退避尊重 Retry-After
class AuthError(ChronoForgeError): ...           # 不重试，run FAILED
class ProviderError(ChronoForgeError): ...       # 4xx，不重试
class SchemaError(ChronoForgeError): ...         # 不重试，dataset 熔断
class QualityError(ChronoForgeError): ...        # 由配置决定阻断/放行
class StorageError(ChronoForgeError): ...
class ConfigError(ChronoForgeError): ...         # 启动 fail fast
```

- 错误必须携带 `context: dict`（source/dataset/endpoint/status），禁止裸 raise 字符串
- 捕获规则：仅 pipeline 顶层捕获并归类入 run_log；模块内只抛出，不吞（禁 `except: pass`）

## 4. 运行时全局约定

- **时区**：所有 `datetime` 存储为 UTC naive（Parquet `timestamp[us]`）；API 交互层负责 tz 转换；`ingest_time = datetime.now(UTC).replace(tzinfo=None)`
- **ID 规则**（2026-11-27 按实现校准）：`run_id` = `uuid4().hex` 全 32 位（`storage/meta.py#L233`，`try_lock_dataset` 生成）；`ingest_batch_id` 与 `run_id` 同值（meta.py#L276）；replay **不带** `R` 前缀——D05 §4 原"前缀 R"要求已裁决为偏差 DEVIATION-1（run_id 由锁行内部生成、无注入点，`pipeline/replay.py#L10-L12`）；研究快照 `snapshot_id` = `uuid4().hex[:12]`（research/snapshot.py#L247）；`schema_version` 语义化 `MAJOR.MINOR`（breaking.additive）
- **路径解析**：全部经 `Settings.data_dir/meta_dir`，禁止模块内硬编码路径
- **日志**：全部经 `chronoforge.logging.get_logger()`；结构化 JSON；redaction 规则见 D08 §4

## 5. 实施顺序（依赖序）

models → config/logging → storage(raw→meta→canonical→views) → connectors(base→各源) → quality → registry → pipeline → features → research → cli。每层完成即补 architecture test。
