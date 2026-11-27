# D08 — CLI、配置与安全实施设计

| 项 | 值 |
|---|---|
| 文档类型 | 设计（D08，Settings/CLI/日志冻结契约） |
| 状态 | 生效（§1 字段表已补全至 settings.py 实况；§2 补 circuit-reset；§3/§4 已按实现校准） |
| 依据 | config/settings.py#L393-L421、cli/main.py#L1-L54、logging.py#L47-L91、security/redact.py#L19-L39 |
| 最后核对 | 2026-11-27（对照 HEAD=410d3a8；env 全量映射见 docs/事实基准.md §9） |

依据：架构 02/09、06。本文档定义 Settings 全字段、CLI 命令树、日志脱敏实现。

## 1. Settings（config/settings.py，pydantic-settings）

| 字段 | env | 类型 | 默认 | 说明 |
|---|---|---|---|---|
| env | CHRONOFORGE_ENV | Literal[default,development,test,production] | default | 多环境（约束 §25） |
| data_dir | CHRONOFORGE_DATA_DIR | Path | ./data | |
| meta_dir | CHRONOFORGE_META_DIR | Path | ./meta | SQLite 所在 |
| log_level | CHRONOFORGE_LOG_LEVEL | str | INFO | |
| log_format | CHRONOFORGE_LOG_FORMAT | str | auto | sink profile（auto/rich/json/test） |
| log_file | CHRONOFORGE_LOG_FILE | Path \| None | None | 可选 RotatingFileHandler（10MB×5） |
| http_timeout_s | CHRONOFORGE_HTTP_TIMEOUT | float | 30 | |
| circuit_cooldown_s | CHRONOFORGE_CIRCUIT_COOLDOWN_S | float | 1800 | 熔断冷却期（D05 §3、settings.py#L81-L88） |
| retry_max | CHRONOFORGE_RETRY_MAX | int | 5 | |
| quality_block_on | CHRONOFORGE_QUALITY_BLOCK | list[str] | [Q-SCHEMA-001,Q-PROV-001] | D06 §3 |
| normalize_error_threshold | CHRONOFORGE_NORMALIZE_ERROR_THRESHOLD | float | 0.10 | D05 |
| normalize_drop_threshold | CHRONOFORGE_NORMALIZE_DROP_THRESHOLD | float | 0.50 | 审计 A-8（行级丢弃率；无 DB 迁移） |
| normalize_drop_min_units | CHRONOFORGE_NORMALIZE_DROP_MIN_UNITS | int | 10 | 丢弃率门禁最小样本量（小样本退化为留痕不判失败） |
| query_max_rows | CHRONOFORGE_QUERY_MAX_ROWS | int | 200000 | DEFAULT_QUERY_MAX_ROWS（D07 §1 规则 7） |
| ohlcv_chunk_bars | CHRONOFORGE_OHLCV_CHUNK_BARS | int | 200 | OHLCV chunk 大小 |
| version | CHRONOFORGE_VERSION | str | 0.1.0 | |
| fred_api_key | FRED_API_KEY | SecretStr | — | 缺失且启用 FRED → ConfigError 启动失败 |
| fred_revision_window_days | FRED_REVISION_WINDOW_DAYS | int | 60 | 审计 M7：修订回补 realtime 窗口（天）；0 = 全 vintage 历史 |
| sec_contact_email | CHRONOFORGE_SEC_CONTACT | SecretStr | — | SEC User-Agent 必填（D04 §4.7） |
| ccxt_binance_api_key / _secret | CCXT_BINANCE_API_KEY / _SECRET | SecretStr | — | CCXT Bridge 凭证 |
| ccxt_okx_api_key / _secret / _passphrase | CCXT_OKX_* | SecretStr | — | CCXT Bridge 凭证 |
| sosovalue_api_key | SOSOVALUE_API_KEY | SecretStr | — | 缺失且启用 SoSoValue → ConfigError |
| coinmetrics_api_key | COINMETRICS_API_KEY | SecretStr | — | 可选（付费层） |
| rate_overrides__ | CHRONOFORGE_RATE_OVERRIDES | dict | {} | 测试注入；JSON 字符串经 `_read_env_fields` 特殊解析（settings.py#L429-L435） |

> 权威清单 = `_read_env_fields` 的 env_mapping（settings.py#L393-L421，2026-11-27 全量比对一致，台账 A1）；完整映射亦见 docs/事实基准.md §9。原表 `rate_overrides_json`/EmailStr 记法已按实现更正（字段名 `rate_overrides__`，sec_contact_email 为 SecretStr）。

- `.env.example`：上表全部 env 名 + 注释（无值）；`.env` 在 `.gitignore`
- 加载顺序：defaults ← `.env` ← 环境变量；`Settings.load()` 单入口，模块间显式传递（架构 02）
- **配置四分类（最终审计 §30，不得混淆机制）**：
  - **Static**（随代码版本走）：.importlinter、pyproject、错误映射表、D05 §5.2 语义表、词表 D08 §3
  - **Runtime**（Settings/env）：上表除 Secret 外全部——可按环境覆盖，不入库
  - **Secret**：`fred_api_key`（SecretStr，仅 env/.env，永不落盘/入库/入日志）
  - **State**（运行时状态，禁入 Settings）：checkpoints/run_log/quality_flags/dataset_registry（SQLite）；raw/canonical/derived（文件系统）——用 MetaStore/Store API 管理，与配置机制物理隔离
- test 环境强制 `data_dir/meta_dir` 指向 tmp_path（conftest fixture `settings`）

## 2. CLI 命令树（cli/main.py，typer）

```
chronoforge
├── pipeline run --dataset DS [--start --end --mode incremental|backfill] [--all-due] [--dry-run]
├── pipeline replay --layer canonical|derived --dataset DS
├── pipeline status [--dataset DS] [--last N]         # 读 run_log
├── pipeline circuit-reset --dataset DS               # 手动复位熔断（D05 §3）
├── registry sync                                     # bootstrap_defaults（D04 §5）
├── registry list-sources / list-datasets
├── dataset add --source S --type T --params JSON     # 写 dataset_registry
├── query --dataset DS [--start --end --asof] [--filters JSON] [--json|--csv]
├── quality report [--dataset DS]                     # D06 §4
└── research reproduce --snapshot ID
```

约束执行：cli 层零业务逻辑（参数解析→service 调用→渲染，架构 02 规则 3）；`--dry-run` 输出将执行的 dataset 与 cursor 不落盘；`--json` 输出结构 = QueryResult 字段直序列化（D07 §4）。

## 3. 日志（logging.py）

- structlog：JSON lines → stderr；run_id/dataset 贯穿 contextvar
- 级别：INFO=阶段/重试/锁；WARNING=质量 finding、429；ERROR=终态失败
- 事件名受控词表：唯一权威 = `logging.py::EVENT_VOCABULARY`（#L47-L91，30 条，含 pipeline.*/connector.*/report.*/storage.*/research.*/replay.*/run.finish/treasury_fiscal.* 各域；新事件名必须先入词表，architecture test 校验"词表 == 代码实际事件名集合"）。原列 5 条规范名中 `storage.upsert` / `quality.finding` 未落地（CLI-001 偏差登记，Deferred）；`run.finish` 已落地。

## 4. 脱敏（架构 09 §3 实现）

- 真身：`security/redact.py::REDACT_KEYS`（#L19-L39，frozenset 19 键，**case-insensitive**）——原 8 键为其子集，实际另有 `sosovalue_api_key/secret/secret_key/password/passphrase/access_token/refresh_token/bearer/signature/private_key/secretstr`

```python
REDACT_KEYS = {"authorization", "api_key", "apikey", "token", "cookie", "set-cookie",
               "x-api-key", "fred_api_key", ...}   # 完整 19 键见 security/redact.py#L19-L39
def redact(obj: Any) -> Any:    # 递归 dict/list；命中键→"***"；URL query 参数同规则掩码
```

- structlog processor 链末位 `redact_processor`；异常链 format 前 redact
- 测试断言：构造含 key 的 context/异常 → 序列化输出无明文（D09 TC-SEC-001/002）

## 5. 凭证与网络边界（架构 09 §2 落地）

- SecretStr 全程不进日志/repr；httpx client 由各连接器按 Settings 自行构造（统一 timeout/User-Agent/proxy 语义见 D04 §4 各源规格；原设计 `connectors.base.make_client(settings)` 统一工厂未实现，2026-11-27 核对无此符号）
- 仅公开行情端点；任何写入类 API 调用代码禁止合入（code review checklist + grep CI：`POST|PUT|DELETE` 于 connector 目录 → 除 Deribit public JSON-RPC POST 外需白名单）

## 6. 测试依据（D09 TC-X 组）

- Settings 加载优先级矩阵（.env < 环境变量）；FRED 启用无 key → ConfigError
- 每个命令：参数→服务调用映射（mock service 断言调用参数）；--json 输出 schema 快照
- redact 单测 + 集成（触发 401 响应日志）
