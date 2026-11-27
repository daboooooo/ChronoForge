# ChronoForge 全面审计方案（架构 / 功能 / 性能）

| 项目 | 内容 |
|---|---|
| 方案日期 | 2026-11-27 |
| 审计对象 | `/Users/horsenli/Works/ChronoForge`（Python 3.12，uv + Pydantic v2 + DuckDB + Parquet + Polars） |
| 方案性质 | **审计执行方案**（非审计结论）；支撑后续分阶段审计任务 |
| 基线报告 | [docs/review/2026-11-07-full-audit.md](file:///Users/horsenli/Works/ChronoForge/docs/review/2026-11-07-full-audit.md)（判定 READY，遗留 12 条开放项） |
| 设计依据 | [docs/design/01-project-structure.md](file:///Users/horsenli/Works/ChronoForge/docs/design/01-project-structure.md) 至 [11-reserve-model.md](file:///Users/horsenli/Works/ChronoForge/docs/design/11-reserve-model.md)、[docs/ArchitectureConstraints.md](file:///Users/horsenli/Works/ChronoForge/docs/ArchitectureConstraints.md) |
| 严重度 / 门禁 | 沿用既有 C/H/M/L 四级与 G1–G7 门禁，新增性能门禁 GP |

---

## 1. 审计目标

1. **架构维度**：核验分层契约（import-linter 三条合同）在新增代码下是否仍然成立；评估模块内聚、边界清晰度、存储与数据模型设计的合理性；确认配置、安全、文档与代码的一致性。
2. **功能维度**：沿数据生命周期（采集 → 归一化 → 质量门禁 → 入库 → 查询/研究 → 报告）核验正确性；重点覆盖 2026-11-07 审计之后的未审计增量（报告链、FDAM、回测工具）；复核 PIT（point-in-time）不变量仍被强制执行。
3. **性能维度**：建立可复现的性能基线（backfill 吞吐、DuckDB 查询延迟、Parquet 布局效率、AsOfFrame 计算、报告/可视化导出耗时与内存）；识别性能瓶颈与退化风险。
4. **承接既有审计**：对 11-07 报告的 12 条开放项（H-N8、H-N9、M-N3–M-N7、5 条 L）逐一复核关闭状态，避免审计债务累积。
5. 输出可横向比较的结论：沿用既有严重度与门禁体系，使本次审计结果可与 11-05、11-07 两轮报告直接对照。

## 2. 项目基线画像（2026-11-27 实测）

### 2.1 代码规模

| 包 | 文件数 | 行数 | 说明 |
|---|---|---|---|
| `src/chronoforge/connectors` | 20 | 10,521 | 14 个数据源连接器 + 限流/重试/归一化统计基座 |
| `src/chronoforge/report` | 15 | 5,896 | 每日流动性报告链（11-07 后大幅增长） |
| `src/chronoforge/storage` | 12 | 3,767 | DuckDB + Parquet 存储层，6+ 迁移 |
| `src/chronoforge/pipeline` | 6 | 2,333 | runner / windows / cursor / state / replay |
| `src/chronoforge/models` | 15 | 2,189 | Pydantic v2 Canonical Schema |
| `src/chronoforge/quality` | 5 | 2,016 | 质量规则 / 连续性 / 日历 / 报告 |
| `src/chronoforge/cli` | 9 | 1,194 | Typer CLI（registry/dataset/pipeline/query/quality/research） |
| `src/chronoforge/research` | 3 | 866 | AsOfFrame 时点查询 |
| `src/chronoforge/features` | 3 | 700 | 特征引擎 |
| `src/chronoforge/{registry,report,config,security}` 等 | — | ~2,000 | 注册表、配置、密钥、脱敏 |
| `src/kline_analysis` | 67 | 13,098 | K 线技术分析独立包（单向依赖：chronoforge → kline_analysis） |
| **src 合计** | ~156 | **~44,500** | |
| tests | 154 | ~57,200 | 2,791 个测试函数，6 层（unit 53 / kline 63 / integration 30 / quality 4 / architecture 3 / e2e 1） |
| scripts | ~44 | — | 回测、注册、报告生成、调度（`hourly_update.sh`） |
| visualization | 8 | — | 本地可视化站点（`export_data.py` + 静态前端） |

### 2.2 数据资产规模

| 路径 | 体量 | 说明 |
|---|---|---|
| `data/raw` | 1.5 G | 原始 JSONL 落盘 |
| `data/canonical` | 432 M | Parquet canonical 数据集 |
| `data/derived` | 13 M | 派生数据集 |

### 2.3 既有审计脉络与未审计增量

- **既有审计体系**：G1 静态质量、G2 测试、G3 契约测试、G4 静默丢失、G5 约束核验、G6 版本库、G7 文档一致（定义见 11-07 报告 §1.5）。11-07 判定 READY，但明确"READY ≠ 无开放项"。
- **未审计增量**：11-07 之后累计 **70 个提交、226 个文件变更、+80,559 行插入**，主要包括：
  - `src/chronoforge/report/*`（facts / narrative / render / pipeline / freshness —— 统一报告链）
  - `scripts/generate_report.py`、`scripts/fdam_attention.py`、`scripts/generate_fdam_html.py`、`scripts/card_renderer.py`（FDAM 关注度链 B）
  - `tools/kline/run_backtest.py`、`tools/kline/run_replay_backtest.py`（新增回测工具）
  - `visualization/export_data.py`（+291 行改动）
  - `src/chronoforge/{logging,connectors/nyfed,quality/calendar,config/update_schedule}` 定向改动
- **审计历史教训**（11-07 报告核心发现，本方案必须针对性设防）：**新增代码没有接入既有门禁**（第 14 个连接器 nyfed 打穿了 C1/A-8/G3）。因此每个阶段的范围必须显式包含"上次审计后的新增文件"。

## 3. 审计总体框架

三个维度并非并列推进，而是按依赖顺序分四个阶段执行：**P0 基线核验 → P1 架构 → P2 功能 → P3 性能 → P4 汇总**。架构先行是因为功能与性能审计的取证方式（只读查询、测试执行）依赖架构结论所确认的边界与入口；性能压轴是因为它需要功能正确性作为前提（对错误结果的测速毫无意义）。

| 维度 | 核心问题 | 主要方法 |
|---|---|---|
| 架构 | 边界是否成立？职责是否清晰？设计是否被遵守？ | import-linter 实跑、依赖图分析、设计文档对照 |
| 功能 | 数据链路每一步是否正确？不变量是否被强制？ | 源码回读、契约/负向测试核验、只读数据复算 |
| 性能 | 吞吐 / 延迟 / 内存是否合理？瓶颈在哪？ | 基准测量、EXPLAIN ANALYZE、cProfile 采样 |

## 4. 分阶段路线图

```
P0 基线核验（0.5 天量级）
 ├─ 环境可复现、静态门禁绿、全量测试绿、git 状态干净
 └─ 输出：基线快照表（作为 P1–P3 的取证前提）
P1 架构审计（阶段交付 A1）
 ├─ 分层契约 / 模块边界 / 存储设计 / 配置安全 / 文档一致
 └─ 出口：架构问题清单（C/H/M/L 分级）
P2 功能审计（阶段交付 A2）
 ├─ 连接器 ×14 逐一、管线门禁、质量防线、PIT 不变量、报告链、测试有效性
 └─ 出口：功能问题清单 + 数据正确性复算证据
P3 性能审计（阶段交付 A3）
 ├─ 采集吞吐 / 存储查询 / AsOfFrame / 报告导出 / 内存
 └─ 出口：性能基线表 + 瓶颈清单
P4 汇总审计（最终交付）
  └─ 三维度合并 → 单一全面审计报告（沿用 11-07 报告格式，便于横向比较）
```

各阶段出口即下一阶段入口：P1 确认的模块边界清单用于圈定 P2 的逐文件范围；P2 确认的"正确路径"用于设计 P3 的基准场景。若上游阶段发现 CRITICAL 问题，先修复复核再进入下一阶段（与 11-07 报告"分批修复"惯例一致）。

---

## 5. Phase 0 — 基线核验

### 5.1 目标
确认审计起点是可复现、可判定的状态；锁定"已提交 vs 仅工作区"的边界（11-07 审计曾因 52 个未提交提交导致结论失真，H-N8）。

### 5.2 检查项

| # | 检查项 | 命令 / 方法 | 通过标准 |
|---|---|---|---|
| P0-1 | git 状态与推送状态 | `git status`、`git log origin/main..HEAD --oneline` | 工作区干净（或未提交改动显式清单化）；ahead/behind 记录在案 |
| P0-2 | 环境可复现 | `uv sync --frozen`；核对 `pyproject.toml` 与 `uv.lock` 一致 | 依赖安装无冲突 |
| P0-3 | 静态质量（G1） | `uv run ruff check src scripts`、`uv run mypy src` | 0 errors |
| P0-4 | 架构合同（G1 延伸） | `uv run lint-imports` | 三条合同全绿 |
| P0-5 | 全量测试（G2） | `uv run pytest -q`（smoke 默认跳过） | 全绿；数字与上次记录比对（上次 2111 passed，当前应有增量） |
| P0-6 | 依赖漏洞 | `uv run pip-audit` | 无 CRITICAL/HIGH 漏洞，或已有接受记录 |
| P0-7 | 未审计增量清单 | `git log --name-only 0f061a6..HEAD` 汇总 | 生成"自 11-07 以来的变更文件全集"，作为 P1/P2 重点范围 |

### 5.3 交付物
基线快照表（写入最终报告 §2），含：git SHA、测试通过数、静态检查结果、变更文件全集。

---

## 6. Phase 1 — 架构审计

### 6.1 分层与依赖契约

| # | 检查项 | 方法 | 关注点 |
|---|---|---|---|
| A1-1 | import-linter 三条合同实跑 | `uv run lint-imports` | layers 合同（cli→pipeline→features\|research→quality\|registry\|connectors\|storage→config→models）、research/features 禁入 connectors、kline_analysis 单向依赖 |
| A1-2 | 合同覆盖度 | 审查 `.importlinter` 是否覆盖新增顶层模块（`report`、`security`、`tools/`、`scripts/`） | **`report` 未出现在 layers 合同中**——核验其位置是否应归入层级（疑似缺口，优先核验） |
| A1-3 | 循环依赖与隐性耦合 | 对 src 生成模块依赖图（pydeps 或 grep import 分析） | 无环；`pipeline` 不绕过 `quality` 直接写 `storage` |
| A1-4 | 连接器契约一致性 | 回读 [connectors/base.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/base.py)：`DataConnector` 抽象面（含 `row_units(raw)`） | 14 个连接器全部实现契约方法；无连接器绕过 `normalize_stats` 统计 |
| A1-5 | chronoforge → kline_analysis 依赖点 | grep 引用点 | 仅在声明的边界文件引用；kline_analysis 零反向引用 |

### 6.2 模块内聚与边界

| # | 检查项 | 对象 |
|---|---|---|
| A1-6 | `report` 包职责评估（15 文件 / 5,896 行，增长最快的包） | 是否混入业务计算（应下沉 `features`/`research`）？facts/narrative/render 分层是否清晰？ |
| A1-7 | `scripts/` 与包代码边界 | scripts 中的 `tga_common.py`、`card_renderer.py` 等是否包含应下沉到 src 的可复用逻辑（import-linter 不覆盖 scripts，属监管盲区） |
| A1-8 | `tools/kline` 新增回测工具与 `kline_analysis` 包的关系 | 是否重复造轮子；`run_replay_backtest.py`（489 行）是否复用 `pipeline/replay.py` |
| A1-9 | `visualization/export_data.py`（+291 行）是否侵入存储层内部 | 应只经 `research/query.py` 公共出口读数 |

### 6.3 存储与数据模型设计

| # | 检查项 | 关注点 |
|---|---|---|
| A1-10 | Canonical Schema 完整性 | [models/](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/models/) 15 个模型域与 [docs/design/02-data-models.md](file:///Users/horsenli/Works/ChronoForge/docs/design/02-data-models.md) 对照；Pydantic strict 配置是否生效（mypy strict 覆盖 models/storage/pipeline） |
| A1-11 | 迁移链健康 | [storage/migrations/](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/migrations/) 0001→0006+ 顺序执行、幂等、有回滚说明；新迁移是否与 `config_hash_v2` 兼容 |
| A1-12 | Parquet 布局设计 | canonical 分区策略（按 dataset/date？）、文件大小分布（432M 的文件粒度是否合理） |
| A1-13 | raw 层保真 | raw JSONL 与 canonical 之间可追溯（dataset_id + checkpoint 关联）；base64 解码取证路径仍可用 |

### 6.4 配置与安全

| # | 检查项 | 关注点 |
|---|---|---|
| A1-14 | 密钥管理 | [security/secret.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/security/secret.py)：密钥不落日志；[security/redact.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/security/redact.py) 脱敏覆盖所有日志出口 |
| A1-15 | 配置面 | [config/settings.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/config/settings.py) 与 `.env.example` 一致；无 `.env`、`.env.local` 被误提交（已确认在仓库目录存在，核对 .gitignore） |
| A1-16 | 调度配置 | [config/update_schedule.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/config/update_schedule.py) 与 `deploy/launchd/`、`scripts/hourly_update.sh` 三处口径一致 |

### 6.5 文档一致性（G7 前置）

| # | 检查项 |
|---|---|
| A1-17 | `docs/design/01–11` 与代码对照：重点核对 11-07 后改动过的 `04-connectors.md` 及新增报告链是否有对应设计文档 |
| A1-18 | 根 `README.md` TL;DR 命令可执行（逐条跑一遍只读命令） |
| A1-19 | `docs/ArchitectureConstraints.md` 约束表逐条核验是否被新代码违反 |

### 6.6 阶段交付与出口标准

- **交付 A1**：架构审计分册（问题清单按 C/H/M/L 分级，附 file:line 证据）。
- **出口标准**：import-linter 全绿（或合同缺口已立项）；无架构级 CRITICAL 未决。

---

## 7. Phase 2 — 功能审计

### 7.1 连接器正确性（逐一审计 ×14）

对象：`binance_spot`、`binance_futures`、`ccxt_bridge`、`yahoo`、`coinmetrics`、`coinmarketcap`、`fred`、`deribit`、`sec_edgar`、`nyfed`、`treasury_fiscal`、`treasury_refunding`、`sosovalue`、`alternative`。

| # | 检查项 | 方法 |
|---|---|---|
| A2-1 | 契约完整性 | 每个连接器逐一核验：`fetch` / `normalize` / `row_units(raw)` / `checkpoint_from` / `note_skip`（如适用）五要素齐备 |
| A2-2 | 归一化正确性 | 用 tests/fixtures 中真实形状样本走 fetch→normalize 全链路；对照 [docs/design/04-connectors.md](file:///Users/horsenli/Works/ChronoForge/docs/design/04-connectors.md) 的源文档 |
| A2-3 | 负向行为 | 注入验证：错误 `row_units` 声明、零产出、逐行丢弃均须触发 `QualityError` 且 checkpoint 不推进（G4 静默丢失防线，11-07 的 C-N2 教训） |
| A2-4 | 限流与重试 | [ratelimit.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/ratelimit.py)、[retry.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/connectors/retry.py)：退避策略、429/5xx 处理、超时配置逐源核对 |
| A2-5 | 口径正确性 | 高危口径逐一复核：SRF/SVE 区分（C-N1 修复回归）、SOMA revision_time、deribit 分页（continuation）、sec_edgar 列式/嵌套两种形状 |

### 7.2 管线与状态语义

| # | 检查项 | 对象 |
|---|---|---|
| A2-6 | runner 门禁链 | [pipeline/runner.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/runner.py)：窗口推进、untracked 计数、质量失败阻断 checkpoint |
| A2-7 | 窗口与游标 | [windows.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/windows.py)、[cursor.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/cursor.py)：边界重叠/缝隙、断点续采幂等 |
| A2-8 | replay 语义 | [replay.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/pipeline/replay.py) 与 `tools/kline/run_replay_backtest.py` 的一致性 |
| A2-9 | 调度闭环 | `update_schedule.py` → `hourly_update.sh` → launchd 全链路：失败告警、锁、重入保护 |

### 7.3 质量防线有效性

| # | 检查项 | 方法 |
|---|---|---|
| A2-10 | 质量规则覆盖 | [quality/rules.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/quality/rules.py)、[continuity.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/quality/continuity.py)：规则集对 14 个源的适用矩阵（哪个源跑哪些规则） |
| A2-11 | 归一化丢弃门禁 | `tests/quality/test_normalize_drop_gate.py`（11-07 后有改动，重点复核） |
| A2-12 | 数据复算取证 | DuckDB 只读查询 canonical：行数对账（raw vs canonical vs quality 报告）、抽样数值核对源站 |

### 7.4 PIT（时点正确性）不变量

| # | 检查项 | 对象 |
|---|---|---|
| A2-13 | AsOfFrame 三时间戳截断 | [research/query.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/research/query.py)：仍按 `max(observation_time, release_time, revision_time)` 截断（H-N3 修复回归） |
| A2-14 | 预测脚本 PIT | `scripts/reserve_forecast.py`、`scripts/tga_forecast.py`：origin 时点只见当时可知数据；发布时刻配置覆盖（H-N1/H-N2 回归） |
| A2-15 | 新增回测工具 PIT | `tools/kline/run_replay_backtest.py`（未审计新文件，逐函数）：回测中不得引入未来函数 |
| A2-16 | 发布日历 | [quality/calendar.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/quality/calendar.py)（11-07 后有改动）：假日/停牌处理与连续性模型一致 |

### 7.5 报告链与可视化（未审计增量重点）

| # | 检查项 | 对象 |
|---|---|---|
| A2-17 | 报告链逐模块 | [report/](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/)：facts → judgments/metrics/narrative → render → pipeline 的数据流；失败策略（`scripts/generate_report.py` 的全链路失败策略，近期提交 dddcb70–e5b2895） |
| A2-18 | FDAM 链 | `scripts/fdam_attention.py`、`generate_fdam_html.py`、`card_renderer.py`：计算口径文档化、输出落 `reports/fdam/` 的路径约定、HTML 转义安全 |
| A2-19 | 可视化导出 | `visualization/export_data.py`：导出数据的口径与 canonical 一致；`refresh.sh` 的幂等性 |
| A2-20 | 报告数字可复现 | 抽取某日报告中的关键数字（准备金预测、ETF 流向），用只读查询独立复算 |

### 7.6 测试有效性审计

| # | 检查项 | 方法 |
|---|---|---|
| A2-21 | 新增代码测试覆盖 | "自 11-07 变更文件全集" ∩ `tests/`：每个新模块有对应正向 + 负向用例（教训：nyfed 上线时无 fixture） |
| A2-22 | 断言强度抽查 | 抽 30 个测试：断言是否具体（非仅 `not raise`）；property 测试（hypothesis）仍在位 |
| A2-23 | 架构测试与文档一致性测试 | `tests/architecture/` 3 个文件：规则是否覆盖新模块 |
| A2-24 | smoke 标记健康 | `-m 'not smoke'` 跳过的真实源冒烟测试可手动执行且有记录 |

### 7.7 阶段交付与出口标准

- **交付 A2**：功能审计分册（含连接器 ×14 逐源结论表、数据复算证据、测试有效性结论）。
- **出口标准**：无功能性 CRITICAL 未决；G3/G4/G5 对全部连接器（含新增）验证通过。

---

## 8. Phase 3 — 性能审计

### 8.1 建立性能基线（本项目此前审计从未覆盖性能维度，本轮为首次）

所有基准记录到统一基线表：场景、命令、环境（机器/数据体量）、P50/P95、内存峰值。可复现为原则——每项基准给出一键命令。

| # | 基准场景 | 方法 | 指标 |
|---|---|---|---|
| A3-1 | 全量测试耗时 | `time uv run pytest -q`（2,791 用例） | 总耗时；最慢 10 个测试（`--durations=10`） |
| A3-2 | 单窗口 backfill 吞吐 | 选 btcusdt-ohlcv-1h 最近窗口（测试环境或历史窗口重放，遵守只读约定） | 行/秒；限流等待占比 |
| A3-3 | 典型查询延迟 | `chronoforge query` 单数据集 1 个月 / 1 年区间 | 墙钟时间 |
| A3-4 | DuckDB 直查 | 只读连接对 canonical Parquet 跑聚合（日收益、滚动窗口） | EXPLAIN ANALYZE 计划与耗时 |
| A3-5 | AsOfFrame 计算 | 对最大数据集跑 PIT 查询 | 耗时 + 内存峰值 |
| A3-6 | 报告生成端到端 | `scripts/generate_report.py` 全链路（含 FDAM 卡） | 分阶段耗时（facts/render/HTML）、产物体积 |
| A3-7 | 可视化导出 | `visualization/export_data.py` + `refresh.sh` | 耗时、`data.json` 体积（前端加载体验） |
| A3-8 | kline_analysis 热路径 | 指标计算（含 numba 可选加速开关对比：`.[kline-accel]` 安装 vs 纯 Python 回退） | 耗时对比 |

### 8.2 瓶颈识别与结构审查

| # | 检查项 | 关注点 |
|---|---|---|
| A3-9 | Polars 使用模式 | grep `to_pandas`/`iterrows`/`collect().to_`——流式与惰性执行是否被破坏；与 pandas 混用的转换开销 |
| A3-10 | Parquet 布局效率 | 文件粒度（小文件过多→元数据开销；过大→读放大）；分区裁剪是否在谓词下推后生效 |
| A3-11 | DuckDB 使用 | 连接生命周期（每次新建 vs 复用）、内存限制配置、 spill 行为 |
| A3-12 | HTTP 层效率 | 连接复用（httpx client 复用 vs 每请求新建）、重试风暴防护、并发度 |
| A3-13 | raw 落盘 IO | JSONL 追加写放大；1.5G raw 的压缩归档策略 |
| A3-14 | 报告链热点 | cProfile 采样 `generate_report.py`，定位 top 函数（facts 聚合、HTML 渲染） |
| A3-15 | 内存画像 | backfill 与 AsOfFrame 场景 tracemalloc/资源峰值；确认无全量加载单数据集进内存的反模式 |

### 8.3 性能门禁（新增 GP）

| 门禁 | 定义 |
|---|---|
| GP1 | 性能基线表完整（A3-1…A3-8 全部有可复现数字） |
| GP2 | 无 M 级及以上性能反模式未决（如全量加载、每请求新建连接、分区失效） |
| GP3 | 基准命令脚本化落盘（`scripts/` 或 docs 附命令），下轮审计可复测对比 |

### 8.4 阶段交付与出口标准

- **交付 A3**：性能审计分册（基线表 + 瓶颈清单 + 优化建议按 ROI 排序，注明"建议"与"必修"界限）。
- **出口标准**：GP1–GP3 满足。

---

## 9. Phase 4 — 汇总审计

1. 合并 P1–P3 三分册 → 单一《2026-XX-XX 全面审计报告》，格式沿用 [2026-11-07-full-audit.md](file:///Users/horsenli/Works/ChronoForge/docs/review/2026-11-07-full-audit.md)（§0 结论速览 / §0.2 严重度统计 / §0.3 门禁表 / §0.4 与上轮变化对照），保证三轮报告可横向比较。
2. 开放项承接表：11-07 遗留 12 条逐条给出"仍开放 / 已修复 / 已失效（对象删除）"结论。
3. 给出总判定：READY / NOT READY + 修复批次建议（沿用"先红后绿"修复验证纪律）。
4. 明确"已知限制与未验证项"清单（不与问题清单混排）。

## 10. 严重级别与门禁体系

### 10.1 严重级别（沿用 11-07 定义）

| 级别 | 判定标准 |
|---|---|
| CRITICAL | 静默数据丢失/损坏；不可恢复状态；核心流程不可用；违反核心不变量且无告警；生产必然产出错误结果 |
| HIGH | 门禁失效、PIT 违反、口径错误但可纠正；发布阻塞 |
| MEDIUM | 非阻断缺陷、可维护性显著受损、性能反模式 |
| LOW | 文档漂移、命名、轻微冗余 |

### 10.2 门禁

- **G1–G7**：沿用（定义见 11-07 报告 §1.5）。
- **GP1–GP3**：本轮新增性能门禁（见 §8.3）。

## 11. 证据规范与工具清单

**证据规范**（沿用 11-07 纪律）：
- 所有结论附 `file:line` 证据；凡报告与代码不一致处，以代码与数据为准。
- 证据分级标注：**已核实**（直接回读源码/只读查询）/ **测试级复核**（回归用例通过未逐行重读）/ **推断**（当前条件无法实证）。
- **只读约定**：P0–P3 全程不执行写库、重置 checkpoint、重采命令；数据复算仅用只读 DuckDB 连接。性能基准若需写入，使用独立临时目录并显式声明。
- 编号规则沿用：本轮新发现 `*-N2*`（第二轮新增），避免与历史编号冲突。

**工具清单**：`ruff` / `mypy`（strict 于 models/storage/pipeline）/ `import-linter` / `pytest`（含 hypothesis）/ `pip-audit` / DuckDB 只读连接 / `EXPLAIN ANALYZE` / pyarrow 元数据检查 / stdlib `cProfile`+`tracemalloc`（不新增强依赖；确需 pyinstrument 时按 dev 可选依赖处理）。

## 12. 已知开放项承接表（自 11-07 报告 §16/§17，P2 阶段逐条复核）

| 编号 | 级别 | 摘要 | 复核阶段 |
|---|---|---|---|
| H-N8 | HIGH | 版本库纪律（当时未提交/未推送） | P0-1 |
| H-N9 | HIGH | 文档一致（当时站点 README 等） | A1-17 |
| M-N3 | MEDIUM | （见 11-07 §16 明细） | A2 对应模块 |
| M-N4 | MEDIUM | 同上 | 同上 |
| M-N5 | MEDIUM | 同上 | 同上 |
| M-N6 | MEDIUM | 同上 | 同上 |
| M-N7 | MEDIUM | 同上 | 同上 |
| L-N3/L-N4/L-N5/L-N8/L-N9 | LOW | 同上 | 对应阶段顺带 |

## 13. 风险与约束

| 风险 | 缓解 |
|---|---|
| 真实外部源依赖（Binance 需代理、 treasury/SEC 网络可达性） | smoke 测试默认跳过；功能审计以 fixture 为主、真实源冒烟单列并记录环境 |
| 性能基准受机器状态扰动 | 基准前记录机器负载；每场景跑 3 次取 P50；基线注明环境规格 |
| 只读约定与数据复算的张力 | 复算只用 SELECT；任何必要写入先在方案修订中声明并获批 |
| scripts/ 不受 import-linter 监管 | P1-A1-7 专项覆盖；建议后续将关键 scripts 纳入合同（作为审计建议输出） |
| 审计期间代码继续演进 | P0 锁定 git SHA；各阶段发现问题标注发现时点的 SHA |

---

## 附：阶段-交付物对照

| 阶段 | 交付物 | 对应门禁 |
|---|---|---|
| P0 基线核验 | 基线快照表 | G1、G2、G6 |
| P1 架构 | 审计分册 A1 | G1（合同）、G7 前置 |
| P2 功能 | 审计分册 A2 | G3、G4、G5、G7 |
| P3 性能 | 审计分册 A3 + 性能基线表 | GP1–GP3 |
| P4 汇总 | 全面审计报告（单一文件） | 全部门禁 + 总判定 |
