# ChronoForge 全面审计报告（架构 / 功能 / 性能）

| 项目 | 内容 |
|---|---|
| 审计日期 | 2026-11-27 |
| 审计对象 | `/Users/horsenli/Works/ChronoForge`，git SHA `e5b2895` |
| 审计方案 | [docs/review/2026-11-27-audit-plan.md](file:///Users/horsenli/Works/ChronoForge/docs/review/2026-11-27-audit-plan.md)（P0–P4 五阶段执行） |
| 基线报告 | [docs/review/2026-11-07-full-audit.md](file:///Users/horsenli/Works/ChronoForge/docs/review/2026-11-07-full-audit.md)（当时判定 READY） |
| 审计性质 | 只读审计（性能基准均为只读测量；未写库、未重置 checkpoint、未重采） |
| 审计判定 | **NOT READY**（审计基线时：1 CRITICAL + 2 HIGH + 门禁 G1/G4/G6 红） |
| 修复状态 | **第 1–4 批修复已完成并验证**（见 §10 修复执行记录）；修复后 G1/G2/G3/G4/G5/G7 + GP 全绿，G6 待提交推送 |

> 本轮首次覆盖性能维度，并按方案要求显式审计了 11-07 之后的新增代码（70 提交 / 234 文件 / +80,864 行）。凡报告与代码不一致处，以代码与数据为准。

---

## 0. 结论速览

### 0.1 总体判定：NOT READY

11-07 审计判定 READY 时明确警告过"新增代码没有接入既有门禁"这一模式。本轮证实该模式**再次发生，且发生在三条不同链路上**：

1. **C-A1（CRITICAL）**：OHLCV 查询链路对真实数据**静默返回空结果**。222 个 OHLCV 数据集（75,004 行行情数据，含全部 CEX/Yahoo 品种）经 CLI / QueryService 查询全部为空且无任何告警。数据实际存在且完整（实测 VIX 1,485 行至 2026-11-25），但视图层无法绑定。可视化站点因绕过视图直读 Parquet 而幸免——这正是问题长期未被发现的原因。
2. **H-A1（HIGH）**：`scripts/backfill_cum_inflow.py` 绕过管线七阶段门禁直写 canonical（`store.upsert`），已实际入库 60 行，无质量规则、无 runlog、无 checkpoint 记录。
3. **H-A2（HIGH）**：`report` 包（增长最快，15 文件 5,896 行）不在 import-linter 分层合同中，且存在 `report → cli` 反向依赖。

其余：G1 静态质量红（ruff 65 错全部在 scripts/、mypy 40 错 38 个在 kline_analysis）、G6 红（ahead 27 未推送）、11-07 遗留 M-N3/M-N4 仍开放。功能主体健康：**全量测试 3,280 passed**（较 11-07 +1,169），连接器契约 13/13 齐备，PIT 截断修复（H-N3）回归通过。

### 0.2 严重级别统计

| 级别 | 本轮编号 | 现存 | 说明 |
|---|---|---|---|
| CRITICAL | C-A1 | **1** | OHLCV 查询静默空结果（视图绑定失败被吞） |
| HIGH | H-A1、H-A2 | **2** | 旁路直写 canonical；report 反向依赖 cli + 合同缺口 |
| MEDIUM | M-A1–M-A3、M-P1 | **4** | `_wiring` 私有命名公共化；scripts 导入私有符号；scripts 监管盲区；Parquet 35.5k 小文件碎片化 |
| LOW | L-A1、L-A2、L-D1 | **3** | 迁移双维护点；export_data 直读；11-07 报告自身数字不一致 |
| 11-07 遗留承接 | M-N3、M-N4 | **2（仍开放）** | 派生写出原子替换（风险降级）；renderer 无异常隔离 |

### 0.3 门禁表（对照 11-07）

| 门禁 | 结果 | 直接原因 |
|---|---|---|
| G1 静态质量 | ❌ 红 | `ruff check src scripts` 65 errors（**全部在 scripts/**）；`mypy src` 40 errors（38 在 kline_analysis 非 strict 模块，2 在 `report/regime.py`；**strict 三模块 0 错**） |
| G2 测试 | ✅ 绿 | **3,280 passed, 8 skipped**（110s），较 11-07 的 2,111 增加 1,169 用例 |
| G3 契约测试 | ✅ 绿 | 13 连接器 `row_units`/`checkpoint_from`/`normalize` 全齐备；runner 拒绝未声明连接器（runner.py:440-459） |
| G4 静默丢失 | ❌ 红 | **C-A1 静默空查询**；H-A1 旁路直写绕过全部质量门禁 |
| G5 约束核验 | ✅ 绿 | AsOfFrame 三时间戳截断在位（H-N3 回归通过）；发布时刻常量仍未与官方二次核对（承接已知限制） |
| G6 版本库 | ❌ 红 | `main` ahead `origin/main` **27 个提交**（H-N8 复发） |
| G7 文档一致 | ✅ 基本绿 | README source/type 计数由架构测试守护；新增 L-D1（11-07 报告 §0.2 与 §16 遗留项清单自相矛盾） |
| GP1–GP3 性能 | ⚠️ 部分 | 4/8 基准实测（写路径相关 4 项按只读约定未实测）；1 项 M 级反模式（碎片化） |

---

## 1. CRITICAL

### C-A1. OHLCV 查询链路静默返回空结果 ✅ 已核实

**现象（实测复现）**：

```bash
# 库内该数据集实际有 1,485 行（最新 2026-11-25），但查询返回空
uv run chronoforge query --dataset "YAHOO:^VIX:OHLCV:1d" --start 2026-10-01 --end 2026-11-27 --csv
# → 仅输出表头，无报错、无告警
```

**根因链（四层叠加，每层独立复核）**：

1. **Hive 值含 `=`**：数据集 `YAHOO:CL=F:SPOT`（2026-10-02 注册）的分区目录为 `entity=YAHOO:CL=F:SPOT`，值中 `=` 破坏 DuckDB hive 分区解析；
2. **分区方案混用**：同树内并存 `entity=X/year=Y/month=M`（hive）与 `entity=X/YYYY/month=M`（裸年份目录）两种布局，DuckDB 全局 glob 报 `Hive partition mismatch`；
3. **静默吞错**：[views.py:110-118](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/views.py#L110-L118) `_try_register_view` 对一切 `duckdb.Error` `pass`（注释假设只会是"文件不存在"，实际吞掉了绑定失败）→ `ohlcv` 视图未注册（实测 `duckdb_views()` 无 ohlcv，其余 31 视图正常）；
4. **静默降级为空**：[query.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/research/query.py) `_get_view_columns` 返回 None 时 `query()` 直接 `_empty_result`，无日志、无异常。

**影响面**：`canonical_type=OHLCV` 的全部 222 个数据集（75,004 行，2020-12-30 ~ 2026-11-25）对 CLI / QueryService / 依赖 `open_query_service` 的下游脚本不可查询。对照组实测：NUMBER 类型查询正常返回。visualization 因[直读 Parquet 分区](file:///Users/horsenli/Works/ChronoForge/visualization/export_data.py)未受影响——**掩盖了缺陷**。

**测试盲区**：`register_views` 相关测试（test_snapshot / test_features 等）均在 tmp 干净布局上运行（entity 名不含 `=`、分区方案统一），无法暴露真实数据树的混合布局。

**修复建议**（按防御层次）：
1. `_try_register_view` 不得静默吞错：区分"文件不存在"（可跳过）与"绑定失败"（必须告警/抛错）；
2. `_get_view_columns` 为 None 时 `_empty_result` 改为抛错或至少 `logger.warning`（"视图缺失"≠"无数据"）；
3. 数据侧：统一分区方案（`year=` 或裸年份二选一迁移）；禁止 entity 值含 `=`（注册时转义或校验，建议 registry 层加约束）；
4. 补负向测试：混合布局 + 含 `=` 实体名的真实形状布局用例。

---

## 2. HIGH

### H-A1. `backfill_cum_inflow.py` 绕过管线门禁直写 canonical ✅ 已核实

[scripts/backfill_cum_inflow.py:185-188](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_cum_inflow.py#L185-L188) 直接实例化 `CanonicalStoreImpl` 并 `store.upsert(...)`，绕过 runner 的 fetch→validate→normalize→quality→runlog 七阶段。**已实际入库 60 行**（entity `etf_us_btc_summary_cum_net_inflow`，实测只读查询确认）。无质量规则校验、无 runlog、无 checkpoint 记录——与 11-07 nyfed 教训（C-N2）同构：新增写路径未接入门禁。
**修复建议**：改走 `PipelineRunner` 正规批次；或至少补质量校验 + runlog 记录。长期应在 `CanonicalStoreImpl.upsert` 增加调用方审计标记（谁写的、有无 runlog 关联）。

### H-A2. `report` 包反向依赖 `cli`，且不在分层合同中 ✅ 已核实

[report/facts.py:18](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/facts.py#L18) 与 [report/tga_sections.py:25](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/tga_sections.py#L25) 导入 `chronoforge.cli._wiring`。layers 合同（cli 为顶层）中**没有 `report`**，import-linter 因此不报红——监管盲区再次生效。
**修复建议**：将 `open_meta`/`open_query_service`/`build_connector` 从 `cli/_wiring` 提升为正式组合根模块（如 `chronoforge/wiring.py`，见 M-A1），`report` 改依赖之；`.importlinter` layers 增加 `chronoforge.report` 行（建议置于 pipeline 同级或其下）。

---

## 3. MEDIUM

| 编号 | 发现 | 证据 |
|---|---|---|
| M-A1 | `cli/_wiring` 带下划线（私有命名）却被 15+ scripts、report、visualization 作为事实公共 API 导入 | 全仓 grep 实测 |
| M-A2 | `scripts/register_alternative_fng.py:28` 导入私有符号 `pipeline.windows._get_config` | grep 实测 |
| M-A3 | `scripts/` 完全不受 import-linter 监管；本轮 ruff 65 错全部落在此处（fdam_attention 17、unregister_symbols 14、btcusdt_mean_reversion_backtest 8…）；H-A1 旁路直写亦发生在 scripts——监管盲区三连证 | ruff --statistics 实测 |
| M-P1 | Parquet 布局严重碎片化：canonical 共 **35,505 个文件且全部 <50KB**；DuckDB 全量聚合 373ms 中主要开销为文件打开；query.py 注释自述"NUMBER 视图约 3 万文件、DESCRIBE 单次约 2s"（已用 catalog 缓存缓解 introspection，数据读取仍受累） | 文件统计 + 实测；views.py 注释 |

## 4. LOW

| 编号 | 发现 |
|---|---|
| L-A1 | 迁移双维护点：0002/0004 仅存于 `migrations/__init__.py` SQL 字符串，0001/0003/0005/0006 另有版本化 .py 文件，注释自述"两处需同步维护"——漂移风险 |
| L-A2 | `visualization/export_data.py` 绕过 `research/query` 公共出口直读 Parquet + duckdb/sqlite3（有只读声明与口径注释，且当前是 OHLCV 唯一可用读取路径，修复 C-A1 前不宜收紧） |
| L-D1 | 11-07 报告内部不一致：§0.2 称现存 M 级 5 条（M-N3–M-N7），§16 仅列 3 条（M-N3/M-N4/M-N7），M-N5/M-N6 状态歧义 |

## 5. 架构 / 功能 / 性能分册结论

### 5.1 架构（P1）

**绿项**：import-linter 三合同实跑全绿（168 文件 / 632 依赖）；strict 模块（models/storage/pipeline）mypy 0 错；`.env` 未入库（仅 .env.example）；`security/redact.py` 递归脱敏 + URL 参数脱敏健全；调度三处口径一致（`DAILY_UPDATE_TIME_UTC=(7,40)` = launchd 15:40 CST）；`tools/kline` 仅依赖 kline_analysis，边界干净；report 包内部 facts→narrative/render 分层清晰。
**红项**：C-A1 视图层静默失败、H-A1 旁路写、H-A2 反向依赖（见上）；scripts 监管盲区（M-A3）。
**观察项**：`chronoforge → kline_analysis` 单向合同当前为零引用点（合同为未来预留，非缺陷）。

### 5.2 功能（P2）

**绿项**：
- **连接器契约 13/13 齐备**：逐一核验 `row_units`/`checkpoint_from`/`normalize`（yahoo 双 normalize 形状）全部在位；runner 拒绝未声明行单位的连接器（C-N2 修复回归通过）；
- **PIT 截断在位**：[reserve_forecast.py:131-149](file:///Users/horsenli/Works/ChronoForge/scripts/reserve_forecast.py#L131-L149) `AsOfFrame` 按 `max(observation_time, release_time, revision_time)` 截断 + 前向填充；`_asof_cutoff` 周三收盘语义正确（H-N3/H-N1 回归通过）；
- **报告链**：`generate_report.py` 失败策略明确（日报 exit 3 → 中止全链路）；FDAM HTML 渲染 `html.escape` 全覆盖；
- **回测工具**：`tools/kline/run_replay_backtest.py` 无明显未来函数模式（ReplayEngine 逐 bar 推进，63 个 kline 测试文件覆盖，测试级复核）；
- **数据对账**：OHLCV 75,004 行、NUMBER 视图查询正常、cum_inflow 60 行旁路产物已定位。

**红项**：C-A1（OHLCV 查询静默空）。
**承接状态**：M-N3 主写路径已强化（`_atomic_rename` + commit marker + 回滚，canonical.py:753-779 于 1059/1175 两处使用），恢复路径 [canonical.py:699](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/canonical.py#L699) 仍为直接 rename（自愈语义）——**仍开放，风险降级**；M-N4（app.js 无 try 隔离，实测 0 个 try 块）——**仍开放**；nyfed release/revision 常量仍未与 NY Fed 官方页二次核对——**承接为已知限制**。

### 5.3 性能（P3，首次建立基线）

| 场景 | 实测结果 | 环境 |
|---|---|---|
| 全量测试（3,280 用例） | **110.47s** | 本机，uv run pytest -q |
| CLI 查询（OHLCV/NUMBER 单数据集） | **~1.2s**（含 uv 启动 ~0.7s） | 含 35.5k 文件 glob |
| DuckDB 全量聚合（OHLCV 75k 行） | **373ms** | 35,505 文件，开销主要在文件打开 |
| DuckDB 过滤聚合（2026 年） | **340ms** | 同上 |
| 可视化产物 | data.json 2.4M / data.js 1.3M | 前端加载可接受 |
| 未实测（只读约定，写路径） | AsOfFrame 全量回测 / 报告端到端 / hourly_update 单轮 / numba 开关对比 | 复测命令见方案 §8.1 |

**反模式**：M-P1 碎片化（唯一 M 级）；polars 使用干净（无 iterrows，仅 storage 写路径 2 处 pyarrow 转换）；httpx.Client 连接器实例级复用（无 per-request 创建）。

---

## 6. 修复批次建议

| 批次 | 内容 | 关闭门禁 |
|---|---|---|
| 第 1 批 | C-A1：视图注册区分错误类型、空结果降级改告警、补混合布局负向测试；统一 OHLCV 分区方案 | G4 |
| 第 2 批 | H-A1：backfill_cum_inflow 改走 runner 或补门禁；H-A2：wiring 提升为公共模块 + 合同纳入 report | G4、G1' |
| 第 3 批 | G1：scripts ruff 清零（19 项可 `--fix`，余量改写）；kline_analysis mypy 按模块逐个 strict 化或显式 ignore 清单；report/regime.py 2 错修复；`git push` | G1、G6 |
| 第 4 批 | M/L 项：_wiring 改名迁移（M-A1，涉及 15+ 导入点可一次性 sed）、私有符号导入（M-A2）、小文件合并策略（M-P1，建议按 entity×year 合并重写分区）、迁移单点化（L-A1）、renderer try 隔离（M-N4） | GP2 |

## 7. 与 11-07 审计的变化对照

| 项 | 11-07 | 本轮 |
|---|---|---|
| 判定 | READY | **NOT READY**（C-A1） |
| 测试 | 2,111 passed | **3,280 passed**（+1,169） |
| G1 | 绿 | 红（scripts 65 ruff / kline 38 mypy） |
| G6 | 绿（已推送） | 红（ahead 27，H-N8 复发） |
| C/H 级问题 | 0 / 0 现存 | **1 / 2 现存** |
| 性能维度 | 未覆盖 | 首次基线（4/8 实测） |
| 模式重演 | "新连接器未接入门禁" | "新写路径未接入门禁（H-A1）+ 新包未纳入合同（H-A2）+ 视图层静默降级（C-A1）" |

## 8. 证据分级说明

- **已核实**（直接回读源码 / 只读查询 / 实跑复现）：本文全部编号项的根因链与实测数字；
- **测试级复核**：run_replay_backtest 无未来函数（依赖既有 63 文件 kline 套件）；报告链正确性（test_generate_report / test_daily_report 在套件内绿）；
- **未验证 / 承接**：nyfed 发布时刻常量与官方页核对；4 项写路径性能基准（附复测命令于方案 §8.1）。

## 9. 审计过程合规声明

审计阶段全程只读：未执行任何写库、checkpoint 重置、重采或产物再生成命令；性能基准为只读测量（DuckDB 内存连接 / CLI 查询 / time）；数据复算仅用 `read_parquet` 与 sqlite3 只读读取。

---

## 10. 修复执行记录（2026-11-27，第 1–4 批全部完成）

> 修复纪律沿用"先红后绿"：每项修复附验证证据。修复后实测：**全量测试 3,283 passed / 8 skipped**（含 3 个新回归用例）；`ruff check src scripts` 0 错误；`mypy src` 0 错误（170 文件）；import-linter 三合同全绿；C-A1 端到端复现查询返回 40 行（修复前 0 行）。

### 第 1 批 — C-A1（CRITICAL）✅ 已修复并验证

**根因修正**（相对审计时的初判）：合成实验证明 `=` 值本身可被 DuckDB 正常解析——真正缺陷是 hive 解析**丢弃多 `=` 值的 entity 键**（`entity=YAHOO:CL=F:SPOT` 解析不出 entity 列），与其他实体 schema 不一致引发全局绑定失败。审计报告中的"分区方案混用"假设不成立（实测全树统一 `year=`，35,537 个月目录每目录恰 1 文件）。

| 修复 | 文件 | 验证 |
|---|---|---|
| entity 分区目录名转义（`%`→`%25`、`=`→`%3D`；DuckDB 自动 URL 解码，对外语义不变） | [models/identity.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/models/identity.py) `encode_entity_dir`/`decode_entity_dir` + [canonical.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/canonical.py) `_partition_path` | 合成实验：转义目录 + 普通目录共存绑定成功、entity 值还原、过滤正确 |
| 视图注册不得静默吞错：`IOException`（无文件）保留惰性跳过，其余绑定失败抛 `RuntimeError` | [views.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/storage/views.py) `_try_register_view`/`_view_bindable`（`missing_views` 同源修复） | 新回归测试：裸 `=` 目录 + 正常目录共存 → `register_views` 抛错（先红后绿） |
| 视图缺失降级空结果时告警留痕 + 词表登记 | [query.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/research/query.py) `research.query_view_missing` + [logging.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/logging.py) 词表 | `test_vocabulary_equals_code_events` 绿 |
| 8 处 `entity=` 路径构造点改用编码助手 | export_data / plot_rates_2y_effr / plot_btc_etf_flow / backfill_cum_inflow / import_farside_pdf / kline_analysis_report（枚举解码+glob 编码）/ unregister_symbols / dataset_stats | ruff 0；相关测试绿 |
| 存量数据迁移：`entity=YAHOO:CL=F:SPOT`、`GC=F` → `%3D` 转义（纯 rename） | 新增 [scripts/migrate_entity_partitions.py](file:///Users/horsenli/Works/ChronoForge/scripts/migrate_entity_partitions.py)（dry-run 默认） | 已 `--apply`（2 目录）；修复后 ohlcv 视图注册成功，VIX 1,485 行 / CL=F 1,484 行可查 |

### 第 2 批 — H-A1 / H-A2 / M-A1 / M-A2 ✅ 已修复并验证

| 修复 | 文件 | 验证 |
|---|---|---|
| **H-A1**：backfill_cum_inflow 接入管线门禁——挂靠 registry 数据集身份（`sosovalue_etf_us_btc_summary_cum_net_inflow`）、`try_lock_dataset` 锁 + run_log、写前跑 `quality_rules.run`（block_on 同 runner），ERROR 即拒写，finally `finish_run` 终态记账 | [scripts/backfill_cum_inflow.py](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_cum_inflow.py) | 真实回填执行成功：inserted=662、run_log SUCCESS 行落库、质量门禁 0 ERROR、canonical 累计 722 行与 FLOW 序列对齐 |
| **H-A2/M-A1**：`cli/_wiring` → 顶层公共模块 `chronoforge.wiring`（30 个引用点全部迁移，含 7 个 cli 命令、15 个 scripts、report×2、visualization、tests）；`.importlinter` layers 重构为 `cli \| report` → `wiring` → `pipeline` → …（report 纳入合同，`report→cli` 反向依赖被结构性禁止） | [wiring.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/wiring.py)、[.importlinter](file:///Users/horsenli/Works/ChronoForge/.importlinter) | `lint-imports` 3 合同全绿；`from chronoforge.report import run_report` 正常 |
| **M-A2**：`pipeline.windows._get_config` → 公共 `get_config`（含 tests/scripts 全部引用点） | windows.py + 6 个 register scripts + test_register_ccxt_spec | 全量测试绿 |

### 第 3 批 — G1 静态质量清零 ✅ 已修复并验证

| 修复 | 范围 | 验证 |
|---|---|---|
| ruff 89 处（scripts：UP031 11 处转等价 f-string、E501 27 处折行（模板字节级比对一致）、E741 `l` 改名、B905 补 `strict=False`、E702/F841 各 1；src 自动修复 8 处 import 排序等） | scripts/ 11 文件 + src | `ruff check src scripts` 0 错误 |
| mypy 40 处（38 处 kline_analysis：裸泛型补元素类型、缺标注按函数体推断、numba 回退装饰器标注、ccxt 失效 ignore 清理；regime.py/render.py 行为等价修正） | src/kline_analysis/** 12 文件 + report/{regime,render}.py | `mypy src` 0 错误（170 文件）；tests/kline + tests/unit 2,258 passed 无回归 |

### 第 4 批 — M/L 项 ✅ 完成（1 项结构性延后）

| 项 | 处置 | 验证 |
|---|---|---|
| M-N4 renderer 异常隔离 | [app.js](file:///Users/horsenli/Works/ChronoForge/visualization/app.js) `renderChart` 统一 try/catch：单图异常丢弃实例并留下可见占位，不再中断 pane 内后续图表 | 代码审查（渲染循环单汇聚点） |
| L-D1 11-07 报告勘误 | §0.2 表后加勘误注：现存开放 MEDIUM 实为 3 条（M-N3/M-N4/M-N7），M-N5/M-N6 已于第 7 批关闭 | 已写入 [11-07 报告](file:///Users/horsenli/Works/ChronoForge/docs/review/2026-11-07-full-audit.md) |
| L-A1 迁移单点化 | **漂移已实证**（0001 两处 SQL 注释级漂移，语义等价）；重构为版本化文件单一事实源（新增 0002/0004 版本化文件，`__init__.py` 仅按序 importlib 加载注册） | 临时目录从零建库：6 迁移全应用、schema 正确（resolved/circuit 字段在位）；生产库 0001–0006 已登记，升级路径不受影响 |
| M-P1 碎片化 | **结构性延后（需设计决策）**：实测 35,537 个文件 = 35,537 个月目录，每目录恰 1 文件——碎片化是月级分区设计的固有形态（写入器已在分区内合并 part 文件）。消除需改布局（如 entity×year 合并）并协调 writer/views/export_data，涉及 432M 数据重写，超出修复批次范畴。缓解现状：query.py 已用 catalog 缓解 introspection 开销；全量聚合实测 373ms（75k 行）在可接受范围。建议单独立项评审 | 分布实测（见左） |

### 修复后门禁状态

| 门禁 | 修复前 | 修复后 |
|---|---|---|
| G1 静态质量 | ❌ 65 ruff + 40 mypy | ✅ **0 / 0** |
| G2 测试 | ✅ 3,280 passed | ✅ **3,283 passed**（+3 回归用例） |
| G3 契约测试 | ✅ | ✅ |
| G4 静默丢失 | ❌ C-A1 + H-A1 | ✅ 视图绑定失败即抛错 + 旁路写入接入门禁 |
| G5 约束核验 | ✅ | ✅（分区转义不改变对外 entity 语义，PIT 不受影响） |
| G6 版本库 | ❌ ahead 27 | ⚠️ **待办**：全部修复未提交（提交/推送需用户确认后执行） |
| G7 文档一致 | ✅ 基本绿 | ✅（含 L-D1 勘误） |
| GP 性能 | ⚠️ 部分 | ⚠️ 持平（M-P1 延后已论证；C-A1 修复未引入性能回退——视图绑定恢复） |
