# ChronoForge 使用体验体检清单（只读）

| 项目 | 内容 |
|---|---|
| 审计日期 | 2026-12-24 |
| 触发 | 用户反馈：使用不便、数据展示混乱、难以获得有效信息、每次抓数与生成报告都焦虑 |
| 主要使用入口 | UI 控制台 `http://127.0.0.1:8501`（用户确认）、每日流动性简报 |
| 审计基线 | git HEAD `74c51b8` + 工作区 16 个未提交修改文件 + 1 个未跟踪测试（见 §0.1） |
| 审计性质 | 只读：静态代码审读 + 只读 SQLite / 文件核验 + 只读调用 `ui.server.views.overview()` / `scan_reports()`；未修改源码、数据、checkpoint、报告 |
| 严重度口径 | 沿用仓库四级：CRITICAL / HIGH / MEDIUM / LOW |
| 本轮统计 | CRITICAL 0 · HIGH 7 · MEDIUM 6 · LOW 4 |
| 总体判定 | **NOT READY（作为日常入口）** —— 核心流程“抓数→生成→查看”在状态语义、信息层级、入口一致性三处系统性失配，惊恐感来自系统给出的错误信号，而非用户操作问题 |

---

## 0. 结论速览

你的焦虑不是错觉，是系统在三处持续给出**错误或矛盾信号**：

1. **状态语义错位（最痛）**：数据其实大部分抓成功了，但只要 1 个数据集是 `PARTIAL` 或 `FAILED`，整轮就 `rc=1`；而 `hourly_update.sh run` 把非 0 一律当整轮失败，跳过 TGA 重建、图表、状态文件与日报生成。结果：状态文件从 **11-26** 起再没更新过，UTC/本地日志从 11-27 到 12-18 **每天**都是 `更新失败 (rc=1)`，日报每天固定打上“数据降级 + 批次状态早于报告日”。
2. **信息层级错位**：真正持续失败的数据集 `sosovalue_etf_us_btc_ARKB_net_inflow`（连续 3 天 `ETF ticker not found: ARKB`）在报告里**完全没出现**；反而 17 条“本地已自动丢弃坏行并保留上一有效值”的非核心 CCXT 噪音被顶到“需查”最前面。日报 316 行、HTML 可见文本 1280 行，同一个数字重复 11–16 次。
3. **入口与产物错位**：同时存在三个“报告中心”（UI 实时扫描 52 份 / 流动性日报自带索引 13 份 / `reports/index.html` 24 份停在 11-27）；K线报告 143MB、19 个 run 无清理且标题是时间戳；UI 总览展示的是 `daily_update.json`、`run_log` 和写着“M2 启用”的静态占位框；报告让你去跑的 `tga_forecast.py`、让你停用的坏数据集，UI 里都**没有按钮**。另外 UI 服务当前未运行。

### 0.1 审计基线与工作区状态

- 已提交 HEAD：`74c51b8`
- 工作区未提交（16 个修改 + 1 个未跟踪）：
  `scripts/daily_liquidity_report.py`、`scripts/generate_report.py`、`scripts/hourly_update.sh`、`scripts/kline_analysis_report.py`、`src/chronoforge/logging.py`、`src/chronoforge/report/pipeline.py`、`src/chronoforge/report/render.py`、`tests/e2e/test_ui_kline_browser.py`、`tests/unit/test_daily_report.py`、`tests/unit/test_generate_report.py`、`tests/unit/test_kline_report_payload.py`、`tests/unit/test_ui_kline_stats.py`、`ui/DESIGN.md`、`ui/server/kline.py`、`ui/server/tasks.py`、`ui/web/assets/views/kline.js`；未跟踪 `tests/unit/test_ui_tasks_chain.py`。
- 这些未提交改动集中在 K线图表/交易日回补/任务产物新鲜度，**不修复**本清单中的 HIGH 项（已逐文件核对 diff）。本报告对受影响文件同时标注了“工作区现状”。

---

## 1. 体检清单总览

| 编号 | 级别 | 层 | 一句话问题 | 关键证据 | 建议批次 |
|---|---|---|---|---|---|
| H-1 | HIGH | 数据更新 | 实际成功被判为失败；`daily_update.json` 停在 11-26 | `backfill_datasets.py:504-505,530`；`hourly_update.sh:176-190,404-417` | A |
| H-2 | HIGH | 数据更新/报告 | 真失败（ARKB）被埋没，报告“需查”被 17 条自动处理噪音占满；日志指引指向 11-08 旧文件 | `run_log` ARKB error；`hourly_update.sh:321-322`；`facts.py:83-107`；`freshness.py:187-208` | A |
| H-3 | HIGH | UI 总览 | 总览页回答不了“今天发生了什么/我该做什么”；含静态死占位 | `overview.js:6-68`；`views.py:184-199` | B |
| H-4 | HIGH | 日报呈现 | 316 行/1280 行可见文本、数据重复 5 处、矛盾徽标、技术噪音铺垫 | `reports/daily_liquidity/2026-12-17.md`；`render.py:1384-1397,1451-1467`；`freshness.py:71-75,211-234` | C |
| H-5 | HIGH | 产物治理 | 三套报告索引口径不一、global 索引停在 11-27；K线 143MB/19 run 无保留策略、时间戳标题 | `generate_report.py:265-327,414-418`；`reports/` 实测 | C |
| H-6 | HIGH | 入口闭环 | 报告给出的下一步在 UI 无按钮（`tga_forecast`、停用坏数据集） | `registry.py:49-167`；日报 L169/L188/L190 | B |
| H-7 | HIGH | UI 安全 | `data_backfill` 两个参数都可留空 → 空参等价于全量 2021→今回填 378+ 数据集 | `registry.py:119-128`；`backfill_datasets.py:84,595` | B |
| M-1 | MEDIUM | UI 任务中心 | 失败呈现 = 140 行原始日志 + 历史表 JSON 参数，没有结构化结果摘要 | `tasks.js:212-254`；`registry.py` 标签 | B |
| M-2 | MEDIUM | 状态文件 | `daily_update.json` schema 不承载计数/失败清单/报告结果/as-of | `hourly_update.sh:252-260` | A |
| M-3 | MEDIUM | 日报性能 | 单份 HTML 约 422KB（内嵌全量 facts JSON），iframe 预览偏重 | `render.py:1381,1475`；`reports/` 实测 | C |
| M-4 | MEDIUM | 数据集页 | 只有行数/起止，无最近成功、失败原因、checkpoint、陈旧标记，发现不了 ARKB | `views.py:230-263`；`datasets.js` | B |
| M-5 | MEDIUM | 日报呈现 | TGA 已过期 29 天，却仍占 76 行展示；每次重复长告警 | 日报 L169, L188, L190 | C |
| M-6 | MEDIUM | 运行方式 | UI 服务当前未运行；需手动 `bash ui/server/run.sh`，无常驻/一键启动 | `ui/README.md:17-26`；`curl /api/health` 失败 | B |
| L-1 | LOW | 文案 | 导航 `[1] status 总览` 中英混排；“今日流动性日报”实为最新一份 | `app.js:13-20`；`overview.js:47` | B |
| L-2 | LOW | 视觉 | `reports/index.html` 浅色 + `daily_liquidity/index.html` 深色科技风，两套风格 | 两文件实测 | C |
| L-3 | LOW | 报告中心 | TGA 分类 iframe 直接显示 .md 原文 | `generate_report.py:226`；`views.py:203-218` | C |
| L-4 | LOW | 日志 | 每次更新只有 `rc=`，没有每轮汇总行；`daily_batch.log` 仅 `daily` 子命令写 | `hourly_update.sh:165,321-322` | A |

---

## 2. HIGH 逐条

### H-1 数据更新“成功却报失败”，状态文件长期停滞

- **现象**：`hourly_update.sh run` 每轮耗时约 7 分钟后以“更新失败 (rc=1)”结束；`daily_update.json` 的 `finished_at` 停在 `2026-11-26T09:22:48Z`，日报因此固定显示“批次状态早于报告日”。
- **证据**：
  - [backfill_datasets.py](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L504-L505)：`status` 不在 `_OK_STATUSES` 且不是 `COVERED` 就进 `failed_records`（`PARTIAL` 被算作失败）；[L530](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L528-L530)：`return 1 if failed_records else 0`。
  - [hourly_update.sh](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh#L176-L190)：`do_round` 中 `rc -ne 0` 直接 `return`，跳过 TGA 派生重建与 `plot_*.py`。
  - [hourly_update.sh](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh#L404-L417)：`do_once` 只有 `rc == 0` 才写 `daily_update.json` 并执行 `run_daily_report`。
  - 实测日志：`var/log/hourly_update.log` 自 `2026-11-27 20:26` 至 `2026-12-18 20:30` 全部 `rc=1`；`var/run/daily_update.json` 仍为 `2026-11-26`。
  - 实测 `run_log`（12-18 批）：`FAILED` 仅 1 个（ARKB）+ 若干 `PARTIAL_SUCCESS`，`SUCCESS` 占绝大多数。
- **影响**：你想“更新一下看今天”，系统给你“失败”；报表天天“数据降级”；这直接制造“数据是不是坏了”的焦虑。
- **修复方向**：区分“成功带警告”与“硬失败”（`PARTIAL` / 自动丢弃的坏行不算硬失败）；无论成败都写批次摘要文件（计数 + 警告 + 失败明细 + 报告生成结果）；仅硬失败阻止 TGA/图表/报告后续步骤。
- **验收口径**：1 个 `PARTIAL` + 0 个 `FAILED` 时退出码 0 / 状态 `ok_with_warnings`，TGA、图表、日报全部执行且 `daily_update.json` 更新为当日；有 `FAILED` 时退出码 1，摘要列出 `dataset_id + error_summary`，UI 用一句话呈现。

### H-2 真正的持续失败被噪音淹没，日志指引失效

- **现象**：`sosovalue_etf_us_btc_ARKB_net_inflow` 连续 3 天失败（12-16/17/18），报告“需查”里没有它；报告顶端却列出 5 条以上 `CCXT:XXXUSDT ... non-whitelist skips ...`（全为已自动处理坏行）；“下一步：检查 var/log/daily_batch.log”指向的是 **2026-11-08** 的旧日志。
- **证据**：
  - `run_log` 最新 3 条 ARKB：`error_summary = "... ETF ticker not found: ARKB"`（`ProviderError`）。
  - [hourly_update.sh](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh#L321-L322)：`daily_batch.log` 只有 `do_daily` 才重定向写入；`run` / `loop` 经 `do_round` 只写终端（`daily_batch.log` 实测为 11-08 内容）。
  - [facts.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/facts.py#L83-L107)：30 天窗口内所有 `Q-NORM-SRC-ANOMALY` 不分类全量返回。
  - [freshness.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/freshness.py#L187-L208)：`source_anomaly` 的下一步固定写“检查上游是否已修正”，但正文没有真正的重要度排序。
  - 12-17 日报：出现 30 次 `CCXT:`、4 次 `YAHOO:`；`需查` 19 项中 17 项是 CCXT 自动处理。
- **影响**：你需要花力气在一堆“自动处理过的底层噪音”里找那一个真故障；看不到反而更焦虑。
- **修复方向**：把“硬失败（`run_log` FAILED/CANCELLED）与核心序列异常”置顶为“需你处理”；非核心且自动处理的 anomalies 折叠成一行计数 + 可展开明细；`run`/`loop` 同样落盘批次日志并附 `error_summary`。ARKB 先核对官方源，确认 ticker 失效后按既有规则通过 `dataset set-enabled` 停用（保留历史分区），不要删除数据。
- **验收口径**：打开当日日报，第一屏能直接看到“ARKB 采集失败：ETF ticker not found”或“已停用”；CCXT 噪音不再单独占行，只显示“17 个非核心数据集已自动跳过坏行（展开）”。

### H-3 UI 总览页回答不了“今天发生了什么 / 我该做什么”

- **现象**：总览页主体是 `daily_update.json` 原始字段表、四张文件卡片、一张 `run_log` 表和一个写着“快捷任务 M2 启用”的静态文本块；看不到 Regime、准备金水位、4 周变化、触发规则等日报里已有的核心结论。
- **证据**：
  - [overview.js](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/overview.js#L6-L20) 直接铺 `batch` 字段；[L22-L34](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/overview.js#L22-L34) 四个快捷任务只是表格文字，无点击事件；[L36-L52](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/overview.js#L36-L52) 标题写“今日流动性日报”，实际是 mtime 最新一份；[L54-L68](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/overview.js#L54-L68) recent runs 只有状态无原因。
  - [views.py](file:///Users/horsenli/Works/ChronoForge/ui/server/views.py#L184-L199)：`overview()` 只返回文件元数据，不读日报 JSON 的结论字段。
  - 只读实测接口输出：`batch.finished_at = 2026-11-26T09:22:48Z`；`latest_liquidity = 2026-12-17`；`viz_meta.data_cutoff = 2026-12-09`；`report_total = 52`。
- **影响**：每次打开控制台先看到“开发者的状态面板”，还需要自己点进报告找重点；总览制造焦虑而非安抚。
- **修复方向**：总览第一屏改为“最新日报摘要（1 行结论 + 3–5 个关键读数 + Regime）+ 需要关注事项（需你处理 / 等待发布 / 自动处理） + 主操作按钮（更新数据并生成日报、只生成日报）”；工程信息（run_log、锁、批次原始字段）收进“工程诊断”折叠区；删除死占位。
- **验收口径**：打开总览 1 屏内可回答：最新报告是哪天/as-of 哪天、现在是什么状态、变化是多少、有没有要处理的事；无“M2 启用”字样；每个按钮都有真实调用。

### H-4 每日流动性简报过载、重复、自相矛盾

- **现象**：`2026-12-17` 日报 Markdown 316 行 / 23.6KB，HTML 可见文本 1280 行；`2.992` 出现 11 次、`31.7` 出现 16 次；同一组事实在 摘要 / 关键指标 / 水位与变化 / 两池结构 / 因果链 反复出现；“数据缺口与新鲜度”“数据缺口”“新鲜度矩阵”三处重复；顶部同时显示绿色“批次 ok”和红色“数据降级”。
- **证据**：
  - 实测文本统计（`reports/daily_liquidity/2026-12-17.md`）：21 个 `##` 章节；`下一步` 出现 44 次；`正常` 出现 32 次。
  - [render.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/render.py#L1384-L1397)：`batch_tone` 只看 `status`，不判断陈旧；降级 badge 只有泛化文案。
  - [render.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/render.py#L1449-L1467)：`_gap_html` 位于顶部，直接列出全部 22 项缺口（含 CCXT 原始 ID）。
  - [freshness.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/freshness.py#L71-L75) 与 [L211-L234](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/freshness.py#L211-L234)：所有 `source_anomaly` 一律归入“需查”。
- **影响**：有效信息（准备金水位 / 变化 / 触发条件 / 需行动项）被重复与技术细节淹没，阅读成本高。
- **修复方向**：日报改为“结论先行 + 只讲一次”：① 一句话结论 + 3–5 个关键指标；② Regime 卡片；③ 需要你的关注（≤3 项，硬失败/核心缺口）；④ 图表；⑤ 分析（去重合并）；⑥ 附录（新鲜度矩阵、缺口明细、规则回测、逐日现金流表可折叠）；“自动处理”类 anomalies 折叠为计数；顶部徽标显示真实 as-of 与原因。
- **验收口径**：HTML 首屏即结论 + 关键读数 + 需关注项；同一数值不重复超过 2 次；正文中不直接出现 `CCXT:...`/`normalize source anomaly`；降级徽标点击可看具体原因。

### H-5 报告索引三分裂 + K线产物无限堆积

- **现象**：
  - UI `/api/reports` 实时扫描 **52** 份（流动性 13 / K线 19 / FDAM 12 / TGA 8）；
  - 流动性日报自己的 `reports/daily_liquidity/index.html` 最新 12-17（13 份）；
  - 根目录 `reports/index.html` 停在 **11-27**、只有 24 份；
  - `reports/kline_analysis/` 19 个 run 共 **143MB**（单 run 22MB，也有 9KB 的小 run），无清理逻辑，标题全部是 `K线报告 20261217T111737Z` 这类时间戳。
- **证据**：
  - [generate_report.py](file:///Users/horsenli/Works/ChronoForge/scripts/generate_report.py#L265-L327)：`build_reports_index` 只在菜单选 `hub` 时调用（[L414-L418](file:///Users/horsenli/Works/ChronoForge/scripts/generate_report.py#L414-L418)）；各报告脚本生成后不会刷新它。
  - 只读调用 `views.scan_reports()`：52 条；实测 `reports/index.html` 更新时间 `2026-11-27 20:51`。
  - `scripts/kline_analysis_report.py` 无 retention/prune 逻辑（全文件检索无匹配）。
- **影响**：你不知道该信哪个索引、哪个是最新；磁盘持续膨胀；K线下拉里 19 个时间戳分不清哪个有效。
- **修复方向**：只保留一个索引真源（UI 实时扫描或统一建索引函数，任务完成后自动刷新）；移除/重定向遗留 `reports/index.html`；K线与 FDAM/TGA 加保留策略（保留最近 N 天/份，归档不删除）；报告标题改为“日期 + 范围 + 覆盖数”（如 `2026-12-17 · 35/224 标的`）。
- **验收口径**：任一入口看到的报告数与最新日期一致；生成任意报告后索引自动更新；K线目录大小受控；报告下拉标题可读。

### H-6 报告给出的“下一步”在 UI 里不可执行

- **现象**：12-17 日报反复提示“请运行 `scripts/tga_forecast.py` 刷新预测”（TGA 预测停在 11-20，数据截止 11-18，已过期 29 天），但 UI 任务白名单里没有该任务；UI 也没有停用/启用数据集的入口（ARKB 这类坏数据集只能去终端处理）。
- **证据**：
  - [registry.py](file:///Users/horsenli/Works/ChronoForge/ui/server/registry.py#L49-L167)：11 个任务里无 `tga_forecast` / `tga_reconstruct` / dataset 启停。
  - 日报 L169、L188、L190；`forecast_runs` 最新 run 为 `2026-11-20`。
- **影响**：看到行动建议还得切终端查命令，焦虑感加剧；TGA 过期状态一直无法自愈。
- **修复方向**：白名单补 `tga_forecast`（可带日期）、`tga_reconstruct`、数据集启停；日报内的“下一步”与 UI 任务 hash 参数打通（如 `#/tasks?task=tga_forecast`）。
- **验收口径**：日报里的每条“下一步”在 UI 中有对应按钮或链接；TGA 刷新可从 UI 一键完成并回写最新 run。

### H-7 `data_backfill` 空参默认触发全量回填（误操作风险）

- **现象**：任务中心选“指定范围回填”，`entities` 与 `sources` 都不是必填；两栏留空点启动，argv 为空，等价于 `backfill_datasets.py` 默认：起始 **2021-01-01**、窗口 **86400s**、**无 `--due-only`**、全部已注册数据集（含 378 个 CCXT），可能耗时数小时且长时间占用写锁。
- **证据**：
  - [registry.py](file:///Users/horsenli/Works/ChronoForge/ui/server/registry.py#L119-L128)：`ParamSpec` 均 `required=False`，无静态参数。
  - [backfill_datasets.py](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L84)：`DEFAULT_START = datetime(2021, 1, 1)`；[L595](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L595)：`args.start or DEFAULT_START`；[L128](file:///Users/horsenli/Works/ChronoForge/scripts/backfill_datasets.py#L128)：默认窗口 86400s。
- **影响**：一次误点可能锁死更新入口数小时，且用户不知道为什么。
- **修复方向**：`data_backfill` 至少要求 `entities` 或 `sources` 之一（表单校验 + 后端校验双保险），或在任务说明中明示默认范围并提供 `--start/--end/--due-only`；空参直接拒绝（400）。
- **验收口径**：空参提交返回 400 并提示；表单在未填时禁用启动按钮；已填 `entities` 时可正常执行。

---

## 3. MEDIUM 逐条

### M-1 UI 任务中心的失败不可读

- **现象**：任务日志是 140 个数据集的逐行英文输出，结束时只有 `rc=1`；历史表 `params` 列是原始 JSON、任务名是脚本命令（`hourly_update.sh daily`）；“exit 2”虽被标成 success，但用户看不出“带警告成功”。
- **证据**：[tasks.js](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/tasks.js#L212-L254) 历史表结构；[tasks.py](file:///Users/horsenli/Works/ChronoForge/ui/server/tasks.py#L242-L248) exit 码映射；`registry.py` 任务标签。
- **方向**：任务结束输出结构化摘要（如“成功 139 · 警告 1 · 失败 1；失败：ARKB — ticker not found”），历史表展示中文任务名与摘要徽标，原始日志可展开；状态区分 `success / success_with_warnings / failed`。
- **验收**：一次更新后不展开日志即可知道成败与失败原因。

### M-2 `daily_update.json` 结构不承载摘要

- **现象**：只记录 `batch/started_at/finished_at/status/exit_code/sources/window/timeout`，没有各状态计数、失败清单、警告、TGA/报告生成结果、as-of。
- **证据**：[hourly_update.sh](file:///Users/horsenli/Works/ChronoForge/scripts/hourly_update.sh#L252-L260) `write_batch_status`。
- **方向**：schema 升版本，新增 `summary{success,partial,failed,cancelled}`、`failures[{dataset_id,error_summary}]`、`warnings_count`、`derived{ok}`、`report{status,path}`；旧字段保留兼容。
- **验收**：总览/报告读取同一份摘要即能显示“139 成功 / 1 警告 / 1 失败（ARKB）”。

### M-3 日报 HTML 体积偏大

- **现象**：单份 HTML 约 422KB（内嵌全量 `facts` JSON，含图表全量序列），13 份共约 4.8MB；iframe 内预览加载有可感知延迟。
- **证据**：[render.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/render.py#L1381)（`json.dumps(facts)`）、[L1475](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/render.py#L1475)；`reports/daily_liquidity/2026-12-17.html` 实测 422.6KB。
- **方向**：图表数据改为外置 `{date}.charts.json` 相对加载（保留无 JS 回退），或裁剪只供图表的冗余字段。
- **验收**：HTML 体积下降一个数量级且离线/file:// 仍可用（若外置需同目录相对路径，注意 file:// fetch 限制——可选把图表数据压缩为紧凑数组）。

### M-4 数据集页缺少健康度信息

- **现象**：只显示类型/实体/interval/行数/起止，没有最近成功时间、最近失败、checkpoint、陈旧标记；`run_log` 里的 ARKB 失败完全看不到。
- **证据**：[views.py](file:///Users/horsenli/Works/ChronoForge/ui/server/views.py#L230-L263) 注册表索引只取 `frequency/status/entity_id`；[views.py](file:///Users/horsenli/Works/ChronoForge/ui/server/views.py#L277-L335) 只扫 parquet 分组统计。
- **方向**：关联 `run_log`/`checkpoints`，加“最近成功/状态/最近错误”列与“最近更新”排序；失败行标红并可跳转任务中心。
- **验收**：打开数据集页可一眼看到 ARKB 失败与最后一次成功时间。

### M-5 TGA 过期章节仍占大量篇幅

- **现象**：TGA 预测过期 29 天，但“逐日现金流路径”表等仍完整展开 76 行，过期告警在不同章节重复 3 次。
- **证据**：`reports/daily_liquidity/2026-12-17.md#L186-L260`；[render.py](file:///Users/horsenli/Works/ChronoForge/src/chronoforge/report/render.py#L1003-L1041)。
- **方向**：过期时折叠为一条提示 + “立即刷新”（接 H-6 任务）；未过期时也默认折叠逐日表。
- **验收**：过期状态下 TGA 区块 ≤5 行且含一键刷新入口。

### M-6 UI 服务未常驻，启动有门槛

- **现象**：当前 `curl http://127.0.0.1:8501/api/health` 无响应；需手动 `uv sync --extra ui` 后 `bash ui/server/run.sh`。对“主要走 UI”的你来说，入口本身就是门槛。
- **证据**：[ui/README.md](file:///Users/horsenli/Works/ChronoForge/ui/README.md#L17-L26)。
- **方向**：提供 `scripts/start_ui.sh` 一键启动（检查依赖/端口/是否已运行/自动开浏览器），可选 launchd plist 模板；README 首屏给出最短路径。
- **验收**：一条命令启动并打开页面；重复启动幂等提示“已在运行”。

---

## 4. LOW 逐条

- **L-1** 导航文案 `[1] status 总览` 等中英混排（[app.js](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/app.js#L13-L20)）；总览卡片“今日流动性日报”实为最新一份（[overview.js](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/overview.js#L47)）→ 改为中文标签 + “最新日报（2026-12-17）”。
- **L-2** `reports/index.html` 是浅色简洁风，`reports/daily_liquidity/index.html` 是深色科技风，同一产品两套视觉 → 统一为深色科技风（符合你的视觉偏好）。
- **L-3** 报告中心 TGA 分类直接 iframe `.md` 原文（[generate_report.py](file:///Users/horsenli/Works/ChronoForge/scripts/generate_report.py#L226)）→ 增加只读 Markdown 渲染页或在 UI 内渲染。
- **L-4** `hourly_update.log` 每轮只有起止与 rc，没有“成功 X / 警告 Y / 失败 Z”汇总行；`daily_batch.log` 仅 `daily` 写，`run` 不留档 → 每轮追加一行摘要并统一批次日志路径。

---

## 5. 建议实施顺序（确认后按批次执行）

> 原则：每批独立验证、独立提交；不改已验收行为；先补失败用例再改代码。工作区现有未提交改动建议先确认提交或暂存，避免混入。

| 批次 | 目标 | 覆盖项 | 完成标志 |
|---|---|---|---|
| **A 语义止血** | 让“成功就是成功、失败能说清” | H-1, H-2, M-2, L-4 | 更新一轮后 `daily_update.json` 为当日、状态区分警告/失败、报告自动生成；摘要含失败原因；日志有每轮汇总 |
| **B 入口与总览** | 打开 UI 就知道今天怎样、下一步做什么、且不会误点 | H-3, H-6, H-7, M-1, M-4, M-6, L-1 | 总览首屏给结论 + 关注项 + 主操作；坏数据集可停用；tga_forecast 可从 UI 跑；空参回填被拒；任务结束给摘要 |
| **C 报告呈现与产物** | 让日报和索引一眼可读、产物受控 | H-4, H-5, M-3, M-5, L-2, L-3 | 日报结论先行/去重/技术细节折叠；单一索引自动刷新；K线保留策略落地；标题可读 |

### 5.1 最小优先建议

如果只想先做一件事：**批次 A 的 H-1 + H-2**。它直接消除“每天失败”的假信号，并把唯一真失败（ARKB）摆到台面上。之后再做批次 B 的总览重排。

### 5.2 需要你拍板的两个决策

1. **ARKB**：核对确认 ticker 失效后，是“停用（保留历史）”还是“修正注册到新 ticker”？（仓库既有规则：停用用 `dataset_registry.enabled=0`，不删历史分区。）
2. **工作区未提交改动**：先提交（16 个修改文件 + 1 个测试）再开始，还是保留在工作区继续叠加？

---

## 6. 审计边界与未覆盖

- UI 服务当前未运行，前端结论基于代码审读 + 视图函数的只读输出核验，未做浏览器端实测/截图；实施 B/C 批次时应补 Playwright 只读验收。
- 未运行任何测试；未修改源码、数据、checkpoint、报告。
- ARKB 的上游原因（ticker 更名/下架）仅基于本地 `run_log` 证据，未联网核实，需在实施前确认。
- `reports/` 体积统计基于 2026-12-24 当时目录状态（K线 143MB）；`viz` 数据截止 2026-12-09 为只读接口返回值。
