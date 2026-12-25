# ChronoForge UI 控制台设计

| 项 | 值 |
|---|---|
| 文档类型 | 设计文档（前端控制台） |
| 状态 | 草案 v2（已按 DESIGN-audit.md 清单修订，H/M/L 全部落实，见 §12 修订记录） |
| 位置 | `ui/`（本目录为 UI 子目录根） |
| 关联 | `scripts/generate_report.py`（报告入口，前端是其 GUI 等价物）、`visualization/`（既有数据可视化站点）、`scripts/hourly_update.sh`（调度脚本） |
| 日期 | 2026-12-09 |

---

## 1. 目标与范围

在 `ui/` 子目录建立 **本地 Web 控制台**，作为 ChronoForge 日常使用统一入口：

1. **信息展示** — 数据集状态、pipeline 运行状态、更新批次状态、报告索引
2. **脚本调用** — 通过白名单调用报告生成 / 数据刷新脚本，实时展示进度与日志
3. **报告浏览** — 分类浏览 `reports/` 下全部产物（流动性日报 / K线分析 / FDAM / TGA）
4. **K线形态查看** — 按 symbol × run 浏览形态（patterns）、信号（signals）、指标序列与 K 线
5. **数据刷新** — 触发 `backfill_datasets.py --due-only`、`hourly_update.sh daily/run` 等刷新动作
6. **既有站点入口** — 聚合 `visualization/` 流动性站点与 `reports/index.html` 报告中心

**非目标**（明确不做）：

- 不做多用户 / 鉴权（仅本机 127.0.0.1 使用）
- 不做任意命令执行（仅白名单脚本）
- 不修改数据管道行为（前端只读数据、只触发既有脚本，复用现有锁模型）
- 不替代 `visualization/` 数据可视化站点（嵌入复用）

## 2. 现状盘点（设计依据）

| 资产 | 位置 | 前端如何利用 |
|---|---|---|
| 报告交互入口 | `scripts/generate_report.py`（菜单 + 参数规格 + 全链路编排） | 白名单任务注册表直接复用其 `SCRIPT_PATHS` / `REPORT_PARAMS` / `CHAIN_REPORTS` |
| 流动性日报 | `reports/daily_liquidity/{date}.html/.json/.md` | 报告中心浏览；`.json` 可抽取关键读数做总览卡片 |
| K线分析 | `reports/kline_analysis/<run_id>/`（`manifest.json`、`datasets/<key>.json`、`analysis.db`） | K线形态浏览器数据源；`datasets/*.json` 含 `summary/indicators/structure/patterns/signals/series` |
| FDAM | `reports/fdam/*.html`（模型 HTML + 计算卡） | 报告中心浏览 |
| TGA | `reports/tga/*.md` | 报告中心浏览 |
| 调度状态 | `var/run/daily_update.json`（batch/status/exit_code/started_at/finished_at） | 总览页"最近批次"卡片 |
| 写锁 | `var/run/update-write.lock`、`var/run/hourly-update.lock` | UI 写任务经 TaskManager 以同款 mkdir+pid 原语获取写锁，避免与调度互踩（§6） |
| 日志 | `var/log/*.log`、`var/log/chronoforge.jsonl` | 任务详情页可回查 |
| 数据集统计 | `scripts/dataset_stats.py`（只读扫描 parquet + 注册表） | 其任务保留为快照留档；数据集页数据源改为 views 层 DuckDB 直扫（§8/P5） |
| 可视化站点 | `visualization/index.html`（18 卡片 + 3 Dashboard，离线 ECharts） | iframe 嵌入 + `export_data.py` 封装为任务（不用 refresh.sh，其会打开浏览器） |
| 图表库 | `visualization/vendor/echarts.min.js`（本地 5.5.1） | 直接复用，K线/趋势图零新增依赖 |

## 3. 总体架构

```
┌───────────────────────── 浏览器 (localhost:8501) ─────────────────────────┐
│  ui/web/ 静态前端（原生 HTML/JS/CSS，无构建）                              │
│  P1 总览 │ P2 任务中心 │ P3 报告中心 │ P4 K线形态 │ P5 数据集 │ P6 可视化   │
└───────────────▲─────────────────────────────────────────▲─────────────────┘
        REST/SSE│                                         │静态托管
┌───────────────┴─────────────────────────────────────────┴─────────────────┐
│  ui/server/ FastAPI（仅绑定 127.0.0.1）                                    │
│  ┌──────────┐ ┌──────────────┐ ┌──────────────────────────────────────┐   │
│  │ views.py │ │ tasks.py     │ │ registry.py（白名单任务注册表）        │   │
│  │ 只读视图  │ │ 子进程管理    │ │ 复用 generate_report.py 参数规格       │   │
│  └────▲─────┘ └──────▲───────┘ └──────────────────────────────────────┘   │
└───────│──────────────│────────────────────────────────────────────────────┘
        │              │ subprocess（uv run python scripts/xxx.py）
┌───────┴──────────────┴────────────────────────────────────────────────────┐
│  既有资产（不改动）：                                                       │
│  data/canonical/** (Parquet) │ meta/chronoforge.db │ reports/** │ var/**   │
│  scripts/*.py │ visualization/ │ hourly_update.sh                          │
└───────────────────────────────────────────────────────────────────────────┘
```

核心原则：

- **后端薄**：只做「读文件 / 查只读服务 / 跑白名单子进程」，零业务逻辑（与 CLI 薄层原则一致）
- **前端静态**：无 Node 构建链，ECharts 引用静态挂载的本地 vendor（`/viz/vendor/echarts.min.js`，不复制双份），页面离线可用（与 `visualization/` 惯例一致）
- **只读优先**：所有展示类 API 只读 `data/`、`meta/`、`reports/`、`var/`
- **脚本调用 = 既有入口的参数化转发**：不重新实现报告逻辑，等价于在终端敲对应命令

## 4. 技术选型对比

### 4.1 后端（脚本调用必须有本地服务，纯静态不可行）

| 维度 | FastAPI + uvicorn（推荐） | Flask | Node 中间层 |
|---|---|---|---|
| 与项目栈一致性 | Python 3.12，pydantic 同源 | Python | 引入 JS 运行时，异构 |
| SSE / 异步任务 | 原生 async 支持 | 需扩展 | 原生 |
| 依赖增量 | fastapi + uvicorn（2 包，纯 Python） | flask | node 全套 |
| 类型校验 | pydantic v2（项目已用） | 手工 | 手工 |
| 结论 | **采用** | 备选 | 排除 |

### 4.2 前端形态

| 维度 | A. 原生多页/单页无构建（推荐） | B. Vite + Vue/React SPA | C. 纯静态生成 |
|---|---|---|---|
| 调用脚本/进度 | 通过后端 API | 通过后端 API | 不支持（致命） |
| 构建链 | 无 | Node + Vite | 无 |
| 与 visualization/ 风格一致性 | 高（同范式） | 低 | 高 |
| 可维护性 | 中（模块化 ES modules 缓解） | 高 | 低 |
| 适用 | 个人本地工具 ✔ | 团队大型前端 | 仅浏览 |
| 结论 | **采用**（方案 A） | 备选（页面多后可迁移） | 排除 |

> 决策：**FastAPI + 原生前端**。理由：单人本地工具、复用本地 ECharts、与现有两个站点（`visualization/`、`reports/index.html`）范式统一、依赖增量最小。若未来页面膨胀再迁 Vite 不冲突（API 层不变）。

## 5. 目录结构

```
ui/
├── DESIGN.md                  # 本文档
├── mockups/
│   └── mockup-c-console.html  # 选定风格 C：终端控制台（视觉规格基准）
├── server/
│   ├── __init__.py
│   ├── app.py                 # FastAPI 入口：路由 + 静态托管（/reports /viz）+ Host/Origin 校验
│   ├── registry.py            # 白名单任务注册表（脚本/参数/说明/产物路径）
│   ├── tasks.py               # TaskManager：子进程（进程组）、写锁获取、日志缓冲、SSE、取消
│   ├── views.py               # 只读视图：overview / datasets / reports / kline
│   └── run.sh                 # 启动脚本（uv run uvicorn --host 127.0.0.1 --workers 1，
│                              #   端口取 CHRONOFORGE_UI_PORT，默认 8501）
└── web/
    ├── index.html             # 单页壳（左侧导航 + 视图容器）
    ├── assets/
    │   ├── styles.css
    │   ├── api.js             # REST/SSE 封装
    │   ├── components.js      # 卡片/表格/任务条/K线图 等渲染组件
    │   └── views/             # 每页一个模块：overview.js / tasks.js / reports.js
    │                          #   / kline.js / datasets.js / viz.js
    └──（无 vendor/：ECharts 引用 /viz/vendor/echarts.min.js 挂载路径，避免双份维护）
```

## 6. 白名单任务注册表（registry.py）

前端可调用的脚本全部显式注册，每条含：`id`、`label`、`argv 模板`、`参数 schema`、
`并发类别`、`产物路径推断`。首版与 `generate_report.py` 菜单一一对应：

| task id | 命令 | 类别 | 说明 |
|---|---|---|---|
| `report_chain` | `generate_report` 全链路顺序：liquidity → kline → fdam → fdam_card | 写 · 互斥 | 等价菜单「全链路」；步骤级进度 [1/4]；liquidity exit 3 中止链（同 `generate_report.py::run_chain`）；超时 = 各步之和 + 余量（≥30 分钟） |
| `report_liquidity` | `scripts/daily_liquidity_report.py --date {date}` | 写 · 互斥 | 流动性日报 |
| `report_kline` | `scripts/kline_analysis_report.py [--symbol ×n] [--limit] [--source] [--replay]` | 写 · 互斥 | K线形态报告 |
| `report_fdam` | `scripts/generate_fdam_html.py` | 写 · 互斥 | FDAM HTML 再生成 |
| `report_fdam_card` | `scripts/fdam_attention.py` | 写 · 互斥 | FDAM 计算卡（耗时数分钟） |
| `data_due` | `scripts/backfill_datasets.py --due-only --window-seconds 21600` | 写 · 互斥 | 到期数据刷新；运行全程由 TaskManager 持有 update-write.lock（§6，防与调度器并发写） |
| `data_backfill` | `scripts/backfill_datasets.py [--entities ×n] [--sources ×n]` | 写 · 互斥 | 指定范围回填（P5「补齐」预填 entities=注册表 entity_id） |
| `data_daily` | `scripts/hourly_update.sh daily` | 写 · 互斥 | 每日批次 + 日报（自带超时与状态文件） |
| `data_run` | `scripts/hourly_update.sh run` | 写 · 互斥 | 手动全量一轮 + 日报 |
| `viz_refresh` | `uv run python visualization/export_data.py` | 写 · 互斥 | 刷新可视化站点数据（直接调导出脚本；不调 refresh.sh 以免打开浏览器） |
| `dataset_stats` | `scripts/dataset_stats.py --out var/run/dataset_stats_ui.txt` | 读 · 可并行 | 快照留档（人读文本）；数据集页数据源不解析它（§8/P5） |

约束：

- **互斥类别（写）全局同时只允许 1 个任务**，且按任务类型持有
  `var/run/update-write.lock`（M2 实现细化）：
  - **Python 任务**（脚本自身不持锁）：TaskManager 运行**全程**持有该锁，mkdir+pid
    原语与 `hourly_update.sh::acquire_write_lock` 完全一致（同路径、同陈旧锁清理、
    同「等待上限后失败」语义；等待上限取 UI 侧较短值 `CHRONOFORGE_UI_LOCK_WAIT_S`
    默认 10s，避免 HTTP 请求长阻塞），写锁在 `POST /api/tasks` 内同步获取，
    冲突直接 409；
  - **shell 包装任务**（data_daily/data_run）：`hourly_update.sh` 自身获取同一把锁
    （hourly_update.sh:299/:396），TaskManager 仅启动前检查占用并拒绝，不与子进程
    重复持锁——否则 shell 会等待 300s 后超时失败；
  - 写类别另以服务端内存写槽全局串行（同一进程内 UI 任务互斥）。
  **不做「启动前只查一次」的 TOCTOU 检查**——Python 任务的持锁窗口覆盖子进程整个
  生命周期。
  `var/run/hourly-update.lock`（loop 单例）仅展示为提示信息，不阻断（loop 常驻属正常态）。
- 子进程工作目录 = 项目根；`uv run` 执行；透传 `HTTP(S)_PROXY` 与 `.env`。
- 超时上限按任务配置（fdam_card 15 分钟、daily 20 分钟、其余默认 10 分钟）；链路任务
  超时 = 各步之和 + 余量（≥30 分钟）。超时与取消的信号策略见下条。
- 链路步骤产物按**本轮新鲜度**判定（口径同
  `generate_report.py::collect_fresh_artifacts`：产物 mtime ≥ 步骤开始时刻），
  逐步记录进 `steps[].artifacts`；步骤 exit 0 但无新产物时在日志显式标注
  （liquidity exit 0 = 本轮无需生成：非交易日回补对象已存在，或显式指定了
  非交易日——原因见脚本输出）。流动性日报默认口径：美东非交易日自动回补
  上一交易日的缺失日报，已存在则 exit 0 跳过（2026-12-14 全链路缺陷修复，
  消除非交易日静默跳过造成的「报告没生成」误会）。
  运行级 `artifacts` = 各步骤新鲜产物并集——跳过/失败步骤的旧产物不得混入，
  避免报告中心未更新却被产物列表误导。
- 取消/超时信号分级（对齐各脚本既有中断语义）：
  - **Python 脚本**（报告/回填/dataset_stats）：SIGINT → 宽限 5s → SIGTERM → SIGKILL。
    `backfill_datasets.py` 的中断安全路径（当前窗口记 CANCELLED、未启动任务取消、
    已落盘数据保留、重跑自动续传）建立在 KeyboardInterrupt（SIGINT）之上，SIGTERM
    默认处理不触发该路径；
  - **shell 包装**（data_daily/data_run）：SIGTERM（`hourly_update.sh` 的
    `on_interrupt` 已处理 TERM 且 EXIT trap 兜底清锁）。
  前端不做额外恢复，恢复语义完全交给脚本自身。

## 7. API 设计

### 7.1 只读视图（GET）

| 端点 | 返回 | 数据来源 |
|---|---|---|
| `GET /api/health` | `{ok, locks:{write,loop}, version}` | var/run 锁目录 |
| `GET /api/overview` | 最近批次状态（`daily_update.json`）、最近 run_log 10 条、报告计数（按类）、任务运行中标记、可视化 as-of | var/、meta/、reports/ |
| `GET /api/datasets` | canonical 分组统计（实体/interval/行数/时间范围/dataset_id） | views 层 DuckDB **in-memory** 直扫 canonical parquet + 注册表（不解析 dataset_stats.py 文本快照、不触碰 meta/query.duckdb catalog）；两级 dataset 关联**直接复用 dataset_stats.py::match_datasets**（importlib 加载）；按类型缓存 TTL 600s（实测单类型直扫 <2s，保守取 600s）+ `refresh=1` 强制重扫 |
| `GET /api/reports` | 分类报告索引（title/路径/mtime/size） | 复用 `generate_report.py::scan_reports` 同款 glob |
| `GET /api/kline/runs` | run 列表（run_id/generated_at/ok·skipped·error 计数） | `reports/kline_analysis/*/manifest.json` |
| `GET /api/kline/datasets?run_id=` | 该 run 数据集清单（key/symbol/source/timeframe/summary） | `datasets/*.json` 顶层 `dataset`+`summary` |
| `GET /api/kline/patterns?run_id=&key=` | patterns + signals 全量 | 对应 `datasets/<key>.json` |
| `GET /api/kline/bars?run_id=&key=&limit=` | 最近 N 根 OHLCV + 指标序列（合并 `series` 与 canonical parquet，前端画蜡烛） | `datasets/<key>.json` 提供映射（`dataset.dataset_id`/`canonical_entity`/`timeframe`）→ DuckDB **in-memory** 直扫 `data/canonical/OHLCV` 对应 `entity=/year=/month=` 分区（不依赖 meta/query.duckdb catalog） |
| `GET /api/reports/latest-liquidity` | 最近一份日报 `.json` 关键读数 | `reports/daily_liquidity/*.json` |

缓存策略：`datasets` 类型扫描缓存 600s + `refresh=1` 手动重扫；`reports`/`kline` 每次直读（本地文件，毫秒级）；总览实时读。

### 7.2 任务（POST / SSE）

| 端点 | 方法 | 说明 |
|---|---|---|
| `POST /api/tasks` | 启动 | body `{task_id, params}` → 校验白名单/参数 schema + 获取写锁（失败即拒绝）→ `{task_run_id}` |
| `GET /api/tasks` | 列表 | 历史任务（内存 + `var/run/ui_tasks.json` 持久化最近 50 条；写入采用项目既有 temp→fsync→rename-swap 原子写） |
| `GET /api/tasks/{id}` | 详情 | 状态（queued/running/success/failed/timeout/cancelled）、退出码、产物路径 |
| `GET /api/tasks/{id}/stream` | SSE | 实时日志行推送（子进程 stdout/stderr 逐行）+ 状态终态事件 |
| `POST /api/tasks/{id}/cancel` | 取消 | 见 §6 取消语义 |

任务状态机：

```
queued → running → success │ failed │ timeout │ cancelled
```

退出码映射沿用各脚本既有约定（0 正常 / 3 生成失败 / 2 数据降级但仍产出 → 标注 warning）。

### 7.3 静态托管

| 路径 | 指向 |
|---|---|
| `/` | `ui/web/index.html`（控制台单页） |
| `/reports/` | `reports/`（报告中心产物直接浏览，含各分类 index.html） |
| `/viz/` | `visualization/`（流动性站点 iframe 嵌入） |

## 8. 页面模块详设

### P1 总览 Dashboard

- 顶部状态条：最近批次状态（`daily_update.json` 的 status/finished_at/exit_code）、写锁状态、运行中任务
- 卡片：今日流动性日报入口、最新 K线 run（ok/skipped/error）、FDAM 最新计算卡、可视化 as-of
- 最近 pipeline run 表（`pipeline status --last 10` 等价，读 meta run_log）
- 快捷动作：全链路、到期刷新（跳转任务中心并预填）

### P2 任务中心

- 左：任务目录（白名单分组：报告生成 / 数据刷新 / 维护），点选展开参数表单（由 registry 的参数 schema 渲染：日期选择、symbol 多选、开关）
- 右：运行面板 —— 启动按钮 → SSE 日志流（终端样式滚动）、进度提示（解析脚本单行 `\r` 进度行）、终态横幅 + 产物链接（复用 `report_artifacts` 推断）
- 下：任务历史表（时间/任务/参数摘要/状态/耗时/产物链接）
- 锁冲突时表单禁用 + 原因提示

### P3 报告中心

- 分类 Tab（流动性 / K线 / FDAM / TGA），按 mtime 倒序卡片或表格
- 点击 → iframe 内嵌预览（HTML/MD），MD 用只读渲染
- 每分类顶部「重新生成」按钮 → 跳任务中心预填
- 数据源与 `reports/index.html` 同款 glob，保持口径一致

### P4 K线形态浏览器（核心差异化页面）

- 筛选区：run 下拉（默认最新，支持 `#/kline?run=&key=` 预选）、symbol 单选下拉（顶部「前一个/后一个」按钮按下拉顺序循环切换）、方向/形态类型过滤
- 主区：ECharts 蜡烛图（canonical OHLCV 最近 N 根，interval 按 series 间距推断）+ EMA144/169 + Vegas 1x/2x/4x 通道带 + envelope/segment 可选直线叠层（按钮切换；区间内所有与显示窗口相交的 envelope/segment 全部绘制，跨窗口端点 clamp 后按 k·index+b 线性外推，segment 按 direction 虚线着色；远端外推线会拉伸 y 轴，可用开关关闭图层）
- 形态层：`patterns` 以 markArea 区间叠加（多空方向着色，区间标签显示类型与分数；点击交互暂未实现）
- 侧栏：该 symbol 的 `summary`（趋势/涨跌幅/ATR%）、`signals` 列表、`structure`（最新 ZigZag 极性/包络；reversal_points/segments 全量入 json 不截断，UI 按显示窗口过滤）
- 底部：形态统计表（跨 symbol 汇总当前 run 的 patterns 按 type 计数）

### P5 数据集浏览

- 表格：类型/实体/interval/行数/起始~结束/dataset_id（views 层 DuckDB in-memory 直扫 canonical parquet + 注册表，不解析 dataset_stats 文本快照）
- 搜索 + 源/类型过滤；行内「补齐此数据集」→ 任务中心预填 backfill 参数
- 顶部快照生成时间（读 `var/run/dataset_stats_ui.txt` 头部，仅供留档参考）+「生成快照」按钮（触发 `dataset_stats` 读任务）

### P6 可视化站点入口

- iframe 全高嵌入 `/viz/`（即 `visualization/index.html`）
- 「刷新数据」按钮 → `viz_refresh` 任务（export_data.py 导出，不开浏览器）；完成后提示 reload iframe
- 保留直达链接（新窗口打开）

## 9. 安全与运行约束

1. **绑定**：uvicorn `--host 127.0.0.1 --workers 1`（多 worker 会使内存任务表与 SSE 订阅分裂）；端口取 `CHRONOFORGE_UI_PORT`（默认 8501）；不做鉴权，文档注明勿暴露公网
2. **请求来源校验**（127.0.0.1 绑定不能防浏览器侧 CSRF / DNS rebinding）：服务端校验 `Host`/`Origin` ∈ {`127.0.0.1:8501`, `localhost:8501`}；所有 POST 强制 `Content-Type: application/json` + 自定义头 `X-CF-UI: 1`（触发 CORS 预检，天然拦截跨站表单/简单请求）；GET 不变
3. **白名单**：任务表外无任何执行路径；参数经 pydantic schema 校验（日期格式、symbol 字符集 `^[A-Z0-9^.\-]{1,20}$` 等）
4. **只读边界**：GET 端点对 `data/`、`meta/` 只读；写操作仅经白名单子进程
5. **锁感知**：见 §6；前端展示锁状态但不提供绕过
6. **进程治理**：子进程以 `start_new_session` 独立进程组启动，取消/超时按进程组整体终止，防孤儿进程继续写数据；服务重启时按 pid 记录将遗留 running 任务标记 `interrupted` 并清理孤儿
7. **资源**：子进程输出环形缓冲（最新 5000 行）防内存膨胀；日志文件仍由脚本自身落 `var/log/`
8. **时区**：展示统一 Asia/Shanghai，日期参数默认沿用各脚本口径（流动性 = 美东当日）

## 10. 实施阶段

| 阶段 | 内容 | 验收 |
|---|---|---|
| M1 只读骨架 | server 骨架 + 静态托管 + `/api/health` `/api/overview` `/api/reports` + P1/P3 页面 | 浏览器可浏览全部报告与状态 |
| M2 任务执行 | tasks.py + registry + SSE + P2 页面 + 写锁获取（§6）+ 来源校验（§9） | 可跑通全链路，日志实时可见，写锁冲突被拒，跨站 POST 被拒 |
| M3 K线浏览器 | `/api/kline/*` + P4 页面（ECharts 蜡烛 + 形态叠加） | 选 run/symbol 可看形态与信号 |
| M4 数据集与打磨 | `/api/datasets` + P5 + P6 嵌入 + 快照缓存 + 样式统一 | 全部页面可用，任务历史持久化 |

每阶段独立提交；`ui/` 内运行产物（任务快照等）按既有惯例进 `.gitignore`。

## 11. 页面风格选型（已定）

三个候选风格示例（深色科技风 / 浅色工作台 / 终端控制台）经对比，**选定风格 C：
终端控制台**（等宽字体、暗绿主题、命令面板式任务发起）；另两个示例已删除。

视觉规格以 [mockups/mockup-c-console.html](mockups/mockup-c-console.html) 为准：
总览 / 任务中心 / 报告中心 / K线形态 / 数据集 五个视图的信息布局、
侧栏树形导航 + 命令面板任务发起、终端式 SSE 日志面板。按 §10 阶段实施。

---

## 12. 审计修订记录

依据 [DESIGN-audit.md](DESIGN-audit.md)（2026-12-09，结论 NOT READY）逐项修订：

| 发现 | 级别 | 修订位置 |
|---|---|---|
| data_due 绕过写锁 / 启动前检查属 TOCTOU | H-1 | §6 互斥约束（全程持锁 + mkdir+pid 原语对齐）、§7.2 `POST /api/tasks` |
| 取消信号 SIGTERM 不触发脚本中断安全路径 | H-2 | §6 取消/超时信号分级（Python 任务 SIGINT 优先） |
| viz_refresh 误述 refresh.sh 行为 | M-1 | §2、§6 表、§8/P6（改调 export_data.py） |
| report_chain 默认超时不足 | M-2 | §6 表与超时约束（各步之和 ≥30 分钟 + 步骤级进度） |
| localhost CSRF / DNS rebinding | M-3 | §9.2 请求来源校验 |
| dataset_stats 文本解析脆弱 | M-4 | §2、§7.1、§8/P5（改 views 层 DuckDB 直扫） |
| workers=1 与孤儿进程治理 | L-1 | §9.1、§9.6 |
| ui_tasks.json 原子写 | L-2 | §7.2 |
| ECharts vendor 双份维护 | L-3 | §3 核心原则、§5（引用 /viz/vendor 挂载，不复制） |
| bars 映射与并发读细节缺失 | L-4 | §7.1 bars 行 |
| 端口/主机硬编码 | L-5 | §5 run.sh、§9.1 |

修订后 H/M 卡控项全部闭环，L 级随实现吸收 → 状态转为 **READY（可进入 M1 实施）**。

---

## 13. 实施补记（M1–M4）

实施中的口径细化与实测结论（均已落代码注释）：

| 项 | 说明 |
|---|---|
| 写锁持有方式（M2） | Python 任务由 TaskManager 全程持锁；shell 包装任务（daily/run）由 hourly_update.sh 自身持锁，TaskManager 仅启动前检查——避免与 shell 的 300s 等待互踩（§6） |
| K线周期口径（M3） | 个别 run 的 dataset json `timeframe` 标注与实际分析数据不一致（*1d* json 实际含 4h bars）；bars 查询的 interval 从 series 时间戳中位数间距推断，保证指标/形态叠层与蜡烛同口径 |
| 数据集缓存 TTL（M4） | DuckDB in-memory 直扫实测单类型 <2s（远快于 dataset_stats.py 的 pyarrow 逐文件 ~30s），TTL 取 600s + `refresh=1` 手动重扫 |
| 数据集两级关联（M4） | 直接复用 dataset_stats.py::match_datasets（importlib 加载，单实例缓存）：OHLCV 分区实体（如 `CCXT-BINANCE:BTCUSDT:SPOT`）与注册表 entity_id（如 `BTCUSDT`）需标识符分段消歧，精确匹配仅覆盖 FLOW/NUMBER |
| 静态托管（M4） | `/reports/`、`/viz/` 挂载需 `html=True` 才能在目录根自动服务 index.html（P6 iframe 依赖） |
| 时区统一展示（M4 后打磨） | §9.8 落地：前端展示层统一转换为 Asia/Shanghai（Intl formatter）；已知口径按 UTC 语义解析——ISO 带 Z/±tz、naive ISO（chronoforge 全库 naive=UTC，meta.py `datetime.now(UTC).replace(tzinfo=None)` 口径）、`… UTC` 文本；无法解析的口径如实显示原文不猜时区。覆盖总览/任务历史/报告中心/数据集/kline 图轴与标注/页脚；API 载荷仍返回原始字符串（证据不变形） |
| 形态浏览器审计修复（M4 后） | 2026-12-11 只读审计（docs/review/2026-12-11-kline-browser-audit.md，NOT READY）按 G-K1~G-K6 修复：h() 布尔属性、tooltip OHLC 五维解构、json 截断上限 300+显式标记、fetch_bars 按 interval 过滤（错标根因）、前端状态机；并按用户需求落地 series 1000 根 / 默认显示 500 根 / Vegas 1x·2x·4x 通道带 / envelopes 全保留直线图层；历史错标 run 保留，口径以新 run 为准 |
| 形态浏览器 structure 全保留 + 数据集切换（M4 后） | 2026-12-12：structure 的 reversal_points/segments 全量入 json（原 `[-6:]`/`[-3:]` 截断致 segment 只画最后两个极点），payload 透传去掉 `[-40:]` 截断，UI 按显示窗口过滤；顶部「前一个/后一个」按钮按数据集下拉顺序循环切换；口径以重跑 run（≥20261211T230354Z）为准，历史 run 数据不全 |
