# ChronoForge UI 控制台

本目录是 ChronoForge 的**本地 Web 控制台**：信息展示与脚本调用的统一入口。
设计文档见 [DESIGN.md](DESIGN.md)（含选型对比、API 契约、审计修订记录与实施补记），
审计报告见 [DESIGN-audit.md](DESIGN-audit.md)。

```
┌─ 浏览器 (127.0.0.1:8501)
│   ui/web/ 静态前端（原生 HTML/JS，无构建，ECharts 引用 /viz/vendor 挂载）
├─ FastAPI (仅 127.0.0.1，单 worker)
│   ui/server/ 只读视图 + 白名单任务执行 + SSE 日志流
└─ 既有资产（不改动）：data/ meta/ reports/ var/ scripts/ visualization/
```

## 快速开始

```bash
# 安装（ui 可选依赖组：fastapi + uvicorn）
uv sync --extra ui          # 或 pip install -e '.[ui]'

# 启动（绑定 127.0.0.1:8501，workers 固定 1）
bash ui/server/run.sh

# 打开
open http://127.0.0.1:8501
```

端口可用 `CHRONOFORGE_UI_PORT` 覆盖（默认 8501）。

## 页面

| 导航 | 视图 | 内容 |
|---|---|---|
| `[1] status` | 总览 | 每日批次状态（`var/run/daily_update.json`）、最新报告卡片、最近 10 条 pipeline run、快捷动作 |
| `[2] run` | 任务中心 | 白名单脚本调用（参数表单）、SSE 实时日志、取消、任务历史（最近 50） |
| `[3] reports` | 报告中心 | 分类浏览 `reports/` 全部产物（口径同 `generate_report.py::scan_reports`），iframe 内嵌预览 |
| `[4] kline` | K线形态浏览器 | ECharts 蜡烛图 + EMA/Vegas 叠层 + 形态 markArea + 信号标注；summary/signals/structure 侧栏；跨 symbol 形态统计 |
| `[5] datasets` | 数据集浏览 | canonical 分组统计（DuckDB 直扫 + 注册表两级关联）、搜索/类型筛选、「补齐」预填 backfill、「生成快照」 |
| `[6] viz` | 可视化站点 | iframe 嵌入 `visualization/`，一键刷新数据 |

路由支持 hash 参数跨视图预填，如 `#/tasks?task=data_backfill&entities=BTCUSDT`。

## 白名单任务

可调用的脚本全部显式注册在 `ui/server/registry.py`（表外无任何执行路径）：
全链路报告、流动性日报、K线分析、FDAM HTML/计算卡、到期刷新、指定范围回填、
每日批次、手动全量、可视化数据刷新、数据集统计快照。

- **写类别全局互斥**：Python 任务运行全程持有 `var/run/update-write.lock`
  （mkdir+pid 原语与 `hourly_update.sh` 一致，冲突 409）；shell 包装任务
  （daily/run）由脚本自身持锁，UI 仅做占用检查。
- **取消/超时信号分级**：Python 任务 SIGINT → 5s → SIGTERM → SIGKILL
  （对齐脚本 KeyboardInterrupt→CANCELLED 续传语义）；shell 任务 SIGTERM。
- **历史持久化**：`var/run/ui_tasks.json`（原子写，保留 50 条）；服务重启时
  遗留 running 任务标记 interrupted 并清理孤儿进程组。
- **任务日志**：环形缓冲 5000 行，经 SSE 推送（`GET /api/tasks/{id}/stream`）。

## API 摘要

| 端点 | 说明 |
|---|---|
| `GET /api/health` | 存活 + 写锁/loop 锁状态 |
| `GET /api/overview` | 总览聚合（批次/run_log/报告计数/各产物 as-of） |
| `GET /api/reports` | 报告索引（复用 `generate_report.py::scan_reports`） |
| `GET /api/datasets?types=&refresh=1` | canonical 统计（DuckDB in-memory 直扫，按类型缓存 TTL 600s） |
| `GET /api/kline/runs` / `datasets` / `patterns` / `bars` / `stats` | K线形态浏览器数据 |
| `POST /api/tasks` / `POST /api/tasks/{id}/cancel` | 启动 / 取消（需 `Content-Type: application/json` + `X-CF-UI: 1` 头） |
| `GET /api/tasks` / `{id}` / `{id}/stream` / `registry` | 历史 / 详情 / SSE / 白名单 schema |

静态托管：`/reports/` → `reports/`，`/viz/` → `visualization/`（均 `html=True`）。

## 安全边界

- 仅绑定 `127.0.0.1`；Host/Origin 校验拒绝非本机主机名（防 DNS rebinding）；
  所有 POST 强制 JSON + 自定义头（触发 CORS 预检，拦截跨站表单）。
- GET 端点对 `data/`、`meta/` 只读（SQLite `mode=ro`）；写操作仅经白名单子进程。
- 不做鉴权——**勿暴露公网**。

## 展示口径

- **时区**：所有时间统一转换为 Asia/Shanghai 展示（`components.js::fmtTime/fmtDay`）；
  已知口径按 UTC 语义解析（chronoforge 全库 naive=UTC）；解析不了的口径如实显示原文。
  API 载荷仍返回原始字符串。
- **K线周期**：`bars` 的 interval 从 dataset json 的 series 时间戳间距推断
  （个别 run 的 `timeframe` 标注与实际分析数据不一致），保证指标/形态叠层与蜡烛同口径。
- **数据集统计**：不解析 `dataset_stats.py` 文本快照，直接 DuckDB 直扫 parquet；
  快照任务仅作留档。

## 文件结构

```
ui/
├── DESIGN.md / DESIGN-audit.md   # 设计文档 / 审计报告
├── mockups/mockup-c-console.html # 视觉规格基准（风格 C：终端控制台）
├── server/
│   ├── app.py                    # FastAPI 入口：路由 + 静态托管 + Host/Origin 校验
│   ├── registry.py               # 白名单任务注册表 + 参数校验
│   ├── tasks.py                  # TaskManager：子进程/写锁/SSE/取消/恢复
│   ├── views.py                  # 只读视图：overview / reports / datasets
│   ├── kline.py                  # K线只读视图（runs/datasets/patterns/bars/stats）
│   └── run.sh                    # 启动脚本（127.0.0.1 单 worker）
└── web/                          # 静态前端（无构建；index.html + assets/）
```

运行产物（均已 gitignore）：`var/run/ui_tasks.json`、`var/run/dataset_stats_ui.txt`。
