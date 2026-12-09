# ui/DESIGN.md 设计审计报告

| 项 | 值 |
|---|---|
| 审计角色 | 资深后端架构与安全审计专家（对抗式审查，独立于设计作者） |
| 审计对象 | `ui/DESIGN.md`（2026-12-09 草案，风格 C 已选定） |
| 审计方式 | 只读审计：核对设计承诺与代码实况，未修改任何源码/数据/产物 |
| 严重度定义 | **B** 阻断（不修复不得实施）/ **H** 高（进入实施前必须修订设计）/ **M** 中（对应阶段开工前修订）/ **L** 低（实现时吸收） |
| 结论 | **NOT READY** —— 2 项 H 级问题必须在设计文档修订后方可进入 M1 |

---

## 0. 事实核查方法

设计文档中的关键承诺逐条对照代码实况验证：

- `scripts/hourly_update.sh`（锁模型、信号处理）
- `scripts/backfill_datasets.py`（中断语义）
- `scripts/dataset_stats.py`（输出格式）
- `visualization/refresh.sh`（行为）
- `scripts/generate_report.py`（链路编排语义）

## 1. 发现清单

### H-1　`data_due` 任务绕过既有写锁模型，与设计的锁感知承诺自相矛盾

- **证据**：
  - [DESIGN.md:142](../DESIGN.md#L142)：`data_due` 定义为直接调用 `scripts/backfill_datasets.py --due-only`
  - [hourly_update.sh:133-157](../scripts/hourly_update.sh#L133-L157)：写锁 `var/run/update-write.lock`（mkdir+pid 原语）**只在 shell 包装内**获取（使用点 :299 / :396 / :422 / :432）
  - 全仓 grep `update-write.lock`：仅命中 `hourly_update.sh`，`backfill_datasets.py` 自身**不获取任何写锁**
- **问题**：UI 直接 spawn `backfill_datasets.py` 时不存在任何互斥——与每日批次（15:40 CST 外部调度）并发写同一批 dataset 时仅靠 canonical 层 merge-rewrite 兜底，属于设计层放弃既有防线；另外「启动前检查锁」是 TOCTOU，检查通过后调度器仍可能在子进程启动前拿到锁。
- **修复建议**：二选一并写入 DESIGN.md §6：
  1. TaskManager 用与 `acquire_write_lock` 完全相同的 mkdir+pid 原语获取并短持有写锁（含陈旧锁清理与 LOCK_WAIT 语义对齐）；
  2. 将 `data_due` 改为 `hourly_update.sh` 的白名单化等价路径（复用其锁/超时/状态文件），UI 不再直接调 `backfill_datasets.py`。

### H-2　任务取消信号语义与脚本既有中断安全路径不匹配

- **证据**：
  - [DESIGN.md:157](../DESIGN.md#L157)：取消 = SIGTERM → 5s → SIGKILL
  - [backfill_datasets.py:40](../scripts/backfill_datasets.py#L40)、[:659](../scripts/backfill_datasets.py#L659)：中断安全语义建立在 **KeyboardInterrupt（SIGINT）** 路径上（当前窗口记 CANCELLED、未启动 future 全部 cancel、已落盘数据保留）
  - Python 默认对 SIGTERM 无 handler → 直接终止，**不触发**上述优雅路径
- **问题**：SIGTERM 取消会绕过脚本文档化的安全中断路径，产物状态与重跑续传保证失效风险。
- **修复建议**：取消策略分级——Python 报告/回填脚本：SIGINT → 宽限 → SIGTERM → SIGKILL；shell 包装任务（daily/run）：SIGTERM 可用（[hourly_update.sh:160-165](../scripts/hourly_update.sh#L160-L165) 的 `on_interrupt` 已处理 TERM 且 EXIT trap 兜底清锁）。

### M-1　`viz_refresh` 行为描述与 refresh.sh 实况不符

- **证据**：[DESIGN.md:145](../DESIGN.md#L145) 称「仅导出数据，不开浏览器」；[refresh.sh:9-15](../visualization/refresh.sh#L9-L15) 无条件执行 `open visualization/index.html`
- **影响**：UI 触发该任务会反复弹出浏览器标签页，与「前端即入口」的目标冲突。
- **修复建议**：`viz_refresh` 改为直接调用 `visualization/export_data.py`；文档相应修订。

### M-2　`report_chain` 默认超时（10 分钟）小于其实测耗时

- **证据**：[DESIGN.md:156](../DESIGN.md#L156) 其余默认 10 分钟；`generate_report.py` 全链路 = 4 个子任务（liquidity → kline → fdam → fdam_card），其中 fdam_card 单独即「耗时数分钟」，实测历史链路约 14 分钟。
- **影响**：合法长任务被超时误杀，退出码与产物状态不可信。
- **修复建议**：链路任务超时 = 各步超时之和 + 调度余量（建议 ≥30 分钟）；并写明链路的步骤级进度（[1/4]…）与 liquidity exit 3 中止语义（同 [generate_report.py:144-150](../scripts/generate_report.py#L144-L150)）。

### M-3　仅绑定 127.0.0.1 不能防浏览器侧 CSRF / DNS rebinding

- **证据**：[DESIGN.md:248](../DESIGN.md#L248)、[:26](../DESIGN.md#L26) 将「仅本机使用」作为唯一安全边界。
- **问题**：用户浏览器中任意网页可向 `http://127.0.0.1:8501/api/tasks` 发跨站 POST（simple request 不触发预检，服务端照样执行）；DNS rebinding 可进一步读取报告内容。
- **修复建议**：服务端校验 `Host`/`Origin` 头 ∈ {`127.0.0.1:8501`, `localhost:8501`}；POST 强制 `Content-Type: application/json` + 自定义头（如 `X-CF-UI: 1`，触发预检从而天然拦截跨站表单）；GET 不变。

### M-4　以 `dataset_stats.py` 文本快照作为 UI 数据源过于脆弱

- **证据**：[DESIGN.md:146](../DESIGN.md#L146)、[:167](../DESIGN.md#L167)；[dataset_stats.py:414-417](../scripts/dataset_stats.py#L414-L417) `--out` 仅产出带时间头的人读文本，无结构化输出。
- **影响**：文本格式任何演进（列宽、措辞、分节）都会破坏 UI 解析。
- **修复建议**：P5 数据源改为 views 层用 DuckDB **in-memory** 直扫 canonical parquet（`kline_analysis_report.py` 已有 duckdb 直读先例，且不触碰 `meta/query.duckdb` catalog 文件，规避跨进程 catalog 写锁冲突）；`dataset_stats` 任务保留为「快照留档」而非解析源。

### L-1　SSE/任务状态未写明单 worker 与孤儿进程治理

- 设计未规定 uvicorn `workers=1`（多 worker 下内存任务表与 SSE 订阅分裂）；服务退出/重启时子进程可能孤儿存活并继续写数据。建议：`start_new_session` + 进程组终止 + 重启时按 pid 记录将 running 任务标记 `interrupted` 并清理。

### L-2　`ui_tasks.json` 未写明原子写

- 项目对状态文件既有 temp → fsync → rename-swap 约定，设计应显式沿用（[DESIGN.md:182](../DESIGN.md#L182)）。

### L-3　ECharts vendor 复制产生双份维护

- §5 建议改为相对路径引用 `visualization/vendor/echarts.min.js`（或加同步校验），避免两份 5.5.1 版本漂移。

### L-4　bars API 的 key→entity 映射与并发读细节缺失

- `datasets/<key>.json` 已含 `dataset_id / canonical_entity / timeframe`，应以其为映射源写进 §7.1；bars 读取建议 DuckDB in-memory 直扫 parquet（理由同 M-4）。

### L-5　端口/主机硬编码

- 建议 `CHRONOFORGE_UI_PORT` 环境变量，`run.sh` 显式 `--host 127.0.0.1`。

## 2. 结论与卡控门禁

**结论：NOT READY。**

门禁（全部满足后方可进入 M1 实施）：

1. **H-1**：DESIGN.md §6 重写 `data_due` 的互斥机制（mkdir+pid 写锁或 hourly_update.sh 等价路径），并删除 TOCTOU 的「仅启动前检查」表述；
2. **H-2**：DESIGN.md §6 取消信号策略改为「Python 任务 SIGINT 优先、shell 任务 SIGTERM」；
3. **M-1~M-4**：在对应阶段（M2 任务执行、M3 K线、M5 数据集页）开工前修订进文档；
4. L 级不卡控，随实现吸收。

风格选型（C：终端控制台）与 mockups A/B 删除已按用户决定落实，不影响本审计结论。
