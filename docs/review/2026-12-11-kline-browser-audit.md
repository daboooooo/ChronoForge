# K线形态浏览器专项审计报告（只读）

| 项目 | 内容 |
|---|---|
| 审计日期 | 2026-12-11 |
| 审计对象 | `kline · 形态浏览器`（P4）：前端 `ui/web/assets/views/kline.js`、后端 `ui/server/kline.py`、上游数据链路 `scripts/kline_analysis_report.py` + canonical 直扫 |
| 审计基线 | git `2a73258`，工作区干净（`git status` 无未提交改动，**所有发现均对应已提交代码**） |
| 审计性质 | 只读审计：静态代码审读 + 只读数据核验（json/analysis.db/DuckDB SELECT）+ 本地起服务（8511 端口）Playwright 只读浏览取证；未修改任何源码、数据、checkpoint |
| 严重度口径 | 沿用四级：CRITICAL / HIGH / MEDIUM / LOW |
| 审计判定 | **NOT READY**（0 CRITICAL + 4 HIGH + 9 MEDIUM；卡控门禁见 §4） |

---

## 0. 结论速览

形态浏览器核心价值（在图上浏览形态）在默认路径上被四个 HIGH 问题直接削弱：

1. **默认加载根数与设计不符**——UI 显示"↑ 120 根"，实际请求 `limit=500`（布尔属性缺陷，实测请求 URL 证据）；
2. **近期形态系统性缺失**——报告 json 按 score Top-100 截断，BTC 178 个形态中近三周（11-21 之后）形态一个都不在 json 里，默认窗口下图表几乎无形态标注；
3. **错标数据集 + 同内容重复项**——BTC/ETH/SOL 的 `_1d` 与 `_4h` 数据集内容完全相同（均 178 形态），下拉两项图表一模一样，且 UI 不展示推断出的真实 interval；
4. **OHLC tooltip 四值全部错位**——实测 tooltip 显示 `O 400 … L 327.74 H 322.22`（O 是数据索引、L>H），M3 验收漏检。

### 0.1 严重级别统计

| 级别 | 编号 | 数量 |
|---|---|---|
| CRITICAL | — | 0 |
| HIGH | H-1 ~ H-4 | 4 |
| MEDIUM | M-1 ~ M-9 | 9 |
| LOW | L-1 ~ L-7 | 7 |

---

## 1. HIGH

### H-1. `h()` 布尔属性缺陷 → 默认加载 500 根而非设计的 120 根

- **证据**：
  - [kline.js:28-29](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L28-L29)：`h("option", { value: String(n), ..., selected: n === 120 })`——意图默认选 120；
  - [components.js:9](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/components.js#L9)：`h()` 对未知属性一律 `el.setAttribute(k, v)`——`selected: false` 也被 `setAttribute("selected", "false")`，布尔属性**存在即生效**，三个选项全部带 `selected` → 浏览器取最后一项（500）；
  - **运行时实测**：页面加载即请求 `GET /api/kline/bars?...&limit=500`（server 日志与 Playwright network 取证），`selLimit.value === "500"`，`xAxis.data.length === 500`。
- **影响**：默认窗口实为 500 根。对 1d 数据集 ~1.6 年，对错标的 4h 数据集仅 83 天——各数据集"默认视图"尺度不一致且与 UI 所选不符；`↑ 120 根` 选项语义失效。
- **波及面**：全 UI 唯一使用 `selected:` 处（grep 全量核对，tasks/datasets 等视图用属性赋值写法无此问题）。

### H-2. 报告 json 按 score Top-100 截断 → 近期形态系统性缺失、统计失真

- **证据**：
  - [kline_analysis_report.py:815](file:///Users/horsenli/Works/ChronoForge/scripts/kline_analysis_report.py#L815)：patterns 按 score 降序排序；
  - [kline_analysis_report.py:968-969](file:///Users/horsenli/Works/ChronoForge/scripts/kline_analysis_report.py#L968-L969)：`pattern_dicts[: args.max_json_items]` 截断（默认 100，[line 82](file:///Users/horsenli/Works/ChronoForge/scripts/kline_analysis_report.py#L82)）；
  - [kline_analysis_report.py:925](file:///Users/horsenli/Works/ChronoForge/scripts/kline_analysis_report.py#L925)：`summary.pattern_count` 取**未截断**全量 → json 内条数与 summary 必然不一致；
  - **实测（run 20261211T022628Z）**：BTC 178 形态仅 Top-100 入 json，json 内 `end_time` 最大 `2026-10-29`，11-21 之后（最近三周）形态 0 个；`CCXT_BTCUSDT_SPOT_OHLCV_1d` 默认 120 根 4h 窗口下可见形态 **0/100**，500 根窗口下仅 6/100；signals 101→100 同样截断；共 **7 个数据集**发生截断（BTC/ETH/SOL ×1d/4h、VIX）。
- **影响**：浏览器默认路径下"最近发生了什么形态"这一核心问题无法回答；chip「共 N 个可见形态」、`stats()` 统计表全部基于截断后子集，与 summary 数字互相矛盾。

### H-3. timeframe 错标系统性复现 + 同内容数据集重复 + UI 不展示真实 interval

- **证据**：
  - [kline_analysis_report.py:952](file:///Users/horsenli/Works/ChronoForge/scripts/kline_analysis_report.py#L952)：`"timeframe": record.frequency` 直写注册表标注；错标根因在上游数据集注册/聚合层（DESIGN.md §13 已知："1d json 实际含 4h bars"）；
  - **实测**：最新 run `20261211T022628Z` 与 12-09 两个 run 均复现——`CCXT_BTCUSDT_SPOT_OHLCV_1d.json` / `ETH` / `SOL` 三个 `_1d` 数据集 series 间距中位数推断为 **4h**；且每个 symbol 同时存在真 `_4h.json`，两者 pattern_count 完全相同（178/197/213）→ **同一份分析出现两个数据集条目**；
  - [kline.js:63](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L63)：下拉文本直接显示 `d.timeframe`（错标值）；后端 `bars()` 返回的推断 `interval` 字段（[kline.py:190](file:///Users/horsenli/Works/ChronoForge/ui/server/kline.py#L190)）**前端从未消费**——用户全程看不到真实周期。
- **影响**：用户在下拉里看到 "BTCUSDT · 1d" 与 "BTCUSDT · 4h"，切进去是同一张图（窗口不同）；1d 标签下实际是 4h K 线，浏览判断被直接误导。已知问题带病运行多轮 run（12-09 两个 run + 12-11 run），每轮都持续产出错标数据。

### H-4. OHLC tooltip 四值全部错位（M3 验收漏检）

- **证据**：
  - [kline.js:154-156](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L154-L156)：`const [o, c, l, hgh] = p.data`——按 4 维解构；
  - **运行时实测**（axis trigger 下 hook formatter 抓取）：candlestick 的 `params.data = [400, 323.13, 327.74, 322.22, 329.60]`——**5 维**，首元素为 x 类目索引，ECharts 内部在原始 `[open, close, low, high]` 前插入了维度；
  - 页面 tooltip 实测渲染：`O 400  C 323.13  L 327.74  H 322.22`——O 显示为索引 400，C/L/H 依次错移一位（真实 low 322.22 被当 H 显示，真实 high 329.60 丢失），出现 L>H 荒谬值。
- **影响**：用户悬停读到的 OHLC 四值全部不可信。M3 验收"指标对齐"只查了叠层未查 tooltip 文案。

---

## 2. MEDIUM

### M-1. signals 无时间窗过滤，侧栏计数与图内可定位点严重不一致

- [kline.js:117-119](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L117-L119)：`filtered()` 对 sigs 只按方向/类型过滤，不像 patterns 那样按 `visibleRange()` 过滤；
- 实测：BTC 侧栏 `signals · 100`，但其 time 大多在 2021–2024（json score Top-100 分布），500 根 4h 窗口（83 天）内 category 命中仅 5/100；VIX 侧栏 44、窗口内命中 25/44。信号点的 `s.time` 不在 category 集合时 ECharts 静默不渲染 → 计数与图内点数不一致。

### M-2. 空 run / 未加载态下切换过滤器会用陈旧数据重建图表

- [kline.js:277-278](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L277-L278)：`selDir/selType` change 直接调 `renderChart(); renderSide();`，无 `barsData/payload` 空值守卫、无 catch；
- **运行时实测**：切到 0 数据集的 run（20261126T111523Z，`resetPane` 清空图表）后再切方向过滤器 → 上一数据集的完整图表（9 series × 500 根）在"0 个数据集"视图下重建出现，且无任何 JS 报错。误导性强于崩溃。

### M-3. 跨视图预选 run/key 跨 run 错配（当前为死代码路径，手工 URL 可触发）

- [kline.js:66-67](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L66-L67)：datasets 先按**默认 run** 加载，之后才设置 `selRun.value = params.run`；`params.key` 与**默认 run** 的 options 匹配 → 手工访问 `#/kline?run=X&key=Y`（X≠最新 run）时以 X+默认run 的 key 组合请求 → 404 或错配渲染；
- [datasets.js:66](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/datasets.js#L66)：实际链接只写 `#/kline` 不带参 → 该分支现无 UI 入口（title 却写"默认最新 run"），属死代码 + 潜在缺陷。

### M-4. loadAll 无请求令牌，快速切换存在竞态

- [kline.js:85-102](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L85-L102)：连续切换数据集/根数时多个 `loadAll` 在途交错，`payload`/`barsData` 全局可被先发起但后返回的旧响应覆盖 → 图表 payload 与 bars 跨数据集错配（渲染用 B 的 patterns + A 的 bars）。代码层坐实，未做运行时复现（快速连点即可触发）。

### M-5. loadStats 异常未捕获

- [kline.js:101](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L101)：`loadStats(runId)` fire-and-forget，`/api/kline/stats` 失败时 unhandled rejection，统计区无任何错误反馈。

### M-6. 形态起点早于 bars 窗口时 markArea 起点失配

- **实测**：VIX 500 根 1d 窗口下 32 个可见形态中 9 个 `start_time` 不在 category 集合（形态跨度超过窗口）；markArea 起点无对应类目，区域起点被裁剪到图缘 → 跨度展示不完整，误导形态区间判读。
- 关联：[kline.js:186-191](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L186-L191) 直接用 `p.start_time/p.end_time` 作类目值。

### M-7. stats() 统计口径失真（截断 + 重复数据集双重计入）

- [kline.py:202-215](file:///Users/horsenli/Works/ChronoForge/ui/server/kline.py#L202-L215)：`stats()` 扫描 json 统计，输入即 H-2 的 Top-100 截断集；标题宣称「本 run 形态统计（跨 symbol）」（[kline.js:263](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L263)）；
- H-3 的错标重复数据集（1d/4h 同内容）在同一 run 内**双份计入** → 计数虚高。

### M-8. 文档-实现缺口（G7）

- [DESIGN.md:191](file:///Users/horsenli/Works/ChronoForge/ui/DESIGN.md#L191)：「`kline` 索引在内存缓存 60s」——[kline.py](file:///Users/horsenli/Works/ChronoForge/ui/server/kline.py) 无任何缓存实现，每次请求全量 glob + 逐文件解析（`stats()` 扫全 run）；
- [DESIGN.md:188](file:///Users/horsenli/Works/ChronoForge/ui/DESIGN.md#L188)：`GET /api/kline/bars?key=&limit=` 缺必填参数 `run_id`（[app.py:153](file:///Users/horsenli/Works/ChronoForge/ui/server/app.py#L153) 实际必填）；
- [DESIGN.md:244-246](file:///Users/horsenli/Works/ChronoForge/ui/DESIGN.md#L244-L246)：P4 详设的「symbol 多选搜索」「标注点击查看 score/时间/描述」未实现（markArea `silent: true` 无点击交互）。

### M-9. 上游错标根因未修，多轮 run 持续复制问题

- §13 已记录该口径问题（12-09），但 12-11 最新 run 仍原样复现（H-3 实测）——已知问题未转化为上游修复动作，每轮 `report_kline` 都在继续产出错标 + 重复数据集。

---

## 3. LOW

| 编号 | 问题 | 证据 |
|---|---|---|
| L-1 | 每个视图渲染后 `main` 内残留 `loading…` 占位块（路由先塞占位，视图 render 只 append 不清理） | [app.js:52](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/app.js#L52) + [kline.js:42](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L42)；运行时实测 `main` 首子元素 `.ph` "loading…" |
| L-2 | `_read_json` 静默吞损坏 json（OSError/JSONDecodeError → None），数据集/manifest 损坏时静默消失无告警，属 G4 静默丢失模式（本地产物，风险低） | [views.py:53-58](file:///Users/horsenli/Works/ChronoForge/ui/server/views.py#L53-L58) |
| L-3 | `bars()` SQL 用 f-string 拼接（entity/interval/limit 均已白名单校验，无注入实险，但未参数化缺防御纵深）；且 DuckDB 异常（如分区无 parquet 文件）未映射为 4xx，会以 500 透出 | [kline.py:167-175](file:///Users/horsenli/Works/ChronoForge/ui/server/kline.py#L167-L175) |
| L-4 | `stats()` 中 `float(pat.get("score") or 0)` 无守卫（上游 `_safe_float` 保证数字/null，风险极低） | [kline.py:215](file:///Users/horsenli/Works/ChronoForge/ui/server/kline.py#L215) |
| L-5 | chips 文案「共 N 个可见形态」实际是窗口过滤数而非视口可见数；`Math.round(p.score * 100)` 无 null 守卫（score 理论可为 null） | [kline.js:230](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L230)、[kline.js:189](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L189) |
| L-6 | summary 标签「1d 涨跌/20d 涨跌」硬编码；`change_1d` 实为 1 bar 变动（[report 脚本 846-851](file:///Users/horsenli/Works/ChronoForge/scripts/kline_analysis_report.py#L846-L851)），4h 数据集下标签口径错误 | [kline.js:239-240](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L239-L240) |
| L-7 | `_SECONDS_TO_INTERVAL` 未覆盖 30m/2h/6h/12h 等（现有 canonical interval 集合内够用；上游扩展周期时会 400） | [kline.py:119-121](file:///Users/horsenli/Works/ChronoForge/ui/server/kline.py#L119-L121) |

---

## 4. 排除项（核实后非缺陷，避免误伤）

| 怀疑点 | 排除依据 |
|---|---|
| EMA/Vegas 值不进 tooltip | [kline.js:298](file:///Users/horsenli/Works/ChronoForge/ui/web/assets/views/kline.js#L298) `line()` 显式 `tooltip: { show: false }`，设计使然；运行时实证 tooltip params 中无 EMA144 |
| 时间戳格式不一致导致标注错位 | 全链路统一 `+00:00` 后缀 ISO（json `_iso/_epoch_iso` 与 bars `dt.replace(tzinfo=UTC).isoformat()`）；实测 VIX markArea 32 项全部 category 命中（除 M-6 起点越窗外） |
| naive/aware 时区口径混乱 | canonical `event_time` 为 naive TIMESTAMP（DESCRIBE 实测），全库 naive=UTC 口径一致，`replace(tzinfo=UTC)` 正确 |
| `runs()` 被 `analysis.db`/`full_20261123` 污染 | `glob("*/")` 只匹配目录；`full_20261123` 有 manifest 是合法 run |
| 路径穿越风险 | run_id/key/entity/timeframe 全部正则白名单（[kline.py:31-34](file:///Users/horsenli/Works/ChronoForge/ui/server/kline.py#L31-L34)），实测无绕过面 |
| 数据完整性 | patterns/signals 无 null 时间字段；signals entry_price 无 null；bars 端点 120/500 返回数量与窗口均正确 |

---

## 5. 判定与卡控门禁

### 判定：NOT READY

理由：形态浏览器的核心用户路径（选数据集 → 看最近形态 → 悬停读数）同时受 H-1/H-2/H-3/H-4 四个 HIGH 影响——默认参数与设计不符、近期形态系统性缺失、错标与重复数据集直接误导、OHLC 读数全部错位。虽无 CRITICAL（无静默数据损坏/丢失），但页面当前呈现的形态信息不可作为判读依据。

### 卡控门禁（按序执行，全部转绿前不得在此页面叠加新功能）

1. **G-K1（H-1）**：`h()` 布尔属性修复（`selected` 用 property 赋值或按值 removeAttribute），复验默认请求 `limit=120` 且下拉显示 120；
2. **G-K2（H-4）**：candlestick tooltip 按 5 维取值（`p.value[1..4]` 或按维度名），复验四值与 K 线数据一致（O/C/L/H 无错位）；
3. **G-K3（H-2/M-7）**：上游 json 截断策略修正（保留近端/可配置，summary 与 json 口径对齐或显式标注截断），stats 表口径同步；
4. **G-K4（H-3/M-9）**：上游错标根因修复（dataset 注册 timeframe 与实际聚合周期一致性校验，不一致应拒绝产出或显式标注推断周期），重跑 run 后清理/标注历史错标 run；UI 在数据集下拉与图表标注真实 interval；
5. **G-K5（M-1/M-2/M-3/M-4/M-5）**：前端状态机修复（signals 时间过滤、过滤器空态守卫、预选先切 run 再载 datasets、请求令牌、loadStats catch），复验空 run 与快速切换场景；
6. **G-K6（M-8）**：DESIGN.md §7.1/P4 与实现对齐（缓存行、bars 参数、未实现项移入待办）；
7. 回归：`ruff check`、`mypy`（涉及 src/scripts 部分）、全量 pytest，浏览器按上述场景重走验收。

> 修复执行遵从既有工作流：先写失败复现用例再改代码；每项独立提交；不 push/force/amend。
