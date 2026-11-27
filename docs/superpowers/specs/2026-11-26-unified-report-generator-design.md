# 统一报告生成入口脚本 · 设计文档

日期：2026-11-26
状态：**已实施**（2026-11-27 核对，台账 D8——`scripts/generate_report.py` 在位且超出 V1 范围：菜单注册 4 项报告，含 fdam（`generate_fdam_html.py`）与 fdam_card（`fdam_attention.py`）；`build_argv`/`ask`/`ask_yes` 与 §6 模块结构一致；单测 `tests/unit/test_generate_report.py` 已落地）

## 1. 目标与范围

提供一个交互式统一入口 `scripts/generate_report.py`，让用户通过菜单选择并执行
项目内的报告生成任务。V1 覆盖两个报告：

1. **每日流动性简报**（`scripts/daily_liquidity_report.py`）
2. **K线技术指标与形态分析报告**（`scripts/kline_analysis_report.py`）

并提供**全链路**选项：先跑流动性日报（产出最新 regime JSON），再跑 K 线报告
（自动读取最新 regime，刷新联动标注）。

**非目标**：不做非交互模式（自动化路径 hourly_update.sh 继续直接调
`daily_liquidity_report.py`）；不重构两个报告入口；不新增报告框架。

## 2. 实施方案（已确认：方案 A）

统一脚本通过 `importlib.util.spec_from_file_location` 按路径加载两个报告脚本
（复用 `src/chronoforge/report/facts.py::load_export_module` 的既有先例），
把用户确认的参数组装成 argv，直接调用各自的 `main(argv)` 并转发退出码。

交互层与执行层分离：统一脚本只是"argv 组装器"，不产生第二套执行逻辑。

## 3. 交互流

```text
$ uv run python scripts/generate_report.py

ChronoForge 报告生成
  1) 全链路（流动性日报 → K线报告，刷新 regime 联动）
  2) 每日流动性简报
  3) K线技术指标与形态分析报告
  q) 退出
选择:

── 每日流动性简报 ──────────────────
报告日期 [默认: 2026-11-26]: ⏎
即将执行: daily_liquidity_report.py --date 2026-11-26
确认执行? [Y/n]:
```

- 执行完毕后展示退出码与产物路径（由各报告入口自行打印），随后**回到菜单**，
  按 `q` 退出。
- 每个参数面板：显示参数说明与默认值；回车=默认，输入=覆盖；非法输入就地重问。
- 执行前展示等价命令行并要求确认（默认 Y）。

## 4. 参数面（精简，只暴露常用项）

| 报告 | 参数 | CLI 映射 | 默认值 | 覆盖方式 |
|---|---|---|---|---|
| 流动性简报 | 报告日期 | `--date` | 美东当天 | `YYYY-MM-DD` |
| K线报告 | 标的（可多个） | `--symbol`（重复出现） | 全部数据集 | 空格分隔 |
| K线报告 | 数量上限 | `--limit` | 不设限（全部分析） | 整数 |
| K线报告 | 数据源 | `--source` | 全部 | 如 `ccxt` / `yahoo` |
| K线报告 | 回放模式 | `--replay` | 关 | `y` 开启 |
| 全链路 | 日期（传流动性）+ K线全部上述参数 | 同上 | 同上 | 依次询问 |

未暴露参数（`--min-bars`、`--output-dir`、`--no-sqlite` 等）走各入口自身默认。

## 5. 全链路执行与失败策略

顺序：流动性日报 → K线报告。

| 流动性日报退出码 | 含义 | 全链路行为 |
|---|---|---|
| 0 | 已生成 / 非交易日跳过 | 继续 K 线 |
| 2 | 数据降级但仍产出 | 继续 K 线（联动层自带"最近一份 ≤ 生成日"回退） |
| 3 | 生成失败 | 中止链，提示先排查日报，不跑 K 线 |

K 线退出码作为全链路最终退出码。

## 6. 模块结构

单文件 `scripts/generate_report.py`：

1. `REPORTS` 注册表：每报告条目（key、标题、脚本路径、参数 spec 列表）。
   参数 spec：`{key, prompt, default_fn, cli_template, parser, validator}`；
   `parser` 将原始输入转为 CLI 值，`validator` 拒绝非法输入。
2. `build_argv(report_key, answers) -> list[str]`：**纯函数**，参数组装核心，
   可直接单测。
3. `load_report_module(path)`：importlib.util 按路径加载脚本模块。
4. 交互层：`ask(prompt, default, parser, validator)` 注入式输入（默认 `input()`，
   测试可替换）；菜单与面板渲染。

## 7. 测试

新增 `tests/unit/test_generate_report.py`：

- `build_argv`：三个报告的默认 argv、覆盖 argv、多 symbol 展开为重复
  `--symbol`、`--replay` 布尔映射。
- `ask` 重问逻辑：空输入→默认；非法日期/整数→重问；validator 拒绝路径。
- 不测真实报告生成（已有各自入口与测试覆盖）。

## 8. 边界情况

- **Ctrl-C / EOF**：捕获 `KeyboardInterrupt` / `EOFError`，优雅退出
  （exit 130 / 0），不打印堆栈。
- **脚本缺失**：启动时检查两个报告脚本存在；缺失项从菜单隐藏并提示。
- **菜单非法选项**：就地重问。
- **自动化不受影响**：`hourly_update.sh` 等继续直接调用原入口。

## 9. 验收标准

1. 菜单三项均可选择执行，参数确认面板行为符合 §3/§4。
2. 全链路按 §5 的失败策略执行。
3. 单元测试覆盖 `build_argv` 与 `ask` 的全部分支，`uv run pytest
   tests/unit/test_generate_report.py` 通过。
4. 手动执行一次真实全链路，两份报告产物正常生成，K 线报告读到当日 regime。
