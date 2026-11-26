# 统一报告生成入口脚本 · 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 新增交互式统一入口 `scripts/generate_report.py`，菜单选择并执行流动性日报 / K线报告 / 全链路。

**Architecture:** 方案 A——统一脚本用 `importlib.util` 按路径加载两个报告脚本，把交互确认的参数组装成 argv 调用各自 `main(argv)` 并转发退出码；交互层（菜单/参数面板）与执行层分离，核心是可单测的 `build_argv` 纯函数与注入式 `ask` 输入。

**Tech Stack:** Python 3 标准库（argparse 由被调用方负责）、pytest、importlib.util。

**Spec:** `docs/superpowers/specs/2026-11-26-unified-report-generator-design.md`

---

## File Structure

- Create: `scripts/generate_report.py` —— 单文件：REPORTS 注册表、`build_argv` 纯函数、`ask`/`ask_yes` 交互函数、`run_report`/`run_chain` 执行层、菜单主循环
- Create: `tests/unit/test_generate_report.py` —— 参数组装、校验、重问、链式失败策略的单测

两个既有报告脚本只被调用、不被修改。

---

### Task 1: 校验器与 build_argv 纯函数

**Files:**
- Create: `scripts/generate_report.py`
- Test: `tests/unit/test_generate_report.py`

- [ ] **Step 1: 写失败测试**

创建 `tests/unit/test_generate_report.py`：

```python
"""统一报告生成入口：参数组装、输入校验、链式执行策略。"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = ROOT / "scripts" / "generate_report.py"


def _load():
    name = "generate_report_test_module"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


gr = _load()


def test_validate_date_accepts_iso() -> None:
    assert gr._validate_date("2026-11-26") is None


def test_validate_date_rejects_bad_format_and_value() -> None:
    assert gr._validate_date("2026-1-1") is not None
    assert gr._validate_date("2026-13-01") is not None
    assert gr._validate_date("abc") is not None


def test_validate_positive_int() -> None:
    assert gr._validate_int("5") is None
    assert gr._validate_int("0") is not None
    assert gr._validate_int("x") is not None


def test_validate_symbols_requires_token() -> None:
    assert gr._validate_symbols("BTCUSDT ETHUSDT") is None
    assert gr._validate_symbols("   ") is not None


def test_build_argv_liquidity_with_date() -> None:
    assert gr.build_argv("liquidity", {"date": "2026-11-25"}) == [
        "--date", "2026-11-25"]


def test_build_argv_kline_full() -> None:
    argv = gr.build_argv("kline", {
        "symbols": "BTCUSDT ETHUSDT", "limit": "30", "source": "ccxt",
        "replay": True,
    })
    assert argv == ["--symbol", "BTCUSDT", "--symbol", "ETHUSDT",
                    "--limit", "30", "--source", "ccxt", "--replay"]


def test_build_argv_kline_omits_unset() -> None:
    assert gr.build_argv("kline", {
        "symbols": "", "limit": "", "source": "", "replay": False,
    }) == []
```

- [ ] **Step 2: 运行确认失败**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: FAIL（模块不存在，收集错误）

- [ ] **Step 3: 最小实现**

创建 `scripts/generate_report.py`：

```python
#!/usr/bin/env python
"""统一报告生成入口：交互式选择并执行 ChronoForge 报告。

用法：
  uv run python scripts/generate_report.py

菜单选择报告 → 逐项确认常用参数（回车=默认）→ 展示等价命令行 → 确认执行。
自动化路径（hourly_update.sh 等）直接调用各报告脚本，不走本入口。
退出码：0 正常退出 / 3 报告生成失败 / 130 用户中断；单报告执行转发子入口退出码。
"""

from __future__ import annotations

import re
from datetime import date, datetime
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATHS: dict[str, Path] = {
    "liquidity": ROOT / "scripts" / "daily_liquidity_report.py",
    "kline": ROOT / "scripts" / "kline_analysis_report.py",
}

_ET = ZoneInfo("America/New_York")


def _default_us_date() -> str:
    return datetime.now(_ET).date().isoformat()


def _validate_date(raw: str) -> str | None:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw):
        return "日期格式应为 YYYY-MM-DD"
    try:
        date.fromisoformat(raw)
    except ValueError:
        return "不是有效日期"
    return None


def _validate_int(raw: str) -> str | None:
    if not raw.isdigit() or int(raw) <= 0:
        return "应为正整数"
    return None


def _validate_symbols(raw: str) -> str | None:
    if not raw.split():
        return "至少输入一个标的"
    return None


def build_argv(report: str, answers: dict[str, object]) -> list[str]:
    """把参数面板答案组装为子报告脚本的 argv（纯函数）。"""
    argv: list[str] = []
    if report == "liquidity":
        if answers.get("date"):
            argv += ["--date", str(answers["date"])]
    elif report == "kline":
        for sym in str(answers.get("symbols") or "").upper().split():
            argv += ["--symbol", sym]
        if answers.get("limit"):
            argv += ["--limit", str(answers["limit"])]
        if answers.get("source"):
            argv += ["--source", str(answers["source"])]
        if answers.get("replay"):
            argv += ["--replay"]
    return argv
```

- [ ] **Step 4: 运行确认通过**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: 7 passed

- [ ] **Step 5: Commit**

```bash
git add scripts/generate_report.py tests/unit/test_generate_report.py
git commit -m "feat(scripts): 统一报告入口参数组装与校验（TDD）"
```

---

### Task 2: ask / ask_yes 交互函数（注入式输入）

**Files:**
- Modify: `scripts/generate_report.py`
- Test: `tests/unit/test_generate_report.py`

- [ ] **Step 1: 追加失败测试**

在 `tests/unit/test_generate_report.py` 末尾追加：

```python
def test_ask_returns_default_on_empty() -> None:
    out = gr.ask("报告日期", "2026-11-26", gr._validate_date, lambda _p: "")
    assert out == "2026-11-26"


def test_ask_reasks_on_invalid_then_accepts() -> None:
    inputs = iter(["2026-13-01", "2026-11-26"])
    out = gr.ask("报告日期", "", gr._validate_date, lambda _p: next(inputs))
    assert out == "2026-11-26"


def test_ask_accepts_valid_input() -> None:
    out = gr.ask("数量上限", "", gr._validate_int, lambda _p: "30")
    assert out == "30"


def test_ask_yes_defaults_to_yes() -> None:
    assert gr.ask_yes("确认执行?", lambda _p: "") is True
    assert gr.ask_yes("确认执行?", lambda _p: "n") is False
    assert gr.ask_yes("确认执行?", lambda _p: "N") is False
```

- [ ] **Step 2: 运行确认失败**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: FAIL（`ask` 未定义）

- [ ] **Step 3: 实现**

在 `scripts/generate_report.py` 的 `build_argv` 之后追加：

```python
def ask(
    prompt: str,
    default: str,
    validate: Callable[[str], str | None],
    input_fn: Callable[[str], str],
) -> str:
    """单参数询问：回车=默认；非法输入就地重问。"""
    suffix = f" [默认: {default}]" if default else ""
    while True:
        raw = input_fn(f"{prompt}{suffix}: ").strip()
        if not raw:
            return default
        err = validate(raw)
        if err is None:
            return raw
        print(f"  输入无效：{err}")


def ask_yes(prompt: str, input_fn: Callable[[str], str]) -> bool:
    """是/否询问：回车=是。"""
    return input_fn(f"{prompt} [Y/n]: ").strip().lower() != "n"
```

- [ ] **Step 4: 运行确认通过**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: 11 passed

- [ ] **Step 5: Commit**

```bash
git add scripts/generate_report.py tests/unit/test_generate_report.py
git commit -m "feat(scripts): 统一报告入口交互询问函数（可注入输入）"
```

---

### Task 3: 模块加载、执行层与全链路策略

**Files:**
- Modify: `scripts/generate_report.py`
- Test: `tests/unit/test_generate_report.py`

- [ ] **Step 1: 追加失败测试**

```python
def test_run_chain_continues_on_degraded() -> None:
    calls: list[str] = []
    codes = {"liquidity": 2, "kline": 0}

    def runner(key: str, argv: list[str]) -> int:
        calls.append(key)
        return codes[key]

    assert gr.run_chain([("liquidity", []), ("kline", [])], runner) == 0
    assert calls == ["liquidity", "kline"]


def test_chain_aborts_on_liquidity_failure() -> None:
    calls: list[str] = []

    def runner(key: str, argv: list[str]) -> int:
        calls.append(key)
        return 3

    assert gr.run_chain([("liquidity", []), ("kline", [])], runner) == 3
    assert calls == ["liquidity"]


def test_chain_single_step_forwards_code() -> None:
    calls: list[str] = []

    def runner(key: str, argv: list[str]) -> int:
        calls.append(key)
        return 1

    assert gr.run_chain([("kline", [])], runner) == 1
    assert calls == ["kline"]


def test_command_preview_renders() -> None:
    text = gr.command_preview("liquidity", ["--date", "2026-11-25"])
    assert text == "python scripts/daily_liquidity_report.py --date 2026-11-25"
```

- [ ] **Step 2: 运行确认失败**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: FAIL（`run_chain` 未定义）

- [ ] **Step 3: 实现**

追加（文件头 `import importlib.util`、`import sys` 需补上）：

```python
import importlib.util
import sys
```

```python
def load_report_module(path: Path):
    """按路径加载报告脚本模块（scripts/ 不是包，沿用 facts.py 先例）。"""
    spec = importlib.util.spec_from_file_location(f"report_entry_{path.stem}", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"无法加载报告脚本: {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def run_report(report: str, argv: list[str]) -> int:
    """执行单个报告入口并转发退出码。"""
    return int(load_report_module(SCRIPT_PATHS[report]).main(argv))


def run_chain(
    steps: list[tuple[str, list[str]]],
    runner: Callable[[str, list[str]], int],
) -> int:
    """顺序执行；流动性日报 exit 3 时中止全链路，其余退出码继续/转发。"""
    code = 0
    for key, argv in steps:
        code = runner(key, argv)
        if key == "liquidity" and code == 3 and len(steps) > 1:
            print("流动性日报生成失败（exit 3），中止全链路，不执行 K 线报告。")
            return 3
    return code


def command_preview(report: str, argv: list[str]) -> str:
    return f"python scripts/{SCRIPT_PATHS[report].name} " + " ".join(argv)
```

- [ ] **Step 4: 运行确认通过**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: 15 passed

- [ ] **Step 5: Commit**

```bash
git add scripts/generate_report.py tests/unit/test_generate_report.py
git commit -m "feat(scripts): 报告模块加载执行与全链路失败策略"
```

---

### Task 4: 参数面板、菜单主循环与入口

**Files:**
- Modify: `scripts/generate_report.py`
- Test: `tests/unit/test_generate_report.py`

- [ ] **Step 1: 追加失败测试**

```python
def test_collect_answers_liquidity(monkeypatch) -> None:
    inputs = iter(["2026-11-25"])
    out = gr.collect_answers("liquidity", lambda _p: next(inputs))
    assert out == {"date": "2026-11-25"}


def test_collect_answers_kline_defaults() -> None:
    inputs = iter(["", "", "", ""])
    out = gr.collect_answers("kline", lambda _p: next(inputs))
    assert out == {"symbols": "", "limit": "", "source": "", "replay": False}


def test_collect_answers_kline_overrides() -> None:
    inputs = iter(["BTCUSDT ETHUSDT", "30", "ccxt", "y"])
    out = gr.collect_answers("kline", lambda _p: next(inputs))
    assert out == {"symbols": "BTCUSDT ETHUSDT", "limit": "30",
                   "source": "ccxt", "replay": True}


def test_selection_to_chain_steps() -> None:
    steps = gr.selection_to_chain_steps("all", {
        "liquidity": {"date": "2026-11-25"},
        "kline": {"symbols": "BTCUSDT", "limit": "", "source": "", "replay": False},
    })
    assert steps == [
        ("liquidity", ["--date", "2026-11-25"]),
        ("kline", ["--symbol", "BTCUSDT"]),
    ]
```

- [ ] **Step 2: 运行确认失败**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: FAIL（`collect_answers` 未定义）

- [ ] **Step 3: 实现**

追加（文件头补 `from dataclasses import dataclass`）：

```python
@dataclass(frozen=True)
class ParamSpec:
    key: str
    prompt: str
    hint: str
    default_fn: Callable[[], str]
    validate: Callable[[str], str | None]


LIQUIDITY_PARAMS: list[ParamSpec] = [
    ParamSpec("date", "报告日期", "YYYY-MM-DD", _default_us_date, _validate_date),
]

KLINE_PARAMS: list[ParamSpec] = [
    ParamSpec("symbols", "标的", "空格分隔多个，留空=全部数据集", lambda: "", _validate_symbols),
    ParamSpec("limit", "数量上限", "正整数，留空=不设限", lambda: "", _validate_int),
    ParamSpec("source", "数据源", "如 ccxt / yahoo，留空=全部", lambda: "", lambda _raw: None),
]

REPORT_PARAMS: dict[str, list[ParamSpec]] = {
    "liquidity": LIQUIDITY_PARAMS,
    "kline": KLINE_PARAMS,
}

MENU_ITEMS: list[tuple[str, str]] = [
    ("all", "全链路（流动性日报 → K线报告，刷新 regime 联动）"),
    ("liquidity", "每日流动性简报"),
    ("kline", "K线技术指标与形态分析报告"),
]


def collect_answers(report: str, input_fn: Callable[[str], str]) -> dict[str, object]:
    answers: dict[str, object] = {}
    for spec in REPORT_PARAMS[report]:
        answers[spec.key] = ask(
            f"{spec.prompt}（{spec.hint}）", spec.default_fn(), spec.validate, input_fn)
    if report == "kline" and ask_yes("使用 ReplayEngine 回放口径?", input_fn):
        answers["replay"] = True
    return answers


def selection_to_chain_steps(
    key: str, answers_by_report: dict[str, dict[str, object]]
) -> list[tuple[str, list[str]]]:
    reports = ["liquidity", "kline"] if key == "all" else [key]
    return [(r, build_argv(r, answers_by_report[r])) for r in reports]
```

主循环与入口：

```python
def _available_items() -> list[tuple[str, str]]:
    return [
        (key, label) for key, label in MENU_ITEMS
        if key == "all" or SCRIPT_PATHS[key].exists()
    ]


def menu_loop() -> int:
    while True:
        items = _available_items()
        print("\nChronoForge 报告生成")
        for i, (_key, label) in enumerate(items, 1):
            print(f"  {i}) {label}")
        print("  q) 退出")
        choice = input("选择: ").strip()
        if choice.lower() == "q":
            return 0
        if not choice.isdigit() or not (1 <= int(choice) <= len(items)):
            print("  无效选择，请重试。")
            continue
        key = items[int(choice) - 1][0]
        reports = ["liquidity", "kline"] if key == "all" else [key]
        answers_by_report = {r: collect_answers(r, input) for r in reports}
        steps = selection_to_chain_steps(key, answers_by_report)
        print()
        for r, argv in steps:
            print(f"即将执行: {command_preview(r, argv)}")
        if not ask_yes("确认执行?", input):
            continue
        try:
            code = run_chain(steps, run_report)
        except Exception as exc:  # 报告脚本自身异常：报告退出码，回菜单
            print(f"报告脚本异常: {type(exc).__name__}: {exc}")
            code = 3
        print(f"\n执行结束，退出码 {code}。")
        if key == "all" and code == 3:
            return 3


def main() -> int:
    try:
        return menu_loop()
    except KeyboardInterrupt:
        print("\n已中断。")
        return 130
    except EOFError:
        print()
        return 0


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 4: 运行确认通过**

Run: `uv run pytest tests/unit/test_generate_report.py -q`
Expected: 19 passed

- [ ] **Step 5: 交互冒烟（真实终端）**

Run: `uv run python scripts/generate_report.py`（手动执行）
验证：菜单渲染、非法选择重问、`q` 退出 0、Ctrl-C 退出 130 无堆栈。

- [ ] **Step 6: Commit**

```bash
git add scripts/generate_report.py tests/unit/test_generate_report.py
git commit -m "feat(scripts): 统一报告生成交互菜单与全链路编排"
```

---

### Task 5: 真实全链路验收

**Files:** 无新增（只读验收）

- [ ] **Step 1: 真实执行全链路**

Run: `uv run python scripts/generate_report.py`，菜单选 `1) 全链路`，日期与参数全部回车默认。
Expected:
- 流动性日报生成/跳过（退出码 0 或 2），K 线报告正常生成
- `reports/kline_analysis/<run_id>/report.md` 顶部出现「流动性 Regime 联动」区
- 最终退出码 0；菜单继续可用，`q` 退出

- [ ] **Step 2: 全量回归**

Run: `uv run pytest tests/unit -q`
Expected: 全部通过（原 1177 + 新增 19）

---

## Self-Review 结论

- 规格覆盖：§3 交互流→Task 4；§4 参数面→Task 1/4（`--limit` 默认不设限已对齐 CLI）；§5 失败策略→Task 3；§6 模块结构→Task 1-4；§7 测试→各任务 Step 1；§8 边界→Task 4（KeyboardInterrupt/EOF/缺失脚本隐藏/非法选择）；§9 验收→Task 4 Step 5 + Task 5。无缺口。
- 占位符扫描：无 TBD/TODO；所有代码步骤含完整代码。
- 类型一致性：`run_chain(steps, runner)`、`build_argv(report, answers)`、`collect_answers(report, input_fn)` 在各任务间签名一致；`answers` 键名（date/symbols/limit/source/replay）全文一致。
