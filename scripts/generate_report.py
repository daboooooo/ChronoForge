#!/usr/bin/env python
"""统一报告生成入口：交互式选择并执行 ChronoForge 报告。

用法：
  uv run python scripts/generate_report.py

菜单选择报告 → 逐项确认常用参数（回车=默认）→ 展示等价命令行 → 确认执行。
自动化路径（hourly_update.sh 等）直接调用各报告脚本，不走本入口。
退出码：0 正常退出 / 3 报告生成失败 / 130 用户中断；单报告执行转发子入口退出码。
"""

from __future__ import annotations

import importlib.util
import inspect
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATHS: dict[str, Path] = {
    "liquidity": ROOT / "scripts" / "daily_liquidity_report.py",
    "kline": ROOT / "scripts" / "kline_analysis_report.py",
    "fdam": ROOT / "scripts" / "generate_fdam_html.py",
    "fdam_card": ROOT / "scripts" / "fdam_attention.py",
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
    """执行单个报告入口并转发退出码。

    兼容两类入口签名：main(argv)（流动性/K线）与 main()（fdam，无参且无
    返回值，None 退出码映射为 0）。
    """
    func = load_report_module(SCRIPT_PATHS[report]).main
    try:
        required = [
            p for p in inspect.signature(func).parameters.values()
            if p.default is inspect.Parameter.empty
        ]
    except (TypeError, ValueError):
        required = []
    ret = func(argv) if required else func()
    return int(ret) if ret is not None else 0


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
    "fdam": [],  # 固定 MD→HTML 再生成，无参数
    "fdam_card": [],  # 全流程计算（回归/回测/渲染），无参数
}

MENU_ITEMS: list[tuple[str, str]] = [
    ("all", "全链路（流动性日报 → K线报告，刷新 regime 联动）"),
    ("liquidity", "每日流动性简报"),
    ("kline", "K线技术指标与形态分析报告"),
    ("fdam", "FDAM 政策关注度模型 HTML 再生成"),
    ("fdam_card", "FDAM 关注度计算卡（回归+回测，依赖最新数据批次，耗时数分钟）"),
]


def collect_answers(report: str, input_fn: Callable[[str], str]) -> dict[str, object]:
    answers: dict[str, object] = {}
    for spec in REPORT_PARAMS[report]:
        answers[spec.key] = ask(
            f"{spec.prompt}（{spec.hint}）", spec.default_fn(), spec.validate, input_fn)
    if report == "kline":
        # 回放模式默认关（spec §3：y 开启），不能复用回车=是的 ask_yes。
        answers["replay"] = input_fn(
            "使用 ReplayEngine 回放口径? [y/N]: ").strip().lower() == "y"
    return answers


def selection_to_chain_steps(
    key: str, answers_by_report: dict[str, dict[str, object]]
) -> list[tuple[str, list[str]]]:
    reports = ["liquidity", "kline"] if key == "all" else [key]
    return [(r, build_argv(r, answers_by_report[r])) for r in reports]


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
