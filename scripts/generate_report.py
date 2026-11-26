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
import re
import sys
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
