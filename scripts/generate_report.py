#!/usr/bin/env python
"""统一报告生成入口：交互式选择并执行 ChronoForge 报告。

用法：
  uv run python scripts/generate_report.py

菜单选择报告 → 逐项确认常用参数（回车=默认）→ 展示等价命令行 → 确认执行。
自动化路径（hourly_update.sh 等）直接调用各报告脚本，不走本入口。
退出码：0 正常退出 / 3 报告生成失败 / 130 用户中断；单报告执行转发子入口退出码。
"""

from __future__ import annotations

import argparse
import html
import importlib.util
import inspect
import re
import sys
import urllib.parse
import webbrowser
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from chronoforge.quality.calendar import is_trading_day
from chronoforge.report.session import shift_trading_days, us_report_date

ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATHS: dict[str, Path] = {
    "liquidity": ROOT / "scripts" / "daily_liquidity_report.py",
    "kline": ROOT / "scripts" / "kline_analysis_report.py",
    "fdam": ROOT / "scripts" / "generate_fdam_html.py",
    "fdam_card": ROOT / "scripts" / "fdam_attention.py",
}

# 全链路编排顺序：流动性日报（K线报告的 regime 联动依赖其产物）→
# K线报告 → FDAM HTML（静态文档再生成）→ FDAM 计算卡（依赖最新数据
# 批次且耗时数分钟，放最后）。
CHAIN_REPORTS: list[str] = ["liquidity", "kline", "fdam", "fdam_card"]


def _default_us_date() -> str:
    """默认报告日：美东当日；非交易日回补上一交易日。

    口径与 pipeline.run_report 的默认解析一致—— weekend/节假日运行时，
    产物路径推断（report_artifacts）指向回补日期，与实际生成行为保持统一。
    """
    day = us_report_date()
    if not is_trading_day(day):
        day = shift_trading_days(day, -1)
    return day.isoformat()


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
            p
            for p in inspect.signature(func).parameters.values()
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
            print("流动性日报生成失败（exit 3），中止全链路，不执行后续报告。")
            return 3
    return code


def command_preview(report: str, argv: list[str]) -> str:
    return f"python scripts/{SCRIPT_PATHS[report].name} " + " ".join(argv)


def report_artifacts(report: str, answers: dict[str, object]) -> list[Path]:
    """该报告的主 HTML 产物路径（可能不存在，由调用方做存在性判断）。

    与各子报告脚本的默认输出目录保持一致（本入口不传 --output-dir）。
    run 目录类产物（K线按 run_id 时间戳、计算卡按日期）取 mtime 最新一份。
    """
    if report == "liquidity":
        report_date = str(answers.get("date") or _default_us_date())
        return [ROOT / "reports" / "daily_liquidity" / f"{report_date}.html"]
    if report == "kline":
        base = ROOT / "reports" / "kline_analysis"
        if not base.is_dir():
            return []
        reports = sorted(base.glob("*/report.html"), key=lambda p: p.stat().st_mtime)
        return reports[-1:]
    if report == "fdam":
        return [ROOT / "reports" / "fdam" / "FDAM 美联储双目标政策关注度模型.html"]
    if report == "fdam_card":
        base = ROOT / "reports" / "fdam"
        if not base.is_dir():
            return []
        cards = sorted(base.glob("fdam_card_*.html"), key=lambda p: p.stat().st_mtime)
        return cards[-1:]
    return []


def collect_fresh_artifacts(
    steps: list[tuple[str, list[str]]],
    answers_by_report: dict[str, dict[str, object]],
    started_ts: float,
) -> list[Path]:
    """收集本次执行新生成的产物（mtime 晚于执行开始时刻）。

    以 mtime 判定新鲜度：失败、非交易日跳过、数据降级等场景下旧产物
    不会被误当成新报告打开。
    """
    fresh: list[Path] = []
    for key, _argv in steps:
        for path in report_artifacts(key, answers_by_report.get(key, {})):
            if path not in fresh and path.is_file() and path.stat().st_mtime >= started_ts:
                fresh.append(path)
    return fresh


def open_in_browser(paths: Sequence[Path], opener=webbrowser.open) -> int:
    """用默认浏览器打开产物（file:// URI），返回成功打开数。"""
    opened = 0
    for path in paths:
        if opener(path.resolve().as_uri()):
            opened += 1
    return opened


# ── 报告中心：扫描全部产物并生成统一浏览页 ──────────────────────────

# (分类名, reports/ 下相对目录, glob 模式)
_REPORT_GLOBS: tuple[tuple[str, str, str], ...] = (
    ("流动性日报", "daily_liquidity", "*.html"),
    ("K线分析", "kline_analysis", "*/report.html"),
    ("FDAM", "fdam", "*.html"),
    ("TGA", "tga", "*.md"),
)


@dataclass(frozen=True)
class ReportEntry:
    title: str
    path: Path
    category: str


def _report_title(category: str, path: Path) -> str:
    if path.name == "report.html":
        return f"K线报告 {path.parent.name}"
    return path.stem


def scan_reports(root: Path = ROOT) -> list[ReportEntry]:
    """按 _REPORT_GLOBS 扫描全部已生成报告（排除 index 页自身）。"""
    entries: list[ReportEntry] = []
    for category, rel_dir, pattern in _REPORT_GLOBS:
        base = root / "reports" / rel_dir
        if not base.is_dir():
            continue
        for path in base.glob(pattern):
            if path.name == "index.html":
                continue
            entries.append(ReportEntry(_report_title(category, path), path, category))
    return entries


def _fmt_size(num_bytes: int) -> str:
    if num_bytes >= 1 << 20:
        return f"{num_bytes / (1 << 20):.1f} MB"
    if num_bytes >= 1 << 10:
        return f"{num_bytes / (1 << 10):.1f} KB"
    return f"{num_bytes} B"


def build_reports_index(root: Path = ROOT) -> Path:
    """生成自包含的 reports/index.html（相对链接，浏览器直接可点）。"""
    out = root / "reports" / "index.html"
    groups: dict[str, list[ReportEntry]] = {}
    for entry in scan_reports(root):
        groups.setdefault(entry.category, []).append(entry)
    for lst in groups.values():
        lst.sort(key=lambda e: e.path.stat().st_mtime, reverse=True)

    sections: list[str] = []
    for category, _rel, _pat in _REPORT_GLOBS:
        entries = groups.get(category)
        if not entries:
            continue
        rows: list[str] = []
        for e in entries:
            rel = urllib.parse.quote(e.path.relative_to(out.parent).as_posix())
            mtime = datetime.fromtimestamp(e.path.stat().st_mtime)
            rows.append(
                f"<tr><td><a href='{rel}'>{html.escape(e.title)}</a></td>"
                f"<td>{mtime:%Y-%m-%d %H:%M}</td>"
                f"<td class='size'>{_fmt_size(e.path.stat().st_size)}</td></tr>"
            )
        sections.append(
            f"<section><h2>{category}"
            f"<span class='count'>{len(entries)}</span></h2>"
            f"<table>{''.join(rows)}</table></section>"
        )

    total = sum(len(v) for v in groups.values())
    body = "".join(sections) or (
        "<p class='empty'>尚无已生成报告。先在菜单中选择一个报告生成。</p>"
    )
    generated = datetime.now().strftime("%Y-%m-%d %H:%M")
    page = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>ChronoForge 报告中心</title>
<style>
body{{font-family:-apple-system,"PingFang SC",sans-serif;margin:0;
  background:#f5f6f8;color:#1d2129}}
main{{max-width:880px;margin:0 auto;padding:32px 24px 64px}}
h1{{font-size:22px;margin:0 0 4px}}
.meta{{color:#86909c;font-size:13px;margin-bottom:28px}}
section{{background:#fff;border-radius:10px;padding:20px 24px;
  margin-bottom:20px;box-shadow:0 1px 3px rgba(0,0,0,.06)}}
h2{{font-size:16px;margin:0 0 12px}}
.count{{margin-left:8px;font-size:12px;color:#86909c;font-weight:normal}}
table{{width:100%;border-collapse:collapse;font-size:14px}}
td{{padding:7px 4px;border-top:1px solid #f0f1f3}}
td:first-child{{padding-left:0}}
td.size{{color:#86909c;font-variant-numeric:tabular-nums;text-align:right}}
a{{color:#245bdb;text-decoration:none}}
a:hover{{text-decoration:underline}}
.empty{{color:#86909c}}
</style></head><body><main>
<h1>ChronoForge 报告中心</h1>
<p class="meta">共 {total} 份报告 · 更新于 {generated} ·
重新生成：菜单选「报告中心」或 uv run python scripts/generate_report.py</p>
{body}
</main></body></html>"""
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page, encoding="utf-8")
    return out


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
    ("all", "全链路（流动性日报 → K线报告 → FDAM HTML → FDAM 计算卡）"),
    ("hub", "报告中心（浏览全部已生成报告）"),
    ("liquidity", "每日流动性简报"),
    ("kline", "K线技术指标与形态分析报告"),
    ("fdam", "FDAM 政策关注度模型 HTML 再生成"),
    ("fdam_card", "FDAM 关注度计算卡（回归+回测，依赖最新数据批次，耗时数分钟）"),
]


def collect_answers(report: str, input_fn: Callable[[str], str]) -> dict[str, object]:
    answers: dict[str, object] = {}
    for spec in REPORT_PARAMS[report]:
        answers[spec.key] = ask(
            f"{spec.prompt}（{spec.hint}）", spec.default_fn(), spec.validate, input_fn
        )
    if report == "kline":
        # 回放模式默认关（spec §3：y 开启），不能复用回车=是的 ask_yes。
        answers["replay"] = input_fn("使用 ReplayEngine 回放口径? [y/N]: ").strip().lower() == "y"
    return answers


def selection_to_chain_steps(
    key: str, answers_by_report: dict[str, dict[str, object]]
) -> list[tuple[str, list[str]]]:
    reports = _chain_reports(key)
    return [(r, build_argv(r, answers_by_report.get(r, {}))) for r in reports]


def _chain_reports(key: str) -> list[str]:
    """全链路 → CHAIN_REPORTS（按脚本存在性过滤）；单选 → 该报告本身。"""
    if key != "all":
        return [key]
    return [r for r in CHAIN_REPORTS if SCRIPT_PATHS[r].exists()]


def _available_items() -> list[tuple[str, str]]:
    return [
        (key, label)
        for key, label in MENU_ITEMS
        if key in ("all", "hub") or SCRIPT_PATHS[key].exists()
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
        if key == "hub":  # 只读浏览入口，不走生成链路
            index_path = build_reports_index()
            print(f"报告中心已更新: {index_path.resolve().as_uri()}")
            open_in_browser([index_path])
            continue
        reports = _chain_reports(key)
        answers_by_report = {r: collect_answers(r, input) for r in reports}
        steps = selection_to_chain_steps(key, answers_by_report)
        print()
        for r, argv in steps:
            print(f"即将执行: {command_preview(r, argv)}")
        if not ask_yes("确认执行?", input):
            continue
        started_ts = datetime.now().timestamp()
        try:
            code = run_chain(steps, run_report)
        except Exception as exc:  # 报告脚本自身异常：报告退出码，回菜单
            print(f"报告脚本异常: {type(exc).__name__}: {exc}")
            code = 3
        fresh = collect_fresh_artifacts(steps, answers_by_report, started_ts)
        index_path = build_reports_index()
        print(f"报告中心已更新: {index_path.resolve().as_uri()}")
        if fresh:
            print()
            for path in fresh:
                print(f"  报告: {path.resolve().as_uri()}")
            try:
                opened = open_in_browser(fresh)
                print(f"已在浏览器打开 {opened}/{len(fresh)} 份新报告。")
            except Exception as exc:  # 打不开浏览器不影响菜单，路径可手动点击
                print(f"浏览器打开失败（可点击上方路径手动查看）: {exc}")
        print(f"\n执行结束，退出码 {code}。")
        if key == "all" and code == 3:
            return 3


def run_noninteractive(selection: str, open_browser: bool = True) -> int:
    """非交互执行报告链路并刷新报告中心（供 CLI/自动化调用）。"""
    answers_by_report = {
        "liquidity": {},
        "kline": {"symbols": "", "limit": "", "source": "", "replay": False},
    }
    reports = _chain_reports(selection)
    steps = [(r, build_argv(r, answers_by_report.get(r, {}))) for r in reports]
    print()
    for r, argv in steps:
        print(f"即将执行: {command_preview(r, argv)}")
    started_ts = datetime.now().timestamp()
    try:
        code = run_chain(steps, run_report)
    except Exception as exc:  # 报告脚本自身异常：返回退出码 3
        print(f"报告脚本异常: {type(exc).__name__}: {exc}")
        code = 3
    fresh = collect_fresh_artifacts(steps, answers_by_report, started_ts)
    index_path = build_reports_index()
    print(f"报告中心已更新: {index_path.resolve().as_uri()}")
    for path in fresh:
        print(f"  报告: {path.resolve().as_uri()}")
    if open_browser and fresh:
        try:
            opened = open_in_browser(fresh)
            print(f"已在浏览器打开 {opened}/{len(fresh)} 份新报告。")
        except Exception as exc:
            print(f"浏览器打开失败（可点击上方路径手动查看）: {exc}")
    print(f"执行结束，退出码 {code}。")
    return code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ChronoForge 报告生成入口")
    parser.add_argument(
        "--all", action="store_true", help="非交互执行全链路（默认参数）并刷新报告中心"
    )
    parser.add_argument(
        "--only",
        choices=["liquidity", "kline", "fdam", "fdam_card", "all"],
        default=None,
        help="非交互只执行指定报告（all 等同 --all）",
    )
    parser.add_argument("--no-open", action="store_true", help="不自动打开浏览器")
    args = parser.parse_args(argv)
    if args.all or args.only:
        selection = "all" if args.all else str(args.only)
        return run_noninteractive(selection, open_browser=not args.no_open)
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
