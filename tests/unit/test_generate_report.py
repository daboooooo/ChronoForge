"""统一报告生成入口：参数组装、输入校验、链式执行策略。"""

from __future__ import annotations

import importlib.util
import os
import sys
from datetime import date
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


def test_run_noninteractive_uses_defaults_and_rebuilds_hub(monkeypatch) -> None:
    captured: list[object] = []

    def fake_chain(steps, runner):
        captured.append((steps, runner))
        return 0

    monkeypatch.setattr(gr, "_chain_reports", lambda _sel: ["liquidity", "kline"])
    monkeypatch.setattr(gr, "run_chain", fake_chain)
    monkeypatch.setattr(gr, "collect_fresh_artifacts", lambda *_a: [])
    monkeypatch.setattr(
        gr, "build_reports_index", lambda: Path("/tmp/reports-index.html")
    )

    code = gr.run_noninteractive("all", open_browser=False)
    assert code == 0
    steps = captured[0][0]
    assert steps == [("liquidity", []), ("kline", [])]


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
    assert gr.build_argv("liquidity", {"date": "2026-11-25"}) == ["--date", "2026-11-25"]


def test_build_argv_kline_full() -> None:
    argv = gr.build_argv(
        "kline",
        {
            "symbols": "BTCUSDT ETHUSDT",
            "limit": "30",
            "source": "ccxt",
            "replay": True,
        },
    )
    assert argv == [
        "--symbol",
        "BTCUSDT",
        "--symbol",
        "ETHUSDT",
        "--limit",
        "30",
        "--source",
        "ccxt",
        "--replay",
    ]


def test_build_argv_kline_omits_unset() -> None:
    assert (
        gr.build_argv(
            "kline",
            {
                "symbols": "",
                "limit": "",
                "source": "",
                "replay": False,
            },
        )
        == []
    )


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


def test_chain_continues_after_mid_failure() -> None:
    """中段报告失败不中止全链路，最终转发末步退出码。"""
    calls: list[str] = []
    codes = {"liquidity": 0, "kline": 3, "fdam": 0, "fdam_card": 0}

    def runner(key: str, argv: list[str]) -> int:
        calls.append(key)
        return codes[key]

    steps = [(r, []) for r in ("liquidity", "kline", "fdam", "fdam_card")]
    assert gr.run_chain(steps, runner) == 0
    assert calls == ["liquidity", "kline", "fdam", "fdam_card"]


def test_command_preview_renders() -> None:
    text = gr.command_preview("liquidity", ["--date", "2026-11-25"])
    assert text == "python scripts/daily_liquidity_report.py --date 2026-11-25"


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
    assert out == {"symbols": "BTCUSDT ETHUSDT", "limit": "30", "source": "ccxt", "replay": True}


def test_selection_to_chain_steps_single() -> None:
    steps = gr.selection_to_chain_steps(
        "kline",
        {
            "kline": {"symbols": "BTCUSDT", "limit": "", "source": "", "replay": False},
        },
    )
    assert steps == [("kline", ["--symbol", "BTCUSDT"])]


# ── FDAM 接入 ─────────────────────────────────────────────────────


def test_menu_items_include_fdam() -> None:
    assert "fdam" in [key for key, _label in gr.MENU_ITEMS]
    assert "fdam" in gr.SCRIPT_PATHS
    assert gr.SCRIPT_PATHS["fdam"].exists()


def test_menu_items_include_fdam_card() -> None:
    keys = [key for key, _label in gr.MENU_ITEMS]
    assert "fdam_card" in keys and "fdam_card" not in ("all",)
    assert "fdam_card" in gr.SCRIPT_PATHS
    assert gr.SCRIPT_PATHS["fdam_card"].exists()


def test_all_chain_includes_all_reports() -> None:
    """全链路覆盖所有已注册报告（流动性 → K线 → FDAM HTML → FDAM 计算卡）。"""
    steps = gr.selection_to_chain_steps(
        "all",
        {
            "liquidity": {},
            "kline": {},
        },
    )
    assert [r for r, _argv in steps] == ["liquidity", "kline", "fdam", "fdam_card"]


def test_all_chain_filters_missing_scripts(tmp_path) -> None:
    """全链路按脚本存在性过滤，缺失脚本的报告自动跳过。"""
    missing = gr.SCRIPT_PATHS["fdam_card"]
    gr.SCRIPT_PATHS["fdam_card"] = tmp_path / "nonexistent.py"
    try:
        steps = gr.selection_to_chain_steps("all", {})
    finally:
        gr.SCRIPT_PATHS["fdam_card"] = missing
    assert [r for r, _argv in steps] == ["liquidity", "kline", "fdam"]


def test_build_argv_fdam_no_params() -> None:
    assert gr.build_argv("fdam", {}) == []


def test_build_argv_fdam_card_no_params() -> None:
    assert gr.build_argv("fdam_card", {}) == []


def test_collect_answers_fdam_card_no_params() -> None:
    def _fail(_prompt: str) -> str:
        raise AssertionError("fdam_card 无参数，不应询问")

    assert gr.collect_answers("fdam_card", _fail) == {}


def test_collect_answers_fdam_no_params() -> None:
    def _fail(_prompt: str) -> str:
        raise AssertionError("fdam 无参数，不应询问")

    assert gr.collect_answers("fdam", _fail) == {}


def test_run_report_no_argv_entry(tmp_path) -> None:
    """无参入口（如 fdam main()）正确调度且 None 退出码映射为 0。"""
    script = tmp_path / "stub_noargv.py"
    script.write_text("called = []\n\ndef main():\n    called.append(1)\n", encoding="utf-8")
    gr.SCRIPT_PATHS["stub"] = script
    try:
        assert gr.run_report("stub", []) == 0
    finally:
        del gr.SCRIPT_PATHS["stub"]


def test_run_report_argv_entry(tmp_path) -> None:
    script = tmp_path / "stub_argv.py"
    script.write_text("def main(argv):\n    return 3\n", encoding="utf-8")
    gr.SCRIPT_PATHS["stub2"] = script
    try:
        assert gr.run_report("stub2", ["--x"]) == 3
    finally:
        del gr.SCRIPT_PATHS["stub2"]


# ── 产物定位与自动打开 ─────────────────────────────────────────────


def test_report_artifacts_liquidity_with_date(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(gr, "ROOT", tmp_path)
    paths = gr.report_artifacts("liquidity", {"date": "2026-11-25"})
    assert paths == [tmp_path / "reports" / "daily_liquidity" / "2026-11-25.html"]


def test_default_us_date_backfills_non_trading_day(monkeypatch) -> None:
    """非交易日默认报告日回补上一交易日（与 pipeline.run_report 默认解析口径一致）。"""
    monkeypatch.setattr(gr, "us_report_date", lambda: date(2026, 11, 8))  # 周日
    assert gr._default_us_date() == "2026-11-06"


def test_default_us_date_trading_day(monkeypatch) -> None:
    monkeypatch.setattr(gr, "us_report_date", lambda: date(2026, 11, 9))  # 周一
    assert gr._default_us_date() == "2026-11-09"


def test_report_artifacts_fdam_static(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(gr, "ROOT", tmp_path)
    paths = gr.report_artifacts("fdam", {})
    assert len(paths) == 1
    assert paths[0].parent == tmp_path / "reports" / "fdam"
    assert paths[0].suffix == ".html"


def test_report_artifacts_kline_picks_latest_mtime(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(gr, "ROOT", tmp_path)
    base = tmp_path / "reports" / "kline_analysis"
    (base / "run_old").mkdir(parents=True)
    (base / "run_new").mkdir(parents=True)
    old = base / "run_old" / "report.html"
    new = base / "run_new" / "report.html"
    old.write_text("x", encoding="utf-8")
    new.write_text("x", encoding="utf-8")
    os.utime(old, (1, 1))
    assert gr.report_artifacts("kline", {}) == [new]


def test_report_artifacts_kline_empty_dir(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(gr, "ROOT", tmp_path)
    (tmp_path / "reports" / "kline_analysis").mkdir(parents=True)
    assert gr.report_artifacts("kline", {}) == []


def test_report_artifacts_fdam_card_picks_latest(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(gr, "ROOT", tmp_path)
    base = tmp_path / "reports" / "fdam"
    base.mkdir(parents=True)
    old = base / "fdam_card_20261101.html"
    new = base / "fdam_card_20261127.html"
    old.write_text("x", encoding="utf-8")
    new.write_text("x", encoding="utf-8")
    os.utime(old, (1, 1))
    assert gr.report_artifacts("fdam_card", {}) == [new]


def test_collect_fresh_artifacts_filters_stale(tmp_path, monkeypatch) -> None:
    """mtime 早于执行开始时刻的产物不算新报告。"""
    monkeypatch.setattr(gr, "ROOT", tmp_path)
    f = tmp_path / "reports" / "daily_liquidity" / "2026-11-25.html"
    f.parent.mkdir(parents=True)
    f.write_text("x", encoding="utf-8")
    steps = [("liquidity", [])]
    answers = {"liquidity": {"date": "2026-11-25"}}
    assert gr.collect_fresh_artifacts(steps, answers, 0) == [f]
    assert gr.collect_fresh_artifacts(steps, answers, f.stat().st_mtime + 1) == []


def test_collect_fresh_artifacts_ignores_missing(tmp_path, monkeypatch) -> None:
    """产物不存在（如非交易日未写文件）→ 不收集。"""
    monkeypatch.setattr(gr, "ROOT", tmp_path)
    steps = [("liquidity", [])]
    answers = {"liquidity": {"date": "2099-01-01"}}
    assert gr.collect_fresh_artifacts(steps, answers, 0) == []


def test_open_in_browser_calls_opener_with_uri(tmp_path) -> None:
    f = tmp_path / "a.html"
    f.write_text("x", encoding="utf-8")
    opened: list[str] = []
    n = gr.open_in_browser([f], opener=lambda uri: opened.append(uri) or True)
    assert n == 1
    assert opened == [f.resolve().as_uri()]


def test_open_in_browser_opener_failure_count(tmp_path) -> None:
    f = tmp_path / "a.html"
    f.write_text("x", encoding="utf-8")
    n = gr.open_in_browser([f], opener=lambda _uri: False)
    assert n == 0


# ── 报告中心 ───────────────────────────────────────────────────────


def _make_fake_reports(root: Path) -> None:
    """构造与真实 reports/ 结构一致的假产物。"""
    dl = root / "reports" / "daily_liquidity"
    dl.mkdir(parents=True)
    (dl / "2026-11-26.html").write_text("x", encoding="utf-8")
    (dl / "index.html").write_text("x", encoding="utf-8")  # 应被排除
    kl = root / "reports" / "kline_analysis" / "20261127T000000Z"
    kl.mkdir(parents=True)
    (kl / "report.html").write_text("x", encoding="utf-8")
    fd = root / "reports" / "fdam"
    fd.mkdir(parents=True)
    (fd / "fdam_card_20261127.html").write_text("x", encoding="utf-8")
    tg = root / "reports" / "tga"
    tg.mkdir(parents=True)
    (tg / "TGA_MODEL0.md").write_text("x", encoding="utf-8")


def test_scan_reports_groups_and_excludes_index(tmp_path) -> None:
    _make_fake_reports(tmp_path)
    entries = gr.scan_reports(tmp_path)
    by_cat: dict[str, list[str]] = {}
    for e in entries:
        by_cat.setdefault(e.category, []).append(e.title)
    assert by_cat["流动性日报"] == ["2026-11-26"]  # index.html 已排除
    assert by_cat["K线分析"] == ["K线报告 20261127T000000Z"]
    assert by_cat["FDAM"] == ["fdam_card_20261127"]
    assert by_cat["TGA"] == ["TGA_MODEL0"]


def test_scan_reports_empty_root(tmp_path) -> None:
    assert gr.scan_reports(tmp_path) == []


def test_build_reports_index_writes_links(tmp_path) -> None:
    _make_fake_reports(tmp_path)
    out = gr.build_reports_index(tmp_path)
    assert out == tmp_path / "reports" / "index.html"
    page = out.read_text(encoding="utf-8")
    assert "流动性日报" in page and "K线分析" in page
    assert "daily_liquidity/2026-11-26.html" in page
    assert "kline_analysis/20261127T000000Z/report.html" in page
    # index 页自身与空目录不出现
    assert "href='index.html'" not in page


def test_build_reports_index_empty_state(tmp_path) -> None:
    out = gr.build_reports_index(tmp_path)
    assert "尚无已生成报告" in out.read_text(encoding="utf-8")


def test_menu_items_include_hub() -> None:
    assert "hub" in [key for key, _label in gr.MENU_ITEMS]


def test_available_items_includes_hub_without_script(tmp_path) -> None:
    """hub 是内置浏览入口，不依赖 SCRIPT_PATHS 存在性。"""
    missing = gr.SCRIPT_PATHS["fdam"]
    gr.SCRIPT_PATHS["fdam"] = tmp_path / "nonexistent.py"
    try:
        keys = [key for key, _label in gr._available_items()]
    finally:
        gr.SCRIPT_PATHS["fdam"] = missing
    assert "hub" in keys and "fdam" not in keys
