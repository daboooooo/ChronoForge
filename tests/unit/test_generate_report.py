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


def test_fdam_card_not_in_all_chain() -> None:
    """fdam/fdam_card 是独立报告，不得混入全链路决策链。"""
    steps = gr.selection_to_chain_steps("all", {
        "liquidity": {}, "kline": {},
    })
    assert [r for r, _argv in steps] == ["liquidity", "kline"]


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
