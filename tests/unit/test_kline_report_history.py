"""K线报告同类形态历史表现统计：事件提取、池化聚合、单元格渲染。"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = ROOT / "scripts" / "kline_analysis_report.py"


def _load():
    name = "kline_report_test_module"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


kr = _load()


def _pat(**overrides):
    base = {
        "type": "double_bottom",
        "direction": "long",
        "first_seen_index": 0,
        "confirmation_pending": False,
    }
    base.update(overrides)
    return base


CLOSES = [100, 101, 102, 103, 104, 105, 106, 107, 108, 110]


def test_fwd_events_long_directional_return() -> None:
    events = kr._pattern_fwd_events([_pat(first_seen_index=0)], CLOSES)
    assert len(events) == 1
    ev = events[0]
    assert ev["type"] == "double_bottom" and ev["direction"] == "long"
    assert ev["r5"] == pytest.approx(0.05)  # 105/100 - 1
    assert ev["r10"] is None  # fs+h=10 越界（n=10）


def test_fwd_events_short_negated() -> None:
    events = kr._pattern_fwd_events(
        [_pat(type="double_top", direction="short", first_seen_index=2)],
        CLOSES,
    )
    ev = events[0]
    # 空头：方向性收益 = -(107/102 - 1)
    assert ev["r5"] == pytest.approx(-(107 / 102 - 1))
    assert ev["r10"] is None  # fs+h=12 越界（n=10）


def test_fwd_events_excludes_pending_and_neutral() -> None:
    events = kr._pattern_fwd_events(
        [
            _pat(confirmation_pending=True),
            _pat(direction="neutral"),
            _pat(first_seen_index=-1),
            _pat(first_seen_index=99),  # 越界
        ],
        CLOSES,
    )
    assert events == []


def test_fwd_events_partial_horizons() -> None:
    """fs 靠近末尾：短窗口可算、长窗口为 None。"""
    events = kr._pattern_fwd_events([_pat(first_seen_index=4)], CLOSES)
    ev = events[0]
    assert ev["r5"] == pytest.approx(110 / 104 - 1)
    assert ev["r10"] is None and ev["r20"] is None and ev["r60"] is None


def test_aggregate_pattern_history_pools_across_payloads() -> None:
    payloads = [
        {"pattern_fwd_events": [
            {"type": "double_bottom", "direction": "long", "r5": 0.05,
             "r10": 0.02, "r20": 0.04, "r60": None},
        ]},
        {"pattern_fwd_events": [
            {"type": "double_bottom", "direction": "long", "r5": -0.01,
             "r10": None, "r20": 0.01, "r60": None},
        ]},
    ]
    stats = kr.aggregate_pattern_history(payloads)
    key = ("double_bottom", "long")
    assert stats[key][5] == {"n": 2, "win_rate": 0.5, "mean": 0.02,
                             "median": 0.02}
    assert stats[key][10]["n"] == 1  # None 不计入
    assert stats[key][60]["n"] == 0 and stats[key][60]["win_rate"] is None


def test_aggregate_pattern_history_empty() -> None:
    assert kr.aggregate_pattern_history([{}, {"pattern_fwd_events": []}]) == {}


def test_history_cells_missing_key() -> None:
    assert kr._history_cells(None) == ("—", "—")


def test_history_cells_insufficient_samples() -> None:
    hist = {h: {"n": 3, "win_rate": 0.5, "mean": 0.01, "median": 0.0}
            for h in kr.FWD_HORIZONS}
    sample, perf = kr._history_cells(hist)
    assert sample == "3"
    assert perf == "样本不足（n=3）"


def test_history_cells_normal_format() -> None:
    hist = {h: {"n": 8, "win_rate": 0.5, "mean": 0.01, "median": 0.0}
            for h in kr.FWD_HORIZONS}
    sample, perf = kr._history_cells(hist)
    assert sample == "8"
    assert "5根 50%·+1.0%" in perf
    assert "60根 50%·+1.0%" in perf
    assert perf.count("；") == 3  # 四段三隔


def test_pending_pattern_pseudo_signals_shape() -> None:
    outcome = SimpleNamespace(payload={
        "patterns": [
            {"type": "bull_flag", "type_label": "牛旗", "direction": "long",
             "direction_label": "做多", "score": 0.8, "end_index": 10,
             "end_time": "2026-11-27T00:00:00+00:00",
             "first_seen_time": None, "confirmation_pending": True,
             "entry_price": 101.0},
            {"type": "range", "type_label": "区间", "direction": "neutral",
             "score": 0.5, "end_index": 5, "confirmation_pending": False},
        ],
    })
    rows = kr._pending_pattern_pseudo_signals([outcome])
    assert len(rows) == 1
    sig = rows[0][1]
    assert sig["source_label"] == "形态·待确认"
    assert sig["confirmation_pending"] is True
    assert sig["pattern_type"] == "bull_flag"
    assert sig["entry_price"] == 101.0
    assert sig["stop_loss_hint"] is None and sig["target_hint"] is None
