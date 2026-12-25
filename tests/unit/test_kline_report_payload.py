"""报告 payload 截断口径：max_json_items 上限与显式截断标记（审计 H-2）。"""

from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = ROOT / "scripts" / "kline_analysis_report.py"


def _load():
    name = "kline_report_payload_test_module"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


kr = _load()


class _FakeBars(list):
    """最小 BarArray 替身：len/索引/to_struct_arrays。"""

    def to_struct_arrays(self):
        closes = np.array([100.0 + i * 0.1 for i in range(len(self))])
        volumes = np.full(len(self), 1000.0)
        return (None, None, None, closes, volumes)


def _pattern(i: int, n_bars: int) -> SimpleNamespace:
    end_index = min(60 + i, n_bars - 2)  # end_index+delay < n-1 → 待确认 False
    return SimpleNamespace(
        type="double_bottom",
        start_index=max(0, end_index - 40),
        end_index=end_index,
        order=1,
        total_score=0.99 - i * 0.001,  # 分数严格降序
        direction=SimpleNamespace(value="long"),
        segments_count=3,
        volatility=0.1,
        extra_data={},
        has_tentative_points=False,
        sub_scores={},
        start_timestamp=(datetime(2020, 1, 1, tzinfo=UTC) + timedelta(days=i)).timestamp(),
        end_timestamp=(datetime(2020, 2, 1, tzinfo=UTC) + timedelta(days=i)).timestamp(),
    )


def _reversal_point(i: int, n_bars: int) -> SimpleNamespace:
    idx = min(20 + i * 30, n_bars - 1)
    return SimpleNamespace(
        index=idx,
        # 生产 ReversalPoint.timestamp 为 UNIX 秒（_epoch_iso 入参口径）
        timestamp=(datetime(2026, 1, 1, tzinfo=UTC) - timedelta(days=n_bars - idx)).timestamp(),
        pole=100.0 + i,
        body=99.0 + i,
        pole_type=SimpleNamespace(value="high" if i % 2 == 0 else "low"),
        status=SimpleNamespace(value="confirmed"),
    )


def _channel(n: int) -> SimpleNamespace:
    vals = np.linspace(40000.0, 60000.0, n)
    return SimpleNamespace(upper=vals + 500, lower=vals - 500, middle=vals,
                           width=np.full(n, np.nan), state=[])


def _result(n_bars: int = 600, n_patterns: int = 150, with_vegas_multi: bool = False,
            n_envelopes: int = 0, n_points: int = 0) -> SimpleNamespace:
    """在 Task 3 版本基础上扩展：vegas_multi 替身、envelopes/reversal_points 数量
    （默认行为不变）。segments 由相邻反转点连线派生，同生产 SegmentBuilder 口径。"""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars = _FakeBars(
        # UTC-aware，同生产 loader 口径（naive 会在 stale_days 计算处 TypeError）
        SimpleNamespace(timestamp=base - timedelta(days=n_bars - i))
        for i in range(n_bars)
    )
    vegas_multi = None
    if with_vegas_multi:
        vegas_multi = SimpleNamespace(variants={
            "0.5x": _channel(n_bars), "1x": _channel(n_bars),
            "2x": _channel(n_bars), "4x": _channel(n_bars),
        })
    envelopes = [
        SimpleNamespace(
            start_point=SimpleNamespace(
                index=100 + i * 10,
                timestamp=base - timedelta(days=n_bars - (100 + i * 10)),  # 与 bars[i] 同口径
            ),
            end_point=SimpleNamespace(
                index=200 + i * 10,
                timestamp=base - timedelta(days=n_bars - (200 + i * 10)),
            ),
            k=1.0 + i, b=50000.0, weight=3, movable_distance=1.0,
            breakout_pivot=None,
        )
        for i in range(n_envelopes)
    ]
    points = [_reversal_point(i, n_bars) for i in range(n_points)]
    segments = [
        SimpleNamespace(
            start_point=points[i], end_point=points[i + 1],
            direction="rising" if points[i + 1].pole > points[i].pole else "falling",
            k=(points[i + 1].pole - points[i].pole) / (points[i + 1].index - points[i].index),
            b=points[i].pole, volatility=0.1,
            index_span=points[i + 1].index - points[i].index, average_volume=1000.0,
        )
        for i in range(len(points) - 1)
    ]
    ind = SimpleNamespace(
        ema_144=np.full(n_bars, np.nan),
        ema_169=np.full(n_bars, np.nan),
        atr_14_raw=np.full(n_bars, np.nan),
        atr_14=np.full(n_bars, np.nan),
        vegas=None,
        vegas_multi=vegas_multi,
    )
    return SimpleNamespace(
        bars=bars,
        indicators=ind,
        patterns=[_pattern(i, n_bars) for i in range(n_patterns)],
        signals=[],
        reversal_points=points,
        segments=segments,
        envelopes=envelopes,
    )


def _args(cap: int) -> SimpleNamespace:
    return SimpleNamespace(
        min_pattern_score=0.0,
        min_signal_score=0.0,
        min_bars=200,
        replay=False,
        series_bars=120,
        max_json_items=cap,
    )


_RECORD = SimpleNamespace(
    dataset_id="d1",
    source_id="ccxt",
    entity_id="BTCUSDT",
    symbol="BTCUSDT",
    frequency="1d",
    available_from=None,
    available_to=None,
)


def _build(cap: int) -> dict:
    payload, _, _, _ = kr._build_payload(
        record=_RECORD,
        entity="CCXT-BINANCE:BTCUSDT:SPOT",
        result=_result(n_patterns=150),
        args=_args(cap),
        run_id="run_test",
        generated_at=datetime(2026, 12, 11, tzinfo=UTC),
        first_seen_map={},
        first_seen_source="confirmation_delay",
    )
    return payload


def test_payload_marks_truncation_when_capped() -> None:
    """修复前：json 截断为前 100 且无任何标记（KeyError）。"""
    payload = _build(cap=100)
    assert len(payload["patterns"]) == 100
    assert payload["patterns_truncated"] is True
    assert payload["signals_truncated"] is False
    assert payload["summary"]["pattern_count"] == 150  # summary 始终全量口径


def test_payload_not_truncated_within_cap() -> None:
    payload = _build(cap=300)
    assert len(payload["patterns"]) == 150
    assert payload["patterns_truncated"] is False
    assert payload["summary"]["pattern_count"] == 150


def test_series_includes_vegas_multi_and_all_envelopes() -> None:
    """需求变更 2026-12-11：series 输出 2x/4x 上下轨；envelopes 全保留（原 [-2:] 只剩 2 条）。"""
    result = _result(with_vegas_multi=True, n_envelopes=3)
    payload, _, _, _ = kr._build_payload(
        record=_RECORD,
        entity="CCXT-BINANCE:BTCUSDT:SPOT",
        result=result,
        args=_args(cap=300),
        run_id="run_test",
        generated_at=datetime(2026, 12, 11, tzinfo=UTC),
        first_seen_map={},
        first_seen_source="confirmation_delay",
    )
    s = payload["series"]
    for key in ("vegas_2x_upper", "vegas_2x_lower", "vegas_4x_upper", "vegas_4x_lower"):
        assert key in s, key
        assert any(v is not None for v in s[key]), key
    assert len(payload["structure"]["envelopes"]) == 3


def test_structure_keeps_all_reversal_points_and_segments() -> None:
    """需求变更 2026-12-12：reversal_points/segments 全保留，UI 按显示窗口过滤
    （原 [-6:]/[-3:] 截断，浏览器上 segment 只画最后两个极点间的线段）。"""
    result = _result(n_points=8)
    payload, _, _, _ = kr._build_payload(
        record=_RECORD,
        entity="CCXT-BINANCE:BTCUSDT:SPOT",
        result=result,
        args=_args(cap=300),
        run_id="run_test",
        generated_at=datetime(2026, 12, 11, tzinfo=UTC),
        first_seen_map={},
        first_seen_source="confirmation_delay",
    )
    st = payload["structure"]
    assert len(st["reversal_points"]) == 8  # 修复前：[-6:] 只剩 6
    assert len(st["segments"]) == 7  # 修复前：[-3:] 只剩 3
    assert st["last_pole_type"] in ("high", "low")
    assert st["last_segment_direction"] in ("rising", "falling")
