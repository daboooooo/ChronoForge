"""merge_bars 测试。"""

from __future__ import annotations

from datetime import UTC, datetime

from kline_analysis.marketdata.merger import merge_bars
from kline_analysis.marketdata.models import Bar


def _bar(open_: float, high: float, low: float, close: float, volume: float = 100) -> Bar:
    return Bar(
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
    )


class TestMergeBars:
    def test_empty(self):
        assert merge_bars([]) == []

    def test_single(self):
        b = _bar(100, 105, 95, 102)
        result = merge_bars([b])
        assert len(result) == 1
        assert result[0] == b

    def test_no_containment(self):
        b1 = _bar(100, 105, 95, 102)
        b2 = _bar(110, 115, 105, 112)
        result = merge_bars([b1, b2])
        assert len(result) == 2

    def test_contained_merged(self):
        # b2 完全包含在 b1 内
        b1 = _bar(100, 110, 90, 105)
        b2 = _bar(102, 108, 92, 106)
        result = merge_bars([b1, b2])
        assert len(result) == 1
        # 上升趋势：high=max, low=max(low)
        assert result[0].high == 110
        assert result[0].low == 92  # max(90, 92)

    def test_reverse_contained(self):
        # b1 完全包含在 b2 内
        b1 = _bar(102, 108, 92, 106)
        b2 = _bar(100, 110, 90, 105)
        result = merge_bars([b1, b2])
        assert len(result) == 1

    def test_volume_summed(self):
        b1 = _bar(100, 110, 90, 105, volume=100)
        b2 = _bar(102, 108, 92, 106, volume=200)
        result = merge_bars([b1, b2])
        assert result[0].volume == 300

    def test_close_from_last(self):
        b1 = _bar(100, 110, 90, 105)
        b2 = _bar(102, 108, 92, 106)
        result = merge_bars([b1, b2])
        assert result[0].close == 106
