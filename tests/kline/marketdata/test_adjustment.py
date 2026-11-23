"""adjust_bars_forward 测试。"""

from __future__ import annotations

from datetime import datetime, timezone

from kline_analysis.marketdata.adjustment import CorporateAction, adjust_bars_forward
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar


def _make_bars() -> BarArray:
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return BarArray.from_bars(
        [
            Bar(timestamp=base, open=100, high=105, low=95, close=102, volume=10),
            Bar(
                timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc),
                open=102, high=107, low=97, close=104, volume=10,
            ),
        ]
    )


class TestCorporateAction:
    def test_frozen(self):
        a = CorporateAction(
            timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
            action_type="split",
            ratio=2.0,
        )
        assert a.ratio == 2.0


class TestAdjustForward:
    def test_empty_actions(self):
        bars = _make_bars()
        result = adjust_bars_forward(bars, [])
        assert len(result) == 2
        assert result[0].open == 100  # 无变化

    def test_split(self):
        bars = _make_bars()
        # 1月2日 1拆2：1月1日的价格应除以2
        actions = [
            CorporateAction(
                timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc),
                action_type="split",
                ratio=2.0,
            )
        ]
        result = adjust_bars_forward(bars, actions)
        assert result[0].open == 50  # 100/2
        assert result[0].high == 52.5  # 105/2
        assert result[1].open == 102  # 当日及之后不变

    def test_dividend(self):
        bars = _make_bars()
        # 1月2日每股分红2元：1月1日的价格应减2
        actions = [
            CorporateAction(
                timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc),
                action_type="dividend",
                ratio=2.0,
            )
        ]
        result = adjust_bars_forward(bars, actions)
        assert result[0].open == 98  # 100-2
        assert result[1].open == 102  # 当日不变

    def test_multiple_actions(self):
        bars = _make_bars()
        actions = [
            CorporateAction(
                timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc),
                action_type="split",
                ratio=2.0,
            ),
            CorporateAction(
                timestamp=datetime(2026, 1, 3, tzinfo=timezone.utc),
                action_type="dividend",
                ratio=1.0,
            ),
        ]
        result = adjust_bars_forward(bars, actions)
        # bar0: split(/2) then dividend(-1)
        assert abs(result[0].open - 49.0) < 1e-9  # (100/2)-1
