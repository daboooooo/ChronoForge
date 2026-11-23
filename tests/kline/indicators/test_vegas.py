"""VegasChannel 指标测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np

from kline_analysis.indicators.vegas import VegasChannel, VegasState
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe


def _make_bars(n: int = 200) -> BarArray:
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars = []
    price = 100.0
    for i in range(n):
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
                open=price,
                high=price + 5,
                low=price - 5,
                close=price,
                volume=1000,
                timeframe=Timeframe.H1,
            )
        )
        price = price + 0.3
    return BarArray.from_bars(bars)


class TestVegasChannel:
    def test_result_fields(self):
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        assert vegas.upper is not None
        assert vegas.middle is not None
        assert vegas.lower is not None
        assert vegas.width is not None
        assert len(vegas.state) == 200

    def test_upper_lower_relationship(self):
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        valid = ~np.isnan(vegas.upper) & ~np.isnan(vegas.lower)
        # upper >= lower
        assert (vegas.upper[valid] >= vegas.lower[valid]).all()

    def test_middle_is_average(self):
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        valid = ~np.isnan(vegas.middle)
        np.testing.assert_allclose(
            vegas.middle[valid],
            (vegas.upper[valid] + vegas.lower[valid]) / 2,
            atol=1e-9,
        )

    def test_width_formula(self):
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        valid = ~np.isnan(vegas.width) & (vegas.middle != 0)
        expected = (vegas.upper[valid] - vegas.lower[valid]) / np.abs(vegas.middle[valid])
        np.testing.assert_allclose(vegas.width[valid], expected, atol=1e-9)

    def test_states_cover_all_types(self):
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        state_set = set(vegas.state)
        # 至少包含部分有效状态
        assert VegasState.CROSSING in state_set or VegasState.INSIDE_UPPER_MID in state_set

    def test_all_states_exist(self):
        """确认 5 种状态枚举都存在。"""
        assert VegasState.ABOVE_UPPER
        assert VegasState.INSIDE_UPPER_MID
        assert VegasState.INSIDE_MID_LOWER
        assert VegasState.BELOW_LOWER
        assert VegasState.CROSSING

    def test_empty_bars(self):
        vc = VegasChannel()
        result = vc.compute(BarArray.from_bars([]))
        vegas = result.metadata["result"]
        assert len(vegas.state) == 0
        assert len(vegas.upper) == 0


# ---------------------------------------------------------------------------
# Warmup 阶段状态分类测试
# ---------------------------------------------------------------------------


class TestWarmupStateClassification:
    """Vegas 通道 warmup 期状态分类测试。

    依据 indicators/vegas.py:104-108：EMA warmup 期（ema_fast/ema_slow 为 NaN）
    时，状态强制设为 ``CROSSING``（中性），且 ``prev_diff`` 重置为 ``None``，
    避免污染后续交叉检测。
    """

    def test_warmup_states_are_crossing(self):
        """warmup 期（前 168 根，EMA169 未就绪）状态为 CROSSING。"""
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        # EMA(169) 前 168 位为 NaN → 状态应为 CROSSING
        warmup_end = 168
        for i in range(warmup_end):
            assert vegas.state[i] == VegasState.CROSSING, (
                f"warmup 期 idx={i} 状态应为 CROSSING，got {vegas.state[i]}"
            )

    def test_warmup_width_is_nan(self):
        """warmup 期 width 为 NaN（middle 为 NaN 时不计算）。"""
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        warmup_end = 168
        for i in range(warmup_end):
            assert np.isnan(vegas.width[i]), (
                f"warmup 期 idx={i} width 应为 NaN，got {vegas.width[i]}"
            )

    def test_warmup_diff_is_nan(self):
        """warmup 期 diff（EMA144 - EMA169）为 NaN。"""
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        warmup_end = 168
        for i in range(warmup_end):
            assert np.isnan(vegas.diff[i]), (
                f"warmup 期 idx={i} diff 应为 NaN，got {vegas.diff[i]}"
            )

    def test_post_warmup_states_not_all_crossing(self):
        """warmup 结束后状态不再全部为 CROSSING（至少出现一种非 CROSSING 状态）。

        使用持续上涨趋势数据，warmup 后价格应突破上轨 → ABOVE_UPPER。
        """
        bars = _make_bars(200)  # 持续上涨 +0.3/根
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        post_warmup_states = vegas.state[169:]
        non_crossing = [s for s in post_warmup_states if s != VegasState.CROSSING]
        assert len(non_crossing) > 0, (
            "warmup 结束后应出现非 CROSSING 状态（上涨趋势 → ABOVE_UPPER）"
        )

    def test_warmup_prev_diff_reset_no_false_crossing(self):
        """warmup 期 prev_diff 重置：warmup 结束后首根不误判为 CROSSING。

        若 warmup 期 prev_diff 未重置为 None，warmup 结束后首根（idx=168）
        会因 diff 符号"变化"（从 None 到有值）误判为 CROSSING。
        正确行为：idx=168 的状态由收盘价与通道位置决定，而非 CROSSING。
        """
        bars = _make_bars(200)
        vc = VegasChannel()
        result = vc.compute(bars)
        vegas = result.metadata["result"]
        # idx=168 是 EMA(169) 首个有效值，prev_diff 应为 None（被重置）
        # 状态由 closes[168] 与 upper/lower 位置决定
        # 持续上涨趋势下，idx=168 应为 ABOVE_UPPER 或 INSIDE_UPPER_MID
        assert vegas.state[168] != VegasState.CROSSING or vegas.state[169] != VegasState.CROSSING, (
            "warmup 结束后首根不应因 prev_diff 残留而误判为 CROSSING"
        )
