"""MultiVegasChannel 指标测试。

验证 4 组倍数参数（0.5x/1x/2x/4x）的聚合计算与单组 VegasChannel 行为一致。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np

from kline_analysis.indicators.vegas import (
    VEGAS_VARIANTS,
    MultiVegasChannel,
    MultiVegasChannelResult,
    VegasChannel,
    VegasChannelResult,
)
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe


def _make_bars(n: int = 400) -> BarArray:
    """构造 n 根单调上涨的 H1 K 线，确保 EMA warmup 期后非 NaN。"""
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


class TestVegasVariantsConstant:
    def test_variants_count(self):
        assert len(VEGAS_VARIANTS) == 4

    def test_variants_content(self):
        assert VEGAS_VARIANTS[0] == ("0.5x", 72, 85)
        assert VEGAS_VARIANTS[1] == ("1x", 144, 169)
        assert VEGAS_VARIANTS[2] == ("2x", 288, 338)
        assert VEGAS_VARIANTS[3] == ("4x", 576, 676)


class TestMultiVegasChannelCompute:
    def test_returns_multi_result(self):
        bars = _make_bars(400)
        multi = MultiVegasChannel()
        result = multi.compute(bars)
        multi_res = result.metadata["result"]
        assert isinstance(multi_res, MultiVegasChannelResult)

    def test_variants_keys(self):
        bars = _make_bars(400)
        result = MultiVegasChannel().compute(bars)
        multi_res = result.metadata["result"]
        assert set(multi_res.variants.keys()) == {"0.5x", "1x", "2x", "4x"}

    def test_each_variant_is_vegas_result(self):
        bars = _make_bars(400)
        result = MultiVegasChannel().compute(bars)
        multi_res = result.metadata["result"]
        for name, vc in multi_res.variants.items():
            assert isinstance(vc, VegasChannelResult), f"{name} 不是 VegasChannelResult"
            assert len(vc.upper) == 400
            assert len(vc.middle) == 400
            assert len(vc.lower) == 400

    def test_metadata_keys(self):
        bars = _make_bars(400)
        result = MultiVegasChannel().compute(bars)
        assert "result" in result.metadata
        assert "vegas_multi" in result.metadata
        assert result.metadata["result"] is result.metadata["vegas_multi"]

    def test_values_is_first_variant_upper(self):
        """IndicatorResult.values 用第一个 variant 的 upper 作为代表（向后兼容）。"""
        bars = _make_bars(400)
        result = MultiVegasChannel().compute(bars)
        multi_res = result.metadata["result"]
        first_name = VEGAS_VARIANTS[0][0]  # "0.5x"
        np.testing.assert_array_equal(
            result.values, multi_res.variants[first_name].upper
        )

    def test_1x_matches_standalone_vegas(self):
        """1x 变体应与独立 VegasChannel(144,169) 结果一致。"""
        bars = _make_bars(400)
        standalone = VegasChannel().compute(bars).metadata["result"]
        multi = MultiVegasChannel().compute(bars).metadata["result"]
        np.testing.assert_allclose(
            multi.variants["1x"].upper, standalone.upper, equal_nan=True
        )
        np.testing.assert_allclose(
            multi.variants["1x"].lower, standalone.lower, equal_nan=True
        )

    def test_empty_bars(self):
        bars = BarArray.from_bars([])
        result = MultiVegasChannel().compute(bars)
        multi_res = result.metadata["result"]
        for vc in multi_res.variants.values():
            assert len(vc.upper) == 0
            assert len(vc.middle) == 0
            assert len(vc.lower) == 0


class TestMultiVegasChannelCustomVariants:
    def test_custom_variants(self):
        """支持自定义 variants 列表（不限定 4 组）。"""
        bars = _make_bars(200)
        custom = [("short", 10, 20)]
        multi = MultiVegasChannel(variants=custom)
        result = multi.compute(bars)
        multi_res = result.metadata["result"]
        assert set(multi_res.variants.keys()) == {"short"}
        assert len(multi_res.variants["short"].upper) == 200
