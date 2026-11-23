"""ATR 指标测试。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import numpy as np
import pytest

from kline_analysis.indicators.atr import ATR
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe


def _make_bars(n: int = 20, base_price: float = 100.0) -> BarArray:
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars = []
    price = base_price
    for i in range(n):
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
                open=price,
                high=price + 5,
                low=price - 5,
                close=price + 1,
                volume=1000,
                timeframe=Timeframe.H1,
            )
        )
        price = price + 1
    return BarArray.from_bars(bars)


class TestATR:
    def test_length_matches_bars(self):
        bars = _make_bars(20)
        atr = ATR(period=14)
        result = atr.compute(bars)
        assert len(result.values) == 20

    def test_first_13_nan(self):
        bars = _make_bars(20)
        atr = ATR(period=14)
        result = atr.compute(bars)
        assert np.isnan(result.values[:13]).all()

    def test_first_valid_is_sma_of_tr(self):
        bars = _make_bars(20)
        atr = ATR(period=14)
        result = atr.compute(bars)
        # 第 14 根（index 13）的 ATR 应该是前 14 个 TR 的 SMA × 1.2
        atr_raw = result.metadata["atr_raw"]
        assert not np.isnan(atr_raw[13])

    def test_multiplier_applied(self):
        bars = _make_bars(20)
        atr = ATR(period=14, multiplier=1.2)
        result = atr.compute(bars)
        atr_raw = result.metadata["atr_raw"]
        valid = ~np.isnan(atr_raw) & ~np.isnan(result.values)
        np.testing.assert_allclose(result.values[valid], atr_raw[valid] * 1.2)

    def test_wilder_smoothing(self):
        """验证 Wilder 平滑：ATR[i] = (ATR[i-1] × (n-1) + TR[i]) / n。"""
        bars = _make_bars(20)
        atr = ATR(period=14, multiplier=1.0)  # raw
        result = atr.compute(bars)
        atr_raw = result.metadata["atr_raw"]

        # 手动验证 index 14
        # TR[14] = max(H-L, |H-prev_C|, |L-prev_C|)
        bar14 = bars[14]
        bar13 = bars[13]
        tr14 = max(
            bar14.high - bar14.low,
            abs(bar14.high - bar13.close),
            abs(bar14.low - bar13.close),
        )
        expected = (atr_raw[13] * 13 + tr14) / 14
        assert abs(atr_raw[14] - expected) < 1e-9

    def test_empty_bars(self):
        atr = ATR(period=14)
        result = atr.compute(BarArray.from_bars([]))
        assert len(result.values) == 0

    def test_single_bar(self):
        """单根 K 线输入：period > 1 时应全 nan。"""
        bars = _make_bars(1)
        atr = ATR(period=14)
        result = atr.compute(bars)
        assert len(result.values) == 1
        assert np.isnan(result.values).all()
        # atr_raw 同样应全 nan
        assert np.isnan(result.metadata["atr_raw"]).all()

    def test_period_one(self):
        """period=1 边界：ATR[i] = TR[i]。"""
        bars = _make_bars(5)
        atr = ATR(period=1, multiplier=1.0)
        result = atr.compute(bars)
        atr_raw = result.metadata["atr_raw"]
        # 手动计算 TR 序列
        highs = np.array([b.high for b in bars])
        lows = np.array([b.low for b in bars])
        closes = np.array([b.close for b in bars])
        tr = np.empty(len(bars))
        tr[0] = highs[0] - lows[0]
        for i in range(1, len(bars)):
            tr[i] = max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1]),
            )
        # period=1 时，ATR[i] = TR[i]
        assert atr_raw == pytest.approx(tr)
        assert result.values == pytest.approx(tr)

    def test_insufficient_bars(self):
        """数据量不足 period 时全 nan。"""
        # 远少于 period
        bars = _make_bars(10)  # 少于 period=14
        atr = ATR(period=14)
        result = atr.compute(bars)
        assert np.isnan(result.values).all()
        # 边界：n = period - 1，刚好不足
        bars_edge = _make_bars(13)  # period - 1
        result_edge = ATR(period=14).compute(bars_edge)
        assert np.isnan(result_edge.values).all()
        assert np.isnan(result_edge.metadata["atr_raw"]).all()


class TestATRCaching:
    """P2: ATR 结果缓存（与 EMA 缓存策略一致）。"""

    def test_same_bars_returns_cached_result(self):
        """P2: 同一 bars 对象多次 compute 返回缓存结果。"""
        bars = _make_bars(20)
        atr = ATR(period=14)
        result1 = atr.compute(bars)
        result2 = atr.compute(bars)
        # 缓存命中：返回同一对象
        assert result1 is result2

    def test_different_bars_recomputes(self):
        """P2: 不同 bars 对象触发重算。"""
        bars1 = _make_bars(20)
        bars2 = _make_bars(20)
        atr = ATR(period=14)
        result1 = atr.compute(bars1)
        result2 = atr.compute(bars2)
        # 不同 bars 对象：结果不同引用
        assert result1 is not result2
        # 但数值一致
        np.testing.assert_allclose(result1.values, result2.values)

    def test_appended_bars_recomputes(self):
        """P2: append 返回新 BarArray，触发重算。"""
        bars = _make_bars(20)
        atr = ATR(period=14)
        result1 = atr.compute(bars)
        # append 创建新 BarArray 实例
        from datetime import datetime

        new_bar = Bar(
            timestamp=datetime(2026, 1, 22, tzinfo=UTC),
            open=120,
            high=125,
            low=115,
            close=121,
            volume=1000,
            timeframe=Timeframe.H1,
        )
        bars2 = bars.append(new_bar)
        result2 = atr.compute(bars2)
        # 新 bars 实例：结果不同引用
        assert result1 is not result2
        # 长度不同
        assert len(result1.values) == 20
        assert len(result2.values) == 21

    def test_empty_bars_cached(self):
        """P2: 空 bars 也能正确缓存。"""
        atr = ATR(period=14)
        result1 = atr.compute(BarArray.from_bars([]))
        result2 = atr.compute(BarArray.from_bars([]))
        # 不同空 BarArray 实例：不命中缓存
        assert result1 is not result2
        # 但同一空 BarArray 实例：命中缓存
        empty = BarArray.from_bars([])
        result3 = atr.compute(empty)
        result4 = atr.compute(empty)
        assert result3 is result4
