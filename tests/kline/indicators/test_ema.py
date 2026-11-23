"""EMA 指标测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from kline_analysis.indicators.ema import EMA
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe


def _make_bars(n: int = 200, base_price: float = 100.0) -> BarArray:
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars = []
    price = base_price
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
        price = price + 0.5
    return BarArray.from_bars(bars)


class TestEMA:
    def test_length_matches_bars(self):
        bars = _make_bars(200)
        ema = EMA(period=144)
        result = ema.compute(bars)
        assert len(result.values) == 200

    def test_first_period_minus_1_nan(self):
        bars = _make_bars(200)
        ema = EMA(period=144)
        result = ema.compute(bars)
        assert np.isnan(result.values[:143]).all()
        assert not np.isnan(result.values[143])

    def test_first_valid_is_sma(self):
        bars = _make_bars(200)
        ema = EMA(period=10)
        result = ema.compute(bars)
        _, _, _, closes, _, _ = bars.to_struct_arrays()
        expected_sma = np.mean(closes[:10])
        assert abs(result.values[9] - expected_sma) < 1e-9

    def test_ema_recursion(self):
        bars = _make_bars(200)
        ema = EMA(period=10)
        result = ema.compute(bars)
        alpha = 2.0 / 11
        _, _, _, closes, _, _ = bars.to_struct_arrays()
        # 验证 index 10
        expected = alpha * closes[10] + (1 - alpha) * result.values[9]
        assert abs(result.values[10] - expected) < 1e-9

    def test_matches_pandas_ewm_last_value(self):
        """AC: 最后一位与 pandas ewm(adjust=False) 误差 < 1e-6。

        注意：我们的 EMA 用 SMA(N) 初始化，pandas 用 price[0] 初始化，
        初始值不同但随时间收敛。AC 仅要求最后一位匹配。
        """
        pd = pytest.importorskip("pandas")
        bars = _make_bars(500)  # 足够长的数据确保收敛
        period = 20
        ema = EMA(period=period)
        result = ema.compute(bars)
        _, _, _, closes, _, _ = bars.to_struct_arrays()
        pandas_ema = pd.Series(closes).ewm(span=period, adjust=False).mean().to_numpy()
        # 仅比较最后一位
        assert abs(result.values[-1] - pandas_ema[-1]) < 1e-6

    def test_empty_bars(self):
        ema = EMA(period=144)
        result = ema.compute(BarArray.from_bars([]))
        assert len(result.values) == 0

    def test_invalid_period(self):
        from kline_analysis.exceptions import ConfigError

        with pytest.raises(ConfigError):
            EMA(period=0)

    # ------------------------------------------------------------------
    # P2: 结果缓存测试（避免 VegasChannel 与 pipeline 重复计算）
    # ------------------------------------------------------------------

    def test_compute_caches_result_for_same_bars(self):
        """同一 bars 对象多次 compute 返回缓存结果（对象同一性）。"""
        bars = _make_bars(200)
        ema = EMA(period=144)
        result1 = ema.compute(bars)
        result2 = ema.compute(bars)
        # 缓存命中：返回同一个 IndicatorResult 对象
        assert result1 is result2

    def test_compute_recalculates_for_different_bars(self):
        """不同 bars 对象触发重算（缓存失效）。"""
        bars1 = _make_bars(200)
        bars2 = _make_bars(200)
        ema = EMA(period=144)
        result1 = ema.compute(bars1)
        result2 = ema.compute(bars2)
        # 不同 bars 对象：结果值相同但对象不同
        assert result1 is not result2
        np.testing.assert_array_equal(result1.values, result2.values)

    def test_compute_recalculates_after_append(self):
        """append 创建新 BarArray 对象后缓存失效，触发重算。

        注：append 可能触发 merge_bars 导致长度不变，但对象身份变化
        足以使缓存失效（id(bars) 不同）。
        """
        bars = _make_bars(200)
        ema = EMA(period=144)
        result1 = ema.compute(bars)
        # append 返回新 BarArray 对象（即使 merge_bars 合并了新 bar）
        new_bar = Bar(
            timestamp=bars[-1].timestamp + timedelta(hours=1),
            open=bars[-1].close,
            high=bars[-1].close + 1,
            low=bars[-1].close - 1,
            close=bars[-1].close + 0.5,
            volume=1000,
            timeframe=Timeframe.H1,
        )
        bars2 = bars.append(new_bar)
        # 对象身份不同，缓存失效
        assert id(bars) != id(bars2)
        result2 = ema.compute(bars2)
        assert result1 is not result2

    def test_cache_invalidated_after_bars_gc(self):
        """P1-H4: bars 对象被 GC 后缓存失效，新对象不会误命中。

        weakref 追踪 bars 生命周期：当 bars 被 GC 回收后，弱引用失效，
        即使新对象复用同一内存地址也不会返回过期缓存。
        """
        import gc
        import weakref

        ema = EMA(period=144)
        bars = _make_bars(200)
        result1 = ema.compute(bars)
        bars_ref = weakref.ref(bars)
        # 清除强引用，触发 GC
        del bars
        gc.collect()
        # 弱引用应失效
        assert bars_ref() is None
        # 创建新 bars 对象（可能复用同一内存地址）
        bars_new = _make_bars(200)
        # 即使 id 相同，也不应命中旧缓存
        result2 = ema.compute(bars_new)
        assert result1 is not result2
        # 新结果应正确计算
        assert len(result2.values) == 200

    # ------------------------------------------------------------------
    # P1-T8: 极值/单元素边界测试
    # ------------------------------------------------------------------

    def test_single_bar(self):
        """单根 K 线：period>1 时全 nan，period=1 时等于收盘价。"""
        bars = _make_bars(1)
        # period=5：数据不足，全 nan
        ema5 = EMA(period=5)
        result5 = ema5.compute(bars)
        assert len(result5.values) == 1
        assert np.isnan(result5.values[0])
        # period=1：EMA[0] = closes[0]
        ema1 = EMA(period=1)
        result1 = ema1.compute(bars)
        assert len(result1.values) == 1
        assert not np.isnan(result1.values[0])

    def test_period_one(self):
        """period=1 边界：EMA[i] = closes[i]。"""
        bars = _make_bars(20)
        ema = EMA(period=1)
        result = ema.compute(bars)
        _, _, _, closes, _, _ = bars.to_struct_arrays()
        np.testing.assert_array_almost_equal(result.values, closes)
