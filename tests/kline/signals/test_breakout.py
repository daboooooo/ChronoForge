"""signals.breakout 测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from kline_analysis.indicators.base import IndicatorBundle
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.patterns.models import Pattern, PatternDirection
from kline_analysis.signals.breakout import BreakoutConfirmator
from kline_analysis.signals.models import ConfirmationResult

# ---------------------------------------------------------------------------
# 测试数据构造
# ---------------------------------------------------------------------------

def _make_bars(
    n: int = 30,
    start_price: float = 100.0,
    end_price: float | None = None,
    breakout_idx: int | None = None,
    breakout_dir: str | None = None,
    volume_at_breakout: float | None = None,
) -> BarArray:
    """构造 K 线序列，可选在 breakout_idx 处产生突破。

    Args:
        n: K 线数量
        start_price: 起始价格
        end_price: 末尾价格（用于构造趋势）；None 则线性小幅波动
        breakout_idx: 突破发生的 K 线索引
        breakout_dir: "up" 或 "down"
        volume_at_breakout: 突破 K 线的成交量（用于测试量能配合）
    """
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        if end_price is not None:
            close = start_price + (end_price - start_price) * i / max(1, n - 1)
        else:
            close = start_price + (i % 5) * 0.5 - 1.0  # 小幅震荡
        high = close + 1.5
        low = close - 1.5
        vol = 1000.0 + i * 10
        if breakout_idx is not None and i == breakout_idx:
            if breakout_dir == "up":
                close = start_price + 15.0  # 向上突破
                high = close + 2.0
            elif breakout_dir == "down":
                close = start_price - 15.0  # 向下突破
                low = close - 2.0
            if volume_at_breakout is not None:
                vol = volume_at_breakout
        bars.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=high,
                low=low,
                close=close,
                volume=vol,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return BarArray.from_bars(bars)


def _make_bundle(n: int, atr_value: float = 2.0) -> IndicatorBundle:
    """构造指标包（ATR 恒定）。"""
    return IndicatorBundle(
        atr_14_raw=np.full(n, atr_value),
        atr_14=np.full(n, atr_value * 1.2),
        ema_144=np.full(n, 100.0),
        ema_169=np.full(n, 100.0),
        vegas=None,
    )


def _make_top_pattern(
    end_index: int = 20,
    neckline: float = 105.0,
    has_tentative: bool = False,
) -> Pattern:
    """头肩顶形态：方向 SHORT，突破方向为向下突破颈线。"""
    return Pattern(
        type="head_shoulder_top",
        k=0.0,
        b=neckline,  # 颈线
        start_index=5,
        start_timestamp=5.0,
        end_index=end_index,
        end_timestamp=float(end_index),
        segments_count=3,
        volatility=0.15,
        sub_scores={"symmetry": 0.8, "volume": 0.7, "breakout": 0.6},
        total_score=0.72,
        extra_data={"neckline_rate": neckline},
        direction=PatternDirection.SHORT,
        order=5,
        has_tentative_points=has_tentative,
    )


def _make_bottom_pattern(
    end_index: int = 20,
    neckline: float = 95.0,
    has_tentative: bool = False,
) -> Pattern:
    """双底形态：方向 LONG，突破方向为向上突破颈线。"""
    return Pattern(
        type="double_bottom",
        k=0.0,
        b=neckline,
        start_index=5,
        start_timestamp=5.0,
        end_index=end_index,
        end_timestamp=float(end_index),
        segments_count=2,
        volatility=0.12,
        sub_scores={"symmetry": 0.75, "volume": 0.65, "breakout": 0.55},
        total_score=0.65,
        extra_data={"neckline_rate": neckline},
        direction=PatternDirection.LONG,
        order=5,
        has_tentative_points=has_tentative,
    )


# ---------------------------------------------------------------------------
# 测试用例
# ---------------------------------------------------------------------------


class TestBreakoutConfirmatorBasic:
    def test_returns_confirmation_result(self, crypto_profile):
        bars = _make_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        cf = BreakoutConfirmator()
        result = cf.confirm(pattern, bars, bundle, crypto_profile)
        assert isinstance(result, ConfirmationResult)

    def test_all_four_fields_present(self, crypto_profile):
        bars = _make_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert hasattr(result, "close_crosses")
        assert hasattr(result, "magnitude_ok")
        assert hasattr(result, "three_day_holds")
        assert hasattr(result, "volume_confirms")
        assert hasattr(result, "breakout_magnitude_pct")


class TestCloseCrosses:
    def test_short_breakout_close_below_neckline(self, crypto_profile):
        """SHORT 形态：突破后收盘价跌破颈线 → close_crosses=True。"""
        # 颈线 105，突破 idx=21 收盘价 85（远低于颈线）
        bars = _make_bars(30, start_price=100.0, breakout_idx=21, breakout_dir="down")
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.close_crosses is True

    def test_short_no_breakout_close_above_neckline(self, crypto_profile):
        """SHORT 形态：突破后收盘价仍高于颈线 → close_crosses=False。"""
        # 价格在 100 附近，颈线 105，未跌破
        bars = _make_bars(30, start_price=110.0)  # 全部在颈线之上
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.close_crosses is False

    def test_long_breakout_close_above_neckline(self, crypto_profile):
        """LONG 形态：突破后收盘价超过颈线 → close_crosses=True。"""
        # 颈线 95，突破 idx=21 收盘价 115
        bars = _make_bars(30, start_price=100.0, breakout_idx=21, breakout_dir="up")
        bundle = _make_bundle(30)
        pattern = _make_bottom_pattern(end_index=20, neckline=95.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.close_crosses is True

    def test_long_no_breakout_close_below_neckline(self, crypto_profile):
        """LONG 形态：突破后收盘价仍低于颈线 → close_crosses=False。"""
        bars = _make_bars(30, start_price=90.0)  # 全部在颈线之下
        bundle = _make_bundle(30)
        pattern = _make_bottom_pattern(end_index=20, neckline=95.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.close_crosses is False


class TestMagnitudeOK:
    def test_short_large_magnitude_passes(self, crypto_profile):
        """SHORT 形态：突破幅度 ≥ 3%（默认）→ magnitude_ok=True。"""
        # 颈线 105，突破后价格 85，幅度 (105-85)/105 ≈ 19% >> 3%
        bars = _make_bars(30, start_price=100.0, breakout_idx=21, breakout_dir="down")
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.magnitude_ok is True
        assert result.breakout_magnitude_pct > 0.03

    def test_short_small_magnitude_fails(self, crypto_profile):
        """SHORT 形态：突破幅度 < 3% → magnitude_ok=False。"""
        # 构造颈线 105，突破后价格 103.5，幅度 (105-103.5)/105 ≈ 1.4% < 3%
        # 手动构造一根微跌破的 K 线
        # 找到 idx=21 的 bar，修改为微跌破
        # 由于 BarArray 不可变，重新构造
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 106.0 + (i % 3) * 0.3
            elif i == 21:
                close = 103.5  # 微跌破颈线 105，幅度 1.4%
            else:
                close = 103.0 + (i - 21) * 0.1
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.close_crosses is True
        assert result.magnitude_ok is False

    def test_high_volatility_adjusts_threshold(self, crypto_profile):
        """高波动品种（ATR/价格 3%~5%）阈值放宽至 5%：3% 突破不足，需 ≥5% 才通过。

        依据 chart_patterns_reference.md §7.1：高波动品种应放宽至 5%。
        "放宽"指突破幅度阈值提高（更严格），避免噪声误判。
        ATR/价格分档（constants.py 统一）：>3% 高波动，>5% 极高波动。
        """
        # 颈线 105，ATR=4（占颈线 ~3.8%，高波动档 3%~5%），阈值应放宽至 5%
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0
            elif i == 26:
                # 突破幅度 4.76% = (105-100)/105，低于 5% 阈值
                close = 100.0
            else:
                close = 100.0 - (i - 26) * 1.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30, atr_value=4.0)  # ATR/颈线 ≈ 3.8%，高波动档
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # 高波动下，4.76% < 5% → magnitude_ok=False
        assert result.magnitude_ok is False

        # 构造 ≥5% 的突破：close=99，幅度 (105-99)/105 ≈ 5.71%
        new_bars2 = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0
            elif i == 26:
                close = 99.0  # 突破 5.71%
            else:
                close = 99.0 - (i - 26) * 1.0
            new_bars2.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars2 = BarArray.from_bars(new_bars2)
        result2 = BreakoutConfirmator().confirm(pattern, bars2, bundle, crypto_profile)
        assert result2.magnitude_ok is True

    def test_very_high_volatility_8pct_cap(self, crypto_profile):
        """极高波动品种（ATR/价格 > 10%）阈值上界 8%：5% 突破不足，需 ≥8% 才通过。

        依据 chart_patterns_reference.md §7.1：加密货币等极高波动品种放宽至 8% 上界。
        """
        # 颈线 105，ATR=20（占价格 ~19%，极高波动档 > 10%），阈值应放宽至 8%
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0
            elif i == 26:
                # 突破幅度 5.71% = (105-99)/105，低于 8% 阈值
                close = 99.0
            else:
                close = 99.0 - (i - 26) * 1.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30, atr_value=20.0)  # ATR/价格 ≈ 19%，极高波动档
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # 极高波动下，5.71% < 8% → magnitude_ok=False
        assert result.magnitude_ok is False

        # 构造 ≥8% 的突破：close=96，幅度 (105-96)/105 ≈ 8.57%
        new_bars2 = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0
            elif i == 26:
                close = 96.0  # 突破 8.57%
            else:
                close = 96.0 - (i - 26) * 1.0
            new_bars2.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars2 = BarArray.from_bars(new_bars2)
        result2 = BreakoutConfirmator().confirm(pattern, bars2, bundle, crypto_profile)
        assert result2.magnitude_ok is True

    def test_low_volatility_narrows_threshold(self, crypto_profile):
        """低波动品种（ATR/价格 ≤ 1%）阈值收窄至 1%：0.5% 突破不足，需 ≥1% 才通过。

        依据 chart_patterns_reference.md §7.1：低波动品种（如外汇）收窄至 1%~2%。
        """
        # 颈线 105，ATR=0.5（占价格 ~0.48%，低波动档 ≤ 1%），阈值应收窄至 1%
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            elif i == 21:
                # 突破幅度 0.48% = (105-104.5)/105，低于 1% 阈值
                close = 104.5
            else:
                close = 104.5 - (i - 21) * 0.1
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.05,
                    high=close + 0.1,
                    low=close - 0.1,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30, atr_value=0.5)  # ATR/价格 ≈ 0.48%，低波动档
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # 低波动下，0.48% < 1% → magnitude_ok=False
        assert result.magnitude_ok is False

        # 构造 ≥1% 的突破：close=103.5，幅度 (105-103.5)/105 ≈ 1.43%
        new_bars2 = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            elif i == 21:
                close = 103.5  # 突破 1.43%
            else:
                close = 103.5 - (i - 21) * 0.1
            new_bars2.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.05,
                    high=close + 0.1,
                    low=close - 0.1,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars2 = BarArray.from_bars(new_bars2)
        result2 = BreakoutConfirmator().confirm(pattern, bars2, bundle, crypto_profile)
        assert result2.magnitude_ok is True


class TestThreeDayHolds:
    def test_short_holds_below_neckline_3_days(self, crypto_profile):
        """SHORT 形态：突破后 3 日内价格未回到颈线之上 → three_day_holds=True。"""
        # 颈线 105，idx 21 起跌破并持续下跌
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0  # 形态内：在颈线之上
            else:
                # idx 21 起跌破颈线 105 并持续下跌
                close = 100.0 - (i - 21) * 2.0  # 100, 98, 96, 94...
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.three_day_holds is True

    def test_short_returns_into_pattern_fails(self, crypto_profile):
        """SHORT 形态：突破后 3 日内价格回到颈线之上 → three_day_holds=False。"""
        # 颈线 105，idx 21 跌破，idx 22 回到颈线之上
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            elif i == 21:
                close = 100.0  # 突破跌破
            elif i == 22:
                close = 110.0  # 立即回到颈线之上
            else:
                close = 110.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.three_day_holds is False

    def test_insufficient_bars_after_breakout(self, crypto_profile):
        """突破后 K 线不足 3 根：保守起见 three_day_holds=False。"""
        # 突破发生在最后一根
        bars = _make_bars(22, start_price=100.0, breakout_idx=21, breakout_dir="down")
        bundle = _make_bundle(22)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.three_day_holds is False


class TestVolumeConfirms:
    def test_short_volume_not_required(self, crypto_profile):
        """SHORT 形态：向下突破不要求量能配合（无量也可）→ volume_confirms=True。"""
        # 突破时量能与平时相当
        bars = _make_bars(30, start_price=100.0, breakout_idx=21, breakout_dir="down",
                          volume_at_breakout=1000.0)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.volume_confirms is True

    def test_long_volume_required(self, crypto_profile):
        """LONG 形态：向上突破需量能配合（≥ 1.5 倍均量）→ 量能足则 True。"""
        # 突破时量能是平时的 2 倍
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        bars = _make_bars(30, start_price=100.0, breakout_idx=26, breakout_dir="up",
                          volume_at_breakout=3000.0)  # 平时约 1000~1300
        bundle = _make_bundle(30)
        pattern = _make_bottom_pattern(end_index=20, neckline=95.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.volume_confirms is True

    def test_long_volume_insufficient(self, crypto_profile):
        """LONG 形态：向上突破量能不足 → volume_confirms=False。"""
        # 突破时量能与平时相当
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        bars = _make_bars(30, start_price=100.0, breakout_idx=26, breakout_dir="up",
                          volume_at_breakout=1000.0)
        bundle = _make_bundle(30)
        pattern = _make_bottom_pattern(end_index=20, neckline=95.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.volume_confirms is False


class TestConfirmed:
    def test_all_conditions_met_confirmed(self, crypto_profile):
        """4 条件全部满足 → confirmed=True。"""
        # SHORT 形态：idx 21 起大幅跌破颈线 105 并持续下跌
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            else:
                # idx 21: 100 (跌破 5%)，之后持续下跌
                close = 100.0 - (i - 21) * 3.0
            vol = 1000.0 + i * 10
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=vol,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.confirmed is True
        assert result.close_crosses is True
        assert result.magnitude_ok is True
        assert result.three_day_holds is True
        assert result.volume_confirms is True

    def test_any_condition_fails_not_confirmed(self, crypto_profile):
        """任一条件失败 → confirmed=False（量能不足的 LONG 突破）。"""
        # LONG 形态：idx 21 突破颈线 95，量能不足
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 90.0
            else:
                close = 110.0 + (i - 21) * 2.0  # 持续上涨
            vol = 1000.0 if i != 21 else 1000.0  # 突破日量能不足
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=vol,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30)
        pattern = _make_bottom_pattern(end_index=20, neckline=95.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.confirmed is False
        assert result.volume_confirms is False


class TestNecklineExtraction:
    def test_neckline_from_extra_data(self, crypto_profile):
        """从 extra_data['neckline_rate'] 提取颈线。"""
        pattern = _make_top_pattern(end_index=20, neckline=120.0)
        cf = BreakoutConfirmator()
        neckline = cf._extract_breakout_level(pattern)
        assert neckline == 120.0

    def test_breakout_level_from_pattern_b(self, crypto_profile):
        """无 neckline_rate 时，回退到 pattern.b（趋势线截距）。"""
        pattern = Pattern(
            type="envelope_breakout",
            k=0.1,
            b=100.0,  # 突破线
            start_index=5,
            start_timestamp=5.0,
            end_index=20,
            end_timestamp=20.0,
            segments_count=2,
            volatility=0.1,
            sub_scores={"a": 0.5},
            total_score=0.6,
            direction=PatternDirection.SHORT,
            order=5,
        )
        cf = BreakoutConfirmator()
        level = cf._extract_breakout_level(pattern)
        assert level == 100.0


class TestNoTentative:
    def test_tentative_pattern_still_confirmed_but_flagged(self, crypto_profile):
        """TENTATIVE 形态仍可被确认（不在 breakout 层过滤，由 generator 过滤）。"""
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            else:
                # idx 21 起大幅跌破颈线 105 并持续下跌
                close = 100.0 - (i - 21) * 3.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0, has_tentative=True)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # TENTATIVE 不影响突破确认本身
        assert result.confirmed is True


# ---------------------------------------------------------------------------
# FalseBreakoutDetector 测试（Phase 2）
# ---------------------------------------------------------------------------


class TestFalseBreakoutDetector:
    """假突破检测器测试。"""

    def test_short_false_breakout_close_returns_above(self):
        """SHORT 形态：突破后窗口内收盘价回到颈线之上 → 假突破。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        # 颈线 105，idx 21 跌破至 100，idx 23 回到 106（假突破）
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            elif i == 21:
                close = 100.0  # 跌破颈线
            elif i == 22:
                close = 98.0  # 继续下跌
            elif i == 23:
                close = 106.0  # 回到颈线之上 → 假突破
            else:
                close = 108.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        detector = FalseBreakoutDetector(detection_window=5)
        assert detector.detect(pattern, bars) is True

    def test_short_valid_breakout_no_return(self):
        """SHORT 形态：突破后窗口内收盘价始终在颈线之下 → 非假突破。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            else:
                # 持续下跌，不回到颈线 105 之上
                close = 100.0 - (i - 21) * 2.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        detector = FalseBreakoutDetector(detection_window=5)
        assert detector.detect(pattern, bars) is False

    def test_long_false_breakout_close_returns_below(self):
        """LONG 形态：突破后窗口内收盘价回到颈线之下 → 假突破。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        # 颈线 95，idx 21 突破至 100，idx 24 回到 94（假突破）
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 90.0
            elif i == 21:
                close = 100.0  # 突破颈线
            elif i == 22:
                close = 102.0
            elif i == 23:
                close = 101.0
            elif i == 24:
                close = 94.0  # 回到颈线之下 → 假突破
            else:
                close = 92.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        pattern = _make_bottom_pattern(end_index=20, neckline=95.0)
        detector = FalseBreakoutDetector(detection_window=5)
        assert detector.detect(pattern, bars) is True

    def test_unconfirmed_result_skips_detection(self):
        """未通过确认的形态（result.confirmed=False）不进入假突破检测。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        bars = _make_bars(30, start_price=110.0)  # 价格在颈线之上，未跌破
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        unconfirmed = ConfirmationResult(
            confirmed=False,
            close_crosses=False,
            magnitude_ok=False,
            three_day_holds=False,
            volume_confirms=False,
            breakout_magnitude_pct=0.0,
        )
        detector = FalseBreakoutDetector()
        # 即使价格回到颈线之上（本来就在之上），未确认不检测
        assert detector.detect(pattern, bars, unconfirmed) is False

    def test_confirmed_result_proceeds_detection(self):
        """已确认的形态（result.confirmed=True）正常进入假突破检测。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        # 构造一个确认通过但后续回到颈线之上的场景
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
            elif i == 21:
                close = 100.0  # 大幅跌破，确认通过
            elif i == 22:
                close = 98.0
            elif i == 23:
                close = 96.0
            elif i == 24:
                close = 106.0  # 回到颈线之上 → 假突破
            else:
                close = 108.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1500.0,  # 放量突破
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        confirmed = ConfirmationResult(
            confirmed=True,
            close_crosses=True,
            magnitude_ok=True,
            three_day_holds=True,
            volume_confirms=True,
            breakout_magnitude_pct=0.05,
        )
        detector = FalseBreakoutDetector(detection_window=5)
        assert detector.detect(pattern, bars, confirmed) is True

    def test_insufficient_bars_returns_false(self):
        """突破后无足够 K 线 → 保守返回 False（不视为假突破）。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        # end_index=29，post_start=30 >= n=30 → 无后续 K 线
        bars = _make_bars(30, start_price=110.0)
        pattern = _make_top_pattern(end_index=29, neckline=105.0)
        detector = FalseBreakoutDetector(detection_window=5)
        assert detector.detect(pattern, bars) is False

    def test_detection_window_boundary(self):
        """检测窗口边界：窗口外回到颈线之上不视为假突破。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        # detection_window=3，idx 26 突破，idx 29（窗口外）才回到颈线之上
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0
            elif i == 26:
                close = 100.0
            elif i == 27:
                close = 98.0
            elif i == 28:
                close = 96.0  # 窗口内最后一根（idx 26,27,28）
            elif i == 29:
                close = 106.0  # 窗口外，回到颈线之上
            else:
                close = 108.0
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        detector = FalseBreakoutDetector(detection_window=3)
        # 窗口 [26, 29) = idx 26,27,28，均未回到颈线之上 → 非假突破
        assert detector.detect(pattern, bars) is False

    def test_volume_shrink_detected(self):
        """has_volume_shrink 检测量能萎缩。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        new_bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 110.0
                vol = 1000.0  # 突破前均量 1000
            else:
                close = 100.0 - (i - 21) * 2.0
                vol = 500.0  # 突破后缩量至 500（50% < 70%）
            new_bars.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=vol,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(new_bars)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        detector = FalseBreakoutDetector(detection_window=5, volume_shrink_ratio=0.7)
        assert detector.has_volume_shrink(pattern, bars) is True

    def test_volume_shrink_not_detected_when_stable(self):
        """量能稳定时 has_volume_shrink 返回 False。"""
        from kline_analysis.signals.breakout import FalseBreakoutDetector

        # 所有 K 线量能一致
        bars = _make_bars(30, start_price=110.0)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        detector = FalseBreakoutDetector(detection_window=5, volume_shrink_ratio=0.7)
        assert detector.has_volume_shrink(pattern, bars) is False


# ---------------------------------------------------------------------------
# NEUTRAL 形态方向判定测试（M5/C2 修复回归）
# ---------------------------------------------------------------------------


def _make_neutral_pattern(
    end_index: int = 20,
    breakout_level: float = 100.0,
    has_tentative: bool = False,
) -> Pattern:
    """包络线突破形态：方向 NEUTRAL，突破价位从 breakout_level 提取。

    NEUTRAL 形态方向由 BreakoutConfirmator 按突破后首根 K 线收盘价与
    breakout_level 的关系自动判定（C2 修复：使用 bars[post_start] 而非 bars[-1]）。
    """
    return Pattern(
        type="envelope_breakout",
        k=0.0,
        b=breakout_level,
        start_index=5,
        start_timestamp=5.0,
        end_index=end_index,
        end_timestamp=float(end_index),
        segments_count=2,
        volatility=0.1,
        sub_scores={"symmetry": 0.7, "volume": 0.6, "breakout": 0.5},
        total_score=0.65,
        extra_data={"breakout_level": breakout_level},
        direction=PatternDirection.NEUTRAL,
        order=5,
        has_tentative_points=has_tentative,
    )


def _make_neutral_bars(
    n: int = 30,
    breakout_idx: int = 26,  # P0-C: end_index(20) + order(5) + 1
    breakout_dir: str = "up",
    breakout_level: float = 100.0,
    magnitude_pct: float = 0.05,
    volume_at_breakout: float | None = None,
) -> BarArray:
    """构造 NEUTRAL 形态突破 K 线序列。

    Args:
        breakout_idx: 突破 K 线索引（end_index + order + 1，P0-C 确认延迟补偿）
        breakout_dir: "up" 或 "down"
        breakout_level: 突破价位
        magnitude_pct: 突破幅度（相对 breakout_level 的绝对值）
        volume_at_breakout: 突破 K 线成交量
    """
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars: list[Bar] = []
    abs_level = abs(breakout_level)
    for i in range(n):
        ts = base + timedelta(hours=i)
        if i < breakout_idx:
            # 形态内：价格在突破线附近震荡
            close = breakout_level + (1.0 if i % 2 == 0 else -1.0)
        elif i == breakout_idx:
            # 突破 K 线
            delta = abs_level * magnitude_pct
            if breakout_dir == "up":
                close = breakout_level + delta
            else:
                close = breakout_level - delta
        else:
            # 突破后持续同方向（满足 3 日原则）
            delta = abs_level * magnitude_pct * (i - breakout_idx + 1) * 0.5
            if breakout_dir == "up":
                close = breakout_level + delta
            else:
                close = breakout_level - delta
        high = close + 1.0
        low = close - 1.0
        vol = 1500.0 if i == breakout_idx and volume_at_breakout is None else (
            volume_at_breakout if i == breakout_idx else 1000.0 + i * 10
        )
        bars.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=high,
                low=low,
                close=close,
                volume=vol,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return BarArray.from_bars(bars)


class TestNeutralDirection:
    """NEUTRAL 形态方向自动判定测试（C2 修复回归）。

    依据 breakout.py §突破方向：NEUTRAL 形态按突破后首根 K 线收盘价与
    breakout_level 的关系判定方向，必须使用 ``bars[post_start]`` 而非 ``bars[-1]``。
    """

    def test_neutral_breakout_down_treated_as_short(self, crypto_profile):
        """NEUTRAL 形态：突破后收盘价 < breakout_level → 按 SHORT 处理。

        向下突破不强制量能，3 日原则通过且幅度达标 → confirmed=True。
        """
        bars = _make_neutral_bars(
            breakout_dir="down", breakout_level=100.0, magnitude_pct=0.05
        )
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_neutral_pattern(end_index=20, breakout_level=100.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # 按 SHORT 处理：close < level → close_crosses=True
        assert result.close_crosses is True
        # 向下突破不强制量能
        assert result.volume_confirms is True
        assert result.confirmed is True

    def test_neutral_breakout_up_treated_as_long(self, crypto_profile):
        """NEUTRAL 形态：突破后收盘价 > breakout_level → 按 LONG 处理。

        向上突破需量能配合（≥1.5 倍均量），构造放量突破 → confirmed=True。
        """
        bars = _make_neutral_bars(
            breakout_dir="up",
            breakout_level=100.0,
            magnitude_pct=0.05,
            volume_at_breakout=3000.0,  # 放量突破
        )
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_neutral_pattern(end_index=20, breakout_level=100.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # 按 LONG 处理：close > level → close_crosses=True
        assert result.close_crosses is True
        assert result.volume_confirms is True
        assert result.confirmed is True

    def test_neutral_long_volume_required(self, crypto_profile):
        """NEUTRAL 形态按 LONG 处理时需量能配合（缩量突破 → volume_confirms=False）。"""
        bars = _make_neutral_bars(
            breakout_dir="up",
            breakout_level=100.0,
            magnitude_pct=0.05,
            volume_at_breakout=1000.0,  # 与平时相当，不足 1.5 倍
        )
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_neutral_pattern(end_index=20, breakout_level=100.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        assert result.close_crosses is True
        assert result.volume_confirms is False
        assert result.confirmed is False

    def test_neutral_uses_post_start_not_last_bar(self, crypto_profile):
        """C2 回归：方向判定必须用 bars[post_start] 而非 bars[-1]。

        构造场景：突破 K 线（post_start）向上突破，但末根 K 线（bars[-1]）
        收盘价 < breakout_level。若误用 bars[-1] 会误判为 SHORT。
        """
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars_list: list[Bar] = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 99.0  # 形态内
                vol = 1000.0
            elif i == 21:
                # post_start：向上突破（close > 100）
                close = 110.0
                vol = 3000.0  # 放量
            elif i == 22:
                close = 112.0
                vol = 1500.0
            elif i == 23:
                close = 114.0
                vol = 1500.0
            else:
                # 末根 K 线回到突破线之下（但仍在 3 日窗口外）
                close = 95.0
                vol = 1000.0
            bars_list.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=vol,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(bars_list)
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_neutral_pattern(end_index=20, breakout_level=100.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # 按 LONG 处理（post_start=21 收盘 110 > 100），close_crosses=True
        assert result.close_crosses is True
        # 3 日原则：idx 21,22,23 收盘价均 > 100 → holds=True
        assert result.three_day_holds is True


class TestBreakoutLevelBoundary:
    """breakout_level 边界测试（M5 修复回归：分母用 abs() 兼容 0/负值）。

    依据 breakout.py：幅度计算分母用 ``abs(breakout_level)`` 避免除零与负价格问题；
    ``breakout_level == 0`` 时 denom=0，magnitude=0.0 → magnitude_ok=False。
    ``_adjusted_magnitude_threshold`` 在 ``breakout_level <= 0`` 时返回默认 3% 阈值
    （不做 ATR 归一化，避免 atr_ratio 失真）。

    注意：``Bar.__post_init__`` 拒绝负价格，故 K 线价格保持非负；
    此处测试 breakout_level（来自 ``pattern.b`` 趋势线截距）为 0 或负的场景。
    """

    def test_breakout_level_zero_magnitude_zero(self, crypto_profile):
        """breakout_level=0：denom=0 → breakout_magnitude_pct=0 → magnitude_ok=False。"""
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars_list: list[Bar] = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 21:
                close = 1.0  # 形态内：在 0 附近
                vol = 1000.0
            elif i == 21:
                # 向上突破（close=5 > level=0），但 denom=0 使 magnitude=0
                close = 5.0
                vol = 3000.0
            else:
                close = 5.0 + (i - 21) * 0.5
                vol = 1500.0
            bars_list.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=vol,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(bars_list)
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_neutral_pattern(end_index=20, breakout_level=0.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # NEUTRAL + close(5) > level(0) → LONG，close_crosses=True
        assert result.close_crosses is True
        # denom=abs(0)=0 → magnitude=0.0（避免除零）
        assert result.breakout_magnitude_pct == 0.0
        # breakout_level<=0 时 threshold=默认 3%，0 < 0.03 → magnitude_ok=False
        assert result.magnitude_ok is False
        assert result.confirmed is False

    def test_breakout_level_negative_abs_denom(self, crypto_profile):
        """breakout_level=-10（趋势线截距为负），K 线正价格：分母用 abs()=10。

        post_close=5，LONG 方向，magnitude = (5 - (-10)) / 10 = 1.5（150%）。
        验证 abs() 分母正确，不产生负数或除零异常。
        """
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars_list: list[Bar] = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 3.0  # 形态内：在 -10 之上
                vol = 1000.0
            elif i == 26:
                # 向上突破（close=5 > level=-10）
                close = 5.0
                vol = 3000.0  # 放量
            else:
                close = 5.0 + (i - 26) * 0.5  # 持续上涨
                vol = 1500.0
            bars_list.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=vol,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(bars_list)
        bundle = _make_bundle(30, atr_value=2.0)
        pattern = _make_neutral_pattern(end_index=20, breakout_level=-10.0)
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # NEUTRAL + close(5) > level(-10) → LONG
        assert result.close_crosses is True
        # magnitude = (5 - (-10)) / abs(-10) = 15 / 10 = 1.5
        assert result.breakout_magnitude_pct == pytest.approx(1.5, abs=1e-9)
        # breakout_level<=0 时 threshold=默认 3%，1.5 >> 0.03 → magnitude_ok=True
        assert result.magnitude_ok is True
        # 向上突破需量能配合（放量 3000 > 1.5 × 均量 1000）
        assert result.volume_confirms is True
        assert result.confirmed is True

    def test_breakout_level_zero_threshold_default(self, crypto_profile):
        """breakout_level=0 时 _adjusted_magnitude_threshold 返回默认 3%。

        验证 breakout_level<=0 时不做 ATR 归一化（避免 atr_ratio 失真）。
        """
        bundle = _make_bundle(30, atr_value=20.0)  # 极高 ATR
        cf = BreakoutConfirmator()
        # breakout_level=0 → 返回默认 3%，不受 ATR 影响
        threshold = cf._adjusted_magnitude_threshold(0.0, bundle, 21)
        assert threshold == 0.03
        # breakout_level=-10 → 同样返回默认 3%
        threshold_neg = cf._adjusted_magnitude_threshold(-10.0, bundle, 21)
        assert threshold_neg == 0.03
