"""signals.generator 测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from kline_analysis.indicators.base import IndicatorBundle
from kline_analysis.indicators.vegas import VegasChannel, VegasState
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.models import Pattern, PatternDirection
from kline_analysis.signals.breakout import (
    BreakoutConfirmator,
    FalseBreakoutDetector,
)
from kline_analysis.signals.combiner import SignalCombiner
from kline_analysis.signals.generator import SignalGenerator
from kline_analysis.signals.models import (
    CombinedSignal,
    Signal,
    SignalDirection,
    SignalSource,
)
from kline_analysis.signals.state import PatternStateManager, PatternStatus
from kline_analysis.signals.vegas import VegasSignalConfig, VegasSignalGenerator

# ---------------------------------------------------------------------------
# 测试数据构造
# ---------------------------------------------------------------------------


def _make_confirmed_bars(n: int = 30) -> BarArray:
    """构造 K 线序列：idx 21 起大幅跌破颈线 105 并持续下跌（SHORT 形态确认）。

    同时为 idx 21 起的 K 线提供足够量能（向下突破不强制量能，但保持数据合理）。
    """
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        if i < 21:
            close = 110.0  # 形态内：颈线 105 之上
        else:
            # idx 21: 100（跌破 5%），之后持续下跌
            close = 100.0 - (i - 21) * 3.0
        vol = 1000.0 + i * 10
        bars.append(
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
    return BarArray.from_bars(bars)


def _make_unconfirmed_bars(n: int = 30) -> BarArray:
    """构造未突破的 K 线序列：价格始终在颈线 105 之上。"""
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        close = 110.0 + (i % 3) * 0.3  # 始终在 110 附近，未跌破 105
        bars.append(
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
    return BarArray.from_bars(bars)


def _make_bundle(n: int = 30, atr_value: float = 2.0) -> IndicatorBundle:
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
    total_score: float = 0.72,
    pattern_type: str = "head_shoulder_top",
) -> Pattern:
    """头肩顶形态：方向 SHORT，突破方向为向下突破颈线。"""
    return Pattern(
        type=pattern_type,
        k=0.0,
        b=neckline,
        start_index=5,
        start_timestamp=5.0,
        end_index=end_index,
        end_timestamp=float(end_index),
        segments_count=3,
        volatility=0.15,
        sub_scores={"symmetry": 0.8, "volume": 0.7, "breakout": 0.6},
        total_score=total_score,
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
    """双底形态：方向 LONG。"""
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


@pytest.fixture
def crypto_profile() -> MarketProfile:
    return MarketProfile.for_market(Market.CRYPTO)


@pytest.fixture
def generator() -> SignalGenerator:
    """默认 SignalGenerator。"""
    return SignalGenerator(
        confirmator=BreakoutConfirmator(),
        combiner=SignalCombiner(),
    )


# ---------------------------------------------------------------------------
# 构造函数注入测试
# ---------------------------------------------------------------------------


class TestConstructor:
    def test_inject_confirmator_and_combiner(self):
        cf = BreakoutConfirmator()
        comb = SignalCombiner()
        gen = SignalGenerator(confirmator=cf, combiner=comb)
        assert gen._confirmator is cf
        assert gen._combiner is comb

    def test_false_breakout_detector_optional(self):
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
        )
        assert gen._false_breakout_detector is None


# ---------------------------------------------------------------------------
# 基础生成测试
# ---------------------------------------------------------------------------


class TestGenerateBasic:
    def test_empty_patterns_returns_empty(self, generator, crypto_profile):
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        signals = generator.generate([], bundle, bars, crypto_profile)
        assert signals == []

    def test_unconfirmed_pattern_no_signal(self, generator, crypto_profile):
        """未通过突破确认的形态不产生信号。"""
        bars = _make_unconfirmed_bars()  # 价格始终在颈线之上
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals == []

    def test_confirmed_pattern_produces_signal(self, generator, crypto_profile):
        """通过突破确认的形态产生信号。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert len(signals) == 1
        assert isinstance(signals[0], Signal)

    def test_multiple_patterns_multiple_signals(self, generator, crypto_profile):
        """多个确认形态产生多个信号。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        p1 = _make_top_pattern(end_index=20, neckline=105.0, pattern_type="head_shoulder_top")
        p2 = _make_top_pattern(end_index=20, neckline=105.0, total_score=0.80, pattern_type="double_top")
        signals = generator.generate([p1, p2], bundle, bars, crypto_profile)
        assert len(signals) == 2


# ---------------------------------------------------------------------------
# TENTATIVE 过滤测试（Look-ahead 防护，无条件过滤）
# ---------------------------------------------------------------------------


class TestTentativeFilter:
    def test_tentative_skipped(self, generator, crypto_profile):
        """has_tentative_points=True 的形态不产生信号（无条件过滤）。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(
            end_index=20, neckline=105.0, has_tentative=True
        )
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals == []

    def test_non_tentative_produces_signal(self, generator, crypto_profile):
        """has_tentative_points=False 的形态仍可产生信号。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(
            end_index=20, neckline=105.0, has_tentative=False
        )
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert len(signals) == 1

    def test_mixed_patterns(self, generator, crypto_profile):
        """混合 tentative 与非 tentative 形态，仅非 tentative 产生信号。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        p_tentative = _make_top_pattern(
            end_index=20, neckline=105.0, has_tentative=True
        )
        p_confirmed = _make_top_pattern(
            end_index=20, neckline=105.0, has_tentative=False, pattern_type="double_top"
        )
        signals = generator.generate(
            [p_tentative, p_confirmed], bundle, bars, crypto_profile
        )
        assert len(signals) == 1
        assert signals[0].pattern_type == "double_top"


# ---------------------------------------------------------------------------
# Signal 字段测试
# ---------------------------------------------------------------------------


class TestSignalFields:
    def test_signal_id_deterministic(self, generator, crypto_profile):
        """相同关键字段产生相同 signal_id。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        sigs1 = generator.generate([pattern], bundle, bars, crypto_profile)
        sigs2 = generator.generate([pattern], bundle, bars, crypto_profile)
        assert sigs1[0].signal_id == sigs2[0].signal_id
        assert len(sigs1[0].signal_id) > 0

    def test_signal_has_decision_timestamp(self, generator, crypto_profile):
        """Signal 携带 decision_timestamp（= first_seen_timestamp，3 日原则确认时刻）。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].decision_timestamp is not None
        # decision_timestamp 应等于 first_seen_timestamp（3 日原则确认时刻，非突破日）
        assert signals[0].decision_timestamp == signals[0].first_seen_timestamp
        # first_seen_index = post_start + hold_days - 1（默认 hold_days=3）
        # post_start = end_index + order + 1 = 20 + 5 + 1 = 26
        # first_seen_index = 26 + 3 - 1 = 28
        assert signals[0].first_seen_index == 28
        # decision_timestamp 应大于 timestamp（突破日 < 确认时刻）
        assert signals[0].decision_timestamp > signals[0].timestamp

    def test_signal_has_data_available_until(self, generator, crypto_profile):
        """Signal 携带 data_available_until（可用数据截止时间，UNIX 秒）。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].data_available_until is not None
        # data_available_until 应为最后一根 K 线的 UNIX 秒时间戳
        assert signals[0].data_available_until == bars[-1].timestamp.timestamp()

    def test_signal_score_from_pattern(self, generator, crypto_profile):
        """Signal score = pattern.total_score × 100（0-1 → 0-100）。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0, total_score=0.72)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].score == pytest.approx(72.0, abs=0.01)

    def test_signal_direction_mapping_short(self, generator, crypto_profile):
        """PatternDirection.SHORT → SignalDirection.SHORT。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].direction == SignalDirection.SHORT

    def test_signal_direction_mapping_long(self, generator, crypto_profile):
        """PatternDirection.LONG → SignalDirection.LONG。"""
        # 构造向上突破的 K 线序列
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars_list: list[Bar] = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 90.0  # 形态内 + 确认期：颈线 95 之下
            else:
                close = 100.0 + (i - 26) * 3.0  # 持续上涨突破
            vol = 3000.0 if i == 26 else 1000.0 + i * 10  # 突破日放量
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
        bundle = _make_bundle(30)
        pattern = _make_bottom_pattern(end_index=20, neckline=95.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert len(signals) == 1
        assert signals[0].direction == SignalDirection.LONG

    def test_signal_entry_price_from_neckline(self, generator, crypto_profile):
        """entry_price 从 extra_data['neckline_rate'] 提取。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].entry_price == 105.0

    def test_signal_source_is_pattern_breakout(self, generator, crypto_profile):
        """Phase 1 信号来源为 PATTERN_BREAKOUT。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].source == SignalSource.PATTERN_BREAKOUT

    def test_signal_pattern_type_preserved(self, generator, crypto_profile):
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].pattern_type == "head_shoulder_top"

    def test_signal_index_is_breakout_bar(self, generator, crypto_profile):
        """Signal.index 为突破 K 线索引（end_index + order + 1，P0-C 确认延迟补偿）。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals[0].index == pattern.end_index + pattern.order + 1


# ---------------------------------------------------------------------------
# generate_combined 测试
# ---------------------------------------------------------------------------


class TestGenerateCombined:
    def test_returns_combined_signals(self, generator, crypto_profile):
        """generate_combined 返回 list[CombinedSignal]。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        combined = generator.generate_combined([pattern], bundle, bars, crypto_profile)
        assert isinstance(combined, list)
        assert all(isinstance(c, CombinedSignal) for c in combined)

    def test_groups_by_direction(self, generator, crypto_profile):
        """多个同方向信号组合为一个 CombinedSignal。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        p1 = _make_top_pattern(end_index=20, neckline=105.0, total_score=0.72, pattern_type="head_shoulder_top")
        p2 = _make_top_pattern(end_index=20, neckline=105.0, total_score=0.65, pattern_type="double_top")
        combined = generator.generate_combined([p1, p2], bundle, bars, crypto_profile)
        # 两个 SHORT 信号应组合为一个 SHORT CombinedSignal
        assert len(combined) == 1
        assert combined[0].direction == SignalDirection.SHORT
        assert len(combined[0].source_signals) == 2

    def test_empty_patterns_returns_empty(self, generator, crypto_profile):
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        combined = generator.generate_combined([], bundle, bars, crypto_profile)
        assert combined == []


# ---------------------------------------------------------------------------
# 边界情况测试
# ---------------------------------------------------------------------------


class TestEdgeCases:
    def test_pattern_end_index_at_last_bar(self, generator, crypto_profile):
        """形态 end_index 在最后一根 K 线：无后续 K 线确认，不产生信号。"""
        bars = _make_confirmed_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=29, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals == []

    def test_signal_id_unique_for_different_patterns(self, generator, crypto_profile):
        """不同形态类型产生不同 signal_id。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        p1 = _make_top_pattern(end_index=20, neckline=105.0, pattern_type="head_shoulder_top")
        p2 = _make_top_pattern(end_index=20, neckline=105.0, pattern_type="double_top")
        signals = generator.generate([p1, p2], bundle, bars, crypto_profile)
        assert len(signals) == 2
        assert signals[0].signal_id != signals[1].signal_id


# ---------------------------------------------------------------------------
# Phase 2 增强：Vegas 信号合并 + 多周期共振
# ---------------------------------------------------------------------------


def _make_vegas_bundle(n: int = 200) -> tuple[BarArray, IndicatorBundle]:
    """构造带真实 Vegas 通道的指标包（200 根上涨趋势 K 线）。

    仅用于"不崩溃 + 字段正确"类断言。真实 Vegas 在持续上涨趋势下
    不一定产生 A/B/C 信号（需突破/回踩/交叉触发条件）。
    """
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars_list: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        close = 100.0 + 0.5 * i  # 上涨趋势
        bars_list.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=close + 1.0,
                low=close - 1.0,
                close=close,
                volume=1500.0 + (i % 10) * 5,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    bars = BarArray.from_bars(bars_list)
    vegas_indicator = VegasChannel()
    vegas_result = vegas_indicator.compute(bars).metadata["result"]
    bundle = IndicatorBundle(
        atr_14_raw=np.full(n, 2.0),
        atr_14=np.full(n, 2.4),
        ema_144=np.full(n, 100.0),
        ema_169=np.full(n, 100.0),
        vegas=vegas_result,
    )
    return bars, bundle


def _make_synthetic_vegas_bundle(
    closes: list[float],
    volume: float = 2000.0,
) -> tuple[BarArray, IndicatorBundle]:
    """构造合成 Vegas 指标包，价格突破上轨 105 触发 A 类信号。

    用于验证 SignalGenerator 正确调用 VegasSignalGenerator 并合并信号。
    """
    from kline_analysis.indicators.vegas import VegasChannelResult

    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    n = len(closes)
    bars_list = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=c - 0.5,
            high=c + 1.0,
            low=c - 1.0,
            close=c,
            volume=volume,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i, c in enumerate(closes)
    ]
    bars = BarArray.from_bars(bars_list)
    # 合成 VegasChannelResult：上轨 105，下轨 99，中轨 102，state=ABOVE_UPPER
    upper = np.full(n, 105.0)
    middle = np.full(n, 102.0)
    lower = np.full(n, 99.0)
    width = np.full(n, (105.0 - 99.0) / 102.0)
    diff = np.full(n, upper[0] - lower[0])  # 多头排列
    states = [VegasState.ABOVE_UPPER] * n
    vegas = VegasChannelResult(
        upper=upper, middle=middle, lower=lower, state=states, width=width, diff=diff
    )
    bundle = IndicatorBundle(
        atr_14_raw=np.full(n, 2.0),
        atr_14=np.full(n, 2.4),
        ema_144=np.full(n, 100.0),
        ema_169=np.full(n, 100.0),
        vegas=vegas,
    )
    return bars, bundle


class TestPhase2VegasIntegration:
    """Phase 2：Vegas 信号生成器集成测试。"""

    def test_vegas_generator_optional(self):
        """未注入 vegas_generator 时 ``_vegas_generator`` 为 None。"""
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
        )
        assert gen._vegas_generator is None

    def test_vegas_generator_injected(self):
        """注入 vegas_generator 后被保留。"""
        vg = VegasSignalGenerator()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            vegas_generator=vg,
        )
        assert gen._vegas_generator is vg

    def test_vegas_signals_merged_into_output(self, crypto_profile):
        """注入 vegas_generator 后，generate 输出包含 Vegas 信号。"""
        # 横盘后突破上轨 105 → 触发 A 类信号
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars, bundle = _make_synthetic_vegas_bundle(closes)
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            vegas_generator=VegasSignalGenerator(
                config=VegasSignalConfig(min_score=0.0)  # 不过滤，便于断言
            ),
        )
        signals = gen.generate([], bundle, bars, crypto_profile)
        # 空 patterns 但 Vegas 信号应被生成
        vegas_sources = {
            SignalSource.VEGAS_A,
            SignalSource.VEGAS_B,
            SignalSource.VEGAS_C,
        }
        vegas_signals = [s for s in signals if s.source in vegas_sources]
        assert len(vegas_signals) > 0

    def test_no_vegas_signals_when_bundle_vegas_is_none(self, crypto_profile):
        """indicators.vegas 为 None 时不产出 Vegas 信号。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)  # vegas=None
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            vegas_generator=VegasSignalGenerator(),
        )
        signals = gen.generate([], bundle, bars, crypto_profile)
        assert signals == []

    def test_pattern_and_vegas_signals_combined(self, crypto_profile):
        """形态突破信号与 Vegas 信号同时输出。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars, bundle = _make_synthetic_vegas_bundle(closes)
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            vegas_generator=VegasSignalGenerator(
                config=VegasSignalConfig(min_score=0.0)
            ),
        )
        signals = gen.generate([], bundle, bars, crypto_profile)
        # 至少有 Vegas 信号
        assert any(s.source in (
            SignalSource.VEGAS_A, SignalSource.VEGAS_B, SignalSource.VEGAS_C
        ) for s in signals)

    def test_no_vegas_generator_no_vegas_signals(self, crypto_profile):
        """未注入 vegas_generator 时不产出 Vegas 信号（向后兼容）。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars, bundle = _make_synthetic_vegas_bundle(closes)
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
        )
        signals = gen.generate([], bundle, bars, crypto_profile)
        # 无形态 + 无 vegas_generator → 空列表
        assert signals == []


class TestPhase2ResonanceScore:
    """Phase 2：多周期共振 score 传递测试。"""

    def test_resonance_score_default_neutral(self, crypto_profile):
        """默认 resonance_score=0.5（中性）。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars, bundle = _make_synthetic_vegas_bundle(closes)
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            vegas_generator=VegasSignalGenerator(
                config=VegasSignalConfig(min_score=0.0)
            ),
        )
        # 不传 resonance_score，使用默认值
        signals_default = gen.generate([], bundle, bars, crypto_profile)
        # 显式传 0.5
        signals_explicit = gen.generate(
            [], bundle, bars, crypto_profile,
            resonance_score=0.5,
        )
        # 两者的 Vegas 信号分数应一致
        vegas_default = [s for s in signals_default if s.source != SignalSource.PATTERN_BREAKOUT]
        vegas_explicit = [s for s in signals_explicit if s.source != SignalSource.PATTERN_BREAKOUT]
        assert len(vegas_default) == len(vegas_explicit)
        for s1, s2 in zip(vegas_default, vegas_explicit, strict=True):
            assert s1.score == pytest.approx(s2.score)

    def test_high_resonance_boosts_vegas_score(self, crypto_profile):
        """高共振评分提升 Vegas 信号总分。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars, bundle = _make_synthetic_vegas_bundle(closes)
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            vegas_generator=VegasSignalGenerator(
                config=VegasSignalConfig(min_score=0.0)
            ),
        )
        signals_low = gen.generate(
            [], bundle, bars, crypto_profile,
            resonance_score=0.0,
        )
        signals_high = gen.generate(
            [], bundle, bars, crypto_profile,
            resonance_score=1.0,
        )
        # 取相同 index 的 Vegas 信号比较（resonance 权重 20%，0→1 差 20 分）
        if signals_low and signals_high:
            # 找到同 index+source 的信号对
            low_map = {(s.index, s.source): s.score for s in signals_low}
            high_map = {(s.index, s.source): s.score for s in signals_high}
            common_keys = set(low_map.keys()) & set(high_map.keys())
            assert len(common_keys) > 0, "应存在可比较的同 index 信号对"
            for key in common_keys:
                # 高共振分数应严格高于低共振（resonance 维度提升 20 分）
                # T2 修复：用 > 而非 >=，确保 resonance 维度真实生效
                assert high_map[key] > low_map[key], (
                    f"resonance 0→1 应使 score 提升，"
                    f"key={key} low={low_map[key]} high={high_map[key]}"
                )


class TestPhase2FalseBreakoutIntegration:
    """Phase 2：假突破检测集成测试。"""

    def test_false_breakout_detector_optional(self):
        """未注入 false_breakout_detector 时为 None（向后兼容）。"""
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
        )
        assert gen._false_breakout_detector is None

    def test_false_breakout_filters_confirmed_pattern(self, crypto_profile):
        """假突破检测命中时，已确认的形态不产生信号。

        构造场景：idx 26 跌破颈线 105（幅度 5%），idx 27-29 维持在颈线之下
        （通过 3 日原则），但 idx 30 回到颈线之上（5 日窗口内假突破）。
        不注入检测器应产生信号，注入后应被过滤。
        P0-C: post_start = end_index(20) + order(5) + 1 = 26
        """
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars_list: list[Bar] = []
        for i in range(35):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0  # 形态内 + 确认期：颈线之上
            elif i == 26:
                close = 100.0  # 跌破 5%（满足幅度）
            elif 27 <= i <= 29:
                close = 100.0 - (i - 26)  # 持续下跌（通过 3 日原则）
            else:
                close = 108.0  # idx 30 起：回到颈线之上 → 假突破
            bars_list.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0 + i * 10,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(bars_list)
        bundle = _make_bundle(35)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)

        # 不注入假突破检测器 → 通过确认产生信号
        gen_no_fbd = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
        )
        signals_no_fbd = gen_no_fbd.generate([pattern], bundle, bars, crypto_profile)
        assert len(signals_no_fbd) == 1, "无假突破检测器时应产生 1 个信号"

        # 注入假突破检测器 → idx 30 回到颈线之上触发假突破，信号被过滤
        gen_with_fbd = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            false_breakout_detector=FalseBreakoutDetector(detection_window=5),
        )
        signals_with_fbd = gen_with_fbd.generate(
            [pattern], bundle, bars, crypto_profile
        )
        assert signals_with_fbd == [], "假突破检测命中时应过滤信号"


# ---------------------------------------------------------------------------
# Phase 2：PatternStateManager 集成测试
# ---------------------------------------------------------------------------


class TestPhase2StateManagerIntegration:
    """Phase 2：形态状态机与 SignalGenerator 集成测试。

    验证 M2 修复：FalseBreakoutDetector 检测到假突破时迁移形态至 FAILED，
    已处理形态在后续 generate() 调用中被跳过。
    """

    def test_state_manager_optional(self):
        """未注入 state_manager 时为 None（向后兼容）。"""
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
        )
        assert gen._state_manager is None

    def test_state_manager_injected(self):
        """注入 state_manager 后被保留。"""
        mgr = PatternStateManager()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            state_manager=mgr,
        )
        assert gen._state_manager is mgr

    def test_no_state_manager_preserves_backward_compat(self, generator, crypto_profile):
        """未注入 state_manager 时行为与之前一致（无状态追踪）。"""
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        # 两次调用都应产出信号（无状态过滤）
        sigs1 = generator.generate([pattern], bundle, bars, crypto_profile)
        sigs2 = generator.generate([pattern], bundle, bars, crypto_profile)
        assert len(sigs1) == 1
        assert len(sigs2) == 1

    def test_confirmed_pattern_transitions_to_triggered(
        self, crypto_profile
    ):
        """确认通过的形态迁移至 TRIGGERED。"""
        mgr = PatternStateManager()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            state_manager=mgr,
        )
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)

        assert mgr.get_status(pattern) == PatternStatus.DETECTED
        signals = gen.generate([pattern], bundle, bars, crypto_profile)
        assert len(signals) == 1
        assert mgr.get_status(pattern) == PatternStatus.TRIGGERED

    def test_false_breakout_transitions_to_failed(self, crypto_profile):
        """假突破检测命中时形态迁移至 FAILED。"""
        # 构造假突破场景：idx 26 跌破，idx 30 回到颈线之上
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars_list: list[Bar] = []
        for i in range(35):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0
            elif i == 26:
                close = 100.0
            elif 27 <= i <= 29:
                close = 100.0 - (i - 26)
            else:
                close = 108.0  # 假突破
            bars_list.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0 + i * 10,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(bars_list)
        bundle = _make_bundle(35)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)

        mgr = PatternStateManager()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            false_breakout_detector=FalseBreakoutDetector(detection_window=5),
            state_manager=mgr,
        )
        signals = gen.generate([pattern], bundle, bars, crypto_profile)
        assert signals == [], "假突破应被过滤"
        assert mgr.get_status(pattern) == PatternStatus.FAILED
        assert mgr.is_terminal(pattern) is True

    def test_triggered_pattern_skipped_on_second_call(self, crypto_profile):
        """已 TRIGGERED 的形态在后续 generate() 中被跳过。"""
        mgr = PatternStateManager()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            state_manager=mgr,
        )
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)

        # 第一次调用：产出信号，状态 TRIGGERED
        sigs1 = gen.generate([pattern], bundle, bars, crypto_profile)
        assert len(sigs1) == 1
        assert mgr.get_status(pattern) == PatternStatus.TRIGGERED

        # 第二次调用：已 TRIGGERED，跳过，不重复产出
        sigs2 = gen.generate([pattern], bundle, bars, crypto_profile)
        assert sigs2 == [], "已 TRIGGERED 的形态不应重复产出信号"

    def test_failed_pattern_skipped_on_second_call(self, crypto_profile):
        """已 FAILED 的形态在后续 generate() 中被跳过。"""
        # 构造假突破场景
        # P0-C: post_start = end_index(20) + order(5) + 1 = 26
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars_list: list[Bar] = []
        for i in range(35):
            ts = base + timedelta(hours=i)
            if i < 26:
                close = 110.0
            elif i == 26:
                close = 100.0
            elif 27 <= i <= 29:
                close = 100.0 - (i - 26)
            else:
                close = 108.0
            bars_list.append(
                Bar(
                    timestamp=ts,
                    open=close - 0.5,
                    high=close + 1.0,
                    low=close - 1.0,
                    close=close,
                    volume=1000.0 + i * 10,
                    symbol="TEST",
                    timeframe=Timeframe.H1,
                )
            )
        bars = BarArray.from_bars(bars_list)
        bundle = _make_bundle(35)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)

        mgr = PatternStateManager()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            false_breakout_detector=FalseBreakoutDetector(detection_window=5),
            state_manager=mgr,
        )

        # 第一次调用：假突破，状态 FAILED
        sigs1 = gen.generate([pattern], bundle, bars, crypto_profile)
        assert sigs1 == []
        assert mgr.get_status(pattern) == PatternStatus.FAILED

        # 第二次调用：已 FAILED，跳过
        sigs2 = gen.generate([pattern], bundle, bars, crypto_profile)
        assert sigs2 == [], "已 FAILED 的形态不应再处理"

    def test_independent_patterns_independent_states(self, crypto_profile):
        """多个形态的状态相互独立。"""
        mgr = PatternStateManager()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            state_manager=mgr,
        )
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        p1 = _make_top_pattern(
            end_index=20, neckline=105.0, pattern_type="head_shoulder_top"
        )
        p2 = _make_top_pattern(
            end_index=20, neckline=105.0, pattern_type="double_top"
        )

        # p1 触发，p2 未处理
        sigs = gen.generate([p1], bundle, bars, crypto_profile)
        assert len(sigs) == 1
        assert mgr.get_status(p1) == PatternStatus.TRIGGERED
        assert mgr.get_status(p2) == PatternStatus.DETECTED

        # 第二次调用仅处理 p2
        sigs2 = gen.generate([p2], bundle, bars, crypto_profile)
        assert len(sigs2) == 1
        assert mgr.get_status(p2) == PatternStatus.TRIGGERED

    def test_state_persists_across_generate_calls(self, crypto_profile):
        """状态跨 generate() 调用持久化（增量分析场景）。"""
        mgr = PatternStateManager()
        gen = SignalGenerator(
            confirmator=BreakoutConfirmator(),
            combiner=SignalCombiner(),
            state_manager=mgr,
        )
        bars = _make_confirmed_bars()
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)

        # 模拟增量分析：同一形态在多次 generate() 中出现
        gen.generate([pattern], bundle, bars, crypto_profile)
        assert mgr.get_status(pattern) == PatternStatus.TRIGGERED

        # 第二次 generate() 中形态再次出现，但已被标记为 TRIGGERED
        # 即使 patterns 列表中包含它，也不会重复产出信号
        signals = gen.generate([pattern], bundle, bars, crypto_profile)
        assert signals == []


# ---------------------------------------------------------------------------
# P0-C 信号时机修正测试（确认延迟补偿）
# ---------------------------------------------------------------------------


class TestSignalTiming:
    """P0-C：信号时机修正——确认延迟补偿。

    信号触发点 = end_index + order + 1（形态最后反转点需 order 根 K 线确认）。
    order=0 时退化为 end_index + 1（兼容旧逻辑）。
    """

    def test_signal_index_includes_order_delay(self, generator, crypto_profile):
        """order=5 时信号在 end_index + 5 + 1 = 26 生成。"""
        bars = _make_confirmed_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)  # order=5
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert len(signals) == 1
        assert signals[0].index == 20 + 5 + 1  # 26

    def test_signal_index_no_order_when_zero(self, generator, crypto_profile):
        """order=0 时信号在 end_index + 1 生成（兼容旧逻辑）。"""
        from dataclasses import replace

        bars = _make_confirmed_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)
        pattern_zero_order = replace(pattern, order=0)
        signals = generator.generate(
            [pattern_zero_order], bundle, bars, crypto_profile
        )
        assert len(signals) == 1
        assert signals[0].index == 20 + 0 + 1  # 21

    def test_breakout_confirmator_uses_order_delay(self, crypto_profile):
        """BreakoutConfirmator 也在 end_index + order + 1 检查突破。"""
        bars = _make_confirmed_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)  # order=5
        result = BreakoutConfirmator().confirm(pattern, bars, bundle, crypto_profile)
        # post_start = 20 + 5 + 1 = 26，bar 26 close=85 < 105 → confirmed
        assert result.confirmed is True

    def test_no_signal_when_post_start_exceeds_bars(self, generator, crypto_profile):
        """post_start >= n 时无信号（K 线不足以确认突破）。"""

        # end_index=25, order=5 → post_start=31 > 30 → 无后续 K 线
        bars = _make_confirmed_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=25, neckline=105.0)
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert signals == []

    def test_decision_timestamp_at_confirmed_bar(self, generator, crypto_profile):
        """decision_timestamp 指向 3 日原则确认时刻（post_start + hold_days - 1）。"""
        bars = _make_confirmed_bars(30)
        bundle = _make_bundle(30)
        pattern = _make_top_pattern(end_index=20, neckline=105.0)  # order=5
        signals = generator.generate([pattern], bundle, bars, crypto_profile)
        assert len(signals) == 1
        # post_start = 20 + 5 + 1 = 26; first_seen_index = 26 + 3 - 1 = 28
        expected_bar = bars[28]
        assert signals[0].decision_timestamp == expected_bar.timestamp.timestamp()
        assert signals[0].first_seen_index == 28
