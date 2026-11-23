"""signals.vegas 测试（Phase 2）。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import numpy as np
import pytest

from kline_analysis.indicators.vegas import VegasChannel, VegasChannelResult, VegasState
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.patterns.models import Pattern, PatternDirection
from kline_analysis.signals.models import SignalDirection, SignalSource
from kline_analysis.signals.vegas import (
    VEGAS_SCORE_WEIGHTS,
    VegasSignalConfig,
    VegasSignalGenerator,
    VegasSignalScorer,
)

# ---------------------------------------------------------------------------
# 测试数据构造
# ---------------------------------------------------------------------------


def _make_bars(
    n: int = 200,
    start_price: float = 100.0,
    trend: float = 0.0,
    volume_base: float = 1000.0,
) -> BarArray:
    """构造合成 K 线序列。

    Args:
        n: K 线数量。
        start_price: 起始价格。
        trend: 每根 K 线价格增量（正=上涨趋势，负=下跌趋势）。
        volume_base: 基础成交量。
    """
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        close = start_price + trend * i
        bars.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=close + 1.0,
                low=close - 1.0,
                close=close,
                volume=volume_base + (i % 10) * 5,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return BarArray.from_bars(bars)


def _make_vegas_result(
    n: int,
    upper: np.ndarray | None = None,
    middle: np.ndarray | None = None,
    lower: np.ndarray | None = None,
    states: list[VegasState] | None = None,
    width: np.ndarray | None = None,
    diff: np.ndarray | None = None,
) -> VegasChannelResult:
    """手动构造 VegasChannelResult（避免依赖长 K 线序列）。"""
    if upper is None:
        upper = np.full(n, 105.0)
    if middle is None:
        middle = np.full(n, 100.0)
    if lower is None:
        lower = np.full(n, 95.0)
    if states is None:
        states = [VegasState.INSIDE_UPPER_MID] * n
    if width is None:
        width = (upper - lower) / np.where(middle != 0, np.abs(middle), 1.0)
    if diff is None:
        # 默认多头排列（upper > lower → diff = 2*(upper - middle) > 0）
        diff = upper - lower
    return VegasChannelResult(
        upper=upper,
        middle=middle,
        lower=lower,
        state=states,
        width=width,
        diff=diff,
    )


def _make_bars_with_closes(closes: list[float], volume: float = 1000.0) -> BarArray:
    """根据收盘价列表构造 BarArray。"""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars = [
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
    return BarArray.from_bars(bars)


def _make_bars_with_idx_volume(
    n: int,
    avg_volume: float,
    idx: int,
    idx_volume: float,
    price: float = 100.0,
) -> BarArray:
    """构造 K 线序列，指定 idx 处的成交量，其余 K 线恒为 avg_volume。

    用于量能评分测试：通过固定均量基准、仅改变 idx 处量能，确保 vol/avg 比率
    随 idx_volume 变化，避免 ``_make_bars`` 中 ``volume_base + (i%10)*5`` 导致
    两种场景 vol/avg 比率相同的问题。
    """
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        vol = idx_volume if i == idx else avg_volume
        bars.append(
            Bar(
                timestamp=ts,
                open=price - 0.5,
                high=price + 1.0,
                low=price - 1.0,
                close=price,
                volume=vol,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return BarArray.from_bars(bars)


# ---------------------------------------------------------------------------
# VegasSignalScorer 测试
# ---------------------------------------------------------------------------


class TestVegasSignalScorer:
    def test_score_returns_0_to_100(self):
        """评分结果在 [0, 100] 区间。"""
        bars = _make_bars(30)
        vegas = _make_vegas_result(30)
        scorer = VegasSignalScorer()
        score = scorer.score(
            bars,
            vegas,
            "A",
            idx=10,
            direction=SignalDirection.LONG,
        )
        assert 0.0 <= score <= 100.0

    def test_alignment_above_upper_long_scores_high(self):
        """LONG 方向 + state=ABOVE_UPPER → alignment=1.0。"""
        bars = _make_bars(30)
        states = [VegasState.ABOVE_UPPER] * 30
        vegas = _make_vegas_result(30, states=states)
        scorer = VegasSignalScorer()
        score = scorer.score(
            bars,
            vegas,
            "A",
            idx=10,
            direction=SignalDirection.LONG,
        )
        # alignment=1.0 贡献 25 分
        assert score >= 25.0

    def test_alignment_below_lower_short_scores_high(self):
        """SHORT 方向 + state=BELOW_LOWER → alignment=1.0。"""
        bars = _make_bars(30)
        states = [VegasState.BELOW_LOWER] * 30
        vegas = _make_vegas_result(30, states=states)
        scorer = VegasSignalScorer()
        score = scorer.score(
            bars,
            vegas,
            "A",
            idx=10,
            direction=SignalDirection.SHORT,
        )
        assert score >= 25.0

    def test_resonance_score_affects_total(self):
        """resonance_score 越高，总分越高。"""
        bars = _make_bars(30)
        vegas = _make_vegas_result(30)
        scorer = VegasSignalScorer()
        score_low = scorer.score(
            bars,
            vegas,
            "A",
            idx=10,
            direction=SignalDirection.LONG,
            resonance_score=0.0,
        )
        score_high = scorer.score(
            bars,
            vegas,
            "A",
            idx=10,
            direction=SignalDirection.LONG,
            resonance_score=1.0,
        )
        # resonance 权重 20%，0→1 差 20 分
        assert score_high - score_low == pytest.approx(20.0, abs=0.1)

    def test_pattern_score_affects_total(self):
        """pattern_score 越高，总分越高。"""
        bars = _make_bars(30)
        vegas = _make_vegas_result(30)
        scorer = VegasSignalScorer()
        score_low = scorer.score(
            bars,
            vegas,
            "A",
            idx=10,
            direction=SignalDirection.LONG,
            pattern_score=0.0,
        )
        score_high = scorer.score(
            bars,
            vegas,
            "A",
            idx=10,
            direction=SignalDirection.LONG,
            pattern_score=1.0,
        )
        # pattern 权重 20%，0→1 差 20 分
        assert score_high - score_low == pytest.approx(20.0, abs=0.1)

    def test_volume_score_a_type_breakout(self):
        """A 类信号量能评分：放量越高分越高。"""
        # 高量能场景：idx=25 量为均量 2 倍（vol/avg=2.0 → 评分 1.0 满分）
        bars_high_vol = _make_bars_with_idx_volume(30, avg_volume=1000.0, idx=25, idx_volume=2000.0)
        # 低量能场景：idx=25 量为均量 0.5 倍（vol/avg=0.5 → 评分 0.33）
        bars_low_vol = _make_bars_with_idx_volume(30, avg_volume=1000.0, idx=25, idx_volume=500.0)
        vegas = _make_vegas_result(30)
        scorer = VegasSignalScorer()
        score_high = scorer.score(
            bars_high_vol,
            vegas,
            "A",
            idx=25,
            direction=SignalDirection.LONG,
        )
        score_low = scorer.score(
            bars_low_vol,
            vegas,
            "A",
            idx=25,
            direction=SignalDirection.LONG,
        )
        assert score_high > score_low

    def test_volume_score_b_type_pullback(self):
        """B 类信号量能评分：缩量越高分越高。"""
        # 低量能场景：idx=25 量为均量 0.5 倍（vol/avg=0.5 → 评分 0.5）
        bars_low_vol = _make_bars_with_idx_volume(30, avg_volume=1000.0, idx=25, idx_volume=500.0)
        # 高量能场景：idx=25 量为均量 2 倍（vol/avg=2.0 → min 后为 1.0 → 评分 0）
        bars_high_vol = _make_bars_with_idx_volume(30, avg_volume=1000.0, idx=25, idx_volume=2000.0)
        vegas = _make_vegas_result(30)
        scorer = VegasSignalScorer()
        score_low_vol = scorer.score(
            bars_low_vol,
            vegas,
            "B",
            idx=25,
            direction=SignalDirection.LONG,
        )
        score_high_vol = scorer.score(
            bars_high_vol,
            vegas,
            "B",
            idx=25,
            direction=SignalDirection.LONG,
        )
        # B 类缩量分高
        assert score_low_vol > score_high_vol

    def test_weights_sum_to_one(self):
        """5 维权重之和为 1.0。"""
        assert sum(VEGAS_SCORE_WEIGHTS.values()) == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# VegasSignalGenerator 测试
# ---------------------------------------------------------------------------


class TestVegasSignalGenerator:
    def test_generate_empty_bars_returns_empty(self):
        """空 K 线序列返回空信号列表。"""
        bars = BarArray.from_bars([])
        vegas = _make_vegas_result(0)
        gen = VegasSignalGenerator()
        assert gen.generate(bars, vegas) == []

    def test_generate_signal_a_long_breakout(self):
        """信号 A：价格突破上轨 → 产生 LONG 信号。"""
        # 构造价格从 100 上涨到 110（突破上轨 105）
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars = _make_bars_with_closes(closes, volume=2000.0)  # 放量
        # 构造上轨 105 的 vegas result
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        width = np.full(n, (105.0 - 99.0) / 102.0)
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        # 应产生 LONG 突破信号
        long_signals = [
            s
            for s in signals
            if s.direction == SignalDirection.LONG and s.source == SignalSource.VEGAS_A
        ]
        assert len(long_signals) > 0

    def test_generate_signal_a_short_breakout(self):
        """信号 A：价格跌破下轨 → 产生 SHORT 信号。"""
        closes = [100.0] * 20 + [94.0, 92.0, 90.0]
        bars = _make_bars_with_closes(closes, volume=2000.0)
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 95.0)
        width = np.full(n, (105.0 - 95.0) / 102.0)
        states = [VegasState.BELOW_LOWER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        short_signals = [
            s
            for s in signals
            if s.direction == SignalDirection.SHORT and s.source == SignalSource.VEGAS_A
        ]
        assert len(short_signals) > 0

    def test_generate_signal_a_converging_filtered(self):
        """信号 A：通道收敛时突破被过滤。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars = _make_bars_with_closes(closes, volume=2000.0)
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        # width 持续缩小（收敛）
        width = np.array([0.06 - i * 0.001 for i in range(n)])
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        # 收敛时不应产出 A 类信号
        a_signals = [s for s in signals if s.source == SignalSource.VEGAS_A]
        assert len(a_signals) == 0

    def test_generate_signal_a_low_volume_filtered(self):
        """信号 A：量能不足（< 均量）时突破被过滤。"""
        # 前 20 根量能 2000，突破时量能 1000（< 均量）
        base = datetime(2026, 1, 1, tzinfo=UTC)
        bars = []
        for i in range(23):
            ts = base + timedelta(hours=i)
            if i < 20:
                close = 100.0
                vol = 2000.0
            else:
                close = 106.0 + (i - 20) * 2
                vol = 1000.0  # 低于均量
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
        bars = BarArray.from_bars(bars)
        n = len(bars)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        width = np.full(n, 0.0588)
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        a_signals = [s for s in signals if s.source == SignalSource.VEGAS_A]
        assert len(a_signals) == 0

    def test_generate_signal_b_long_pullback(self):
        """信号 B：多头趋势中价格回踩上轨 + 缩量 + 阳线 → 产生 LONG 信号。"""
        # 价格在 104（接近上轨 105），缩量，阳线（close > open）
        base = datetime(2026, 1, 1, tzinfo=UTC)
        bars = []
        for i in range(30):
            ts = base + timedelta(hours=i)
            if i < 25:
                close = 108.0
                vol = 2000.0
            else:
                # 回踩至 104.5（接近上轨 105），缩量，阳线
                close = 104.5
                open_ = 104.0
                vol = 800.0  # 缩量
                bars.append(
                    Bar(
                        timestamp=ts,
                        open=open_,
                        high=close + 0.5,
                        low=open_ - 0.5,
                        close=close,
                        volume=vol,
                        symbol="TEST",
                        timeframe=Timeframe.H1,
                    )
                )
                continue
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
        bars = BarArray.from_bars(bars)
        n = len(bars)
        upper = np.full(n, 105.0)
        middle = np.full(n, 103.0)
        lower = np.full(n, 101.0)
        width = np.full(n, (105.0 - 101.0) / 103.0)
        # state=INSIDE_UPPER_MID（多头回踩候选）
        states = [VegasState.INSIDE_UPPER_MID] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        b_signals = [
            s
            for s in signals
            if s.source == SignalSource.VEGAS_B and s.direction == SignalDirection.LONG
        ]
        assert len(b_signals) > 0

    def test_generate_signal_c_crossover(self):
        """信号 C：EMA 交叉 → 产生信号。"""
        # 构造 CROSSING state，middle 上升，close > middle
        n = 30
        # close = 100 + 0.5*i, middle = 102 + 0.4*i → close > middle 当 i > 20
        closes = [100.0 + i * 0.5 for i in range(n)]
        bars = _make_bars_with_closes(closes, volume=1500.0)
        upper = np.array([105.0 + i * 0.3 for i in range(n)])
        middle = np.array([102.0 + i * 0.4 for i in range(n)])
        lower = np.array([99.0 + i * 0.5 for i in range(n)])
        width = (upper - lower) / np.abs(middle)
        # CROSSING 必须在 idx > 0（_try_signal_c 守卫）且 close > middle（i > 20）
        cross_idx = 25
        states = (
            [VegasState.ABOVE_UPPER] * cross_idx
            + [VegasState.CROSSING]
            + [VegasState.ABOVE_UPPER] * (n - cross_idx - 1)
        )
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        c_signals = [s for s in signals if s.source == SignalSource.VEGAS_C]
        assert len(c_signals) > 0
        # middle 上升 + close > middle → LONG
        assert c_signals[0].direction == SignalDirection.LONG

    def test_generate_min_score_filters(self):
        """min_score 过滤低分信号。"""
        # 构造一个能触发但分数不高的场景
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars = _make_bars_with_closes(closes, volume=1000.0)  # 普通量能
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        width = np.full(n, 0.0588)
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        # min_score=99 → 几乎所有信号被过滤
        gen_high = VegasSignalGenerator(config=VegasSignalConfig(min_score=99.0))
        signals = gen_high.generate(bars, vegas)
        assert len(signals) == 0

    def test_generate_with_patterns_boosts_score(self):
        """传入同方向 patterns 提升形态确认维度评分。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars = _make_bars_with_closes(closes, volume=2000.0)
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        width = np.full(n, 0.0588)
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )

        # 不传 patterns
        gen_no_pat = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals_no_pat = gen_no_pat.generate(bars, vegas)

        # 传 LONG 高分形态
        long_pattern = Pattern(
            type="double_bottom",
            k=0.0,
            b=95.0,
            start_index=5,
            start_timestamp=5.0,
            end_index=20,
            end_timestamp=20.0,
            segments_count=2,
            volatility=0.12,
            sub_scores={},
            total_score=0.9,
            extra_data={},
            direction=PatternDirection.LONG,
            order=5,
            has_tentative_points=False,
        )
        gen_with_pat = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals_with_pat = gen_with_pat.generate(bars, vegas, patterns=[long_pattern])

        # 有形态的 LONG 信号分数应更高
        long_no_pat = [s for s in signals_no_pat if s.direction == SignalDirection.LONG]
        long_with_pat = [s for s in signals_with_pat if s.direction == SignalDirection.LONG]
        if long_no_pat and long_with_pat:
            assert max(s.score for s in long_with_pat) >= max(s.score for s in long_no_pat)

    def test_signal_has_audit_fields(self):
        """信号携带 decision_timestamp 和 data_available_until。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars = _make_bars_with_closes(closes, volume=2000.0)
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        width = np.full(n, 0.0588)
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        assert len(signals) > 0
        for sig in signals:
            assert sig.decision_timestamp is not None
            assert sig.data_available_until is not None
            assert sig.signal_id != ""

    def test_signal_source_correct(self):
        """信号 source 正确标记为 VEGAS_A/B/C。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars = _make_bars_with_closes(closes, volume=2000.0)
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        width = np.full(n, 0.0588)
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        sources = {s.source for s in signals}
        for src in sources:
            assert src in (SignalSource.VEGAS_A, SignalSource.VEGAS_B, SignalSource.VEGAS_C)

    def test_signal_pattern_type_format(self):
        """pattern_type 格式为 vegas_{a|b|c}。"""
        closes = [100.0] * 20 + [106.0, 108.0, 110.0]
        bars = _make_bars_with_closes(closes, volume=2000.0)
        n = len(closes)
        upper = np.full(n, 105.0)
        middle = np.full(n, 102.0)
        lower = np.full(n, 99.0)
        width = np.full(n, 0.0588)
        states = [VegasState.ABOVE_UPPER] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        for sig in signals:
            assert sig.pattern_type.startswith("vegas_")
            assert sig.pattern_type in ("vegas_a", "vegas_b", "vegas_c")


# ---------------------------------------------------------------------------
# 集成测试：VegasChannel 真实计算
# ---------------------------------------------------------------------------


class TestVegasSignalIntegration:
    def test_generate_with_real_vegas_channel(self):
        """使用真实 VegasChannel 计算结果生成信号。"""
        # 构造 200 根上涨趋势 K 线
        bars = _make_bars(200, start_price=100.0, trend=0.5, volume_base=1500.0)
        vegas_indicator = VegasChannel()
        result = vegas_indicator.compute(bars)
        vegas = result.metadata["result"]

        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=40.0))
        signals = gen.generate(bars, vegas)
        # 上涨趋势中可能产生 A/B/C 信号（不强制要求一定有，但不应报错）
        assert isinstance(signals, list)
        for sig in signals:
            assert 0.0 <= sig.score <= 100.0
            assert sig.direction in (
                SignalDirection.LONG,
                SignalDirection.SHORT,
                SignalDirection.NEUTRAL,
            )

    def test_no_crash_on_flat_market(self):
        """横盘市场不崩溃。"""
        bars = _make_bars(200, start_price=100.0, trend=0.0)
        vegas_indicator = VegasChannel()
        result = vegas_indicator.compute(bars)
        vegas = result.metadata["result"]
        gen = VegasSignalGenerator()
        signals = gen.generate(bars, vegas)
        assert isinstance(signals, list)


# ---------------------------------------------------------------------------
# Warmup 阶段跳过逻辑测试
# ---------------------------------------------------------------------------


class TestWarmupSkip:
    """VegasSignalGenerator warmup 跳过逻辑测试。

    依据 signals/vegas.py:320-322：当 vegas.upper/lower 为 NaN（EMA warmup 期）
    时，跳过 A/B/C 三类信号的所有检测，避免在指标未就绪时产生伪信号。
    """

    def test_warmup_nan_skipped_no_signals(self):
        """warmup 期（upper/lower 全 NaN）不产生任何信号。"""
        n = 30
        closes = [100.0] * n
        bars = _make_bars_with_closes(closes, volume=2000.0)
        # 构造全 NaN 的 vegas 结果（模拟 EMA warmup 期）
        upper = np.full(n, np.nan)
        lower = np.full(n, np.nan)
        middle = np.full(n, np.nan)
        width = np.full(n, np.nan)
        diff = np.full(n, np.nan)
        states = [VegasState.CROSSING] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width, diff=diff
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        assert signals == []

    def test_partial_warmup_only_valid_part_generates(self):
        """部分 warmup（前 K 根 NaN，后 N-K 根有效）：仅有效部分可产生信号。

        构造：前 10 根 upper/lower 为 NaN，后 13 根为有效值且满足 A 类突破条件。
        验证：信号仅来自后 13 根（index >= 10），不包含 warmup 期。
        """
        warmup_k = 10
        valid_n = 13
        n = warmup_k + valid_n
        # 后 13 根：价格从 100 上涨到 112（突破上轨 105）
        closes = [100.0] * warmup_k + [106.0, 108.0, 110.0, 112.0] + [112.0] * 9
        bars = _make_bars_with_closes(closes, volume=2000.0)

        upper = np.full(n, np.nan)
        lower = np.full(n, np.nan)
        middle = np.full(n, np.nan)
        width = np.full(n, np.nan)
        diff = np.full(n, np.nan)
        # 后 13 根设为有效值
        upper[warmup_k:] = 105.0
        lower[warmup_k:] = 99.0
        middle[warmup_k:] = 102.0
        width[warmup_k:] = (105.0 - 99.0) / 102.0
        diff[warmup_k:] = 6.0  # 多头排列
        states = [VegasState.CROSSING] * warmup_k + [VegasState.ABOVE_UPPER] * valid_n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width, diff=diff
        )

        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        # 所有信号的 index 必须 >= warmup_k（warmup 期被跳过）
        for sig in signals:
            assert sig.index >= warmup_k, (
                f"warmup 期（idx < {warmup_k}）不应产生信号，got idx={sig.index}"
            )

    def test_warmup_only_upper_nan_skipped(self):
        """仅 upper 为 NaN（lower 有效）时也跳过（OR 条件）。"""
        n = 20
        closes = [100.0] * n
        bars = _make_bars_with_closes(closes, volume=2000.0)
        upper = np.full(n, np.nan)  # upper 全 NaN
        lower = np.full(n, 95.0)  # lower 有效
        middle = np.full(n, 100.0)
        width = np.full(n, 0.1)
        diff = np.full(n, 5.0)
        states = [VegasState.INSIDE_UPPER_MID] * n
        vegas = _make_vegas_result(
            n, upper=upper, middle=middle, lower=lower, states=states, width=width, diff=diff
        )
        gen = VegasSignalGenerator(config=VegasSignalConfig(min_score=0.0))
        signals = gen.generate(bars, vegas)
        # upper 为 NaN → 全部跳过
        assert signals == []
