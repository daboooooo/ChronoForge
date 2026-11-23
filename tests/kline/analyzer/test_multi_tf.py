"""MultiTimeframeAnalyzer 与 AnalysisResult 多周期支持测试。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from kline_analysis.analyzer.pipeline import AnalysisPipeline
from kline_analysis.analyzer.result import AnalysisResult
from kline_analysis.indicators.atr import ATR
from kline_analysis.indicators.ema import EMA
from kline_analysis.indicators.vegas import VegasChannel
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.context import PatternConfig
from kline_analysis.patterns.dispatcher import ZigZagDispatcher
from kline_analysis.patterns.registry import create_default_registry
from kline_analysis.signals.breakout import BreakoutConfirmator
from kline_analysis.signals.combiner import SignalCombiner
from kline_analysis.signals.generator import SignalGenerator
from kline_analysis.signals.models import Signal, SignalDirection, SignalSource
from kline_analysis.structure.envelope import EnvelopeFitter
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.segment import SegmentBuilder

# ---------------------------------------------------------------------------
# 测试数据构造
# ---------------------------------------------------------------------------


def _make_bar(i: int, price: float = 100.0) -> Bar:
    """构造单根测试 K 线。"""
    return Bar(
        timestamp=datetime(2026, 1, 1, i, tzinfo=UTC),
        open=price,
        high=price + 1,
        low=price - 1,
        close=price,
        volume=1000.0,
        symbol="TEST",
        timeframe=Timeframe.H1,
    )


def _make_signal(direction: SignalDirection, score: float = 80.0) -> Signal:
    """构造测试信号。"""
    return Signal(
        signal_id="",
        index=0,
        timestamp=0.0,
        direction=direction,
        entry_price=100.0,
        source=SignalSource.PATTERN_BREAKOUT,
        score=score,
    )


def _make_result(signals: list[Signal] | None = None) -> AnalysisResult:
    """构造测试用 AnalysisResult。"""
    bars = BarArray.from_bars([_make_bar(i) for i in range(5)])
    return AnalysisResult(
        bars=bars,
        indicators=None,
        reversal_points=[],
        segments=[],
        envelopes=[],
        patterns=[],
        signals=signals or [],
    )


# ---------------------------------------------------------------------------
# dominant_direction 属性测试
# ---------------------------------------------------------------------------


class TestDominantDirection:
    def test_no_signals_returns_neutral(self):
        """无信号时返回 NEUTRAL。"""
        result = _make_result([])
        assert result.dominant_direction == SignalDirection.NEUTRAL

    def test_long_majority_returns_long(self):
        """LONG 信号多 → LONG。"""
        result = _make_result(
            [
                _make_signal(SignalDirection.LONG),
                _make_signal(SignalDirection.LONG),
                _make_signal(SignalDirection.SHORT),
            ]
        )
        assert result.dominant_direction == SignalDirection.LONG

    def test_short_majority_returns_short(self):
        """SHORT 信号多 → SHORT。"""
        result = _make_result(
            [
                _make_signal(SignalDirection.SHORT),
                _make_signal(SignalDirection.SHORT),
                _make_signal(SignalDirection.LONG),
            ]
        )
        assert result.dominant_direction == SignalDirection.SHORT

    def test_tie_returns_neutral(self):
        """多空数量相等 → NEUTRAL。"""
        result = _make_result(
            [
                _make_signal(SignalDirection.LONG),
                _make_signal(SignalDirection.SHORT),
            ]
        )
        assert result.dominant_direction == SignalDirection.NEUTRAL

    def test_only_neutral_returns_neutral(self):
        """仅有 NEUTRAL 信号 → NEUTRAL。"""
        result = _make_result(
            [
                _make_signal(SignalDirection.NEUTRAL),
                _make_signal(SignalDirection.NEUTRAL),
            ]
        )
        assert result.dominant_direction == SignalDirection.NEUTRAL


# ---------------------------------------------------------------------------
# to_multi_tf_input 方法测试
# ---------------------------------------------------------------------------


class TestToMultiTFInput:
    def test_returns_correct_timeframe(self):
        """to_multi_tf_input 保留传入的 timeframe。"""
        result = _make_result([])
        mti = result.to_multi_tf_input(Timeframe.H4)
        assert mti.timeframe == Timeframe.H4

    def test_returns_dominant_direction(self):
        """to_multi_tf_input 携带 dominant_direction。"""
        result = _make_result(
            [
                _make_signal(SignalDirection.LONG),
                _make_signal(SignalDirection.LONG),
            ]
        )
        mti = result.to_multi_tf_input(Timeframe.D1)
        assert mti.dominant_direction == SignalDirection.LONG

    def test_returns_signals_tuple(self):
        """to_multi_tf_input 携带信号元组。"""
        signals = [_make_signal(SignalDirection.LONG)]
        result = _make_result(signals)
        mti = result.to_multi_tf_input(Timeframe.W1)
        assert len(mti.signals) == 1
        assert mti.signals[0].direction == SignalDirection.LONG

    def test_empty_signals_returns_empty_tuple(self):
        """无信号时 signals 为空元组。"""
        result = _make_result([])
        mti = result.to_multi_tf_input(Timeframe.H4)
        assert mti.signals == ()


# ---------------------------------------------------------------------------
# 合成 K 线与 Pipeline 构造（复用 test_pipeline.py 模式）
# ---------------------------------------------------------------------------


class _MockDataSource:
    """内存数据源：预存 K 线列表，按时间区间切片返回。"""

    def __init__(self, bars: list[Bar]) -> None:
        self._bars = bars

    def fetch_bars(
        self, symbol: str, timeframe: Timeframe, start: datetime, end: datetime
    ) -> BarArray:
        filtered = [b for b in self._bars if start <= b.timestamp < end]
        return BarArray.from_bars(filtered)

    def list_symbols(self, market: Market) -> list[str]:
        return ["TEST"]

    def fetch_corporate_actions(self, symbol: str, start: datetime, end: datetime) -> list:
        return []


def _make_synthetic_bars(n: int = 60, base_price: float = 100.0) -> list[Bar]:
    """构造 n 根合成 K 线（三角波，确保产生反转点）。"""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        osc = 10.0 * (i % 20 - 10) / 10.0
        close = base_price + osc
        bars.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=close + 2.0,
                low=close - 2.0,
                close=close,
                volume=1000.0 + i * 10,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


def _build_pipeline(bars: list[Bar], is_realtime: bool = False) -> AnalysisPipeline:
    """用默认依赖构造 AnalysisPipeline。"""
    market_profile = MarketProfile.for_market(Market.CRYPTO)
    atr = ATR(period=14, multiplier=1.2)
    ema144 = EMA(period=144)
    ema169 = EMA(period=169)
    vegas = VegasChannel(fast_ema=ema144, slow_ema=ema169)
    scanner = ZigZagScanner(is_realtime=is_realtime)
    segment_builder = SegmentBuilder()
    envelope_fitter = EnvelopeFitter()
    pattern_registry = create_default_registry()
    dispatcher = ZigZagDispatcher(scanner, pattern_registry)
    confirmator = BreakoutConfirmator()
    combiner = SignalCombiner()
    signal_generator = SignalGenerator(confirmator=confirmator, combiner=combiner)
    config = PatternConfig.realtime() if is_realtime else PatternConfig.historical()

    return AnalysisPipeline(
        marketdata=_MockDataSource(bars),
        atr=atr,
        ema_144=ema144,
        ema_169=ema169,
        vegas=vegas,
        scanner=scanner,
        segment_builder=segment_builder,
        envelope_fitter=envelope_fitter,
        dispatcher=dispatcher,
        signal_generator=signal_generator,
        market_profile=market_profile,
        config=config,
    )


# ---------------------------------------------------------------------------
# MultiTimeframeAnalyzer 测试
# ---------------------------------------------------------------------------


class TestMultiTimeframeAnalyzer:
    def test_run_returns_result_with_resonance(self):
        """MultiTimeframeAnalyzer 返回含共振信息的结果。"""
        from kline_analysis.analyzer.multi_tf import MultiTimeframeAnalyzer

        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars)
        mta = MultiTimeframeAnalyzer(
            pipeline_w1=pipeline,
            pipeline_d1=pipeline,
            pipeline_h4=pipeline,
        )
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = mta.run("TEST", start, end)
        assert result.resonance_result is not None
        assert result.resonance_result.score_boost > 0

    def test_run_populates_three_timeframes(self):
        """返回结果包含三周期 AnalysisResult。"""
        from kline_analysis.analyzer.multi_tf import MultiTimeframeAnalyzer

        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars)
        mta = MultiTimeframeAnalyzer(pipeline, pipeline, pipeline)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = mta.run("TEST", start, end)
        assert result.h4_result is not None
        assert result.w1_result is not None
        assert result.d1_result is not None
        assert isinstance(result.h4_result, AnalysisResult)

    def test_resonance_score_boost_not_default_when_signals_exist(self):
        """有信号时 score_boost 可能与默认 0.5 不同。"""
        from kline_analysis.analyzer.multi_tf import MultiTimeframeAnalyzer

        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars)
        mta = MultiTimeframeAnalyzer(pipeline, pipeline, pipeline)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = mta.run("TEST", start, end)
        # score_boost 在 [0, 1] 范围内
        assert 0.0 <= result.resonance_result.score_boost <= 1.0
