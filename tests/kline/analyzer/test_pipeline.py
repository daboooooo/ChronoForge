"""analyzer.result 与 analyzer.pipeline 测试。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import pytest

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
from kline_analysis.structure.envelope import EnvelopeFitter
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.segment import SegmentBuilder

# ---------------------------------------------------------------------------
# 测试用 Mock DataSource
# ---------------------------------------------------------------------------


class MockDataSource:
    """内存数据源：预存 K 线列表，按时间区间切片返回。"""

    def __init__(self, bars: list[Bar]) -> None:
        self._bars = bars

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        filtered = [
            b for b in self._bars
            if start <= b.timestamp < end
        ]
        return BarArray.from_bars(filtered)

    def list_symbols(self, market: Market) -> list[str]:
        return ["TEST"]

    def fetch_corporate_actions(
        self, symbol: str, start: datetime, end: datetime
    ) -> list:
        return []


# ---------------------------------------------------------------------------
# 合成 K 线构造
# ---------------------------------------------------------------------------


def _make_synthetic_bars(
    n: int = 60,
    base_price: float = 100.0,
    symbol: str = "TEST",
) -> list[Bar]:
    """构造 n 根合成 K 线，包含足够的波动以产生反转点。

    使用正弦波 + 趋势模拟价格运动，确保 ZigZag 能识别反转点。
    """
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        # 正弦波产生波峰波谷，振幅 10
        osc = 10.0 * (i % 20 - 10) / 10.0  # -10 到 +10 的三角波
        close = base_price + osc
        high = close + 2.0
        low = close - 2.0
        bars.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=high,
                low=low,
                close=close,
                volume=1000.0 + i * 10,
                symbol=symbol,
                timeframe=Timeframe.H1,
            )
        )
    return bars


# ---------------------------------------------------------------------------
# Pipeline 构造工具
# ---------------------------------------------------------------------------


def _build_pipeline(
    bars: list[Bar],
    is_realtime: bool = False,
) -> AnalysisPipeline:
    """用默认依赖构造 AnalysisPipeline。"""
    market_profile = MarketProfile.for_market(Market.CRYPTO)

    # 指标
    atr = ATR(period=14, multiplier=1.2)
    ema144 = EMA(period=144)
    ema169 = EMA(period=169)
    vegas = VegasChannel(fast_ema=ema144, slow_ema=ema169)

    # 直接使用实例，不通过 registry（pipeline 内部直接调用 compute）

    # 结构
    scanner = ZigZagScanner(is_realtime=is_realtime)
    segment_builder = SegmentBuilder()
    envelope_fitter = EnvelopeFitter()

    # 形态
    pattern_registry = create_default_registry()
    dispatcher = ZigZagDispatcher(scanner, pattern_registry)

    # 信号
    confirmator = BreakoutConfirmator()
    combiner = SignalCombiner()
    signal_generator = SignalGenerator(
        confirmator=confirmator,
        combiner=combiner,
    )

    # 配置
    config = PatternConfig.realtime() if is_realtime else PatternConfig.historical()

    return AnalysisPipeline(
        marketdata=MockDataSource(bars),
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
# AnalysisResult 测试
# ---------------------------------------------------------------------------


class TestAnalysisResult:
    def test_is_frozen_dataclass(self):
        """AnalysisResult 为 frozen dataclass，字段不可变。"""
        bars = BarArray.from_bars(_make_synthetic_bars(5))
        result = AnalysisResult(
            bars=bars,
            indicators=None,
            reversal_points=[],
            segments=[],
            envelopes=[],
            patterns=[],
            signals=[],
        )
        with pytest.raises(FrozenInstanceError):
            result.bars = BarArray.from_bars([])

    def test_fields_present(self):
        """AnalysisResult 包含所有必需字段。"""
        bars = BarArray.from_bars(_make_synthetic_bars(5))
        result = AnalysisResult(
            bars=bars,
            indicators=None,
            reversal_points=[],
            segments=[],
            envelopes=[],
            patterns=[],
            signals=[],
        )
        assert result.bars is bars
        assert result.indicators is None
        assert result.reversal_points == []
        assert result.segments == []
        assert result.envelopes == []
        assert result.patterns == []
        assert result.signals == []


# ---------------------------------------------------------------------------
# AnalysisPipeline 构造测试
# ---------------------------------------------------------------------------


class TestPipelineConstructor:
    def test_constructor_injects_dependencies(self):
        bars = _make_synthetic_bars(30)
        pipeline = _build_pipeline(bars)
        assert pipeline is not None
        assert pipeline._marketdata is not None
        assert pipeline._scanner is not None
        assert pipeline._dispatcher is not None
        assert pipeline._signal_generator is not None

    def test_no_global_state(self):
        """两个 pipeline 实例互不影响。"""
        bars = _make_synthetic_bars(30)
        p1 = _build_pipeline(bars)
        p2 = _build_pipeline(bars)
        assert p1 is not p2
        assert p1._marketdata is not p2._marketdata


# ---------------------------------------------------------------------------
# AnalysisPipeline.run 测试
# ---------------------------------------------------------------------------


class TestPipelineRun:
    def test_run_returns_analysis_result(self):
        """run() 返回 AnalysisResult。"""
        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)
        assert isinstance(result, AnalysisResult)

    def test_run_populates_all_fields(self):
        """run() 填充 AnalysisResult 所有字段。"""
        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)
        assert len(result.bars) == 60
        assert result.indicators is not None
        assert isinstance(result.reversal_points, list)
        assert isinstance(result.segments, list)
        assert isinstance(result.envelopes, list)
        assert isinstance(result.patterns, list)
        assert isinstance(result.signals, list)

    def test_run_indicators_aligned_with_bars(self):
        """指标数组长度与 K 线数量一致。"""
        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)
        n = len(result.bars)
        assert len(result.indicators.atr_14) == n
        assert len(result.indicators.ema_144) == n
        assert len(result.indicators.ema_169) == n

    def test_run_populates_vegas_multi(self):
        """run() 注入 vegas_multi（4 组倍数参数 Vegas 通道聚合）。"""
        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)
        assert result.indicators.vegas_multi is not None
        variants = result.indicators.vegas_multi.variants
        assert set(variants.keys()) == {"0.5x", "1x", "2x", "4x"}
        n = len(result.bars)
        for name, vc in variants.items():
            assert len(vc.upper) == n, f"{name} upper 长度不对"
            assert len(vc.middle) == n
            assert len(vc.lower) == n

    def test_run_empty_bars_returns_empty_result(self):
        """空 K 线序列返回空 AnalysisResult。"""
        pipeline = _build_pipeline([])
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, tzinfo=timezone.utc)
        result = pipeline.run("TEST", Timeframe.H1, start, end)
        assert len(result.bars) == 0
        assert result.patterns == []
        assert result.signals == []


# ---------------------------------------------------------------------------
# AnalysisPipeline.run_incremental 测试
# ---------------------------------------------------------------------------


class TestPipelineRunIncremental:
    def test_run_incremental_returns_analysis_result(self):
        """run_incremental() 返回 AnalysisResult。"""
        bars = _make_synthetic_bars(30)
        pipeline = _build_pipeline(bars[:29])
        # 先 run 一次初始化
        start = bars[0].timestamp
        end = bars[28].timestamp + timedelta(hours=1)
        pipeline.run("TEST", Timeframe.H1, start, end)
        # 增量添加第 30 根
        result = pipeline.run_incremental(bars[29])
        assert isinstance(result, AnalysisResult)
        assert len(result.bars) == 30

    def test_incremental_extends_bars(self):
        """增量模式扩展 K 线序列。"""
        bars = _make_synthetic_bars(31)
        pipeline = _build_pipeline(bars[:30])
        start = bars[0].timestamp
        end = bars[29].timestamp + timedelta(hours=1)
        result1 = pipeline.run("TEST", Timeframe.H1, start, end)
        assert len(result1.bars) == 30
        # 增量添加
        result2 = pipeline.run_incremental(bars[30])
        assert len(result2.bars) == 31

    def test_incremental_equivalence(self):
        """增量等价性：run(N bars) 与 run(N-1 bars) + incremental(bar N) 产出等价 signals。"""
        bars = _make_synthetic_bars(60)
        # 全量运行 60 根
        pipeline_full = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result_full = pipeline_full.run("TEST", Timeframe.H1, start, end)

        # 增量运行：先 59 根，再增量添加第 60 根
        pipeline_inc = _build_pipeline(bars[:59])
        start59 = bars[0].timestamp
        end59 = bars[58].timestamp + timedelta(hours=1)
        pipeline_inc.run("TEST", Timeframe.H1, start59, end59)
        result_inc = pipeline_inc.run_incremental(bars[59])

        # signals 数量应一致（等价性）
        assert len(result_full.signals) == len(result_inc.signals)
        # bars 数量一致
        assert len(result_full.bars) == len(result_inc.bars) == 60


class TestRunIncrementalLookaheadGuard:
    """P0-3: run_incremental 应拒绝未收盘 K 线（look-ahead 防护）。

    未收盘 K 线的收盘价会随行情变化，包含未来数据。
    若允许进入分析链路，会导致信号 look-ahead bias。
    """

    def test_rejects_unclosed_bar(self):
        """is_closed=False 的 K 线应被拒绝。"""
        from kline_analysis.exceptions import DataValidationError

        bars = _make_synthetic_bars(30)
        pipeline = _build_pipeline(bars[:29])
        start = bars[0].timestamp
        end = bars[28].timestamp + timedelta(hours=1)
        pipeline.run("TEST", Timeframe.H1, start, end)

        # 构造未收盘 K 线
        unclosed_bar = Bar(
            timestamp=bars[29].timestamp,
            open=bars[29].open,
            high=bars[29].high,
            low=bars[29].low,
            close=bars[29].close,
            volume=bars[29].volume,
            is_closed=False,
        )
        with pytest.raises(DataValidationError, match="closed|收盘"):
            pipeline.run_incremental(unclosed_bar)

    def test_accepts_closed_bar(self):
        """is_closed=True 的 K 线应被接受（默认值也是 True）。"""
        bars = _make_synthetic_bars(30)
        pipeline = _build_pipeline(bars[:29])
        start = bars[0].timestamp
        end = bars[28].timestamp + timedelta(hours=1)
        pipeline.run("TEST", Timeframe.H1, start, end)

        # 显式传 is_closed=True
        closed_bar = Bar(
            timestamp=bars[29].timestamp,
            open=bars[29].open,
            high=bars[29].high,
            low=bars[29].low,
            close=bars[29].close,
            volume=bars[29].volume,
            is_closed=True,
        )
        result = pipeline.run_incremental(closed_bar)
        assert len(result.bars) == 30

    def test_accepts_default_closed_bar(self):
        """不传 is_closed（默认 True）的 K 线应被接受（向后兼容）。"""
        bars = _make_synthetic_bars(30)
        pipeline = _build_pipeline(bars[:29])
        start = bars[0].timestamp
        end = bars[28].timestamp + timedelta(hours=1)
        pipeline.run("TEST", Timeframe.H1, start, end)

        # 不传 is_closed（默认 True），向后兼容
        result = pipeline.run_incremental(bars[29])
        assert len(result.bars) == 30


# ---------------------------------------------------------------------------
# 实时模式测试
# ---------------------------------------------------------------------------


class TestRealtimeMode:
    def test_realtime_pipeline_runs(self):
        """实时模式 pipeline 可运行。"""
        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars, is_realtime=True)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)
        assert isinstance(result, AnalysisResult)

    def test_realtime_filters_tentative_signals(self):
        """has_tentative_points=True 的形态不产生信号（无条件过滤）。"""
        bars = _make_synthetic_bars(60)
        pipeline = _build_pipeline(bars, is_realtime=True)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)

        # 收集 tentative 与非 tentative 形态类型
        tentative_types = {
            p.type for p in result.patterns if p.has_tentative_points
        }
        non_tentative_types = {
            p.type for p in result.patterns if not p.has_tentative_points
        }

        # 实时模式下，SignalGenerator 过滤 has_tentative_points=True 的形态，
        # 因此每个信号的 pattern_type 必须存在对应的非 tentative 形态实例。
        for signal in result.signals:
            assert signal.decision_timestamp is not None
            assert signal.data_available_until is not None
            if signal.pattern_type:
                assert signal.pattern_type in non_tentative_types, (
                    f"Signal {signal.signal_id} has pattern_type="
                    f"{signal.pattern_type} but no non-tentative pattern "
                    f"of this type exists; tentative-only types: "
                    f"{tentative_types}"
                )
