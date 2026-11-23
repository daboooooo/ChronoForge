"""分析引擎端到端集成 smoke 测试。

依据 analysis-engine plan §9.1.5 / Task 23 验收标准：

- 构造 200 根合成 K 线，串行运行 ``indicators → structure → patterns → signals → analyzer``，
  断言最终输出 ``AnalysisResult``。
- 链路可运行，无循环导入。
- 输出 ``Signal`` 的 ``signal_id`` 唯一。
- 实时模式下 ``has_tentative_points=True`` 的形态不产生信号。
- ``AnalysisPipeline.run`` 与 ``run_incremental`` 在相同数据上产出等价的 ``signals``
  （增量等价性）。

本测试不验证单个模块的正确性（由各模块单元测试覆盖），仅验证端到端链路可运行
且关键不变量成立。
"""

from __future__ import annotations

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
# 内存数据源
# ---------------------------------------------------------------------------


class _InMemoryDataSource:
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
        filtered = [b for b in self._bars if start <= b.timestamp < end]
        return BarArray.from_bars(filtered)

    def list_symbols(self, market: Market) -> list[str]:
        return ["TEST"]

    def fetch_corporate_actions(
        self, symbol: str, start: datetime, end: datetime
    ) -> list:
        return []


# ---------------------------------------------------------------------------
# 合成 K 线：构造包含足够波动以触发 ZigZag 反转点与形态的 200 根序列
# ---------------------------------------------------------------------------


def _make_synthetic_bars(
    n: int = 200,
    base_price: float = 100.0,
    symbol: str = "TEST",
) -> list[Bar]:
    """构造 n 根合成 K 线。

    使用正弦波 + 趋势成分模拟价格运动，确保：
    - 产生足够的 ZigZag 反转点（order=5/9/13 均能识别）
    - 反转点之间存在段（Segment）与可能的包络线（Envelope）
    - 部分区间可能触发形态识别与突破确认
    """
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        # 正弦波（周期 20，振幅 8）+ 缓慢趋势
        osc = 8.0 * ((i % 20) - 10) / 10.0  # -8 到 +8 的三角波
        trend = 0.05 * i  # 缓慢上行趋势
        close = base_price + osc + trend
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
# Pipeline 工厂
# ---------------------------------------------------------------------------


def _build_pipeline(
    bars: list[Bar],
    is_realtime: bool = False,
) -> AnalysisPipeline:
    """用默认依赖构造 AnalysisPipeline。"""
    market_profile = MarketProfile.for_market(Market.CRYPTO)

    atr = ATR(period=14, multiplier=1.2)
    ema_144 = EMA(period=144)
    ema_169 = EMA(period=169)
    vegas = VegasChannel(fast_ema=ema_144, slow_ema=ema_169)

    scanner = ZigZagScanner(is_realtime=is_realtime)
    segment_builder = SegmentBuilder()
    envelope_fitter = EnvelopeFitter()

    pattern_registry = create_default_registry()
    dispatcher = ZigZagDispatcher(scanner, pattern_registry)

    confirmator = BreakoutConfirmator()
    combiner = SignalCombiner()
    signal_generator = SignalGenerator(
        confirmator=confirmator,
        combiner=combiner,
    )

    config = PatternConfig.realtime() if is_realtime else PatternConfig.historical()

    return AnalysisPipeline(
        marketdata=_InMemoryDataSource(bars),
        atr=atr,
        ema_144=ema_144,
        ema_169=ema_169,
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
# 测试用例
# ---------------------------------------------------------------------------


class TestEndToEndSmoke:
    """端到端 smoke 测试：验证完整分析链路可运行。"""

    def test_pipeline_run_returns_analysis_result(self):
        """200 根 K 线全量分析返回 AnalysisResult。"""
        bars = _make_synthetic_bars(200)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)

        assert isinstance(result, AnalysisResult)
        assert len(result.bars) == 200

    def test_all_pipeline_stages_populated(self):
        """AnalysisResult 所有字段被填充（非空）。"""
        bars = _make_synthetic_bars(200)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)

        # 指标
        assert result.indicators is not None
        n = len(result.bars)
        assert len(result.indicators.atr_14) == n
        assert len(result.indicators.atr_14_raw) == n
        assert len(result.indicators.ema_144) == n
        assert len(result.indicators.ema_169) == n

        # 结构：200 根含波动的 K 线应产生反转点
        assert isinstance(result.reversal_points, list)
        assert len(result.reversal_points) > 0
        assert isinstance(result.segments, list)
        # 段数 = 反转点数 - 1（若反转点 >= 2）
        if len(result.reversal_points) >= 2:
            assert len(result.segments) == len(result.reversal_points) - 1
        assert isinstance(result.envelopes, list)

        # 形态与信号：允许为空（合成数据未必触发），但必须是 list
        assert isinstance(result.patterns, list)
        assert isinstance(result.signals, list)

    def test_indicators_aligned_with_bars(self):
        """指标数组长度严格等于 K 线数量。"""
        bars = _make_synthetic_bars(200)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)

        n = len(result.bars)
        assert len(result.indicators.atr_14) == n
        assert len(result.indicators.atr_14_raw) == n
        assert len(result.indicators.ema_144) == n
        assert len(result.indicators.ema_169) == n

    def test_signal_ids_unique(self):
        """输出 Signal 的 signal_id 唯一。"""
        bars = _make_synthetic_bars(200)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)

        if not result.signals:
            pytest.skip("合成数据未产生信号，跳过 ID 唯一性检查")

        ids = [s.signal_id for s in result.signals]
        assert len(ids) == len(set(ids)), f"signal_id 重复: {ids}"

    def test_signal_audit_fields_present(self):
        """Signal 携带 Look-ahead 防护审计字段。"""
        bars = _make_synthetic_bars(200)
        pipeline = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)

        for signal in result.signals:
            assert signal.decision_timestamp is not None
            assert signal.data_available_until is not None


class TestIncrementalEquivalence:
    """增量等价性：run(N) 与 run(N-1) + incremental(bar N) 产出等价 signals。"""

    def test_incremental_equivalence_200_bars(self):
        """200 根 K 线：全量与增量产出等价 signals（数量 + 内容）。"""
        bars = _make_synthetic_bars(200)

        # 全量运行 200 根
        pipeline_full = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result_full = pipeline_full.run("TEST", Timeframe.H1, start, end)

        # 增量运行：先 199 根，再增量添加第 200 根
        pipeline_inc = _build_pipeline(bars[:199])
        start199 = bars[0].timestamp
        end199 = bars[198].timestamp + timedelta(hours=1)
        pipeline_inc.run("TEST", Timeframe.H1, start199, end199)
        result_inc = pipeline_inc.run_incremental(bars[199])

        # bars 数量一致
        assert len(result_full.bars) == len(result_inc.bars) == 200

        # signals 数量一致
        assert len(result_full.signals) == len(result_inc.signals)

        # signals 内容一致：按 signal_id 排序后逐字段对比
        full_sigs = sorted(result_full.signals, key=lambda s: s.signal_id)
        inc_sigs = sorted(result_inc.signals, key=lambda s: s.signal_id)
        for fs, is_ in zip(full_sigs, inc_sigs, strict=True):
            assert fs.signal_id == is_.signal_id, (
                f"signal_id 不匹配: full={fs.signal_id} inc={is_.signal_id}"
            )
            assert fs.direction == is_.direction
            assert fs.entry_price == pytest.approx(is_.entry_price, rel=1e-9)
            assert fs.score == pytest.approx(is_.score, rel=1e-9)
            assert fs.pattern_type == is_.pattern_type
            assert fs.index == is_.index

        # patterns 数量一致 + 内容对比（按 type+end_index）
        assert len(result_full.patterns) == len(result_inc.patterns)
        full_pats = sorted(
            result_full.patterns,
            key=lambda p: (p.type, p.end_index, p.start_index),
        )
        inc_pats = sorted(
            result_inc.patterns,
            key=lambda p: (p.type, p.end_index, p.start_index),
        )
        for fp, ip in zip(full_pats, inc_pats, strict=True):
            assert fp.type == ip.type
            assert fp.end_index == ip.end_index
            assert fp.start_index == ip.start_index
            assert fp.total_score == pytest.approx(ip.total_score, rel=1e-9)

        # reversal_points 数量一致 + pole 值对比
        assert len(result_full.reversal_points) == len(result_inc.reversal_points)
        for fr, ir in zip(
            result_full.reversal_points, result_inc.reversal_points, strict=True
        ):
            assert fr.index == ir.index
            assert fr.pole == pytest.approx(ir.pole, rel=1e-9)
            assert fr.pole_type == ir.pole_type

    def test_incremental_multiple_steps(self):
        """多步增量：run(190) + 10 次 incremental 等价于 run(200)。"""
        bars = _make_synthetic_bars(200)

        # 全量运行 200 根
        pipeline_full = _build_pipeline(bars)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result_full = pipeline_full.run("TEST", Timeframe.H1, start, end)

        # 增量运行：先 190 根，再逐根添加 10 根
        pipeline_inc = _build_pipeline(bars[:190])
        start190 = bars[0].timestamp
        end190 = bars[189].timestamp + timedelta(hours=1)
        pipeline_inc.run("TEST", Timeframe.H1, start190, end190)

        for i in range(190, 200):
            pipeline_inc.run_incremental(bars[i])

        result_inc = pipeline_inc._last_result

        # bars 数量一致
        assert len(result_full.bars) == len(result_inc.bars) == 200
        # signals 数量一致
        assert len(result_full.signals) == len(result_inc.signals)

        # signals 内容一致：按 signal_id 集合对比
        full_ids = {s.signal_id for s in result_full.signals}
        inc_ids = {s.signal_id for s in result_inc.signals}
        assert full_ids == inc_ids, (
            f"signal_id 集合不一致: full-only={full_ids - inc_ids}, "
            f"inc-only={inc_ids - full_ids}"
        )


class TestRealtimeMode:
    """实时模式 Look-ahead 防护测试。"""

    def test_realtime_pipeline_runs(self):
        """实时模式 pipeline 可运行 200 根 K 线。"""
        bars = _make_synthetic_bars(200)
        pipeline = _build_pipeline(bars, is_realtime=True)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result = pipeline.run("TEST", Timeframe.H1, start, end)

        assert isinstance(result, AnalysisResult)
        assert len(result.bars) == 200

    def test_realtime_filters_tentative_patterns(self):
        """实时模式下 has_tentative_points=True 的形态不产生信号。

        SignalGenerator 在实时模式下会跳过含 TENTATIVE 反转点的形态，
        因此 result.signals 中不应存在来自 tentative 形态的信号。

        验证：
        1. 实时模式 signals 数 <= 历史模式 signals 数
        2. 实时模式所有信号对应的形态 has_tentative_points=False
        """
        bars = _make_synthetic_bars(200)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)

        # 历史模式：不过滤 TENTATIVE
        pipeline_hist = _build_pipeline(bars, is_realtime=False)
        result_hist = pipeline_hist.run("TEST", Timeframe.H1, start, end)

        # 实时模式：过滤 TENTATIVE
        pipeline_rt = _build_pipeline(bars, is_realtime=True)
        result_rt = pipeline_rt.run("TEST", Timeframe.H1, start, end)

        # 实时模式产生的信号都应携带审计字段
        for signal in result_rt.signals:
            assert signal.decision_timestamp is not None
            assert signal.data_available_until is not None

        # 实时模式 signals 数 <= 历史模式 signals 数
        assert len(result_rt.signals) <= len(result_hist.signals), (
            f"实时模式 signals({len(result_rt.signals)}) 应 <= 历史模式({len(result_hist.signals)})"
        )

        # 实时模式所有信号对应的形态不应含 TENTATIVE 点
        for sig in result_rt.signals:
            matching = [
                p for p in result_rt.patterns
                if p.type == sig.pattern_type
                and p.end_index == sig.index - 1
            ]
            if matching:
                assert all(
                    not p.has_tentative_points for p in matching
                ), (
                    f"信号 {sig.signal_id} 对应形态含 TENTATIVE 点，"
                    f"不应在实时模式产生信号"
                )

    def test_realtime_vs_historical_signals_consistent(self):
        """实时模式 signals 数不超过历史模式。

        历史模式扫描末段 effective_order 根并标记 CONFIRMED，
        实时模式标记 TENTATIVE 并过滤含 TENTATIVE 点的形态。
        两模式的 envelope 集合可能不同（历史模式更多），
        导致 dispatcher 去重后 pattern 集合不完全一致，
        但实时模式 signals 数应 <= 历史模式。
        """
        bars = _make_synthetic_bars(200)

        # 历史模式
        pipeline_hist = _build_pipeline(bars, is_realtime=False)
        start = bars[0].timestamp
        end = bars[-1].timestamp + timedelta(hours=1)
        result_hist = pipeline_hist.run("TEST", Timeframe.H1, start, end)

        # 实时模式
        pipeline_rt = _build_pipeline(bars, is_realtime=True)
        result_rt = pipeline_rt.run("TEST", Timeframe.H1, start, end)

        # 实时模式 signals 数 <= 历史模式 signals 数
        assert len(result_rt.signals) <= len(result_hist.signals), (
            f"实时模式 signals({len(result_rt.signals)}) 应 <= 历史模式({len(result_hist.signals)})"
        )


class TestNoCircularImport:
    """链路可运行，无循环导入（由 test_no_circular_imports.py 单独覆盖，此处仅验证端到端可运行）。"""

    def test_full_chain_imports_clean(self):
        """导入完整链路所需模块无循环导入错误。"""
        # 导入所有链路依赖的模块
        from kline_analysis.analyzer.cli import create_default_pipeline
        from kline_analysis.analyzer.pipeline import AnalysisPipeline
        from kline_analysis.analyzer.result import AnalysisResult
        from kline_analysis.indicators.atr import ATR
        from kline_analysis.indicators.base import IndicatorBundle
        from kline_analysis.indicators.ema import EMA
        from kline_analysis.indicators.vegas import VegasChannel
        from kline_analysis.marketdata.bar_array import BarArray
        from kline_analysis.marketdata.market_profile import MarketProfile
        from kline_analysis.marketdata.models import Bar, Market, Timeframe
        from kline_analysis.patterns.context import PatternConfig, RecognitionContext
        from kline_analysis.patterns.dispatcher import ZigZagDispatcher
        from kline_analysis.patterns.models import Pattern
        from kline_analysis.patterns.registry import create_default_registry
        from kline_analysis.signals.breakout import BreakoutConfirmator
        from kline_analysis.signals.combiner import SignalCombiner
        from kline_analysis.signals.generator import SignalGenerator
        from kline_analysis.signals.models import Signal
        from kline_analysis.structure.envelope import EnvelopeFitter
        from kline_analysis.structure.scanner import ZigZagScanner
        from kline_analysis.structure.segment import SegmentBuilder

        # 引用一下避免未使用告警
        assert AnalysisPipeline is not None
        assert AnalysisResult is not None
        assert create_default_pipeline is not None
        assert ATR is not None
        assert EMA is not None
        assert VegasChannel is not None
        assert IndicatorBundle is not None
        assert BarArray is not None
        assert MarketProfile is not None
        assert Bar is not None
        assert Market is not None
        assert Timeframe is not None
        assert PatternConfig is not None
        assert RecognitionContext is not None
        assert ZigZagDispatcher is not None
        assert Pattern is not None
        assert create_default_registry is not None
        assert BreakoutConfirmator is not None
        assert SignalCombiner is not None
        assert SignalGenerator is not None
        assert Signal is not None
        assert EnvelopeFitter is not None
        assert ZigZagScanner is not None
        assert SegmentBuilder is not None
