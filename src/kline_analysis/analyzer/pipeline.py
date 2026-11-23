"""AnalysisPipeline：分析流水线编排入口。

依据 architecture.md §4.6 / §5 / §6.4 与 analysis-engine plan §5.6 / Task 21。

编排顺序固定单向无环（§6.4）::

    marketdata → indicators → structure → patterns → signals → AnalysisResult

支持两种调用模式：
- ``run(symbol, timeframe, start, end)``：全量分析，从数据源拉取 K 线后串行执行
- ``run_incremental(bar)``：增量分析，追加新闭合 K 线后重新执行全链路

Phase 1 增量模式采用"追加 + 重跑"策略（正确但非最优），
Phase 2 可优化为仅重算受影响区间的指标与形态。
"""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from ..indicators.base import Indicator, IndicatorBundle
from ..patterns.context import PatternConfig, RecognitionContext
from ..signals.protocols import SignalGeneratorProtocol
from ..structure.protocols import (
    EnvelopeFitterProtocol,
    SegmentBuilderProtocol,
    ZigZagScannerProtocol,
)

if TYPE_CHECKING:
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile
    from ..marketdata.models import Bar, Timeframe
    from ..marketdata.source import DataSource
    from ..patterns.dispatcher import ZigZagDispatcher
    from .result import AnalysisResult


# 默认 ZigZag order（用于 AnalysisResult 中的 reversal_points/segments/envelopes）
DEFAULT_ORDER = 5


class AnalysisPipeline:
    """分析流水线编排入口。

    编排顺序固定：``marketdata → indicators → structure → patterns → signals``，
    单向无环依赖（§6.4）。

    通过构造函数注入所有依赖，禁止全局状态。每个 pipeline 实例维护自己的
    内部状态（当前 K 线序列），互不影响。

    Args:
        marketdata: 数据源（实现 ``DataSource`` Protocol）。
        atr: ATR 指标计算器。
        ema_144: EMA(144) 指标计算器。
        ema_169: EMA(169) 指标计算器。
        vegas: Vegas 通道指标计算器。
        scanner: ZigZag 反转点扫描器。
        segment_builder: 段构建器。
        envelope_fitter: 包络线拟合器。
        dispatcher: ZigZag 形态调度器。
        signal_generator: 信号生成器。
        market_profile: 市场画像。
        config: 形态识别配置（历史/实时）。
        vegas_multi: 4 组倍数参数 Vegas 通道聚合计算器（UI 4 色绘制用）。
            ``None`` 时内部新建默认 ``MultiVegasChannel()``。
    """

    def __init__(
        self,
        marketdata: DataSource,
        atr: Indicator,
        ema_144: Indicator,
        ema_169: Indicator,
        vegas: Indicator,
        scanner: ZigZagScannerProtocol,
        segment_builder: SegmentBuilderProtocol,
        envelope_fitter: EnvelopeFitterProtocol,
        dispatcher: ZigZagDispatcher,
        signal_generator: SignalGeneratorProtocol,
        market_profile: MarketProfile,
        config: PatternConfig,
        vegas_multi: Indicator | None = None,
    ) -> None:
        # is_realtime 一致性校验：scanner 与 config 必须使用相同模式。
        # scanner.is_realtime 决定末段 order 根内极点的 TENTATIVE 标记，
        # config.is_realtime 决定识别窗口参数集。两者不一致会导致
        # TENTATIVE 标记与窗口参数错配（look-ahead 防护与参数集不匹配）。
        if scanner.is_realtime != config.is_realtime:
            from ..exceptions import ConfigError

            raise ConfigError(
                f"scanner.is_realtime ({scanner.is_realtime}) 与 "
                f"config.is_realtime ({config.is_realtime}) 不一致，"
                f"两者必须同源设置（实时/历史模式切换需同步）"
            )

        self._marketdata = marketdata
        self._atr = atr
        self._ema_144 = ema_144
        self._ema_169 = ema_169
        self._vegas = vegas
        # vegas_multi 默认 None 时内部新建，避免破坏现有调用方；
        # cli.py 工厂显式注入保持接口统一。
        if vegas_multi is not None:
            self._vegas_multi = vegas_multi
        else:
            from ..indicators.vegas import MultiVegasChannel

            self._vegas_multi = MultiVegasChannel()
        self._scanner = scanner
        self._segment_builder = segment_builder
        self._envelope_fitter = envelope_fitter
        self._dispatcher = dispatcher
        self._signal_generator = signal_generator
        self._market_profile = market_profile
        self._config = config

        # 内部状态
        self._bars: BarArray | None = None
        self._last_result: AnalysisResult | None = None

    # ------------------------------------------------------------------
    # 只读属性（供 CLI 编排 ReplayEngine 等场景复用已配置的依赖）
    # ------------------------------------------------------------------

    @property
    def scanner(self) -> ZigZagScannerProtocol:
        """ZigZag 反转点扫描器。"""
        return self._scanner

    @property
    def dispatcher(self) -> ZigZagDispatcher:
        """ZigZag 形态调度器。"""
        return self._dispatcher

    @property
    def config(self) -> PatternConfig:
        """形态识别配置。"""
        return self._config

    @property
    def market_profile(self) -> MarketProfile:
        """市场画像。"""
        return self._market_profile

    @property
    def bars(self) -> BarArray | None:
        """当前已加载的 K 线序列（``run`` 后非空）。"""
        return self._bars

    def run(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> AnalysisResult:
        """全量分析：拉取数据 → 指标 → 结构 → 形态 → 信号 → 返回快照。

        Args:
            symbol: 标的符号（如 ``"BTCUSDT"``）。
            timeframe: K 线周期。
            start: 起始时间（UTC，含）。
            end: 结束时间（UTC，不含）。

        Returns:
            ``AnalysisResult``：包含全部中间产物与最终信号的不可变快照。
        """
        bars = self._marketdata.fetch_bars(symbol, timeframe, start, end)
        self._bars = bars
        self._last_result = self._analyze(bars)
        return self._last_result

    def run_incremental(self, bar: Bar) -> AnalysisResult:
        """增量分析：追加新闭合 K 线后重新执行全链路。

        Phase 1 采用"追加 + 重跑"策略：将新 K 线追加到内部 ``BarArray``，
        然后重新执行完整的 ``indicators → structure → patterns → signals`` 链路。
        这保证了增量结果与全量结果的等价性（Task 23 验收标准）。

        Args:
            bar: 新闭合的 K 线（``is_closed=True``）。

        Returns:
            最新 ``AnalysisResult``。

        Raises:
            AnalyzerError: 未先调用 ``run`` 初始化。
            DataValidationError: 传入未收盘 K 线（``is_closed=False``）。
        """
        if self._bars is None:
            from ..exceptions import AnalyzerError

            raise AnalyzerError(
                "run_incremental requires prior run() call to initialize state"
            )
        # P0-3: look-ahead 防护——拒绝未收盘 K 线。
        # 未收盘 K 线的收盘价随行情变化，包含未来数据，
        # 进入分析链路会导致信号 look-ahead bias。
        if not bar.is_closed:
            from ..exceptions import DataValidationError

            raise DataValidationError(
                "run_incremental 拒绝未收盘 K 线（is_closed=False），"
                "避免 look-ahead bias"
            )
        self._bars = self._bars.append(bar)
        self._last_result = self._analyze(self._bars)
        return self._last_result

    # -------------------------------------------------------------------
    # 内部方法
    # -------------------------------------------------------------------

    def _analyze(self, bars: BarArray) -> AnalysisResult:
        """执行完整的分析链路：指标 → 结构 → 形态 → 信号。"""
        from .result import AnalysisResult

        n = len(bars)

        # 空数据快速返回
        if n == 0:
            return AnalysisResult(
                bars=bars,
                indicators=None,
                reversal_points=[],
                segments=[],
                envelopes=[],
                patterns=[],
                signals=[],
            )

        # 1. 指标计算
        indicators = self._compute_indicators(bars)

        # 2. 结构提取（用于 AnalysisResult 展示，使用默认 order）
        reversal_points = self._scanner.scan(bars, DEFAULT_ORDER)
        segments = self._segment_builder.build(reversal_points, bars)
        envelopes = self._envelope_fitter.fit(
            reversal_points, min_points=3,
        )

        # 3. 形态识别（dispatcher 内部按 5/9/13 三层 order 调度）
        # M10 优化：步骤 2 已用 DEFAULT_ORDER 扫描并构建结构，
        # 传入 precomputed_order 让 dispatcher 复用该层结果避免重复扫描
        max_index = n - 1
        ctx = RecognitionContext(
            bars=bars,
            reversal_points=reversal_points,
            segments=segments,
            envelopes=envelopes,
            indicators=indicators,
            config=self._config,
            market_profile=self._market_profile,
            max_index=max_index,
        )
        patterns = self._dispatcher.dispatch(
            ctx, precomputed_order=DEFAULT_ORDER
        )

        # 4. 信号生成
        signals = self._signal_generator.generate(
            patterns, indicators, bars, self._market_profile
        )

        return AnalysisResult(
            bars=bars,
            indicators=indicators,
            reversal_points=reversal_points,
            segments=segments,
            envelopes=envelopes,
            patterns=patterns,
            signals=signals,
        )

    def _compute_indicators(self, bars: BarArray) -> IndicatorBundle:
        """计算全部指标并组装为 ``IndicatorBundle``。"""
        # ATR
        atr_result = self._atr.compute(bars)
        atr_14 = atr_result.values
        atr_14_raw = atr_result.metadata.get(
            "atr_raw", atr_14
        )  # fallback: 如果 metadata 没有 atr_raw，用 values

        # EMA
        ema_144 = self._ema_144.compute(bars).values
        ema_169 = self._ema_169.compute(bars).values

        # Vegas
        vegas_result = self._vegas.compute(bars)
        vegas = vegas_result.metadata.get("result")
        if vegas is None:
            # fallback: 构造空的 VegasChannelResult
            from ..indicators.vegas import VegasChannelResult

            n = len(bars)
            import numpy as np

            vegas = VegasChannelResult(
                upper=np.full(n, np.nan),
                middle=np.full(n, np.nan),
                lower=np.full(n, np.nan),
                state=[],
                width=np.full(n, np.nan),
                diff=np.full(n, np.nan),
            )

        # Vegas Multi（4 组倍数参数，UI 4 色绘制用）
        vegas_multi = self._vegas_multi.compute(bars).metadata.get("result")

        return IndicatorBundle(
            atr_14_raw=atr_14_raw,
            atr_14=atr_14,
            ema_144=ema_144,
            ema_169=ema_169,
            vegas=vegas,
            vegas_multi=vegas_multi,
        )
