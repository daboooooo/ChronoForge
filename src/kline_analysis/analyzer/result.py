"""AnalysisResult：分析流水线不可变快照。

依据 architecture.md §4.6 与 analysis-engine plan §5.6 / Task 21。

``AnalysisResult`` 为 frozen dataclass，包含一次分析的全部中间产物与最终结论，
供 CLI / SDK 消费。字段不可变，避免下游误改。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..marketdata.bar_array import BarArray
    from ..marketdata.models import Timeframe
    from ..patterns.models import Pattern
    from ..signals.models import Signal, SignalDirection
    from ..signals.resonance import MultiTFAnalysisInput
    from ..structure.models import Envelope, ReversalPoint, Segment


@dataclass(frozen=True)
class AnalysisResult:
    """分析流水线不可变快照。

    包含从 K 线数据到最终信号的全部中间产物：

    - ``bars``：输入 K 线序列（经包含处理后的 merged_bars）
    - ``indicators``：指标包（ATR / EMA / Vegas）
    - ``reversal_points``：ZigZag 反转点（order=5，最细粒度）
    - ``segments``：反转点之间的段
    - ``envelopes``：包络线拟合结果
    - ``patterns``：识别到的形态列表
    - ``signals``：最终产出的信号列表

    所有字段为不可变，``patterns`` / ``signals`` / ``reversal_points`` 等列表
    在构造时不应被调用方修改（如需修改请创建新实例）。
    """

    bars: BarArray
    indicators: IndicatorBundle | None
    reversal_points: list[ReversalPoint]
    segments: list[Segment]
    envelopes: list[Envelope]
    patterns: list[Pattern]
    signals: list[Signal]

    @property
    def dominant_direction(self) -> SignalDirection:
        """按信号数量聚合的主导方向（多数票，平票取 NEUTRAL）。

        用于多周期共振检测（``MultiTimeframeResonance``）中各周期方向提取：
        - LONG 信号多于 SHORT → ``LONG``
        - SHORT 信号多于 LONG → ``SHORT``
        - 数量相等或无信号 → ``NEUTRAL``
        """
        from collections import Counter

        from ..signals.models import SignalDirection

        if not self.signals:
            return SignalDirection.NEUTRAL
        counts = Counter(s.direction for s in self.signals)
        long_n = counts.get(SignalDirection.LONG, 0)
        short_n = counts.get(SignalDirection.SHORT, 0)
        if long_n > short_n:
            return SignalDirection.LONG
        if short_n > long_n:
            return SignalDirection.SHORT
        return SignalDirection.NEUTRAL

    def to_multi_tf_input(self, timeframe: Timeframe) -> MultiTFAnalysisInput:
        """转换为多周期共振输入。

        避免 ``signals`` 反向依赖 ``analyzer.AnalysisResult``（§6.4 依赖方向单向）。
        由 analyzer 层调用此方法提取周期方向与信号后传入 ``MultiTimeframeResonance``。

        Args:
            timeframe: 该结果对应的 K 线周期。

        Returns:
            ``MultiTFAnalysisInput``：含周期、主导方向与信号元组。
        """
        from ..signals.resonance import MultiTFAnalysisInput

        return MultiTFAnalysisInput(
            timeframe=timeframe,
            dominant_direction=self.dominant_direction,
            signals=tuple(self.signals),
        )
