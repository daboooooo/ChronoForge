"""信号组合器。

依据 architecture.md §4.5 与 analysis-engine plan §5.5 / Task 19。

组合公式（概率并集模型）::

    S_combined = 1 − Π(1 − S_i)

其中 ``S_i`` 为各信号归一化分数（[0, 1]）。``Signal.score`` 为 0-100 分制，
组合时先归一化到 [0, 1]，计算后再映射回 [0, 100]。

语义：
- 多个独立信号同方向出现时，组合置信度高于任何单一信号
- 一个 100 分信号即可让组合分数达到 100（满分传染）
- 两个 50 分信号组合得 75 分（独立证据叠加）

调用约定：
- ``combine``：输入需为同方向信号（调用方负责分组）
- ``combine_by_direction``：自动按方向分组后分别组合
"""

from __future__ import annotations

from collections import defaultdict

from ..utils import clamp01
from .models import CombinedSignal, Signal, SignalDirection
from .protocols import SignalCombinerProtocol


class SignalCombiner(SignalCombinerProtocol):
    """同方向信号组合器。

    使用 ``S_combined = 1 − Π(1 − S_i)`` 公式组合多个同方向信号的分数。
    输入信号需归一化到 [0, 1]（内部自动从 0-100 分制转换）。
    """

    def combine(self, signals: list[Signal]) -> CombinedSignal:
        """组合同方向信号。

        Args:
            signals: 同方向信号列表（调用方负责分组）。空列表返回 0 分。

        Returns:
            ``CombinedSignal``：组合后的信号，方向取自首个输入信号。
        """
        if not signals:
            return CombinedSignal(
                direction=SignalDirection.NEUTRAL,
                score=0.0,
                source_signals=(),
            )

        # 归一化到 [0, 1] 并按概率并集公式组合
        product = 1.0
        for sig in signals:
            normalized = clamp01(sig.score / 100.0)
            product *= (1.0 - normalized)
        combined_normalized = 1.0 - product
        # 映射回 [0, 100] 并截断
        combined_score = min(100.0, combined_normalized * 100.0)

        return CombinedSignal(
            direction=signals[0].direction,
            score=combined_score,
            source_signals=tuple(signals),
        )

    def combine_by_direction(
        self, signals: list[Signal]
    ) -> list[CombinedSignal]:
        """按方向分组后分别组合。

        Args:
            signals: 混合方向的信号列表。

        Returns:
            各方向的 ``CombinedSignal`` 列表（无信号的方向不输出）。
        """
        groups: dict[SignalDirection, list[Signal]] = defaultdict(list)
        for sig in signals:
            groups[sig.direction].append(sig)

        results: list[CombinedSignal] = []
        for direction in (SignalDirection.LONG, SignalDirection.SHORT, SignalDirection.NEUTRAL):
            group = groups.get(direction)
            if group:
                results.append(self.combine(group))
        return results
