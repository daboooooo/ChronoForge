"""SegmentBuilder：价格段构建。

依据 architecture.md §4.3 与 analysis-engine plan §5.3 / Task 8。
将相邻反转点连接为带方向与直线参数的 Segment。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .models import ReversalPoint, Segment
from .protocols import SegmentBuilderProtocol

if TYPE_CHECKING:
    from ..marketdata.bar_array import BarArray


class SegmentBuilder(SegmentBuilderProtocol):
    """将相邻反转点连接为 Segment。"""

    def build(
        self,
        points: list[ReversalPoint],
        bars: BarArray | None = None,
    ) -> list[Segment]:
        """构建价格段。

        Args:
            points: 按 index 升序排列的反转点列表。
            bars: K 线数组（可选，用于计算 ``total_volume`` / ``average_volume``）。

        Returns:
            ``len(points) - 1`` 个 Segment。不足 2 个点返回空列表。
        """
        if len(points) < 2:
            return []

        segments: list[Segment] = []
        for i in range(len(points) - 1):
            start = points[i]
            end = points[i + 1]
            dx = end.index - start.index
            if dx == 0:
                continue
            k = (end.pole - start.pole) / dx
            b = start.pole - k * start.index
            direction = "rising" if end.pole > start.pole else "falling"

            # 波动率 = (最高 - 最低) / 最低（§10.3）
            high_pole = max(start.pole, end.pole)
            low_pole = min(start.pole, end.pole)
            volatility = (high_pole - low_pole) / abs(low_pole) if low_pole != 0 else 0.0

            # 段内成交量（需 bars）：统计 [start.index+1, end.index] 共 dx 根 K 线
            # （start.index 所属 K 线归前一段，避免重复计数）
            total_volume = 0.0
            if bars is not None and dx > 0:
                seg_end = min(end.index + 1, len(bars))
                for j in range(start.index + 1, seg_end):
                    total_volume += float(bars[j].volume)
            avg_volume = total_volume / dx if dx > 0 else 0.0

            segments.append(
                Segment(
                    start_point=start,
                    end_point=end,
                    direction=direction,  # type: ignore[arg-type]
                    k=k,
                    b=b,
                    volatility=volatility,
                    index_span=dx,
                    total_volume=total_volume,
                    average_volume=avg_volume,
                )
            )
        return segments
