"""结构层 Protocol 定义。

依据 architecture.md §6.2 依赖注入原则，``ZigZagDispatcher`` 与
``AnalysisPipeline`` 的依赖参数应使用 Protocol 类型而非具体类，
便于测试替身与未来扩展。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from ..marketdata.bar_array import BarArray
    from .models import Envelope, ReversalPoint, Segment, TrendLine


class ZigZagScannerProtocol(Protocol):
    """ZigZag 反转点扫描器接口（``ZigZagScanner`` 实现）。"""

    is_realtime: bool

    def scan(self, bars: BarArray, order: int) -> list[ReversalPoint]:
        """扫描 ZigZag 反转点。

        Args:
            bars: K 线数组。
            order: 窗口大小，极点需在左右各 ``order`` 根内为极值。必须 >= 1。

        Returns:
            交替的峰谷反转点列表（按 index 升序）。
        """
        ...


class SegmentBuilderProtocol(Protocol):
    """价格段构建器接口（``SegmentBuilder`` 实现）。"""

    def build(
        self,
        points: list[ReversalPoint],
        bars: BarArray | None = None,
    ) -> list[Segment]:
        """构建价格段。

        Args:
            points: 按 index 升序排列的反转点列表。
            bars: K 线数组（可选，用于计算段内量能）。

        Returns:
            ``len(points) - 1`` 个 Segment。不足 2 个点返回空列表。
        """
        ...


class EnvelopeFitterProtocol(Protocol):
    """包络线拟合器接口（``EnvelopeFitter`` 实现）。"""

    def fit(
        self,
        points: list[ReversalPoint],
        min_points: int = 3,
    ) -> list[Envelope]:
        """拟合包络线（ZigZag Pivot Wick Envelope，docs/00 规范）。

        Args:
            points: 反转点列表（含 TENTATIVE，由调用方决定过滤策略）。
            min_points: 最少接触点数（含两个锚点），低于 2 时按 2 处理。

        Returns:
            包络线列表（按突破事件自动分段，peak / valley 分组内各自
            按 start index 升序）。
        """
        ...


class TrendLineBuilderProtocol(Protocol):
    """趋势线构建器接口（``TrendLineBuilder`` 实现）。"""

    def build(
        self,
        points: list[ReversalPoint],
        min_points: int = 6,
    ) -> list[TrendLine]:
        """构建道氏理论趋势线段。

        语义：上升趋势 = 从某个 low 开始后续一直是 HH/HL 直到 LH 出现；
        下降趋势 = 从某个 high 开始后续一直是 LH/LL 直到 HL 出现。
        趋势链完全分割序列，相邻线段共享转折端点。

        Args:
            points: 反转点列表（按 index 升序）。实时模式下应传入已过滤
                ``TENTATIVE`` 的点（look-ahead 防护）。
            min_points: 趋势线段区间内应包含的最少反转点数（含两端锚点）。

        Returns:
            趋势线段列表，按 ``(start_point.index, end_point.index)`` 升序。
        """
        ...
