"""structure 数据模型。

依据 architecture.md §4.3 与 analysis-engine plan §5.3。
``PointStatus.TENTATIVE`` 是 look-ahead 防护核心：实时模式下末段
``effective_order = max(1, order - 1)`` 根 K 线内的极点为待确认状态，
不参与信号（与扫描窗口半径一致）。
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Literal


class PoleType(str, Enum):
    """极点类型（相对前一个同方向极点）。"""

    HH = "HH"  # Higher High
    LH = "LH"  # Lower High
    HL = "HL"  # Higher Low
    LL = "LL"  # Lower Low


class PointStatus(str, Enum):
    """极点确认状态。"""

    CONFIRMED = "confirmed"
    TENTATIVE = "tentative"  # 实时模式 look-ahead 防护核心


@dataclass(frozen=True)
class ReversalPoint:
    """ZigZag 反转点。

    - ``index``：K 线索引。
    - ``timestamp``：K 线时间戳（epoch seconds）。
    - ``pole``：极值价格（peak 取 high，valley 取 low）。
    - ``body``：K 线实体（close 或 open，用于形态破坏判定）。
    - ``pole_type``：相对前一个同方向极点的类型。
    - ``status``：确认状态。
    """

    index: int
    timestamp: float
    pole: float
    body: float
    pole_type: PoleType
    status: PointStatus


@dataclass(frozen=True)
class Segment:
    """连接两个相邻反转点的价格段。

    - ``direction``：``"rising"`` 表示上升段，``"falling"`` 表示下降段。
    - ``k``：斜率 = (end.pole − start.pole) / (end.index − start.index)。
    - ``b``：截距 = start.pole − k × start.index。
    - ``volatility``：波动率 = (最高 − 最低) / 最低（chart_patterns_reference.md §10.3）。
    - ``index_span``：跨越的 K 线数量 = end.index − start.index。
    - ``total_volume``：段内总成交量（需 SegmentBuilder 传入 bars，否则 0.0）。
    - ``average_volume``：段内平均成交量 = total_volume / index_span。
    """

    start_point: ReversalPoint
    end_point: ReversalPoint
    direction: Literal["rising", "falling"]
    k: float
    b: float
    volatility: float = 0.0
    index_span: int = 0
    total_volume: float = 0.0
    average_volume: float = 0.0


@dataclass(frozen=True)
class TrendLine:
    """趋势线段（道氏理论）：基于 zigzag 反转点画出的趋势腿线段。

    依据道氏理论对趋势的定义（chart_patterns_reference.md §一）：

    - 上升趋势（``direction="up"``）：从某个 low 反转点开始，后续一直是
      HH 和 HL，直到 LH 出现；线段从起点 low 连到最后一个 HH（顶）；
    - 下降趋势（``direction="down"``）：从某个 high 反转点开始，后续一直
      是 LH 和 LL，直到 HL 出现；线段从起点 high 连到最后一个 LL（底）；
    - 趋势链完全分割反转点序列：LH 终结上升趋势、HL 终结下降趋势，
      且新趋势的起点 = 前一趋势的终点（无终点则 = 终结点本身），
      相邻线段共享转折端点（顶/底）；
    - 线段区间内应至少包含 6 个反转点（含两端锚点，可经
      ``TrendLineBuilder.build`` 的 ``min_points`` 参数调整）。

    - ``start_point``：腿起点（上升腿为 LL 谷，下降腿为 HH 峰）。
    - ``end_point``：腿终点（上升腿为最后一个 HH 峰，下降腿为最后一个 LL 谷）。
    - ``k`` / ``b``：直线参数 ``y = k × index + b``（由起终点确定）。
    """

    start_point: ReversalPoint
    end_point: ReversalPoint
    direction: Literal["up", "down"]
    k: float
    b: float


@dataclass(frozen=True)
class Envelope:
    """包络线：由同类反转点影线边界确定的动态趋势边界线。

    依据 docs/00 K线的包络线.md（ZigZag Pivot Wick Envelope）：

    - ``k`` / ``b``：直线参数 ``y = k × index + b``。
    - ``weight``：影线接触点数量（含起点/终点锚点）。
    - ``movable_distance``：可移动距离（直线在不违反约束下的最大平移余量）。
        Peak 为正值（向上平移余量），Valley 为负值（向下平移余量）。
    - ``touch_pivots``：接触点序列（按 index 升序，含两个锚点）。
    - ``breakout_pivot``：突破拐点（第一个 pole 越过包络线的同类拐点，
        或触点间距约束截断点）。None 表示包络线延伸至序列末尾仍未被
        突破。

    相等性判定对齐 v1：两个 Envelope 只要 start_point.index 和 end_point.index
    相同即视为相等，不受 k / b / weight 等差异影响。
    """

    start_point: ReversalPoint
    end_point: ReversalPoint
    k: float
    b: float
    weight: int
    movable_distance: float = 0.0
    touch_pivots: tuple[ReversalPoint, ...] = ()
    breakout_pivot: ReversalPoint | None = None

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Envelope):
            return NotImplemented
        return (
            self.start_point.index == other.start_point.index
            and self.end_point.index == other.end_point.index
        )

    def __hash__(self) -> int:
        return hash((self.start_point.index, self.end_point.index))
