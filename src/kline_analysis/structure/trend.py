"""TrendLineBuilder：道氏理论趋势线段构建。

依据道氏理论对趋势的定义（chart_patterns_reference.md §一：
趋势线段【根据道氏理论，基于 zigzag 反转点画出的线段】）：

1. 识别 zigzag 反转点并进行类型标记：HH（higher high）、LH（lower high）、
   HL（higher low）、LL（lower low）（由 ``ZigZagScanner`` 完成）；
2. 上升趋势：从某个 low 反转点开始，后续一直是 HH 和 HL，
   直到 LH 出现；线段从起点 low 连到最后一个 HH；
3. 下降趋势：从某个 high 反转点开始，后续一直是 LH 和 LL，
   直到 HL 出现；线段从起点 high 连到最后一个 LL；
4. 趋势线段的区间内应至少包含 ``min_points``（默认 6）个反转点
   （含两端锚点，按反转点序列位置计），不足则不输出该线段。

趋势链完全分割反转点序列（无空窗）：

- **LH 终结上升趋势**，下降趋势随之开始，起点 = 该上升趋势的终点
  （最后一个 HH，即最高点）；若上升趋势内无任何 HH（起点后直接
  LH），则起点 = LH 本身；
- **HL 终结下降趋势**，上升趋势随之开始，起点 = 该下降趋势的终点
  （最后一个 LL，即最低点）；若下降趋势内无任何 LL，则起点 = HL 本身；
- 数据首个反转点开启首个趋势：peak 开启下降趋势、valley 开启
  上升趋势（首个趋势的起点 = 首点本身）；
- 相邻两条趋势线段共享转折端点：上升腿终于 HH（顶），下降腿始于
  同一 HH；下降腿终于 LL（底），上升腿始于同一 LL。

延续与终结规则（按历史顺序逐点判定）：

- 上升趋势：``HH`` 更新终点（终点持续后移）；``HL`` 延续（不改变
  终点）；``LH`` 终结。下降趋势中更低的低点（LL）才是反转确认，
  上升趋势中出现的 LL（深度回调）不终结趋势；
- 下降趋势：``LL`` 更新终点；``LH`` 延续；``HL`` 终结。上升趋势中
  更高的高点（HH）才是反转确认，下降趋势中出现的 HH（反弹高点）
  不终结趋势。

说明：
- 首个反转点的类型标记沿用 ``ZigZagScanner`` 的 v1 对齐约定
  （首峰默认 HH、首谷默认 LL）；
- 趋势内无终点（无 HH/LL）时不输出线段（单点无法画线）；
- 由于 zigzag 峰谷交替，腿内反转点数（含两端锚点）必为偶数，
  ``min_points=6`` 实际过滤掉仅含 2/4 个反转点的短腿。

look-ahead 防护约定：实时模式下调用方应传入经
``filter_confirmed_points`` 过滤后的反转点（排除 ``TENTATIVE``），
与形态识别器的入口过滤约定一致（architecture.md §6.4）。
"""

from __future__ import annotations

from ..exceptions import ConfigError
from .models import PoleType, ReversalPoint, TrendLine
from .protocols import TrendLineBuilderProtocol


class TrendLineBuilder(TrendLineBuilderProtocol):
    """道氏理论趋势线段构建器。"""

    def build(
        self,
        points: list[ReversalPoint],
        min_points: int = 6,
    ) -> list[TrendLine]:
        """构建趋势线段列表。

        Args:
            points: 反转点列表（按 index 升序、峰谷交替）。实时模式下应传入
                已过滤 ``TENTATIVE`` 的点（look-ahead 防护）。
            min_points: 趋势线段区间内应包含的最少反转点数（含两端锚点，
                按反转点序列位置计）。默认 6。

        Returns:
            趋势线段列表，按 ``(start_point.index, end_point.index)`` 升序。

        Raises:
            ConfigError: ``min_points`` 小于 2 时抛出。
        """
        if min_points < 2:
            raise ConfigError(f"min_points must be >= 2, got {min_points}")

        lines: list[TrendLine] = []
        trend: str | None = None  # None | "up" | "down"
        start: ReversalPoint | None = None  # 趋势起点
        start_pos = -1
        end: ReversalPoint | None = None  # 上升: 最后一个 HH; 下降: 最后一个 LL
        end_pos = -1

        def emit() -> None:
            """输出当前趋势线段（无终点或区间点数不足 min_points 则丢弃）。"""
            # end 非空时 start/trend 必已赋值（三者总是同时置位），一并判空仅为类型收窄
            if end is None or start is None or trend is None:
                return
            if end_pos - start_pos + 1 < min_points:
                return
            lines.append(_make_line(start, end, trend))

        for pos, p in enumerate(points):
            if trend is None:
                # 首个反转点开启首个趋势：peak → 下降，valley → 上升
                trend = "down" if p.pole_type in (PoleType.HH, PoleType.LH) else "up"
                start, start_pos = p, pos
                end, end_pos = None, -1
            elif trend == "up":
                if p.pole_type == PoleType.LH:
                    # LH 终结上升趋势；下降趋势起点 = 上升终点（最后 HH，
                    # 无终点则 fallback 到 LH 本身）
                    emit()
                    trend = "down"
                    start, start_pos = (end, end_pos) if end is not None else (p, pos)
                    end, end_pos = None, -1
                elif p.pole_type == PoleType.HH:
                    # HH 更新上升终点
                    end, end_pos = p, pos
                # HL 延续；LL（深度回调）不终结、不更新终点
            else:  # trend == "down"
                if p.pole_type == PoleType.HL:
                    # HL 终结下降趋势；上升趋势起点 = 下降终点（最后 LL，
                    # 无终点则 fallback 到 HL 本身）
                    emit()
                    trend = "up"
                    start, start_pos = (end, end_pos) if end is not None else (p, pos)
                    end, end_pos = None, -1
                elif p.pole_type == PoleType.LL:
                    # LL 更新下降终点
                    end, end_pos = p, pos
                # LH 延续；HH（反弹高点）不终结、不更新终点

        # 数据结束：输出仍在延伸中的当前趋势
        if trend is not None:
            emit()

        lines.sort(key=lambda tl: (tl.start_point.index, tl.end_point.index))
        return lines


def _make_line(start: ReversalPoint, end: ReversalPoint, direction: str) -> TrendLine:
    """由起终点构造趋势线段。

    Args:
        start: 腿起点（上升腿为 low 谷，下降腿为 high 峰）。
        end: 腿终点（上升腿为最后一个 HH 峰，下降腿为最后一个 LL 谷）。
        direction: ``"up"`` 或 ``"down"``。
    """
    k = (end.pole - start.pole) / (end.index - start.index)
    b = start.pole - k * start.index
    return TrendLine(
        start_point=start,
        end_point=end,
        direction=direction,  # type: ignore[arg-type]
        k=k,
        b=b,
    )
