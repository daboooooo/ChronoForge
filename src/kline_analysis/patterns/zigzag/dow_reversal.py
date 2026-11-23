"""道氏 2B/123 反转形态识别器。

依据 chart_patterns_reference.md §2.4。
- ``dow_2b_top`` / ``dow_2b_bottom``：假突破后直接反转（V 型）。
  需要 5 个反转点（3 谷 + 2 峰，或反之）。最后一段为突破段。
- ``dow_123_top`` / ``dow_123_bottom``：趋势线突破 → 反弹无力 → 再创新低/高（渐进式）。
  需要 7 个反转点（4 谷 + 3 峰，或反之）。

5 维评分：trend_strength / breakout_decisiveness / trendline_angle /
confirmation_match / time_proportion。

注意：v3 实现不依赖 v1 的 start_points/end_points 命名，而是直接基于
``Segment`` 列表与反转点的 ``pole_type`` 推导。
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

from ...exceptions import ConfigError
from ...structure._common import is_peak, is_valley
from ...structure.models import PoleType, ReversalPoint, Segment
from ..models import Pattern, PatternDirection, PatternType
from ..registry import PatternRecognizer
from ._common import (
    clamp01,
    has_tentative,
    line_through,
    line_value_at,
    point_above_line,
    point_below_line,
    segment_volume_sum,
    weighted_score,
)

if TYPE_CHECKING:
    from ..context import RecognitionContext


DOW_WEIGHTS: dict[str, float] = {
    "trend_strength": 0.25,
    "breakout_decisiveness": 0.25,
    "trendline_angle": 0.20,
    "confirmation_match": 0.20,
    "time_proportion": 0.10,
}


class DowReversalRecognizer(PatternRecognizer):
    """道氏 2B/123 反转识别器。

    Args:
        is_top: ``True`` 识别顶部反转，``False`` 识别底部反转。
        variant: ``"2B"`` 或 ``"123"``。
    """

    def __init__(self, is_top: bool = True, variant: str = "2B") -> None:
        if variant not in ("2B", "123"):
            raise ConfigError(f"unsupported variant: {variant}")
        self.is_top = is_top
        self.variant = variant
        # 道氏形态类型由 (variant, is_top) 确定，统一从 PatternType 取值避免拼写错误
        if variant == "2B":
            self.pattern_type = (
                PatternType.DOW_2B_TOP.value
                if is_top
                else PatternType.DOW_2B_BOTTOM.value
            )
        else:  # "123"
            self.pattern_type = (
                PatternType.DOW_123_TOP.value
                if is_top
                else PatternType.DOW_123_BOTTOM.value
            )
        self.direction = PatternDirection.SHORT if is_top else PatternDirection.LONG

    def recognize(self, ctx: RecognitionContext) -> list[Pattern]:
        # F13（对齐 v1 find_dow_2b_123）：dow 基于同向段窗口。
        # 顶部反转用 falling 段（start=峰、end=谷），底部反转用 rising 段（start=谷、end=峰），
        # 与 v1 的 find_dow_2b_123(falling_segments/rising_segments) 一致。
        direction = "falling" if self.is_top else "rising"
        segments = [s for s in ctx.segments if s.direction == direction]
        if len(segments) < 4:
            return []

        patterns: list[Pattern] = []
        # 4 段同向窗口（与 v1 window_end_points[-4..-1] 对应）
        for i in range(len(segments) - 3):
            window = segments[i : i + 4]
            pat = self._try_build(ctx, window)
            if pat is not None:
                patterns.append(pat)
        return patterns

    def _try_build(
        self,
        ctx: RecognitionContext,
        window: list[Segment],
    ) -> Pattern | None:
        cfg = ctx.config
        error_rate = cfg.dow_error_rate

        # 同向段窗口：start_points = 4 个起点，end_points = 4 个终点
        start_points = [seg.start_point for seg in window]
        end_points = [seg.end_point for seg in window]

        # 排除 TENTATIVE 点：道氏识别依赖窗口内全部极点的精确位置，
        # 末尾的 TENTATIVE 端点会扭曲趋势线/突破判定（look-ahead 防护）。
        all_pts = [start_points[0]] + end_points
        if has_tentative(all_pts):
            return None

        is_top = self.is_top
        # F14（对齐 v1 5 全局 type 条件 + V3 相对趋势线位置区分 2B/123）
        if is_top:
            p1, p2, p3, p4 = start_points  # 峰
            v1, v2, v3, v4 = end_points    # 谷
            if not (
                p2.pole_type == PoleType.HH
                and p3.pole_type == PoleType.HH
                and v1.pole_type == PoleType.HL
                and v2.pole_type == PoleType.HL
                and v3.pole_type == PoleType.HL
            ):
                return None
            # 上升趋势线：V1-V2（与 v1 check_trend_line([end[-4], end[-3]]) 一致）
            k, b = line_through(v1, v2)
            if self.variant == "2B":
                # V3 在趋势线上方（趋势未破）；P4 创新高(HH) + V4 跌破前低(LL) 且在线下
                if not point_above_line(v3, k, b, error_rate):
                    return None
                if not (
                    p4.pole_type == PoleType.HH
                    and v4.pole_type == PoleType.LL
                    and point_below_line(v4, k, b, error_rate)
                ):
                    return None
                breakout_point = p4
                confirmation_point = v4
            else:  # 123
                # V3 已跌破趋势线；P4 反弹无力(LH) + V4 再创新低(LL) 且在线下
                if not point_below_line(v3, k, b, error_rate):
                    return None
                if not (
                    p4.pole_type == PoleType.LH
                    and v4.pole_type == PoleType.LL
                    and point_below_line(v4, k, b, error_rate)
                ):
                    return None
                breakout_point = v3
                confirmation_point = p4
            trend_points = [v1, v2]
        else:
            v1, v2, v3, v4 = start_points  # 谷
            p1, p2, p3, p4 = end_points    # 峰
            if not (
                v2.pole_type == PoleType.LL
                and v3.pole_type == PoleType.LL
                and p1.pole_type == PoleType.LH
                and p2.pole_type == PoleType.LH
                and p3.pole_type == PoleType.LH
            ):
                return None
            # 下降趋势线：P1-P2（与 v1 check_trend_line([end[-4], end[-3]]) 一致）
            k, b = line_through(p1, p2)
            if self.variant == "2B":
                # P3 在趋势线下方（趋势未破）；V4 创新低(LL) + P4 突破前高(HH) 且在线
                if not point_below_line(p3, k, b, error_rate):
                    return None
                if not (
                    v4.pole_type == PoleType.LL
                    and p4.pole_type == PoleType.HH
                    and point_above_line(p4, k, b, error_rate)
                ):
                    return None
                breakout_point = v4
                confirmation_point = p4
            else:  # 123
                # P3 已突破趋势线；V4 谷抬高(HL) + P4 创新高(HH) 且在线
                if not point_above_line(p3, k, b, error_rate):
                    return None
                if not (
                    v4.pole_type == PoleType.HL
                    and p4.pole_type == PoleType.HH
                    and point_above_line(p4, k, b, error_rate)
                ):
                    return None
                breakout_point = p3
                confirmation_point = v4
            trend_points = [p1, p2]

        # 区间与 v1 对齐：start = end_points[-4]（V1/P1），end = end_points[-1]（V4/P4）
        # trend_count 与 v1 一致：5 个全局 type 条件点中符合趋势的极值数
        if is_top:
            expected_start, expected_end = PoleType.HH, PoleType.HL
        else:
            expected_start, expected_end = PoleType.LL, PoleType.LH
        trend_count = (
            sum(1 for p in (start_points[1], start_points[2]) if p.pole_type == expected_start)
            + sum(1 for p in (end_points[0], end_points[1], end_points[2]) if p.pole_type == expected_end)
        )
        return self._build_pattern(
            ctx,
            pts=all_pts,
            start_point=end_points[0],
            end_point=end_points[-1],
            k=k,
            b=b,
            breakout_point=breakout_point,
            confirmation_point=confirmation_point,
            trend_points=trend_points,
            trend_count=trend_count,
        )

    def _build_pattern(
        self,
        ctx: RecognitionContext,
        *,
        pts: list[ReversalPoint],
        start_point: ReversalPoint,
        end_point: ReversalPoint,
        k: float,
        b: float,
        breakout_point: ReversalPoint,
        confirmation_point: ReversalPoint,
        trend_points: list[ReversalPoint],
        trend_count: int,
    ) -> Pattern:
        bars = ctx.bars
        cfg = ctx.config

        # F14（对齐 v1 评分）：trend_count 由 _try_build 按 5 个全局 type 条件点计算，
        # trend_strength = trend_count / 5.0（与 v1 find_dow_2b_123 一致）
        trend_strength = clamp01(trend_count / 5.0)

        # 突破力度：突破点距趋势线的绝对距离 / 趋势线值 / 3%
        line_val = line_value_at(k, b, breakout_point.index)
        if line_val == 0:
            breakout_decisiveness = 0.0
        else:
            breakout_distance = abs(breakout_point.pole - line_val)
            breakout_decisiveness = clamp01(breakout_distance / (abs(line_val) * 0.03))

        # 趋势线角度：归一化斜率 (k × avg_span / avg_price) → atan → degrees
        # 与 v1 一致：avg_price/avg_span 由趋势线两参考点（end[-4], end[-3]）计算
        t1, t2 = trend_points
        avg_price = (t1.pole + t2.pole) / 2
        avg_span = abs(t2.index - t1.index)
        if avg_span > 0 and avg_price > 0:
            norm_slope = k * avg_span / avg_price
            angle_deg = math.degrees(math.atan(norm_slope))
        else:
            angle_deg = 0.0
        # 标准 45°
        trendline_angle = clamp01(1.0 - min(abs(angle_deg - 45.0) / 45.0, 1.0))

        # 时间跨度：span = end[-1].index - end[-4].index（与 v1 一致）
        span = end_point.index - start_point.index
        time_proportion = clamp01(1.0 - span / max(cfg.dow_max_time_span, 1))

        # confirmation_match：2B/123 形态恒为 1.0（与 v1 一致）
        confirmation_match = 1.0

        sub_scores = {
            "trend_strength": trend_strength,
            "breakout_decisiveness": breakout_decisiveness,
            "trendline_angle": trendline_angle,
            "confirmation_match": confirmation_match,
            "time_proportion": time_proportion,
        }
        total = weighted_score(sub_scores, DOW_WEIGHTS)

        # 段量能
        breakout_vol = segment_volume_sum(
            bars, confirmation_point.index - 1, confirmation_point.index + 1
        )

        return Pattern(
            type=self.pattern_type,
            k=k,
            b=b,
            start_index=start_point.index,
            start_timestamp=start_point.timestamp,
            end_index=end_point.index,
            end_timestamp=end_point.timestamp,
            segments_count=4,
            volatility=abs(breakout_point.pole - line_val) / (avg_price or 1.0),
            sub_scores=sub_scores,
            total_score=total,
            extra_data={
                "break_point": {
                    "index": breakout_point.index,
                    "pole": breakout_point.pole,
                    "pole_type": breakout_point.pole_type.value,
                },
                "confirmation_point": {
                    "index": confirmation_point.index,
                    "pole": confirmation_point.pole,
                    "pole_type": confirmation_point.pole_type.value,
                },
                "trend_strength": trend_count,
                "breakout_decisiveness": breakout_decisiveness,
                "trendline_angle_deg": angle_deg,
                "breakout_volume": breakout_vol,
            },
            direction=self.direction,
            order=0,
            has_tentative_points=False,  # TENTATIVE 已在 recognize 入口过滤
        )
