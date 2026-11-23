"""包络线突破/接近形态识别器。

依据 chart_patterns_reference.md §3.7。
检测价格段是否突破或接近已有的包络线（支撑/阻力）。代码实现专属，无传统图表形态对应。

形态分类：
- ``just_broke_{peak,valley}_envelope``：刚突破（仍在接近阈值内）
- ``big_broke_{peak,valley}_envelope``：大幅突破（超出接近阈值）
- ``near_{peak,valley}_envelope``：接近未破（仅限终于最新确认反转点的段）

near 形态的两条过滤规则（防止历史段误报）：
1. 构成要素排除：段终点为该包络线触点（``touch_pivots``，含锚点）时，
   该段是构成包络线的要素之一，终点天然贴线，near 判定为同义反复
   （触点 body 在线内，也不可能构成 break）。
2. 行情末端约束：near 只在"当前最新确认段贴近某条包络线"时才有意义，
   历史段贴近线只是构成/回踩要素，不产出 near（break 不受此约束，
   已有 eb_max_break_span 新鲜度过滤）。

4 维评分：breakout_strength / distance_to_line / breakout_freshness / segment_momentum。

方向均为 ``NEUTRAL``（需配合突破方向与后续确认决定交易含义）。
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

from ...structure.models import Envelope, PoleType, Segment
from ...structure._common import is_peak
from .._common import bar_timestamp
from ..models import Pattern, PatternDirection, PatternType
from ..registry import PatternRecognizer
from ._common import clamp01, filter_confirmed_envelopes, has_tentative, weighted_score

if TYPE_CHECKING:
    from ..context import RecognitionContext


# 4 维评分权重（chart_patterns_reference.md §3.7 评分表）
ENVELOPE_BREAKOUT_WEIGHTS: dict[str, float] = {
    "breakout_strength": 0.35,
    "distance_to_line": 0.25,
    "breakout_freshness": 0.20,
    "segment_momentum": 0.20,
}

# 段动量评分基准（chart_patterns_reference.md §3.7：min(segment.volatility / 0.1, 1)）
SEGMENT_MOMENTUM_FULL_SCORE = 0.1
# 突破力度评分基准（突破幅度达 5% 得满分）
BREAKOUT_STRENGTH_FULL_SCORE_RATIO = 0.05

# 包络线突破形态分类查找表：(is_break, is_approaching, env_side) → PatternType
# 统一从 PatternType 取值，避免 f-string 拼接拼写错误
_BREAKOUT_PATTERN_TYPES: dict[tuple[bool, bool, str], PatternType] = {
    (True, True, "peak"): PatternType.JUST_BROKE_PEAK_ENVELOPE,
    (True, True, "valley"): PatternType.JUST_BROKE_VALLEY_ENVELOPE,
    (True, False, "peak"): PatternType.BIG_BROKE_PEAK_ENVELOPE,
    (True, False, "valley"): PatternType.BIG_BROKE_VALLEY_ENVELOPE,
    (False, True, "peak"): PatternType.NEAR_PEAK_ENVELOPE,
    (False, True, "valley"): PatternType.NEAR_VALLEY_ENVELOPE,
}


class EnvelopeBreakoutRecognizer(PatternRecognizer):
    """包络线突破/接近形态识别器。

    遍历 ``ctx.envelopes`` 与 ``ctx.segments`` 的所有组合，
    检测段是否突破或接近包络线。
    """

    def __init__(self) -> None:
        self.direction = PatternDirection.NEUTRAL

    def recognize(self, ctx: RecognitionContext) -> list[Pattern]:
        # 排除起点为 TENTATIVE 的 envelope（终点 TENTATIVE 的保留并经
        # has_tentative_points 标记交信号层过滤）：包络线突破依赖 envelope
        # 端点的精确位置，末尾的 TENTATIVE 端点会扭曲突破判定（look-ahead 防护）。
        envelopes = filter_confirmed_envelopes(ctx.envelopes)
        segments = ctx.segments
        if not envelopes or not segments:
            return []

        # 行情末端：最新已确认反转点 index。near_* 仅对终于该点的段有意义
        # （"当前最新段贴近某条包络线"），历史段贴近线不产出 near。
        latest_point_index = max(
            (p.index for p in ctx.reversal_points), default=-1
        )

        # 对齐 v1 (pattern.py:192-210): peak envelopes 只与 end_point 为 peak 的
        # segments 配对（v1 称为 rising_segments，因为 start=valley→end=peak），
        # valley envelopes 只与 end_point 为 valley 的 segments 配对（v1 falling_segments）。
        # 注意：v1 的 rising/falling 按 end_point 极性命名，非价格涨跌方向。
        peak_end_segments = [s for s in segments if is_peak(s.end_point)]
        valley_end_segments = [s for s in segments if not is_peak(s.end_point)]

        patterns: list[Pattern] = []
        for envelope in envelopes:
            is_peak_envelope = envelope.start_point.pole_type in (PoleType.HH, PoleType.LH)
            # 构成要素：该包络线的触点（含两锚点）index 集合
            touch_indexes = {p.index for p in envelope.touch_pivots}
            # peak envelope → segments ending at peak; valley envelope → segments ending at valley
            paired_segments = peak_end_segments if is_peak_envelope else valley_end_segments
            for segment in paired_segments:
                # 构成要素排除：段终点为该包络线的触点时，该段本身是拟合
                # 包络线的要素之一，终点天然贴线（near 同义反复；触点 body
                # 在线内也构不成 break），跳过该组合。
                if segment.end_point.index in touch_indexes:
                    continue
                pat = self._try_build(
                    ctx, envelope, segment, is_peak_envelope, latest_point_index
                )
                if pat is not None:
                    patterns.append(pat)

        # 按触点（segment终点index）去重：同一触点若被多条 envelope 标记为 near/break，
        # 只保留与它最贴近（relative_distance 最小）的一条 envelope（与 v1 行为一致）。
        best_by_touch: dict[int, Pattern] = {}
        for pattern in patterns:
            touch_idx = pattern.end_index
            current = best_by_touch.get(touch_idx)
            current_dist = (
                current.extra_data.get("relative_distance", float("inf"))
                if current is not None else float("inf")
            )
            new_dist = pattern.extra_data.get("relative_distance", float("inf"))
            if new_dist < current_dist:
                best_by_touch[touch_idx] = pattern

        return list(best_by_touch.values())

    def _try_build(
        self,
        ctx: RecognitionContext,
        envelope: Envelope,
        segment: Segment,
        is_peak_envelope: bool,
        latest_point_index: int = -1,
    ) -> Pattern | None:
        cfg = ctx.config

        # 段与包络线的时间区间需有重叠（与 v1 一致：只要求段终点不早于包络线起点。
        # 段起点可在包络线终点之后——包络线是趋势线，其后延伸段突破同样是有效信号）
        seg_start = segment.start_point.index
        seg_end = segment.end_point.index
        env_start = envelope.start_point.index
        if seg_end < env_start:
            return None

        # segment 终点距包络线末端超过阈值：包络线早已失效，跳过 near/break 判断
        # （与 v1 的 max_distance_from_envelope_end 过滤行为一致）
        if seg_end - envelope.end_point.index > cfg.eb_max_distance_from_envelope_end:
            return None

        # 计算段起点和终点处的包络线 y 值
        start_y = envelope.k * seg_start + envelope.b
        end_y = envelope.k * seg_end + envelope.b

        # === 突破判定（使用 body 而非 pole，避免引线误判）===
        start_body = segment.start_point.body
        end_body = segment.end_point.body

        if is_peak_envelope:
            # 峰值包络（阻力）：start 在线下，end 在线上 → 突破
            is_break = start_body < start_y and end_body > end_y
        else:
            # 谷值包络（支撑）：start 在线上，end 在线下 → 突破
            is_break = start_body > start_y and end_body < end_y

        # === 接近判定 ===
        end_pole = segment.end_point.pole
        if end_pole == 0:
            relative_distance = float("inf")
        else:
            relative_distance = abs(end_pole - end_y) / abs(end_pole)
        is_approaching = relative_distance <= cfg.eb_approaching_threshold

        # 既不突破也不接近 → 跳过
        if not is_break and not is_approaching:
            return None

        # === 形态分类 ===
        env_side = "peak" if is_peak_envelope else "valley"
        pattern_type = _BREAKOUT_PATTERN_TYPES[(is_break, is_approaching, env_side)].value

        # === 突破交点计算（与 v1 一致）===
        break_idx = self._compute_break_idx(envelope, segment)
        if is_break:
            if break_idx is None:
                # 平行线无交点，与 v1 一致：仅当接近时回退为 near_*，否则丢弃
                if is_approaching:
                    pattern_type = _BREAKOUT_PATTERN_TYPES[(False, True, env_side)].value
                else:
                    return None
            else:
                # 突破新鲜度过滤（与 v1 一致，peak_valley.py:1976）：
                # 突破点距 segment 终点超过 eb_max_break_span 说明突破已发生很久，
                # 不生成 just/big_broke（v1 直接丢弃该组合，不回退为 near_*）。
                time_since_break = segment.end_point.index - break_idx
                if not (0 <= time_since_break <= cfg.eb_max_break_span):
                    return None

        # 行情末端约束：near_* 仅对终于最新确认反转点的段有意义。
        # 历史段贴近某条包络线只是构成/回踩要素，不构成"行情末端靠近
        # 包络线"信号（含平行线回退 near 的分支）。突破形态不受此约束
        # （已有 eb_max_break_span 新鲜度过滤）。
        if (
            pattern_type in (
                PatternType.NEAR_PEAK_ENVELOPE.value,
                PatternType.NEAR_VALLEY_ENVELOPE.value,
            )
            and seg_end != latest_point_index
        ):
            return None

        return self._build_pattern(
            ctx,
            envelope=envelope,
            segment=segment,
            pattern_type=pattern_type,
            is_break=is_break,
            is_approaching=is_approaching,
            relative_distance=relative_distance,
            end_y=end_y,
            break_idx=break_idx if break_idx is not None else -1,
        )

    def _build_pattern(
        self,
        ctx: RecognitionContext,
        *,
        envelope: Envelope,
        segment: Segment,
        pattern_type: str,
        is_break: bool,
        is_approaching: bool,
        relative_distance: float,
        end_y: float,
        break_idx: int,
    ) -> Pattern:
        cfg = ctx.config

        # === 4 维评分（chart_patterns_reference.md §3.7 评分表）===

        # 1. 突破力度：min(breakout_distance / (envelope_y × 0.05), 1)
        #    breakout_distance = |end_point.body - y_line_end|
        breakout_distance = abs(segment.end_point.body - end_y)
        if abs(end_y) < 1e-9:
            breakout_strength = 0.0
        else:
            breakout_strength = clamp01(
                breakout_distance / (abs(end_y) * BREAKOUT_STRENGTH_FULL_SCORE_RATIO)
            )

        # 2. 距离度：1 - min(relative_distance / approaching_threshold, 1)
        distance_to_line = clamp01(
            1.0 - min(relative_distance / cfg.eb_approaching_threshold, 1.0)
        )

        # 3. 突破新鲜度：1 - (end_idx - break_idx) / max_break_span
        #    仅突破形态；接近形态为 1.0
        if is_break:
            time_since_break = segment.end_point.index - break_idx
            breakout_freshness = clamp01(
                1.0 - time_since_break / cfg.eb_max_break_span
            )
        else:
            breakout_freshness = 1.0

        # 4. 段动量：min(segment.volatility / 0.1, 1)
        #    segment.volatility = (最高 - 最低) / 最低（§10.3，由 SegmentBuilder 计算）
        seg_volatility = segment.volatility
        segment_momentum = clamp01(seg_volatility / SEGMENT_MOMENTUM_FULL_SCORE)

        sub_scores = {
            "breakout_strength": breakout_strength,
            "distance_to_line": distance_to_line,
            "breakout_freshness": breakout_freshness,
            "segment_momentum": segment_momentum,
        }
        total = weighted_score(sub_scores, ENVELOPE_BREAKOUT_WEIGHTS)

        # === Pattern 主直线：取包络线 ===
        k = envelope.k
        b = envelope.b

        # === 时间区间 ===
        # 依据 chart_patterns_reference.md §3.7：突破点 break_idx 是核心时点，
        # 形态起/终点取突破段的起/终点（segment.start_point/end_point.index），
        # 与 v1 行为一致（v1 以段的起点为形态起点）。
        # envelope 的范围已在 extra_data 中保留（envelope_start_index/end_index）。
        start_index = segment.start_point.index
        end_index = segment.end_point.index
        start_ts = bar_timestamp(ctx.bars, start_index)
        end_ts = bar_timestamp(ctx.bars, end_index)

        # === 段数 ===
        pts_in_range = [
            p for p in ctx.reversal_points
            if start_index <= p.index <= end_index
        ]
        segments_count = max(len(pts_in_range) - 1, 1)

        # === 波动率 ===
        env_span = abs(envelope.end_point.pole - envelope.start_point.pole)
        denom = envelope.start_point.pole if envelope.start_point.pole != 0 else 1.0
        volatility = env_span / abs(denom)

        # === TENTATIVE 检查 ===
        involved_points = [
            envelope.start_point, envelope.end_point,
            segment.start_point, segment.end_point,
        ]
        tentative = has_tentative(involved_points)

        return Pattern(
            type=pattern_type,
            k=k,
            b=b,
            start_index=start_index,
            start_timestamp=start_ts,
            end_index=end_index,
            end_timestamp=end_ts,
            segments_count=segments_count,
            volatility=volatility,
            sub_scores=sub_scores,
            total_score=total,
            extra_data={
                "break_idx": break_idx,
                "envelope_k": envelope.k,
                "envelope_b": envelope.b,
                "envelope_start_index": envelope.start_point.index,
                "envelope_start_pole": envelope.start_point.pole,
                "envelope_end_index": envelope.end_point.index,
                "envelope_end_pole": envelope.end_point.pole,
                # 突破价位：包络线终点的实际极值价位（保证为正且贴近实际价格）。
                # pattern.b 是包络线方程截距，几何上可能为负且与价格量级脱节，
                # 直接用作 breakout_level 会污染 _extract_entry_price /
                # _extract_breakout_level（负价位导致 confirm() 突破判定失真、
                # Signal.entry_price 为负）。统一在此填充 breakout_level 字段，
                # 让 BreakoutConfirmator / SignalGenerator 走第二优先级分支获取正确价位。
                "breakout_level": envelope.end_point.pole,
                "breakout_strength": breakout_strength,
                "segment_volatility": seg_volatility,
                "is_break": is_break,
                "is_approaching": is_approaching,
                "relative_distance": relative_distance,
            },
            direction=self.direction,
            order=0,
            has_tentative_points=tentative,
        )

    @staticmethod
    def _compute_break_idx(envelope: Envelope, segment: Segment) -> int | None:
        """计算段极点连接线与包络线的交点 index。

        与 v1 行为一致：使用 segment.k/b（拐点极点拟合的直线），而非 body 线。
        pole 线能更准确地反映趋势线突破的理论交叉点。

        解方程：segment.k × x + segment.b = envelope.k × x + envelope.b
        => x = (envelope.b - segment.b) / (segment.k - envelope.k)

        Returns:
            交点 index（向上取整）；两线平行返回 ``None``。
        """
        denom = segment.k - envelope.k
        if abs(denom) < 1e-9:
            return None
        x = (envelope.b - segment.b) / denom
        return math.ceil(x)
