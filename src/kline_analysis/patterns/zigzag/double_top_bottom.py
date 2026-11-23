"""双顶/底形态识别器。

依据 chart_patterns_reference.md §2.3。
- ``double_top``：两个等高峰，中间无更高峰（否则判为头肩顶），方向 SHORT。
- ``double_bottom``：两个等低谷，中间无更低谷，方向 LONG。

⚠️ v3 改进：颈线采用两头之间反向极值（双顶取中间最低谷，双底取中间最高峰），
而非 v1/v2 的两头 min/max 简化（chart_patterns_reference.md §2.3 已知简化项）。

6 维评分：head_alignment / pullback_depth / volume_divergence / symmetry /
complexity / time_proportion。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from typing import TYPE_CHECKING, Literal

from ...constants import MAX_HEAD_POINTS
from ...structure._common import filter_confirmed_points
from ...structure.models import PoleType, ReversalPoint
from ..models import Pattern, PatternDirection, PatternType
from ..registry import PatternRecognizer
from ._common import (
    avg_amplitude,
    clamp01,
    is_point_breaking_pattern,
    points_level_aligned,
    points_level_gap,
    pole_peaks_valleys,
    segment_volume_sum,
    weighted_score,
)

if TYPE_CHECKING:
    from ..context import RecognitionContext


DOUBLE_WEIGHTS: dict[str, float] = {
    "head_alignment": 0.25,
    "pullback_depth": 0.20,
    "volume_divergence": 0.20,
    "symmetry": 0.15,
    "complexity": 0.10,
    "time_proportion": 0.10,
}

HEAD_DIFF_RATIO = 0.05  # × avg_amplitude


class DoubleTopBottomRecognizer(PatternRecognizer):
    """双顶/底识别器。

    Args:
        is_top: ``True`` 识别双顶，``False`` 识别双底。
    """

    def __init__(self, is_top: bool = True) -> None:
        self.is_top = is_top
        self.pattern_type = (
            PatternType.DOUBLE_TOP.value if is_top else PatternType.DOUBLE_BOTTOM.value
        )
        self.direction = PatternDirection.SHORT if is_top else PatternDirection.LONG

    def recognize(self, ctx: RecognitionContext) -> list[Pattern]:
        cfg = ctx.config
        # 排除 TENTATIVE 点：双顶/底识别依赖两头精确极点位置与中间极值检查，
        # 末尾的 TENTATIVE 点可能被误选为头或破坏点（look-ahead 防护）。
        points = filter_confirmed_points(ctx.reversal_points)
        if len(points) < 2:
            return []

        side: Literal["peak", "valley"] = "peak" if self.is_top else "valley"
        # F4（对齐 v1）：head1 必须是显著极点（pole_peaks_valleys，order=dt_pole_order），
        # head2 放宽为全部同侧反转点（v1 find_doubleheads 遍历全部 end_points）。
        heads = pole_peaks_valleys(points, order=cfg.dt_pole_order, side=side)
        if len(heads) < 1:
            return []

        side_types = (PoleType.HH, PoleType.LH) if self.is_top else (PoleType.HL, PoleType.LL)
        all_shoulders = [p for p in points if p.pole_type in side_types]
        avg_amp = avg_amplitude(points)
        head_threshold = avg_amp * HEAD_DIFF_RATIO

        patterns: list[Pattern] = []
        seen_pairs: set[tuple[int, int]] = set()
        # 预计算 index 数组（升序），供 bisect 区间定位（性能优化：
        # 中间点提取与外侧破坏检查从 O(n) 全扫描降为 O(log n) 定位）
        points_idx = [p.index for p in points]
        shoulders_idx = [p.index for p in all_shoulders]
        # 对齐 v1 find_doubleheads：head1 遍历全部显著极点，head2 遍历任意同侧
        # 反转点（可在 head1 左侧或右侧），区间恒升序 [min, max]；
        # 无序对去重（v1 以 processed_head_ids 仅记录已作为 head1 的极点，
        # 等价于每个无序配对恰好输出一次）。不保留"最优 head2"：v1 对同一
        # head1 会输出全部等高配对（嵌套冗余），v3 需全量输出以保证覆盖。
        for h1 in heads:
            for h2 in all_shoulders:
                if h2.index == h1.index:
                    continue
                span = abs(h2.index - h1.index)
                if span == 0 or span > cfg.dt_max_time_span:
                    continue
                pair_key = (min(h1.index, h2.index), max(h1.index, h2.index))
                if pair_key in seen_pairs:
                    continue
                if not points_level_aligned(h1, h2, head_threshold):
                    continue
                pat = self._try_build(
                    ctx,
                    h1,
                    h2,
                    all_shoulders,
                    points,
                    points_idx,
                    shoulders_idx,
                )
                if pat is not None:
                    seen_pairs.add(pair_key)
                    patterns.append(pat)
        return patterns

    def _try_build(
        self,
        ctx: RecognitionContext,
        h1: ReversalPoint,
        h2: ReversalPoint,
        all_shoulders: list[ReversalPoint],
        points: list[ReversalPoint],
        points_idx: list[int],
        shoulders_idx: list[int],
    ) -> Pattern | None:
        cfg = ctx.config
        is_peak = self.is_top
        # 区间恒升序（对齐 v1：start=left, end=right）
        left, right = (h1, h2) if h1.index < h2.index else (h2, h1)

        # 中间点：两头之间的同类极点 + 反向极点
        # （bisect 区间定位：points 按 index 严格升序，等价于线性过滤）
        lo = bisect_right(points_idx, left.index)
        hi = bisect_left(points_idx, right.index)
        mid_points_all = points[lo:hi]
        same_type_mid = [
            p
            for p in mid_points_all
            if p.pole_type
            in ((PoleType.HH, PoleType.LH) if is_peak else (PoleType.HL, PoleType.LL))
        ]
        # F5（对齐 v1 find_doubleheads:1239）：中间头判定改为"实体突破 h1"才算
        # 中间头（is_point_breaking_pattern），实体突破 → 拒绝该配对（v1 外侧破坏
        # 检查范围 (left-check, right+check) 覆盖中间区间，等价行为）。
        for mp in same_type_mid:
            if is_point_breaking_pattern(mp, h1, is_peak):
                return None  # 中间头实体突破 h1 → 头肩形态，非双顶/底

        # 复杂度
        if len(same_type_mid) > MAX_HEAD_POINTS:
            return None

        # 外侧破坏检查：在 [h1 - check_span, h2 + check_span] 范围内
        # 不能有实体突破 h1 的同类极点（F6：参考点改为 h1，非 max(h1,h2)）
        if self._has_external_break(
            h1, h2, all_shoulders, shoulders_idx, cfg.dt_check_span, is_peak
        ):
            return None

        return self._build_pattern(ctx, h1, h2, mid_points_all, same_type_mid)

    def _has_external_break(
        self,
        h1: ReversalPoint,
        h2: ReversalPoint,
        all_shoulders: list[ReversalPoint],
        shoulders_idx: list[int],
        check_span: int,
        is_peak: bool,
    ) -> bool:
        """检查 [h1-check_span, h2+check_span] 范围内是否有破坏形态的同类极点。

        破坏定义：实体突破 h1（起始头）极点（F6，对齐 v1 find_doubleheads:1230，
        v1 以 head1 为参考点且范围覆盖中间）。中间区间 [left, right] 已由
        _try_build 的 F5 检查处理，仅扫描两端外侧小区间（bisect 定位）。
        """
        left_idx, right_idx = (h1.index, h2.index) if h1.index < h2.index else (h2.index, h1.index)
        # 左外侧：[left-check_span, left)
        lo = bisect_left(shoulders_idx, left_idx - check_span)
        hi = bisect_left(shoulders_idx, left_idx)
        for p in all_shoulders[lo:hi]:
            if is_point_breaking_pattern(p, h1, is_peak):
                return True
        # 右外侧：(right, right+check_span]
        lo = bisect_right(shoulders_idx, right_idx)
        hi = bisect_right(shoulders_idx, right_idx + check_span)
        for p in all_shoulders[lo:hi]:
            if is_point_breaking_pattern(p, h1, is_peak):
                return True
        return False

    def _build_pattern(
        self,
        ctx: RecognitionContext,
        h1: ReversalPoint,
        h2: ReversalPoint,
        mid_points_all: list[ReversalPoint],
        same_type_mid: list[ReversalPoint],
    ) -> Pattern:
        cfg = ctx.config
        bars = ctx.bars
        is_peak = self.is_top

        # 颈线：取两头之间反向极值（v3 改进）
        opposite_types = (PoleType.HL, PoleType.LL) if is_peak else (PoleType.HH, PoleType.LH)
        opposite_mids = [p for p in mid_points_all if p.pole_type in opposite_types]
        if opposite_mids:
            if is_peak:
                neckline_point = min(opposite_mids, key=lambda p: p.pole)
                neckline = neckline_point.pole
            else:
                neckline_point = max(opposite_mids, key=lambda p: p.pole)
                neckline = neckline_point.pole
        else:
            # 退化：用两头 min/max
            neckline = min(h1.pole, h2.pole) if is_peak else max(h1.pole, h2.pole)
            neckline_point = None

        # 段量能：第一头段 vs 第二头段
        vol1 = segment_volume_sum(bars, h1.index, h1.index + 1)
        vol2 = segment_volume_sum(bars, h2.index, h2.index + 1)

        sub_scores = self._score(
            h1=h1,
            h2=h2,
            neckline=neckline,
            mid_points=same_type_mid,
            vol1=vol1,
            vol2=vol2,
            max_time_span=cfg.dt_max_time_span,
        )
        total = weighted_score(sub_scores, DOUBLE_WEIGHTS)

        # 主直线参数：颈线水平
        k = 0.0
        b = neckline

        all_pts = [h1, h2]
        if neckline_point is not None:
            all_pts.append(neckline_point)

        left, right = (h1, h2) if h1.index < h2.index else (h2, h1)
        return Pattern(
            type=self.pattern_type,
            k=k,
            b=b,
            start_index=left.index,
            start_timestamp=left.timestamp,
            end_index=right.index,
            end_timestamp=right.timestamp,
            segments_count=2,
            # volatility：双顶取较高峰、双底取较低谷（与 _score 的 head_pole 计算一致）
            # 这样 volatility 反映的是"形态最显著极点到颈线"的距离比例
            volatility=(
                abs((max(h1.pole, h2.pole) if is_peak else min(h1.pole, h2.pole)) - neckline)
                / neckline
                if neckline != 0
                else 0.0
            ),
            sub_scores=sub_scores,
            total_score=total,
            extra_data={
                "head1_index": h1.index,
                "head1_pole": h1.pole,
                "head2_index": h2.index,
                "head2_pole": h2.pole,
                "neckline_rate": neckline,
                "between_low_pole": (
                    min((p.pole for p in opposite_mids), default=neckline) if is_peak else None
                ),
                "between_high_pole": (
                    max((p.pole for p in opposite_mids), default=neckline) if not is_peak else None
                ),
                "head1_volume": vol1,
                "head2_volume": vol2,
                "middle_head_count": len(same_type_mid),
            },
            direction=self.direction,
            order=0,
            has_tentative_points=False,  # TENTATIVE 已在 recognize 入口过滤
        )

    def _score(
        self,
        *,
        h1: ReversalPoint,
        h2: ReversalPoint,
        neckline: float,
        mid_points: list[ReversalPoint],
        vol1: float,
        vol2: float,
        max_time_span: int,
    ) -> dict[str, float]:
        is_peak = self.is_top

        # head_alignment: 两头等高度
        gap = points_level_gap(h1, h2)
        ref_pole = max(h1.pole, h2.pole) or 1.0
        head_alignment = clamp01(1.0 - min(gap / ref_pole, 1.0))

        # pullback_depth: 两头之间反向运动幅度
        head_pole = max(h1.pole, h2.pole) if is_peak else min(h1.pole, h2.pole)
        if is_peak:
            pullback = head_pole - neckline  # neckline 为中间最低谷
        else:
            pullback = neckline - head_pole  # neckline 为中间最高峰
        pullback_depth = clamp01(pullback / (head_pole * 0.1)) if head_pole != 0 else 0.0

        # volume_divergence: 第二头量能萎缩
        if vol1 > 0:
            volume_divergence = clamp01((vol1 - vol2) / vol1)
        else:
            volume_divergence = 0.0

        # symmetry: 双顶/底无中间头时 = 1.0（chart_patterns_reference.md §2.3）
        symmetry = 1.0

        # complexity
        complexity = clamp01(1.0 - len(mid_points) / MAX_HEAD_POINTS)

        # time_proportion
        span = abs(h2.index - h1.index)
        time_proportion = clamp01(1.0 - span / max_time_span) if max_time_span > 0 else 0.0

        return {
            "head_alignment": head_alignment,
            "pullback_depth": pullback_depth,
            "volume_divergence": volume_divergence,
            "symmetry": symmetry,
            "complexity": complexity,
            "time_proportion": time_proportion,
        }
