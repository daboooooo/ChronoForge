"""头肩顶/底形态识别器。

依据 chart_patterns_reference.md §2.1。
- ``head_shoulder_top``：基于上升段，头部为最高峰，左右肩等高且低于头部，方向 SHORT。
- ``head_shoulder_bottom``：基于下降段，头部为最低谷，左右肩等高且高于头部，方向 LONG。
6 维评分：head_prominence / shoulder_alignment / symmetry / volume_trend /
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
    clamp01,
    is_point_breaking_pattern,
    line_through,
    line_value_at,
    points_level_aligned,
    points_level_gap,
    pole_peaks_valleys,
    segment_volume_sum,
    weighted_score,
)

if TYPE_CHECKING:
    from ..context import RecognitionContext


# 6 维评分权重（chart_patterns_reference.md §2.1 评分表）
HEAD_SHOULDER_WEIGHTS: dict[str, float] = {
    "head_prominence": 0.25,
    "shoulder_alignment": 0.20,
    "symmetry": 0.20,
    "volume_trend": 0.15,
    "complexity": 0.10,
    "time_proportion": 0.10,
}

# 形态常量
MIN_HEAD_PROMINENCE = 0.01  # 1%
SYMMETRY_THRESHOLD = 0.4
SHOULDER_DIFF_RATIO = 0.10  # × 局部平均振幅（head ± hs_max_time_span 窗口内）
COMPLEX_HEAD_TOLERANCE = 0.03  # 复合头部合并阈值：候选与区域极值相对差 ≤ 3%


class _HeadRegion:
    """复合头部区域（单头为其特例：仅含 1 个候选）。

    chart_patterns_reference.md §2.1 复杂头部（头部变体）：头部不是简单的
    V 型，可能是双 V 或 M 型等形态。聚类把相邻且价格接近（相对区域极值
    差 ≤ COMPLEX_HEAD_TOLERANCE）的头部候选合并为一个区域：

    - ``main``：区域极值点（顶取最高、底取最低），即主头。
    - ``center``：区域中点，作为对称性中心。复杂头部整体占据形态中心，
      以主头单点为对称中心会把紧邻主头的次级低点误选为左肩（对称性
      崩塌导致形态被否决）。
    - ``start_idx``/``end_idx``：区域 index 边界，供肩部搜索/颈点查找/
      量能跨度参照（单头时均等于 head.index，与 v1 行为一致）。
    """

    __slots__ = ("candidates", "main", "start_idx", "end_idx", "center")

    def __init__(self, candidates: list[ReversalPoint], is_top: bool) -> None:
        self.candidates = candidates
        self.main = (
            max(candidates, key=lambda p: p.pole)
            if is_top
            else min(candidates, key=lambda p: p.pole)
        )
        self.start_idx = candidates[0].index
        self.end_idx = candidates[-1].index
        self.center = (self.start_idx + self.end_idx) // 2

    @property
    def is_complex(self) -> bool:
        return len(self.candidates) > 1


class HeadShoulderRecognizer(PatternRecognizer):
    """头肩顶/底识别器。

    Args:
        is_top: ``True`` 识别头肩顶，``False`` 识别头肩底。
    """

    def __init__(self, is_top: bool = True) -> None:
        self.is_top = is_top
        self.pattern_type = (
            PatternType.HEAD_SHOULDER_TOP.value
            if is_top
            else PatternType.HEAD_SHOULDER_BOTTOM.value
        )
        self.direction = PatternDirection.SHORT if is_top else PatternDirection.LONG

    def recognize(self, ctx: RecognitionContext) -> list[Pattern]:
        cfg = ctx.config
        # 排除 TENTATIVE 点：头肩识别依赖头部与肩部的精确极点位置，
        # 末尾的 TENTATIVE 点可能被误选为头/肩/破坏点（look-ahead 防护）。
        points = filter_confirmed_points(ctx.reversal_points)
        if len(points) < 3:
            return []

        side: Literal["peak", "valley"] = "peak" if self.is_top else "valley"
        # 用 hs_pole_order 做显著性过滤，找出头部候选
        heads = pole_peaks_valleys(points, order=cfg.hs_pole_order, side=side)
        if not heads:
            return []

        # 同类极点（对齐 v1 end_points：v1 segments 同向，end_points 全为同类）
        side_types = (PoleType.HH, PoleType.LH) if self.is_top else (PoleType.HL, PoleType.LL)
        same_type_points = [p for p in points if p.pole_type in side_types]

        # 预计算 index 数组（升序），供 bisect 区间定位（性能优化：
        # 右/左肩搜索、外侧破坏检查、中间点提取、颈点查找从 O(n) 全扫描
        # 降为 O(log n) 定位 + 区间切片）
        st_idx = [p.index for p in same_type_points]
        # 颈线候选：与 head/肩相反侧的极点（顶取谷 HL/LL，底取峰 HH/LH）
        neck_types = (PoleType.HL, PoleType.LL) if self.is_top else (PoleType.HH, PoleType.LH)
        neck_points = [p for p in points if p.pole_type in neck_types]
        neck_idx = [p.index for p in neck_points]

        # 局部平均振幅前缀和（方案 A）：肩部对齐阈值基于 head ± hs_max_time_span
        # 窗口内相邻反转点的平均 pole 差。全数据集平均振幅会受价格量级差异
        # 失真（如 ETH 全局振幅由 $80~$4956 跨度主导，远大于局部 $230 价位
        # 的合理阈值），导致低价位区间左右肩明显不等高的形态误判为有效。
        # amp_prefix[i] = sum(|p[j].pole - p[j-1].pole|, j in [1, i])，
        # 窗口切片 [lo, hi) 的平均振幅 = (amp_prefix[hi-1] - amp_prefix[lo])
        # / (hi - lo - 1)，每 head O(1) 查询。
        span = cfg.hs_max_time_span
        all_idx = [p.index for p in points]
        amp_prefix = [0.0]
        for i in range(1, len(points)):
            amp_prefix.append(amp_prefix[-1] + abs(points[i].pole - points[i - 1].pole))

        # 头部候选聚类为复合头部区域（单头区域为特例），区域内以整体
        # 参与形态构建，不再对区域内单个候选分别搜索。
        patterns: list[Pattern] = []
        for region in self._cluster_heads(heads):
            # 局部振幅窗口以区域中点为中心（单头时 = head.index，方案 A 兼容）
            lo = bisect_left(all_idx, region.center - span)
            hi = bisect_right(all_idx, region.center + span)
            window_n = hi - lo
            if window_n >= 2:
                avg_amp = (amp_prefix[hi - 1] - amp_prefix[lo]) / (window_n - 1)
            else:
                avg_amp = 0.0
            shoulder_threshold = avg_amp * SHOULDER_DIFF_RATIO
            pats = self._try_build(
                ctx,
                region,
                same_type_points,
                st_idx,
                neck_points,
                neck_idx,
                shoulder_threshold,
            )
            patterns.extend(pats)
        return patterns

    def _cluster_heads(self, heads: list[ReversalPoint]) -> list[_HeadRegion]:
        """将相邻头部候选聚类为复合头部区域。

        链式合并：候选与当前区域极值的相对差 ≤ COMPLEX_HEAD_TOLERANCE
        时并入同一区域（参照区域极值而非相邻候选，防止长链漂移）。
        单头区域（未合并）与 v1 单点 head 行为一致。
        """
        regions: list[_HeadRegion] = []
        cur: list[ReversalPoint] = []
        for h in heads:
            if not cur:
                cur = [h]
                continue
            if self.is_top:
                ext = max(p.pole for p in cur)
            else:
                ext = min(p.pole for p in cur)
            if abs(h.pole - ext) <= COMPLEX_HEAD_TOLERANCE * ext:
                cur.append(h)
            else:
                regions.append(_HeadRegion(cur, self.is_top))
                cur = [h]
        if cur:
            regions.append(_HeadRegion(cur, self.is_top))
        return regions

    def _try_build(
        self,
        ctx: RecognitionContext,
        region: _HeadRegion,
        same_type_points: list[ReversalPoint],
        st_idx: list[int],
        neck_points: list[ReversalPoint],
        neck_idx: list[int],
        shoulder_threshold: float,
    ) -> list[Pattern]:
        """区域构建 + 失败回退主头单点构建。

        聚类仅凭价格接近（≤ COMPLEX_HEAD_TOLERANCE）合并候选，无法
        区分"次头"与"价格恰好接近的左肩"——两者与主头的相对差都可能
        落在容差内，且中间反弹幅度同构（实测复合头对 +3.3% 与左肩对
        +3.4% 无法用结构判据分离）。当区域构建无产出（左肩区间被区域
        左边界压缩后无对齐候选）时，回退为主头单点构建（v1 行为）：
        左肩区间恢复到 [head.index - span, head.index)，真左肩重新成为
        候选。单头区域（is_complex=False）与区域构建等价，不回退。
        """
        patterns = self._build_for_region(
            ctx,
            region,
            same_type_points,
            st_idx,
            neck_points,
            neck_idx,
            shoulder_threshold,
        )
        if not patterns and region.is_complex:
            single = _HeadRegion([region.main], self.is_top)
            patterns = self._build_for_region(
                ctx,
                single,
                same_type_points,
                st_idx,
                neck_points,
                neck_idx,
                shoulder_threshold,
            )
        return patterns

    def _build_for_region(
        self,
        ctx: RecognitionContext,
        region: _HeadRegion,
        same_type_points: list[ReversalPoint],
        st_idx: list[int],
        neck_points: list[ReversalPoint],
        neck_idx: list[int],
        shoulder_threshold: float,
    ) -> list[Pattern]:
        """复合头部感知的构建策略（v1 find_head_shoulder 的复杂头部扩展）。

        1. 右肩搜索区间 (region.end_idx, +hs_max_time_span]：右肩须在
           整个头部区域右侧
        2. 对每个右肩，在 [region.start_idx - hs_max_time_span,
           region.start_idx) 倒序找左肩，逐候选检查：对齐 → 破坏 →
           prominence → 对称性（以 region.center 为中心）。对称性不足的
           候选不终止搜索（回溯），继续向左找更对称的左肩——v1 的
           greedy break 会把紧邻主头的次级低点（实为复合头部成分）
           误选为左肩，导致对称性崩塌、形态整体被否决。
        3. shoulder_points（肩间同类点）数量检查：单头区域含 head
           （v1 语义）；复合头区域排除区域内点（头部结构不计杂点）
        4. 每个 (region, right, left) 组合产出一个 Pattern，head 取主头

        shoulder_threshold 为区域中点 ± hs_max_time_span 窗口内局部平均
        振幅 × SHOULDER_DIFF_RATIO（方案 A，替代 v1 的全数据集平均振幅）。

        性能优化：右/左肩候选区间通过 bisect 在 st_idx 上定位后倒序切片，
        避免全量 O(n) 扫描；区间边界与原 continue/break 条件严格等价。
        """
        cfg = ctx.config
        head = region.main
        patterns: list[Pattern] = []

        # 头部区域内部点数约束：区域内同类点（主头/次头/内部波动）
        # ≤ MAX_HEAD_POINTS，防止聚类把过宽的多重波动结构合并为
        # 复合头（文档 §2.1：再复杂的头部形态，就不应当做头肩型，
        # 而是看成其它形态）。单头区域恒通过（仅 1 点）。
        reg_lo = bisect_left(st_idx, region.start_idx)
        reg_hi = bisect_right(st_idx, region.end_idx)
        if reg_hi - reg_lo > MAX_HEAD_POINTS:
            return []

        # 1. 找所有有效右肩（倒序遍历，对齐 v1:898-923）
        # 有效区间 (region.end_idx, region.end_idx + hs_max_time_span]
        rs_lo = bisect_right(st_idx, region.end_idx)
        rs_hi = bisect_right(st_idx, region.end_idx + cfg.hs_max_time_span)
        right_shoulders: list[ReversalPoint] = []
        for ci in range(rs_hi - 1, rs_lo - 1, -1):
            candidate = same_type_points[ci]
            if not self._is_shoulder_lower_than_head(head, candidate):
                continue
            # 右肩右侧破坏检查（对齐 v1:915-921）
            if self._has_breaking_right(
                candidate,
                same_type_points,
                st_idx,
                cfg.hs_shoulder_check_span,
            ):
                continue
            right_shoulders.append(candidate)

        if not right_shoulders:
            return []

        # 2. 对每个右肩找有效左肩（含对称性回溯）
        # 有效区间 [region.start_idx - hs_max_time_span, region.start_idx)
        ls_lo = bisect_left(st_idx, region.start_idx - cfg.hs_max_time_span)
        ls_hi = bisect_left(st_idx, region.start_idx)
        for right in right_shoulders:
            left_shoulder: ReversalPoint | None = None
            left_symmetry = 0.0
            for ci in range(ls_hi - 1, ls_lo - 1, -1):
                candidate = same_type_points[ci]
                if not points_level_aligned(right, candidate, shoulder_threshold):
                    continue
                # 左肩左侧破坏检查（对齐 v1:948-954）
                if self._has_breaking_left(
                    candidate,
                    same_type_points,
                    st_idx,
                    cfg.hs_shoulder_check_span,
                ):
                    continue
                # prominence 候选级检查：与头几乎等高的候选实为头部成分
                # （三重顶边缘），跳过继续找更远的左肩
                if not self._is_shoulder_lower_than_head(head, candidate):
                    continue
                sym = self._symmetry_score(region.center, candidate.index, right.index)
                if sym < SYMMETRY_THRESHOLD:
                    continue  # 对称性不足，回溯更远的左肩候选
                left_shoulder = candidate
                left_symmetry = sym
                break  # 取第一个通过对称性的左肩

            if left_shoulder is None:
                continue

            # 3. 肩间同类点数量检查（对齐 v1:974-977）
            # - 单头区域：mid_points 含 head（v1 的 shoulder_points 包含
            #   head，head_complexity ≥ 1），与 v1/golden 行为完全一致
            # - 复合头区域：mid_points 排除区域内点（主头/次头/内部波动
            #   属头部结构，不计杂点；区域内点数已由区域点数约束单独
            #   限制 ≤ MAX_HEAD_POINTS，避免复合头被杂点上限双重惩罚）
            mid_lo = bisect_right(st_idx, left_shoulder.index)
            mid_hi = bisect_left(st_idx, right.index)
            if region.is_complex:
                mid_points = [
                    p
                    for p in same_type_points[mid_lo:mid_hi]
                    if not (region.start_idx <= p.index <= region.end_idx)
                ]
            else:
                mid_points = same_type_points[mid_lo:mid_hi]
            if len(mid_points) > MAX_HEAD_POINTS:
                continue

            # 4. 构建形态（对称性已在左肩搜索中通过）
            pat = self._build_pattern(
                ctx,
                region,
                left_shoulder,
                right,
                mid_points,
                left_symmetry,
                neck_points,
                neck_idx,
            )
            patterns.append(pat)

        return patterns

    @staticmethod
    def _symmetry_score(center: int, left_idx: int, right_idx: int) -> float:
        """以 center 为对称中心计算左右时间对称性（对齐 v1:982-987）。"""
        left_span = center - left_idx
        if left_span <= 0:
            return 0.0
        time_ratio = (right_idx - center) / left_span
        return 1.0 - min(abs(1.0 - time_ratio), 1.0)

    def _is_shoulder_lower_than_head(self, head: ReversalPoint, shoulder: ReversalPoint) -> bool:
        """头部突出度筛选：肩部明显低于（顶）/高于（底）头部。"""
        if self.is_top:
            return shoulder.pole < head.pole * (1.0 - MIN_HEAD_PROMINENCE)
        return shoulder.pole > head.pole * (1.0 + MIN_HEAD_PROMINENCE)

    def _has_breaking_right(
        self,
        right_shoulder: ReversalPoint,
        same_type_points: list[ReversalPoint],
        st_idx: list[int],
        check_span: int,
    ) -> bool:
        """检查右肩右侧 check_span 内是否有破坏形态的点（对齐 v1:915-921）。

        仅检查同类极点（v1 end_points 全为同类）。
        v1 条件: ``p.index < candidate.index + shoulder_check_span``
        有效区间 (rs.index, rs.index + check_span)，bisect 定位后切片。
        """
        is_peak = self.is_top
        lo = bisect_right(st_idx, right_shoulder.index)
        hi = bisect_left(st_idx, right_shoulder.index + check_span)
        for p in same_type_points[lo:hi]:
            if is_point_breaking_pattern(p, right_shoulder, is_peak):
                return True
        return False

    def _has_breaking_left(
        self,
        left_shoulder: ReversalPoint,
        same_type_points: list[ReversalPoint],
        st_idx: list[int],
        check_span: int,
    ) -> bool:
        """检查左肩左侧 check_span 内是否有破坏形态的点（对齐 v1:948-954）。

        仅检查同类极点（v1 end_points 全为同类）。
        v1 条件: ``candidate.index - shoulder_check_span < p.index``
        有效区间 (ls.index - check_span, ls.index)，bisect 定位后切片。
        """
        is_peak = self.is_top
        lo = bisect_right(st_idx, left_shoulder.index - check_span)
        hi = bisect_left(st_idx, left_shoulder.index)
        for p in same_type_points[lo:hi]:
            if is_point_breaking_pattern(p, left_shoulder, is_peak):
                return True
        return False

    def _build_pattern(
        self,
        ctx: RecognitionContext,
        region: _HeadRegion,
        left: ReversalPoint,
        right: ReversalPoint,
        mid_points: list[ReversalPoint],
        symmetry_score: float,
        neck_points: list[ReversalPoint],
        neck_idx: list[int],
    ) -> Pattern:
        cfg = ctx.config
        bars = ctx.bars
        head = region.main

        # 颈线计算：
        # - legacy: 左右肩极值的算术平均（水平颈线，简化处理）
        # - 非 legacy: 连接左肩-头部区域之间、头部区域-右肩之间的谷/峰的
        #   真实斜线（chart_patterns_reference.md §2.1：颈线连接两回调极值）；
        #   复合头部的颈点在肩与区域边界之间查找（单头区域边界 = head，
        #   与 v1 一致）
        # P1-1 修正：使用入口已过滤的 confirmed 点（非 ctx.reversal_points），
        # 避免颈线依赖 TENTATIVE 点导致 has_tentative_points 标记错误。
        if cfg.is_legacy_neckline:
            neck_k = 0.0
            neck_b = (left.pole + right.pole) / 2.0
        else:
            left_neck = self._find_neck_point(
                neck_points,
                neck_idx,
                left.index,
                region.start_idx,
            )
            right_neck = self._find_neck_point(
                neck_points,
                neck_idx,
                region.end_idx,
                right.index,
            )
            if left_neck is not None and right_neck is not None:
                neck_k, neck_b = line_through(left_neck, right_neck)
            else:
                # 找不到合适的颈点（数据不足），回退到 legacy
                neck_k = 0.0
                neck_b = (left.pole + right.pole) / 2.0

        # neckline_rate 取右肩 index 处的颈线值（突破参考价）
        neckline = line_value_at(neck_k, neck_b, right.index)

        # 段量能（每根平均，消除段长差异使头部与肩部可比）
        # 肩段跨度 = 肩到头部区域边界；头部量能覆盖整个区域
        # （单头区域边界 = head.index，与 v1 一致）
        ls_span = max(region.start_idx - left.index, 1)
        rs_span = max(right.index - region.end_idx, 1)
        ls_vol = segment_volume_sum(bars, left.index, region.start_idx) / ls_span
        head_vol = segment_volume_sum(bars, region.start_idx - 1, region.end_idx + 1) / (
            region.end_idx - region.start_idx + 3
        )
        rs_vol = segment_volume_sum(bars, region.end_idx, right.index) / rs_span

        sub_scores = self._score(
            head=head,
            left=left,
            right=right,
            mid_points=mid_points,
            symmetry_score=symmetry_score,
            ls_vol=ls_vol,
            head_vol=head_vol,
            rs_vol=rs_vol,
            max_time_span=cfg.hs_max_time_span,
            is_legacy_volume_trend=cfg.is_legacy_volume_trend,
        )
        total = weighted_score(sub_scores, HEAD_SHOULDER_WEIGHTS)

        return Pattern(
            type=self.pattern_type,
            k=neck_k,
            b=neck_b,
            start_index=left.index,
            start_timestamp=left.timestamp,
            end_index=right.index,
            end_timestamp=right.timestamp,
            segments_count=2,
            volatility=abs(head.pole - neckline) / neckline if neckline != 0 else 0.0,
            sub_scores=sub_scores,
            total_score=total,
            extra_data={
                "head_index": head.index,
                "head_pole": head.pole,
                "is_complex_head": region.is_complex,
                "head_indexes": [p.index for p in region.candidates],
                "left_shoulder_index": left.index,
                "left_shoulder_pole": left.pole,
                "right_shoulder_index": right.index,
                "right_shoulder_pole": right.pole,
                "neckline_rate": neckline,
                "neckline_k": neck_k,
                "neckline_b": neck_b,
                "head_complexity": len(mid_points),
                "left_shoulder_volume": ls_vol,
                "head_volume": head_vol,
                "right_shoulder_volume": rs_vol,
            },
            direction=self.direction,
            order=0,
            has_tentative_points=False,  # TENTATIVE 已在 recognize 入口过滤
        )

    def _find_neck_point(
        self,
        neck_points: list[ReversalPoint],
        neck_idx: list[int],
        start_idx: int,
        end_idx: int,
    ) -> ReversalPoint | None:
        """找到 ``(start_idx, end_idx)`` 区间内最显著的颈点。

        头肩顶：返回最低的谷（HL/LL）。
        头肩底：返回最高的峰（HH/LH）。
        区间为开区间，排除端点（左肩/头部/右肩本身）。

        性能优化：neck_points 已按 pole_type 预过滤（recognize 入口），
        此处仅用 bisect 定位开区间后取极值。
        """
        lo = bisect_right(neck_idx, start_idx)
        hi = bisect_left(neck_idx, end_idx)
        candidates = neck_points[lo:hi]
        if not candidates:
            return None
        if self.is_top:
            return min(candidates, key=lambda p: p.pole)
        return max(candidates, key=lambda p: p.pole)

    def _score(
        self,
        *,
        head: ReversalPoint,
        left: ReversalPoint,
        right: ReversalPoint,
        mid_points: list[ReversalPoint],
        symmetry_score: float,
        ls_vol: float,
        head_vol: float,
        rs_vol: float,
        max_time_span: int,
        is_legacy_volume_trend: bool,
    ) -> dict[str, float]:
        is_peak = self.is_top

        # head_prominence: 头部相对最高肩的突出比例，标准 = 5%
        ref_shoulder = max(left.pole, right.pole) if is_peak else min(left.pole, right.pole)
        if ref_shoulder == 0:
            prominence = 0.0
        elif is_peak:
            prominence = (head.pole - ref_shoulder) / ref_shoulder
        else:
            prominence = (ref_shoulder - head.pole) / ref_shoulder
        head_prominence = clamp01(prominence / 0.05)

        # shoulder_alignment: 左右肩等高
        gap = points_level_gap(left, right)
        ref_pole = max(left.pole, right.pole) or 1.0
        shoulder_alignment = clamp01(1.0 - min(gap / ref_pole, 1.0))

        # symmetry
        symmetry = clamp01(symmetry_score)

        # volume_trend
        if is_legacy_volume_trend:
            # legacy: 头肩顶 head_vol / max(LS,RS) - 1; 头肩底 max(LS,RS) / head_vol - 1
            if is_peak:
                denom = max(ls_vol, rs_vol)
                volume_trend = clamp01(head_vol / denom - 1.0) if denom > 0 else 0.0
            else:
                denom = max(ls_vol, rs_vol)
                volume_trend = clamp01(denom / head_vol - 1.0) if head_vol > 0 else 0.0
        else:
            # 新版：右肩量能萎缩（顶部派发） / 左肩量能萎缩（底部吸筹）
            if is_peak:
                volume_trend = clamp01(1.0 - min(rs_vol / ls_vol, 1.0)) if ls_vol > 0 else 0.0
            else:
                volume_trend = clamp01(1.0 - min(ls_vol / rs_vol, 1.0)) if rs_vol > 0 else 0.0

        # complexity
        complexity = clamp01(1.0 - len(mid_points) / MAX_HEAD_POINTS)

        # time_proportion
        span = right.index - left.index
        time_proportion = clamp01(1.0 - span / max_time_span) if max_time_span > 0 else 0.0

        return {
            "head_prominence": head_prominence,
            "shoulder_alignment": shoulder_alignment,
            "symmetry": symmetry,
            "volume_trend": volume_trend,
            "complexity": complexity,
            "time_proportion": time_proportion,
        }
