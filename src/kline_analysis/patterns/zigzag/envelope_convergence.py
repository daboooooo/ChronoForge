"""包络线收敛/平行形态识别器。

依据 chart_patterns_reference.md §3.1.4 / §3.1.5。
同一识别器覆盖 4 类平行形态 + 3 类收敛形态：
- 平行：``rising_channel`` / ``falling_channel`` / ``rising_flag`` / ``falling_flag``
- 收敛：``rising_wedge`` / ``falling_wedge`` / ``triangle``

判定基于峰包络线（阻力）与谷包络线（支撑）的斜率关系与 index 区间重叠度。
5 维评分：overlap_ratio / convergence_degree / touch_count / duration / apex_proximity。

方向均为 ``NEUTRAL``（整理形态，需配合突破方向决定交易含义）。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ...constants import DURATION_FULL_SCORE_SPAN
from ...structure.models import Envelope, PoleType
from .._common import bar_timestamp
from ..models import Pattern, PatternDirection, PatternType
from ..registry import PatternRecognizer
from ._common import (
    clamp01,
    envelope_pair_extra_data,
    envelope_pair_geometry,
    envelope_pair_involved_tentative,
    filter_confirmed_envelopes,
    weighted_score,
)

if TYPE_CHECKING:
    from ..context import RecognitionContext


# 5 维评分权重（chart_patterns_reference.md §3.1.5 评分表）
ENVELOPE_CONVERGENCE_WEIGHTS: dict[str, float] = {
    "overlap_ratio": 0.25,
    "convergence_degree": 0.25,
    "touch_count": 0.20,
    "duration": 0.15,
    "apex_proximity": 0.15,
}

# 形态分类阈值（对齐 v1 peak_valley.py:1745-1754）
SLOPE_RATIO_PARALLEL_THRESHOLD = 0.05  # |1 - slope_ratio| < 0.05 视为平行（v1 一致）
# 通道/旗形分界：斜率先按包络线起始价格均值归一化（peak.k / price_ref），
# 再与归一化阈值比较。v1 的原始阈值 peak.k > 0.3 仅适用于中等价格量级（~100），
# 高价标的（如 BTC）的缓斜率会被原始阈值漏判，因此 v3 保留归一化方案
# （plan 2026-08-13 F17/F19 决议：归一化阈值与同号要求必须保留）。
STEEP_SLOPE_THRESHOLD_NORMALIZED = 0.003  # 归一化斜率阈值（价格比例/index）
# 顶点接近度评分基准（距收敛顶点 ≤ 50 根 K 线得满分）
APEX_FULL_SCORE_DISTANCE = 50
# 触点数评分基准（两条包络线共穿过 ≥ 8 个反转点得满分）
TOUCH_FULL_SCORE = 8


class EnvelopeConvergenceRecognizer(PatternRecognizer):
    """包络线收敛/平行形态识别器。

    遍历 ``ctx.envelopes`` 中所有 (peak_envelope, valley_envelope) 对，
    按斜率关系与重叠度判定具体子类型，并计算 5 维评分。
    """

    def __init__(self) -> None:
        self.direction = PatternDirection.NEUTRAL

    def recognize(self, ctx: RecognitionContext) -> list[Pattern]:
        # 排除起点为 TENTATIVE 的 envelope（终点 TENTATIVE 的保留并经
        # has_tentative_points 标记交信号层过滤）：收敛/平行形态依赖 envelope
        # 端点精确位置，末尾的 TENTATIVE 端点会扭曲斜率关系与重叠度判定（look-ahead 防护）。
        envelopes = filter_confirmed_envelopes(ctx.envelopes)
        if len(envelopes) < 2:
            return []

        # 按类型分组：peak / valley
        peaks = [e for e in envelopes if e.start_point.pole_type in (PoleType.HH, PoleType.LH)]
        valleys = [e for e in envelopes if e.start_point.pole_type in (PoleType.HL, PoleType.LL)]
        if not peaks or not valleys:
            return []

        patterns: list[Pattern] = []
        seen_pairs: set[tuple[int, int, int, int]] = set()
        for peak in peaks:
            for valley in valleys:
                # 去重：同一 (peak_start, peak_end, valley_start, valley_end) 只处理一次
                key = (
                    peak.start_point.index,
                    peak.end_point.index,
                    valley.start_point.index,
                    valley.end_point.index,
                )
                if key in seen_pairs:
                    continue
                seen_pairs.add(key)

                pat = self._try_build(ctx, peak, valley)
                if pat is not None:
                    patterns.append(pat)
        return patterns

    def _try_build(
        self,
        ctx: RecognitionContext,
        peak: Envelope,
        valley: Envelope,
    ) -> Pattern | None:
        cfg = ctx.config

        # 1. index 区间必须有重叠
        overlap_start = max(peak.start_point.index, valley.start_point.index)
        overlap_end = min(peak.end_point.index, valley.end_point.index)
        if overlap_end <= overlap_start:
            return None

        # 2. 时间区域重叠约束（基准为较长包络线长度）
        peak_len = peak.end_point.index - peak.start_point.index
        valley_len = valley.end_point.index - valley.start_point.index
        longer_len = max(peak_len, valley_len)
        if longer_len <= 0:
            return None
        overlap_len = overlap_end - overlap_start
        overlap_ratio = overlap_len / longer_len
        if overlap_ratio < cfg.env_min_overlap_ratio:
            return None

        # 3. 形态子类型判定（chart_patterns_reference.md §3.1.4 形态分类表）
        pattern_type = self._classify_pattern(peak, valley)
        if pattern_type is None:
            # valley.k ≤ peak.k 为发散形态，当前不识别
            return None

        return self._build_pattern(
            ctx,
            peak=peak,
            valley=valley,
            pattern_type=pattern_type,
            overlap_ratio=overlap_ratio,
            overlap_start=overlap_start,
            overlap_end=overlap_end,
        )

    @staticmethod
    def _classify_pattern(peak: Envelope, valley: Envelope) -> str | None:
        """按斜率关系判定形态子类型。

        Returns:
            形态类型字符串，发散形态返回 ``None``（当前不识别）。
        """
        peak_k = peak.k
        valley_k = valley.k

        # 平行判定：两线斜率需同号（或均为 0）且比值接近 1。
        # 两线方向相反（一正一负）时即使 |slope_ratio| ≈ 1 也不是平行而是收敛/发散。
        same_sign = (peak_k >= 0 and valley_k >= 0) or (peak_k <= 0 and valley_k <= 0)
        if same_sign:
            if valley_k == 0:
                slope_ratio = 1.0 if peak_k == 0 else float("inf")
            else:
                slope_ratio = abs(peak_k / valley_k)
            is_parallel = abs(1.0 - slope_ratio) < SLOPE_RATIO_PARALLEL_THRESHOLD
        else:
            is_parallel = False

        if is_parallel:
            # 平行：通道（陡） vs 旗形（缓）
            # peak.k 单位为价格/index，按包络线起始价格均值归一化后与阈值比较。
            price_ref = (abs(peak.start_point.pole) + abs(valley.start_point.pole)) / 2.0
            if price_ref <= 0:
                price_ref = 1.0
            peak_k_norm = peak_k / price_ref
            if peak_k_norm > STEEP_SLOPE_THRESHOLD_NORMALIZED:
                return PatternType.RISING_CHANNEL.value
            if 0.0 < peak_k_norm <= STEEP_SLOPE_THRESHOLD_NORMALIZED:
                return PatternType.RISING_FLAG.value
            if peak_k_norm < -STEEP_SLOPE_THRESHOLD_NORMALIZED:
                return PatternType.FALLING_CHANNEL.value
            return PatternType.FALLING_FLAG.value

        # 收敛：valley.k > peak.k
        if valley_k > peak_k:
            if peak_k > 0:
                return PatternType.RISING_WEDGE.value
            if valley_k < 0:
                return PatternType.FALLING_WEDGE.value
            return PatternType.TRIANGLE.value

        # valley.k ≤ peak.k：发散形态（喇叭型），当前不识别
        return None

    def _build_pattern(
        self,
        ctx: RecognitionContext,
        *,
        peak: Envelope,
        valley: Envelope,
        pattern_type: str,
        overlap_ratio: float,
        overlap_start: int,
        overlap_end: int,
    ) -> Pattern:
        # === 5 维评分（chart_patterns_reference.md §3.1.5 评分表）===

        # 1. 重叠度（0-1）
        overlap_score = clamp01(overlap_ratio)

        # 2. 收敛程度
        convergence_degree = self._convergence_degree(peak, valley)

        # 3. 触点数
        touch_count_score = clamp01((peak.weight + valley.weight) / TOUCH_FULL_SCORE)

        # 4. 持续时间：index_span / 100
        index_span = max(
            peak.end_point.index - peak.start_point.index,
            valley.end_point.index - valley.start_point.index,
        )
        duration_score = clamp01(index_span / DURATION_FULL_SCORE_SPAN)

        # 5. 顶点接近度
        apex_index = self._compute_apex_index(peak, valley)
        if apex_index is None or apex_index < 0:
            apex_proximity = 0.0
        else:
            # 距离取末段 index 到顶点的距离
            ref_index = max(peak.end_point.index, valley.end_point.index)
            distance = abs(apex_index - ref_index)
            apex_proximity = clamp01(1.0 - distance / APEX_FULL_SCORE_DISTANCE)

        sub_scores = {
            "overlap_ratio": overlap_score,
            "convergence_degree": convergence_degree,
            "touch_count": touch_count_score,
            "duration": duration_score,
            "apex_proximity": apex_proximity,
        }
        total = weighted_score(sub_scores, ENVELOPE_CONVERGENCE_WEIGHTS)

        # === Pattern 主直线：取峰包络线作为主体（阻力线） ===
        k = peak.k
        b = peak.b

        # === 时间区间 / 段数 / 波动率 / TENTATIVE 检查（共享 helper） ===
        start_index, end_index, volatility = envelope_pair_geometry(peak, valley)
        start_ts = bar_timestamp(ctx.bars, start_index)
        end_ts = bar_timestamp(ctx.bars, end_index)

        # 段数：用形态覆盖区间内的反转点数估算（粗略）
        pts_in_range = [p for p in ctx.reversal_points if start_index <= p.index <= end_index]
        segments_count = max(len(pts_in_range) - 1, 1)

        tentative = envelope_pair_involved_tentative(peak, valley)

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
            extra_data=envelope_pair_extra_data(
                peak,
                valley,
                {
                    "overlap_ratio": overlap_ratio,
                    "convergence_degree": convergence_degree,
                    "apex_index": apex_index if apex_index is not None else -1,
                    "index_span": index_span,
                    # 突破价位：峰包络线终点的实际极值价位（保证为正）
                    # pattern.b 是峰包络线截距（index=0 处价格），可能为负，
                    # 不适合直接用作 breakout_level。
                    "breakout_level": peak.end_point.pole,
                },
            ),
            direction=self.direction,
            order=0,
            has_tentative_points=tentative,
        )

    @staticmethod
    def _convergence_degree(peak: Envelope, valley: Envelope) -> float:
        """收敛程度评分。

        - 收敛形态（楔形/三角形）：``1 - min(|slope_diff| / |peak.k|, 1)``
        - 平行形态（通道/旗形）：``1 - |1 - slope_ratio|``
        """
        peak_k = peak.k
        valley_k = valley.k
        slope_diff = abs(peak_k - valley_k)

        # 判断是否为平行形态（与 _classify_pattern 保持一致：需同号）
        same_sign = (peak_k >= 0 and valley_k >= 0) or (peak_k <= 0 and valley_k <= 0)
        if same_sign:
            if valley_k == 0:
                slope_ratio = 1.0 if peak_k == 0 else float("inf")
            else:
                slope_ratio = abs(peak_k / valley_k)
            is_parallel = abs(1.0 - slope_ratio) < SLOPE_RATIO_PARALLEL_THRESHOLD
        else:
            is_parallel = False

        if is_parallel:
            # 平行形态：两斜率越接近，得分越高
            return clamp01(1.0 - abs(1.0 - slope_ratio))

        # 收敛形态：slope_diff 相对 peak.k 越小越接近完全收敛
        if abs(peak_k) < 1e-9:
            # peak.k ≈ 0 且非平行：三角形/水平收敛，按 valley.k 主导
            if abs(valley_k) < 1e-9:
                return 1.0
            return clamp01(1.0 - min(slope_diff / abs(valley_k), 1.0))
        return clamp01(1.0 - min(slope_diff / abs(peak_k), 1.0))

    @staticmethod
    def _compute_apex_index(peak: Envelope, valley: Envelope) -> int | None:
        """计算两条包络线交点（收敛顶点）的 index。

        解方程：peak.k × x + peak.b = valley.k × x + valley.b
        => x = (valley.b - peak.b) / (peak.k - valley.k)

        Returns:
            交点 index（四舍五入到整数）；两线平行返回 ``None``。
        """
        k_diff = peak.k - valley.k
        if abs(k_diff) < 1e-9:
            return None
        x = (valley.b - peak.b) / k_diff
        return int(round(x))
