"""包络线发散（喇叭型）形态识别器。

依据 chart_patterns_reference.md §3.1.1(4) / §3.1.5。
覆盖 3 类发散形态：
- ``rising_broadening``：peak.k > 0 且 valley.k < peak.k（valley.k >= 0）— envelope 对判定
- ``falling_broadening``：valley.k < 0 且 peak.k > valley.k（peak.k <= 0）— envelope 对判定
- ``broadening_top``：peak.k > 0 且 valley.k < 0 — **直接扫描反转点序列**

判定方式：
- rising/falling_broadening：基于峰/谷包络线斜率关系（envelope 对）
- broadening_top：**直接扫描反转点序列**，验证 3+ 递增峰 + 2+ 递减/水平谷

broadening_top 改用直扫的原因：envelope 滑动窗口（window=20）产生的 envelope 对
重叠区过短，区内峰谷数不足以做结构验证；且 envelope 线性拟合斜率无法保证
每个峰都比前一个高。直扫方式对齐 head_shoulder 的严格极点序列检查。

方向均为 ``NEUTRAL``（整理形态，需配合突破方向决定交易含义）。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ...constants import AMPLITUDE_FULL_SCORE, DURATION_FULL_SCORE_SPAN
from ...structure._common import filter_confirmed_points, split_peaks_valleys
from ...structure.models import Envelope, PoleType, ReversalPoint
from .._common import bar_timestamp, deduplicate_patterns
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
    from ..marketdata.bar_array import BarArray


# 5 维评分权重（chart_patterns_reference.md §3.1.5 评分表 + 第 717 行喇叭型建议）
# 适用于 rising_broadening / falling_broadening（envelope 对判定）
ENVELOPE_DIVERGENCE_WEIGHTS: dict[str, float] = {
    "overlap_ratio": 0.25,
    "divergence_degree": 0.25,
    "touch_count": 0.20,
    "duration": 0.15,
    "amplitude_expansion": 0.15,
}

# 触点数评分基准（与收敛形态一致）
TOUCH_FULL_SCORE = 8
# 发散程度评分基准：归一化斜率差达到此值得满分
DIVERGENCE_FULL_SCORE_NORMALIZED = 0.01  # 1% / index
# 振幅扩张率评分基准：末段振幅为首段的此倍数得满分
AMPLITUDE_EXPANSION_FULL_SCORE_RATIO = 2.0

# === broadening_top 直扫评分权重（4 维） ===
BROADENING_TOP_WEIGHTS: dict[str, float] = {
    "peak_expansion": 0.35,  # 峰递增幅度（核心特征）
    "valley_progression": 0.25,  # 谷递减/水平程度
    "amplitude": 0.20,  # 整体振幅
    "duration": 0.20,  # 持续时间
}
# 峰扩张满分基准：末峰比首峰高 15% 得满分
PEAK_EXPANSION_FULL_SCORE = 0.15


class EnvelopeDivergenceRecognizer(PatternRecognizer):
    """包络线发散（喇叭型）形态识别器。

    覆盖 3 类发散形态（依据 chart_patterns_reference.md §3.1.1(4)）：
    - ``rising_broadening``：peak.k > 0 且 valley.k < peak.k — envelope 对判定
    - ``falling_broadening``：valley.k < 0 且 peak.k > valley.k — envelope 对判定
    - ``broadening_top``：**直接扫描反转点序列**，验证 3+ 递增峰 + 2+ 递减/水平谷

    broadening_top 不再依赖 envelope 对，改为直扫反转点序列，
    对齐 head_shoulder 的严格极点序列检查方式。
    """

    def __init__(self) -> None:
        self.direction = PatternDirection.NEUTRAL

    def recognize(self, ctx: RecognitionContext) -> list[Pattern]:
        patterns: list[Pattern] = []

        # === 1. envelope 对判定：rising / falling_broadening ===
        envelope_pats = self._scan_envelope_pairs(ctx)
        patterns.extend(envelope_pats)

        # === 2. 直扫判定：broadening_top ===
        broadening_pats = self._scan_broadening_top_direct(ctx)
        patterns.extend(broadening_pats)

        return patterns

    # ------------------------------------------------------------------
    # envelope 对判定（rising / falling_broadening）
    # ------------------------------------------------------------------

    def _scan_envelope_pairs(self, ctx: RecognitionContext) -> list[Pattern]:
        """envelope 对判定：识别 rising / falling_broadening。

        broadening_top 不再从此路径产出（改由直扫路径处理）。
        """
        # 排除 TENTATIVE 端点的 envelope：发散形态依赖 envelope 端点精确位置
        envelopes = filter_confirmed_envelopes(ctx.envelopes)
        if len(envelopes) < 2:
            return []

        peaks = [e for e in envelopes if e.start_point.pole_type in (PoleType.HH, PoleType.LH)]
        valleys = [e for e in envelopes if e.start_point.pole_type in (PoleType.HL, PoleType.LL)]
        if not peaks or not valleys:
            return []

        patterns: list[Pattern] = []
        seen_pairs: set[tuple[int, int, int, int]] = set()
        for peak in peaks:
            for valley in valleys:
                key = (peak.start_point.index, peak.end_point.index,
                       valley.start_point.index, valley.end_point.index)
                if key in seen_pairs:
                    continue
                seen_pairs.add(key)

                pat = self._try_build_envelope_pair(ctx, peak, valley)
                if pat is not None:
                    patterns.append(pat)
        return patterns

    def _try_build_envelope_pair(
        self,
        ctx: RecognitionContext,
        peak: Envelope,
        valley: Envelope,
    ) -> Pattern | None:
        """envelope 对判定 rising / falling_broadening（不含 broadening_top）。"""
        cfg = ctx.config

        # 1. index 区间必须有重叠
        overlap_start = max(peak.start_point.index, valley.start_point.index)
        overlap_end = min(peak.end_point.index, valley.end_point.index)
        if overlap_end <= overlap_start:
            return None

        # 2. 时间区域重叠约束
        peak_len = peak.end_point.index - peak.start_point.index
        valley_len = valley.end_point.index - valley.start_point.index
        longer_len = max(peak_len, valley_len)
        if longer_len <= 0:
            return None
        overlap_len = overlap_end - overlap_start
        overlap_ratio = overlap_len / longer_len
        if overlap_ratio < cfg.ed_min_overlap_ratio:
            return None

        # 3. 形态子类型判定（仅 rising / falling，broadening_top 由直扫处理）
        pattern_type = self._classify_envelope_pattern(peak, valley)
        if pattern_type is None:
            return None

        # 4. 最小发散约束
        slope_diff = abs(peak.k - valley.k)
        if slope_diff < cfg.ed_min_divergence:
            return None

        return self._build_envelope_pattern(
            ctx, peak=peak, valley=valley,
            pattern_type=pattern_type,
            overlap_ratio=overlap_ratio,
            overlap_start=overlap_start,
            overlap_end=overlap_end,
        )

    @staticmethod
    def _classify_envelope_pattern(peak: Envelope, valley: Envelope) -> str | None:
        """按斜率关系判定发散形态子类型（仅 rising / falling，不含 broadening_top）。

        Returns:
            形态类型字符串，收敛形态或 broadening_top 条件返回 ``None``。
        """
        peak_k = peak.k
        valley_k = valley.k

        # 收敛形态：valley.k > peak.k，不处理
        if valley_k > peak_k:
            return None

        # broadening_top 条件（peak.k > 0 且 valley.k < 0）：改由直扫路径处理
        if peak_k > 0 and valley_k < 0:
            return None

        # rising_broadening：peak.k > 0 且 valley.k < peak.k（valley.k >= 0）
        if peak_k > 0 and valley_k < peak_k:
            return PatternType.RISING_BROADENING.value
        # falling_broadening：valley.k < 0 且 peak.k > valley.k（peak.k <= 0）
        if valley_k < 0 and peak_k > valley_k:
            return PatternType.FALLING_BROADENING.value

        return None

    def _build_envelope_pattern(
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
        """构建 rising / falling_broadening 的 Pattern（5 维评分）。"""
        # 1. 重叠度
        overlap_score = clamp01(overlap_ratio)
        # 2. 发散程度
        divergence_degree = self._divergence_degree(peak, valley)
        # 3. 触点数
        touch_count_score = clamp01((peak.weight + valley.weight) / TOUCH_FULL_SCORE)
        # 4. 持续时间
        index_span = max(
            peak.end_point.index - peak.start_point.index,
            valley.end_point.index - valley.start_point.index,
        )
        duration_score = clamp01(index_span / DURATION_FULL_SCORE_SPAN)
        # 5. 振幅扩张率
        amplitude_expansion = self._amplitude_expansion(
            peak, valley, overlap_start, overlap_end
        )

        sub_scores = {
            "overlap_ratio": overlap_score,
            "divergence_degree": divergence_degree,
            "touch_count": touch_count_score,
            "duration": duration_score,
            "amplitude_expansion": amplitude_expansion,
        }
        total = weighted_score(sub_scores, ENVELOPE_DIVERGENCE_WEIGHTS)

        k = peak.k
        b = peak.b
        start_index, end_index, volatility = envelope_pair_geometry(peak, valley)
        start_ts = bar_timestamp(ctx.bars, start_index)
        end_ts = bar_timestamp(ctx.bars, end_index)

        pts_in_range = [
            p for p in ctx.reversal_points
            if start_index <= p.index <= end_index
        ]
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
                peak, valley,
                {
                    "overlap_ratio": overlap_ratio,
                    "divergence_degree": divergence_degree,
                    "amplitude_expansion": amplitude_expansion,
                    "index_span": index_span,
                    "breakout_level": peak.end_point.pole,
                },
            ),
            direction=self.direction,
            order=0,
            has_tentative_points=tentative,
        )

    @staticmethod
    def _divergence_degree(peak: Envelope, valley: Envelope) -> float:
        """发散程度评分：归一化斜率差。"""
        slope_diff = abs(peak.k - valley.k)
        price_ref = (abs(peak.start_point.pole) + abs(valley.start_point.pole)) / 2.0
        if price_ref <= 0:
            price_ref = 1.0
        slope_diff_norm = slope_diff / price_ref
        return clamp01(slope_diff_norm / DIVERGENCE_FULL_SCORE_NORMALIZED)

    @staticmethod
    def _amplitude_expansion(
        peak: Envelope,
        valley: Envelope,
        overlap_start: int,
        overlap_end: int,
    ) -> float:
        """振幅扩张率评分：末段振幅 / 首段振幅。"""
        start_peak_val = peak.k * overlap_start + peak.b
        start_valley_val = valley.k * overlap_start + valley.b
        start_amplitude = start_peak_val - start_valley_val

        end_peak_val = peak.k * overlap_end + peak.b
        end_valley_val = valley.k * overlap_end + valley.b
        end_amplitude = end_peak_val - end_valley_val

        if start_amplitude <= 0:
            return 0.0
        return clamp01(end_amplitude / start_amplitude / AMPLITUDE_EXPANSION_FULL_SCORE_RATIO)

    # ------------------------------------------------------------------
    # 直扫判定（broadening_top）
    # ------------------------------------------------------------------

    def _scan_broadening_top_direct(self, ctx: RecognitionContext) -> list[Pattern]:
        """直接扫描反转点序列识别 broadening_top。

        对齐 head_shoulder 的滑动窗口搜索方式：
        1. 合并 peaks + valleys 按 index 升序
        2. 在 [min_points, max_points] 范围内滑动窗口
        3. 每个窗口验证 broadening_top 结构（3+ 递增峰 + 2+ 递减/水平谷）
        4. 应用幅度过滤、前置上升趋势验证
        5. 4 维评分 + 去重
        """
        cfg = ctx.config
        min_points = cfg.bt_min_points
        max_points = cfg.bt_max_points

        confirmed = filter_confirmed_points(ctx.reversal_points)
        peaks, valleys = split_peaks_valleys(confirmed)

        # 至少 3 峰 2 谷
        if len(peaks) < 3 or len(valleys) < 2:
            return []

        # 合并并按 index 升序
        all_points = sorted(peaks + valleys, key=lambda p: p.index)
        n = len(all_points)
        if n < min_points:
            return []

        max_w = min(max_points, n)
        candidates: list[Pattern] = []
        for window_size in range(min_points, max_w + 1):
            for start in range(0, n - window_size + 1):
                pat = self._try_broadening_top(
                    ctx,
                    all_points=all_points,
                    confirmed=confirmed,
                    start=start,
                    window_size=window_size,
                    min_peak_expansion=cfg.bt_min_peak_expansion,
                    min_amplitude=cfg.bt_min_amplitude,
                )
                if pat is not None and pat.total_score >= cfg.bt_min_total_score:
                    candidates.append(pat)

        return deduplicate_patterns(candidates)

    def _try_broadening_top(
        self,
        ctx: RecognitionContext,
        *,
        all_points: list[ReversalPoint],
        confirmed: list[ReversalPoint],
        start: int,
        window_size: int,
        min_peak_expansion: float,
        min_amplitude: float,
    ) -> Pattern | None:
        """尝试识别单个窗口内的 broadening_top。

        标准喇叭顶要求（chart_patterns_reference.md §3.1.1(4)）：
        - 至少 3 个递增峰（一个比一个高）
        - 至少 2 个递减/水平谷（可水平或右低左高）
        - 峰扩张幅度 ≥ 3%，整体振幅 ≥ 5%
        - "绝少在底部出现"，之前应有上升过程
        """
        window = all_points[start : start + window_size]
        w_peaks = [p for p in window if p.pole_type in (PoleType.HH, PoleType.LH)]
        w_valleys = [p for p in window if p.pole_type in (PoleType.HL, PoleType.LL)]

        # 至少 3 峰 2 谷
        if len(w_peaks) < 3 or len(w_valleys) < 2:
            return None

        # 峰递增验证（允许最多 1 个非递增点，容忍小幅噪音）
        non_increasing = sum(
            1 for i in range(1, len(w_peaks))
            if w_peaks[i].pole <= w_peaks[i - 1].pole
        )
        if non_increasing > 1:
            return None

        # 谷递减/水平验证
        # 2 个谷：不允许严格上升（必须水平或递减）
        # 3+ 个谷：允许 1 个严格上升（容忍噪音）
        increasing_valleys = sum(
            1 for i in range(1, len(w_valleys))
            if w_valleys[i].pole > w_valleys[i - 1].pole
        )
        max_allowed_inc = 1 if len(w_valleys) >= 3 else 0
        if increasing_valleys > max_allowed_inc:
            return None

        # 谷整体趋势验证：末谷不应高于首谷（喇叭顶要求谷递减或水平）
        # 允许中间有噪音上升，但整体趋势必须非上升
        if w_valleys[-1].pole > w_valleys[0].pole:
            return None

        # 峰扩张幅度过滤
        first_peak = w_peaks[0]
        last_peak = w_peaks[-1]
        if first_peak.pole <= 0:
            return None
        peak_expansion = (last_peak.pole - first_peak.pole) / first_peak.pole
        if peak_expansion < min_peak_expansion:
            return None

        # 整体振幅过滤
        max_peak = max(p.pole for p in w_peaks)
        min_valley = min(p.pole for p in w_valleys)
        mid_price = (max_peak + min_valley) / 2.0
        if mid_price <= 0:
            return None
        amplitude = (max_peak - min_valley) / mid_price
        if amplitude < min_amplitude:
            return None

        # 前置上升趋势：前一个峰不应比首峰高 5% 以上
        # 喇叭顶"绝少在底部出现"（§3.1.1(4)），之前应有上升过程
        before_peaks = [
            p for p in confirmed
            if p.index < window[0].index
            and p.pole_type in (PoleType.HH, PoleType.LH)
        ]
        if before_peaks:
            if before_peaks[-1].pole > first_peak.pole * 1.05:
                return None

        return self._build_broadening_top_pattern(
            ctx,
            window=window,
            w_peaks=w_peaks,
            w_valleys=w_valleys,
            peak_expansion=peak_expansion,
            amplitude=amplitude,
        )

    def _build_broadening_top_pattern(
        self,
        ctx: RecognitionContext,
        *,
        window: list[ReversalPoint],
        w_peaks: list[ReversalPoint],
        w_valleys: list[ReversalPoint],
        peak_expansion: float,
        amplitude: float,
    ) -> Pattern:
        """构建 broadening_top Pattern（4 维评分）。"""
        # 1. 峰扩张评分：末峰/首峰 - 1，达到 PEAK_EXPANSION_FULL_SCORE 得满分
        peak_expansion_score = clamp01(peak_expansion / PEAK_EXPANSION_FULL_SCORE)

        # 2. 谷递进评分：基于谷递减程度
        valley_progression = self._valley_progression_score(w_valleys)

        # 3. 整体振幅评分
        amplitude_score = clamp01(amplitude / AMPLITUDE_FULL_SCORE)

        # 4. 持续时间评分
        index_span = window[-1].index - window[0].index
        duration_score = clamp01(index_span / DURATION_FULL_SCORE_SPAN)

        sub_scores = {
            "peak_expansion": peak_expansion_score,
            "valley_progression": valley_progression,
            "amplitude": amplitude_score,
            "duration": duration_score,
        }
        total = weighted_score(sub_scores, BROADENING_TOP_WEIGHTS)

        start_index = window[0].index
        end_index = window[-1].index
        start_ts = bar_timestamp(ctx.bars, start_index)
        end_ts = bar_timestamp(ctx.bars, end_index)

        # 突破价位：最后一个峰的价位（跌破前一个谷为确认信号）
        breakout_level = min(p.pole for p in w_valleys)

        return Pattern(
            type=PatternType.BROADENING_TOP.value,
            k=0.0,
            b=float(w_peaks[-1].pole),
            start_index=start_index,
            start_timestamp=start_ts,
            end_index=end_index,
            end_timestamp=end_ts,
            segments_count=len(window),
            volatility=amplitude,
            sub_scores=sub_scores,
            total_score=total,
            extra_data={
                "peak_expansion": peak_expansion,
                "amplitude": amplitude,
                "index_span": index_span,
                "n_peaks": len(w_peaks),
                "n_valleys": len(w_valleys),
                "breakout_level": float(breakout_level),
            },
            direction=self.direction,
            order=0,
            has_tentative_points=False,  # TENTATIVE 已在 recognize 入口过滤
        )

    @staticmethod
    def _valley_progression_score(valleys: list[ReversalPoint]) -> float:
        """谷递进评分：谷递减程度。

        评分 = clamp01(谷递减幅度 / PEAK_EXPANSION_FULL_SCORE)
        - 严格递减得高分
        - 水平得中等分
        - 上升得低分
        """
        if len(valleys) < 2:
            return 0.0
        first = valleys[0]
        last = valleys[-1]
        if first.pole <= 0:
            return 0.0
        # 谷递减幅度（正=递减，负=递增）
        valley_dec = (first.pole - last.pole) / first.pole
        return clamp01(valley_dec / PEAK_EXPANSION_FULL_SCORE)
