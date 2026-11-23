"""Task: patterns/zigzag/_common.py 工具函数单元测试。

覆盖评分工具、几何工具、极点筛选、点对齐与跨度、段量能与形态破坏判定。
重点覆盖空输入、单元素、边界值等场景。
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.patterns.zigzag._common import (
    ABS_ERROR_FLOOR,
    avg_amplitude,
    clamp01,
    has_tentative,
    is_point_breaking_pattern,
    line_through,
    line_value_at,
    point_above_line,
    point_below_line,
    points_level_aligned,
    points_level_gap,
    pole_peaks_valleys,
    segment_volume_sum,
    time_span,
    weighted_score,
)
from kline_analysis.structure.models import (
    PointStatus,
    PoleType,
    ReversalPoint,
)

# ---------------------------------------------------------------------------
# 辅助构造
# ---------------------------------------------------------------------------


def _make_point(
    index: int,
    pole: float,
    *,
    pole_type: PoleType = PoleType.HH,
    status: PointStatus = PointStatus.CONFIRMED,
    body: float | None = None,
    timestamp: float = 0.0,
) -> ReversalPoint:
    """构造 ReversalPoint；body 默认与 pole 一致。"""
    return ReversalPoint(
        index=index,
        timestamp=timestamp,
        pole=pole,
        body=pole if body is None else body,
        pole_type=pole_type,
        status=status,
    )


def _make_bars(volumes: list[float]) -> BarArray:
    """构造给定成交量序列的 BarArray（单根 K 线仅 volume 有差异）。"""
    base_ts = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    bars = [
        Bar(
            timestamp=base_ts,
            open=100.0,
            high=110.0,
            low=90.0,
            close=100.0,
            volume=v,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for v in volumes
    ]
    return BarArray.from_bars(bars)


# ---------------------------------------------------------------------------
# 评分工具
# ---------------------------------------------------------------------------


class TestClamp01:
    """clamp01: 数值截断到 [0, 1]。"""

    def test_normal_in_range(self) -> None:
        assert clamp01(0.5) == 0.5
        assert clamp01(0.0) == 0.0
        assert clamp01(1.0) == 1.0

    def test_below_zero_clamped_to_zero(self) -> None:
        assert clamp01(-0.1) == 0.0
        assert clamp01(-100.0) == 0.0

    def test_above_one_clamped_to_one(self) -> None:
        assert clamp01(1.5) == 1.0
        assert clamp01(100.0) == 1.0

    def test_nan_returns_zero(self) -> None:
        """NaN 是 look-ahead 防护与异常评分的关键场景。"""
        assert clamp01(float("nan")) == 0.0

    def test_returns_float_type(self) -> None:
        """确保返回 float（即使输入 int）。"""
        assert isinstance(clamp01(0), float)
        assert isinstance(clamp01(1), float)


class TestWeightedScore:
    """weighted_score: 按权重加权求和，截断到 [0, 1]。"""

    def test_empty_inputs_returns_zero(self) -> None:
        assert weighted_score({}, {}) == 0.0

    def test_missing_sub_score_counts_as_zero(self) -> None:
        """weights 中的 key 在 sub_scores 中缺失以 0 计入。"""
        result = weighted_score(
            sub_scores={"a": 1.0},
            weights={"a": 0.5, "b": 0.5},
        )
        assert result == 0.5

    def test_weights_sum_to_one_full_score(self) -> None:
        result = weighted_score(
            sub_scores={"a": 1.0, "b": 1.0},
            weights={"a": 0.5, "b": 0.5},
        )
        assert result == 1.0

    def test_result_clamped_to_one(self) -> None:
        """权重和 > 1 时结果应被截断到 1.0。"""
        result = weighted_score(
            sub_scores={"a": 1.0, "b": 1.0},
            weights={"a": 0.7, "b": 0.7},  # 总和 1.4
        )
        assert result == 1.0

    def test_sub_scores_clamped_before_weighting(self) -> None:
        """sub_scores 中超出 [0,1] 的值先 clamp 再加权。"""
        result = weighted_score(
            sub_scores={"a": 2.0, "b": -1.0},
            weights={"a": 0.5, "b": 0.5},
        )
        # a→1.0, b→0.0, 加权 = 0.5
        assert result == 0.5


# ---------------------------------------------------------------------------
# 几何工具
# ---------------------------------------------------------------------------


class TestLineThrough:
    """line_through: 过两点的直线 y = k*x + b。"""

    def test_normal_two_points(self) -> None:
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=10, pole=200.0)
        k, b_ = line_through(a, b)
        assert k == pytest.approx(10.0)
        assert b_ == pytest.approx(100.0)

    def test_same_index_returns_zero_slope(self) -> None:
        """垂直情况（dx=0）返回 (0.0, a.pole)，避免除零。"""
        a = _make_point(index=5, pole=100.0)
        b = _make_point(index=5, pole=200.0)
        k, b_ = line_through(a, b)
        assert k == 0.0
        assert b_ == 100.0  # 取 a.pole

    def test_horizontal_line(self) -> None:
        """等高两点斜率为 0。"""
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=10, pole=100.0)
        k, b_ = line_through(a, b)
        assert k == 0.0
        assert b_ == 100.0

    def test_returns_float_type(self) -> None:
        a = _make_point(index=0, pole=100)
        b = _make_point(index=10, pole=200)
        k, b_ = line_through(a, b)
        assert isinstance(k, float)
        assert isinstance(b_, float)


class TestLineValueAt:
    """line_value_at: 直线在 index 处的取值。"""

    def test_basic_evaluation(self) -> None:
        assert line_value_at(k=2.0, b=1.0, index=3.0) == 7.0

    def test_zero_slope(self) -> None:
        assert line_value_at(k=0.0, b=5.0, index=100.0) == 5.0

    def test_zero_intercept(self) -> None:
        assert line_value_at(k=1.0, b=0.0, index=10.0) == 10.0

    def test_negative_slope(self) -> None:
        assert line_value_at(k=-2.0, b=10.0, index=3.0) == 4.0


class TestPointAboveLine:
    """point_above_line: 点在直线上方判定（含相对容差 + 绝对下限）。"""

    def test_point_strictly_above(self) -> None:
        p = _make_point(index=5, pole=200.0)
        assert point_above_line(p, k=0.0, b=100.0, error_rate=0.0) is True

    def test_point_strictly_below(self) -> None:
        p = _make_point(index=5, pole=50.0)
        assert point_above_line(p, k=0.0, b=100.0, error_rate=0.0) is False

    def test_point_on_line_returns_false_default(self) -> None:
        """正好在线上时，由于 ABS_ERROR_FLOOR，判定为 False（不视为 above）。"""
        p = _make_point(index=5, pole=100.0)
        assert point_above_line(p, k=0.0, b=100.0, error_rate=0.0) is False

    def test_point_within_tolerance_above(self) -> None:
        """容差范围内（error_rate > 0）应判为上方。"""
        p = _make_point(index=5, pole=100.5)
        # line_val=100, threshold = max(100*0.01, 1e-9) = 1.0
        # p.pole(100.5) > 100 + 1.0 = False
        assert point_above_line(p, k=0.0, b=100.0, error_rate=0.01) is False
        # 提升到容差之上
        p2 = _make_point(index=5, pole=102.0)
        assert point_above_line(p2, k=0.0, b=100.0, error_rate=0.01) is True

    def test_line_val_near_zero_uses_abs_floor(self) -> None:
        """line_val 接近 0 时使用 ABS_ERROR_FLOOR 避免阈值跳变。"""
        # line_val = 0.0, threshold = max(0, ABS_ERROR_FLOOR) = ABS_ERROR_FLOOR
        p_above = _make_point(index=0, pole=ABS_ERROR_FLOOR * 10)
        assert point_above_line(p_above, k=0.0, b=0.0, error_rate=0.1) is True
        p_below = _make_point(index=0, pole=0.0)
        assert point_above_line(p_below, k=0.0, b=0.0, error_rate=0.1) is False


class TestPointBelowLine:
    """point_below_line: 点在直线下方判定（含容差）。"""

    def test_point_strictly_below(self) -> None:
        p = _make_point(index=5, pole=50.0)
        assert point_below_line(p, k=0.0, b=100.0, error_rate=0.0) is True

    def test_point_strictly_above(self) -> None:
        p = _make_point(index=5, pole=200.0)
        assert point_below_line(p, k=0.0, b=100.0, error_rate=0.0) is False

    def test_point_on_line_returns_false_default(self) -> None:
        """正好在线上时不视为 below。"""
        p = _make_point(index=5, pole=100.0)
        assert point_below_line(p, k=0.0, b=100.0, error_rate=0.0) is False

    def test_point_within_tolerance_below(self) -> None:
        """容差范围内应判为下方。"""
        p = _make_point(index=5, pole=99.5)
        # line_val=100, threshold=1.0, p.pole(99.5) < 100-1.0=99.0 → False
        assert point_below_line(p, k=0.0, b=100.0, error_rate=0.01) is False
        p2 = _make_point(index=5, pole=98.0)
        assert point_below_line(p2, k=0.0, b=100.0, error_rate=0.01) is True


# ---------------------------------------------------------------------------
# 极点筛选
# ---------------------------------------------------------------------------


class TestPolePeaksValleys:
    """pole_peaks_valleys: 显著峰/谷筛选。"""

    def test_empty_list_returns_empty(self) -> None:
        assert pole_peaks_valleys([], order=2) == []

    def test_single_peak_returned(self) -> None:
        """单元素 group 中，该元素即为窗口最值。"""
        p = _make_point(index=0, pole=100.0, pole_type=PoleType.HH)
        result = pole_peaks_valleys([p], order=1)
        assert result == [p]

    def test_order_zero_returns_all(self) -> None:
        """order=0 时窗口仅含自身，所有点都满足条件。"""
        pts = [
            _make_point(index=0, pole=100.0, pole_type=PoleType.HH),
            _make_point(index=5, pole=90.0, pole_type=PoleType.LH),
        ]
        result = pole_peaks_valleys(pts, order=0, side="peak")
        assert len(result) == 2

    def test_peak_side_only_returns_peaks(self) -> None:
        pts = [
            _make_point(index=0, pole=100.0, pole_type=PoleType.HH),
            _make_point(index=5, pole=50.0, pole_type=PoleType.LL),
            _make_point(index=10, pole=110.0, pole_type=PoleType.HH),
        ]
        result = pole_peaks_valleys(pts, order=1, side="peak")
        assert all(p.pole_type in (PoleType.HH, PoleType.LH) for p in result)
        # 中间 50.0 LL 不应出现
        assert 50.0 not in [p.pole for p in result]

    def test_valley_side_only_returns_valleys(self) -> None:
        pts = [
            _make_point(index=0, pole=100.0, pole_type=PoleType.HH),
            _make_point(index=5, pole=50.0, pole_type=PoleType.LL),
            _make_point(index=10, pole=40.0, pole_type=PoleType.LL),
        ]
        result = pole_peaks_valleys(pts, order=1, side="valley")
        assert all(p.pole_type in (PoleType.HL, PoleType.LL) for p in result)

    def test_both_sides_default(self) -> None:
        """side=None 同时返回峰谷，并按 index 升序。"""
        # order=0：每个点都是自身窗口的最值，确保峰谷都保留
        pts = [
            _make_point(index=10, pole=110.0, pole_type=PoleType.HH),
            _make_point(index=0, pole=100.0, pole_type=PoleType.HH),
            _make_point(index=5, pole=50.0, pole_type=PoleType.LL),
        ]
        result = pole_peaks_valleys(pts, order=0)
        assert [p.index for p in result] == [0, 5, 10]

    def test_both_sides_filtered_by_significance(self) -> None:
        """order=1 时同组内非最值的点被过滤（HH@0 被 HH@10 比下）。"""
        pts = [
            _make_point(index=10, pole=110.0, pole_type=PoleType.HH),
            _make_point(index=0, pole=100.0, pole_type=PoleType.HH),
            _make_point(index=5, pole=50.0, pole_type=PoleType.LL),
        ]
        result = pole_peaks_valleys(pts, order=1)
        # HH@0(pole=100) 在 peaks 窗口 [HH@10, HH@0] 中非 max，被过滤
        # LL@5 是 valleys 单元素，保留；HH@10 是 max，保留
        assert [p.index for p in result] == [5, 10]

    def test_equal_height_peaks_both_kept(self) -> None:
        """双顶/双底场景：两个等高极点都应保留（不要求唯一性）。"""
        pts = [
            _make_point(index=0, pole=100.0, pole_type=PoleType.HH),
            _make_point(index=5, pole=100.0, pole_type=PoleType.HH),
        ]
        result = pole_peaks_valleys(pts, order=1, side="peak")
        assert len(result) == 2

    def test_max_in_window(self) -> None:
        """order=1 时窗口含前后各 1 个同类极点。"""
        pts = [
            _make_point(index=0, pole=100.0, pole_type=PoleType.HH),
            _make_point(index=5, pole=120.0, pole_type=PoleType.HH),  # 最大
            _make_point(index=10, pole=110.0, pole_type=PoleType.HH),
        ]
        # order=1：i=0 窗口 [0,1]，100 不是 max；i=1 窗口 [0,2]，120 是 max；
        # i=2 窗口 [1,3]，110 不是 max
        result = pole_peaks_valleys(pts, order=1, side="peak")
        assert [p.index for p in result] == [5]


# ---------------------------------------------------------------------------
# 反转点对齐与跨度
# ---------------------------------------------------------------------------


class TestPointsLevelGap:
    """points_level_gap: 两点 pole 绝对差。"""

    def test_normal_gap(self) -> None:
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=5, pole=110.0)
        assert points_level_gap(a, b) == 10.0

    def test_negative_gap_returns_absolute(self) -> None:
        a = _make_point(index=0, pole=110.0)
        b = _make_point(index=5, pole=100.0)
        assert points_level_gap(a, b) == 10.0

    def test_equal_poles_returns_zero(self) -> None:
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=5, pole=100.0)
        assert points_level_gap(a, b) == 0.0


class TestPointsLevelAligned:
    """points_level_aligned: 水平对齐判定。"""

    def test_aligned_within_threshold(self) -> None:
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=5, pole=105.0)
        assert points_level_aligned(a, b, threshold=10.0) is True

    def test_not_aligned_exceeds_threshold(self) -> None:
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=5, pole=120.0)
        assert points_level_aligned(a, b, threshold=10.0) is False

    def test_boundary_equal_to_threshold(self) -> None:
        """阈值边界：gap == threshold 视为对齐（≤）。"""
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=5, pole=110.0)
        assert points_level_aligned(a, b, threshold=10.0) is True

    def test_zero_threshold_only_equal_aligned(self) -> None:
        a = _make_point(index=0, pole=100.0)
        b = _make_point(index=5, pole=100.0)
        assert points_level_aligned(a, b, threshold=0.0) is True
        c = _make_point(index=10, pole=100.001)
        assert points_level_aligned(a, c, threshold=0.0) is False


class TestTimeSpan:
    """time_span: 点列表首末 index 跨度。"""

    def test_empty_list_returns_zero(self) -> None:
        assert time_span([]) == 0

    def test_single_point_returns_zero(self) -> None:
        p = _make_point(index=5, pole=100.0)
        assert time_span([p]) == 0

    def test_multiple_points(self) -> None:
        pts = [
            _make_point(index=3, pole=100.0),
            _make_point(index=10, pole=110.0),
            _make_point(index=20, pole=90.0),
        ]
        assert time_span(pts) == 17  # 20 - 3


class TestHasTentative:
    """has_tentative: TENTATIVE 状态检测（look-ahead 防护）。"""

    def test_empty_list_returns_false(self) -> None:
        assert has_tentative([]) is False

    def test_all_confirmed_returns_false(self) -> None:
        pts = [
            _make_point(index=0, pole=100.0, status=PointStatus.CONFIRMED),
            _make_point(index=5, pole=110.0, status=PointStatus.CONFIRMED),
        ]
        assert has_tentative(pts) is False

    def test_has_tentative_returns_true(self) -> None:
        pts = [
            _make_point(index=0, pole=100.0, status=PointStatus.CONFIRMED),
            _make_point(index=5, pole=110.0, status=PointStatus.TENTATIVE),
        ]
        assert has_tentative(pts) is True

    def test_all_tentative_returns_true(self) -> None:
        pts = [
            _make_point(index=0, pole=100.0, status=PointStatus.TENTATIVE),
            _make_point(index=5, pole=110.0, status=PointStatus.TENTATIVE),
        ]
        assert has_tentative(pts) is True


class TestAvgAmplitude:
    """avg_amplitude: 相邻反转点 pole 差均值。"""

    def test_empty_list_returns_zero(self) -> None:
        assert avg_amplitude([]) == 0.0

    def test_single_point_returns_zero(self) -> None:
        p = _make_point(index=0, pole=100.0)
        assert avg_amplitude([p]) == 0.0

    def test_two_points(self) -> None:
        pts = [
            _make_point(index=0, pole=100.0),
            _make_point(index=5, pole=110.0),
        ]
        assert avg_amplitude(pts) == 10.0

    def test_multiple_points_mean(self) -> None:
        pts = [
            _make_point(index=0, pole=100.0),
            _make_point(index=5, pole=110.0),  # diff 10
            _make_point(index=10, pole=95.0),  # diff 15
        ]
        # mean = (10 + 15) / 2 = 12.5
        assert avg_amplitude(pts) == 12.5

    def test_negative_diff_uses_absolute(self) -> None:
        pts = [
            _make_point(index=0, pole=110.0),
            _make_point(index=5, pole=100.0),  # diff 10
        ]
        assert avg_amplitude(pts) == 10.0


# ---------------------------------------------------------------------------
# 段量能 / 形态破坏判定
# ---------------------------------------------------------------------------


class TestSegmentVolumeSum:
    """segment_volume_sum: 区间内成交量求和。"""

    def test_normal_range(self) -> None:
        bars = _make_bars([100.0, 200.0, 300.0, 400.0])
        assert segment_volume_sum(bars, start_idx=1, end_idx=2) == 500.0

    def test_single_index(self) -> None:
        bars = _make_bars([100.0, 200.0, 300.0])
        assert segment_volume_sum(bars, start_idx=1, end_idx=1) == 200.0

    def test_reversed_indices_swapped(self) -> None:
        """start > end 时自动交换。"""
        bars = _make_bars([100.0, 200.0, 300.0])
        assert segment_volume_sum(bars, start_idx=2, end_idx=0) == 600.0

    def test_negative_start_clamped_to_zero(self) -> None:
        bars = _make_bars([100.0, 200.0])
        assert segment_volume_sum(bars, start_idx=-5, end_idx=0) == 100.0

    def test_end_beyond_length_clamped(self) -> None:
        bars = _make_bars([100.0, 200.0])
        assert segment_volume_sum(bars, start_idx=0, end_idx=100) == 300.0

    def test_both_out_of_range(self) -> None:
        """全部越界（负 + 超长）应返回所有 bar 之和。"""
        bars = _make_bars([100.0, 200.0, 300.0])
        assert segment_volume_sum(bars, start_idx=-10, end_idx=100) == 600.0

    def test_empty_bars_returns_zero(self) -> None:
        bars = _make_bars([])
        assert segment_volume_sum(bars, start_idx=0, end_idx=10) == 0.0


class TestIsPointBreakingPattern:
    """is_point_breaking_pattern: 形态破坏判定。"""

    def test_peak_scenario_breaking(self) -> None:
        """顶形态：candidate.body > reference.pole 算破坏。"""
        candidate = _make_point(index=10, pole=120.0, body=120.0)
        reference = _make_point(index=5, pole=110.0)
        assert is_point_breaking_pattern(candidate, reference, is_peak_scenario=True) is True

    def test_peak_scenario_not_breaking(self) -> None:
        """顶形态：candidate.body ≤ reference.pole 不算破坏。"""
        candidate = _make_point(index=10, pole=120.0, body=105.0)
        reference = _make_point(index=5, pole=110.0)
        assert is_point_breaking_pattern(candidate, reference, is_peak_scenario=True) is False

    def test_peak_scenario_body_equal_to_reference_not_breaking(self) -> None:
        """边界：candidate.body == reference.pole 不视为破坏（严格 >）。"""
        candidate = _make_point(index=10, pole=120.0, body=110.0)
        reference = _make_point(index=5, pole=110.0)
        assert is_point_breaking_pattern(candidate, reference, is_peak_scenario=True) is False

    def test_valley_scenario_breaking(self) -> None:
        """底形态：candidate.body < reference.pole 算破坏。"""
        candidate = _make_point(index=10, pole=80.0, body=80.0)
        reference = _make_point(index=5, pole=90.0)
        assert is_point_breaking_pattern(candidate, reference, is_peak_scenario=False) is True

    def test_valley_scenario_not_breaking(self) -> None:
        """底形态：candidate.body ≥ reference.pole 不算破坏。"""
        candidate = _make_point(index=10, pole=80.0, body=95.0)
        reference = _make_point(index=5, pole=90.0)
        assert is_point_breaking_pattern(candidate, reference, is_peak_scenario=False) is False

    def test_valley_scenario_body_equal_to_reference_not_breaking(self) -> None:
        """边界：candidate.body == reference.pole 不视为破坏（严格 <）。"""
        candidate = _make_point(index=10, pole=80.0, body=90.0)
        reference = _make_point(index=5, pole=90.0)
        assert is_point_breaking_pattern(candidate, reference, is_peak_scenario=False) is False

    def test_peak_uses_body_not_pole(self) -> None:
        """关键：顶形态破坏判定使用 candidate.body 而非 pole（仅引线刺破不算）。"""
        # pole 高但 body 不破
        candidate = _make_point(index=10, pole=200.0, body=105.0)
        reference = _make_point(index=5, pole=110.0)
        assert is_point_breaking_pattern(candidate, reference, is_peak_scenario=True) is False
