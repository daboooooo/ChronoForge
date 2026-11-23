"""EnvelopeFitter 测试（ZigZag Pivot Wick Envelope，docs/00 规范）。

覆盖：
  - 空/点数不足边界
  - 参数校验（touch_tolerance ∈ [0, 1)，ConfigError）
  - 共线拐点 → 单条包络线（weight = 全部接触）
  - 突破判定：end = 突破拐点的前一个拐点，breakout_pivot 记录突破点
  - 突破后重启：突破拐点成为下一轮搜索起点
  - 接触容忍度：贴近但未接触的拐点在 tolerance 内计为接触
  - 突破优先于容忍度（BREAKOUT > TOUCH_TOLERANCE）
  - valley 镜像：k / b 反向还原，movable_distance 取负
  - TENTATIVE 拐点参与拟合
  - peak / valley 分组独立拟合
  - 输入乱序自动按 index 排序
  - min_points 钳制（< 2 按 2 处理）
  - Envelope.__eq__ / __hash__ 对齐 v1 语义（start/end index 判等）
  - Envelope touch_pivots / breakout_pivot 字段默认值
"""

from __future__ import annotations

import pytest

from kline_analysis.exceptions import ConfigError
from kline_analysis.structure._common import is_peak
from kline_analysis.structure.envelope import (
    DEFAULT_TOUCH_TOLERANCE,
    EnvelopeFitter,
)
from kline_analysis.structure.models import (
    Envelope,
    PointStatus,
    PoleType,
    ReversalPoint,
)

# ──────────────────────────────────────────────────────────
# 工具函数
# ──────────────────────────────────────────────────────────


def _make_point(
    index: int,
    pole: float,
    pole_type: PoleType = PoleType.HH,
    *,
    body: float | None = None,
    status: PointStatus = PointStatus.CONFIRMED,
) -> ReversalPoint:
    """构造测试用 ReversalPoint。

    默认影线长度 2：peak 的 body = pole - 2（实体上沿），
    valley 的 body = pole + 2（实体下沿）。
    """
    if body is None:
        if pole_type in (PoleType.HH, PoleType.LH):
            body = pole - 2.0
        else:
            body = pole + 2.0
    return ReversalPoint(
        index=index,
        timestamp=float(index * 3600),
        pole=pole,
        body=float(body),
        pole_type=pole_type,
        status=status,
    )


def _make_env(sp: ReversalPoint, ep: ReversalPoint, **kwargs) -> Envelope:
    """构造 Envelope，默认值便于测试。"""
    defaults = dict(k=2.0, b=100.0, weight=3, movable_distance=0.0)
    defaults.update(kwargs)
    return Envelope(start_point=sp, end_point=ep, **defaults)


# ──────────────────────────────────────────────────────────
# 参数校验
# ──────────────────────────────────────────────────────────


class TestParameterValidation:
    def test_default_touch_tolerance_constant(self):
        """规范 §7：默认接触容忍度 epsilon = 0.5%。"""
        assert DEFAULT_TOUCH_TOLERANCE == 0.005
        assert EnvelopeFitter().touch_tolerance == DEFAULT_TOUCH_TOLERANCE

    def test_tolerance_negative_invalid(self):
        with pytest.raises(ConfigError):
            EnvelopeFitter(touch_tolerance=-0.001)

    def test_tolerance_one_invalid(self):
        with pytest.raises(ConfigError):
            EnvelopeFitter(touch_tolerance=1.0)

    def test_tolerance_zero_valid(self):
        fitter = EnvelopeFitter(touch_tolerance=0.0)
        assert fitter.touch_tolerance == 0.0

    def test_tolerance_boundary_valid(self):
        fitter = EnvelopeFitter(touch_tolerance=0.999)
        assert fitter.touch_tolerance == 0.999


# ──────────────────────────────────────────────────────────
# 空/点数不足边界
# ──────────────────────────────────────────────────────────


class TestEdgeCases:
    def test_empty_points(self):
        assert EnvelopeFitter().fit([], min_points=3) == []

    def test_single_point(self):
        points = [_make_point(0, 100, PoleType.HH)]
        assert EnvelopeFitter().fit(points, min_points=3) == []

    def test_two_points_below_min(self):
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
        ]
        assert EnvelopeFitter().fit(points, min_points=3) == []

    def test_min_points_clamped_to_two(self):
        """min_points=1 按 2 处理：两个共线拐点产出 weight=2 的包络线。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=1)
        assert len(envelopes) == 1
        assert envelopes[0].weight == 2
        assert envelopes[0].touch_pivots == tuple(points)
        assert envelopes[0].breakout_pivot is None

    def test_min_points_filters_low_touch_envelopes(self):
        """min_points=4 时 weight=3 的包络线被过滤。"""
        # 3 个共线 peak + 1 个突破点：第一条线只有 3 个接触
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 150, PoleType.HH),
        ]
        assert len(EnvelopeFitter().fit(points, min_points=3)) == 1
        assert EnvelopeFitter().fit(points, min_points=4) == []


# ──────────────────────────────────────────────────────────
# 共线拐点：单条包络线
# ──────────────────────────────────────────────────────────


class TestCollinearPeaks:
    def test_four_collinear_peaks(self):
        """4 个 pole 共线的 peak：一条包络线穿过全部 pole，无突破。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 130, PoleType.HH),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.start_point.index == 0
        assert env.end_point.index == 15
        assert env.k == pytest.approx(2.0)
        assert env.b == pytest.approx(100.0)
        assert env.weight == 4
        assert env.breakout_pivot is None
        assert [p.index for p in env.touch_pivots] == [0, 5, 10, 15]
        # 线穿过全部 pole：平移余量为 0
        assert env.movable_distance == pytest.approx(0.0)

    def test_movable_distance_nonnegative_for_peak(self):
        """peak 包络线的可移动余量 >= 0（向上平移方向）。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 130, PoleType.HH),
        ]
        for env in EnvelopeFitter().fit(points, min_points=3):
            assert env.movable_distance >= 0


# ──────────────────────────────────────────────────────────
# 突破判定与重启
# ──────────────────────────────────────────────────────────


class TestBreakout:
    def test_breakout_terminates_envelope(self):
        """突破：end = 突破拐点的前一个拐点，breakout_pivot 记录突破点。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 150, PoleType.HH),  # 突破 k=2 直线
            _make_point(20, 130, PoleType.HH),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.start_point.index == 0
        assert env.end_point.index == 10  # 突破点的前一个拐点
        assert env.breakout_pivot is not None
        assert env.breakout_pivot.index == 15
        assert env.weight == 3
        assert [p.index for p in env.touch_pivots] == [0, 5, 10]
        assert env.k == pytest.approx(2.0)

    def test_breakout_pivot_starts_next_search(self):
        """规范 §15：突破拐点成为下一轮搜索的候选起点。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 150, PoleType.HH),  # 突破 k=2 直线
            _make_point(20, 160, PoleType.HH),
            _make_point(25, 170, PoleType.HH),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 2
        first, second = envelopes
        # 第一条：0 → 10，被 index 15 突破
        assert first.end_point.index == 10
        assert first.breakout_pivot.index == 15
        # 第二条：从突破拐点重新出发
        assert second.start_point.index == 15
        assert second.end_point.index == 25
        assert second.weight == 3
        assert [p.index for p in second.touch_pivots] == [15, 20, 25]
        assert second.breakout_pivot is None

    def test_touch_pivots_within_envelope_span(self):
        """突破型包络线的接触点均位于 [start, end] 区间内。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 150, PoleType.HH),
            _make_point(20, 130, PoleType.HH),
        ]
        for env in EnvelopeFitter().fit(points, min_points=3):
            for p in env.touch_pivots:
                assert env.start_point.index <= p.index <= env.end_point.index


# ──────────────────────────────────────────────────────────
# 接触判定与容忍度
# ──────────────────────────────────────────────────────────


class TestTouchTolerance:
    @staticmethod
    def _near_miss_points():
        """pole 119 与 k=2 直线值 120 相差 1（0.83%）。"""
        return [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 119, PoleType.HH),
            _make_point(15, 130, PoleType.HH),
        ]

    def test_default_tolerance_excludes_near_miss(self):
        """默认 0.5% 容忍度：0.83% 的贴近不计为接触。"""
        points = self._near_miss_points()
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.weight == 3
        assert [p.index for p in env.touch_pivots] == [0, 5, 15]

    def test_larger_tolerance_includes_near_miss(self):
        """1% 容忍度：0.83% 的贴近计为接触。"""
        points = self._near_miss_points()
        envelopes = EnvelopeFitter(touch_tolerance=0.01).fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.weight == 4
        assert [p.index for p in env.touch_pivots] == [0, 5, 10, 15]

    def test_breakout_takes_priority_over_tolerance(self):
        """规范 §7：突破判定优先于容忍度。

        pole 120.5 高于 k=2 直线值 120 仅 0.42%（< 0.5% 容忍度），
        仍判定为突破：k=2 候选线被否决，最优线调整为 k=2.05 绕过。
        """
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120.5, PoleType.HH),
            _make_point(15, 130, PoleType.HH),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.weight == 3
        assert env.k == pytest.approx(2.05)
        assert [p.index for p in env.touch_pivots] == [0, 5, 10]
        assert env.breakout_pivot is None

    def test_wick_interior_touch(self):
        """接触 = 线穿过拐点影线内部（无需触及 pole）。

        4 个 pole 共线下移 1（相对 k=2 基线）：绕行线穿过全部影线。
        """
        points = [
            _make_point(0, 99, PoleType.HH, body=98),
            _make_point(5, 109, PoleType.HH, body=108),
            _make_point(10, 119, PoleType.HH, body=118),
            _make_point(15, 129, PoleType.HH, body=128),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        # 至少 3 个接触（pole 全部贴近 k=2 基线 1 以内，0.83% > 0.5% 默认容忍度，
        # 但影线宽 2 足以让过 pole 的候选线穿入影线形成接触）
        assert env.weight >= 3
        assert env.breakout_pivot is None


# ──────────────────────────────────────────────────────────
# valley 镜像
# ──────────────────────────────────────────────────────────


class TestValleyMirror:
    def test_collinear_valleys(self):
        """4 个 pole 共线的 valley：k/b 反向还原，接触全量。"""
        points = [
            _make_point(0, 100, PoleType.LL),
            _make_point(5, 95, PoleType.LL),
            _make_point(10, 90, PoleType.LL),
            _make_point(15, 85, PoleType.LL),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.start_point.index == 0
        assert env.end_point.index == 15
        assert env.k == pytest.approx(-1.0)
        assert env.b == pytest.approx(100.0)
        assert env.weight == 4
        assert env.breakout_pivot is None
        assert [p.index for p in env.touch_pivots] == [0, 5, 10, 15]

    def test_valley_movable_distance_nonpositive(self):
        """valley 包络线的可移动余量 <= 0（向下平移方向）。"""
        points = [
            _make_point(0, 100, PoleType.LL),
            _make_point(5, 95, PoleType.LL),
            _make_point(10, 90, PoleType.LL),
            _make_point(15, 85, PoleType.LL),
        ]
        for env in EnvelopeFitter().fit(points, min_points=3):
            assert env.movable_distance <= 0

    def test_valley_breakout(self):
        """valley 向下突破：end = 突破拐点前一个拐点。"""
        points = [
            _make_point(0, 100, PoleType.LL),
            _make_point(5, 95, PoleType.LL),
            _make_point(10, 90, PoleType.LL),
            _make_point(15, 60, PoleType.LL),  # 向下突破 k=-1 直线
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.start_point.index == 0
        assert env.end_point.index == 10
        assert env.breakout_pivot is not None
        assert env.breakout_pivot.index == 15
        assert env.weight == 3

    def test_peak_and_valley_symmetry(self):
        """相同几何形状的 peak / valley 序列产出镜像的 k。"""
        peaks = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 130, PoleType.HH),
        ]
        # valley pole = -peak pole（影线同步镜像）
        valleys = [
            _make_point(0, -100, PoleType.LL, body=-98),
            _make_point(5, -110, PoleType.LL, body=-108),
            _make_point(10, -120, PoleType.LL, body=-118),
            _make_point(15, -130, PoleType.LL, body=-128),
        ]
        peak_envs = EnvelopeFitter().fit(peaks, min_points=3)
        valley_envs = EnvelopeFitter().fit(valleys, min_points=3)
        assert len(peak_envs) == len(valley_envs) == 1
        assert valley_envs[0].k == pytest.approx(-peak_envs[0].k)
        assert valley_envs[0].b == pytest.approx(-peak_envs[0].b)
        assert valley_envs[0].weight == peak_envs[0].weight


# ──────────────────────────────────────────────────────────
# 分组与输入顺序
# ──────────────────────────────────────────────────────────


class TestGroupingAndOrder:
    def test_mixed_peak_valley_fits_separately(self):
        """peak / valley 分组独立拟合，包络线的锚点类型与分组一致。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 90, PoleType.LL),
            _make_point(10, 110, PoleType.HH),
            _make_point(15, 85, PoleType.LL),
            _make_point(20, 120, PoleType.HH),
            _make_point(25, 80, PoleType.LL),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 2
        for env in envelopes:
            anchors = [env.start_point, env.end_point, *env.touch_pivots]
            for p in anchors:
                if is_peak(env.start_point):
                    assert is_peak(p)
                else:
                    assert not is_peak(p)

    def test_unsorted_input_is_sorted_internally(self):
        """乱序输入按 index 排序后拟合，结果与有序输入一致。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 130, PoleType.HH),
        ]
        shuffled = list(reversed(points))
        assert EnvelopeFitter().fit(shuffled, min_points=3) == EnvelopeFitter().fit(
            points, min_points=3
        )

    def test_envelopes_sorted_by_start_index_within_group(self):
        """peak / valley 分组内各自按 start index 升序。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 150, PoleType.HH),
            _make_point(20, 160, PoleType.HH),
            _make_point(25, 170, PoleType.HH),
            _make_point(2, 90, PoleType.LL),
            _make_point(7, 85, PoleType.LL),
            _make_point(12, 80, PoleType.LL),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        peak_envs = [e for e in envelopes if is_peak(e.start_point)]
        valley_envs = [e for e in envelopes if not is_peak(e.start_point)]
        starts = [e.start_point.index for e in peak_envs]
        assert starts == sorted(starts)
        starts = [e.start_point.index for e in valley_envs]
        assert starts == sorted(starts)


# ──────────────────────────────────────────────────────────
# TENTATIVE 拐点参与拟合
# ──────────────────────────────────────────────────────────


class TestTentativePoints:
    def test_tentative_points_participate(self):
        """TENTATIVE 拐点参与拟合（由调用方决定过滤策略）。"""
        points = [
            _make_point(0, 100, PoleType.HH),
            _make_point(5, 110, PoleType.HH),
            _make_point(10, 120, PoleType.HH),
            _make_point(15, 130, PoleType.HH, status=PointStatus.TENTATIVE),
        ]
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        assert len(envelopes) == 1
        env = envelopes[0]
        assert env.weight == 4
        assert 15 in [p.index for p in env.touch_pivots]


# ──────────────────────────────────────────────────────────
# Envelope 数据模型
# ──────────────────────────────────────────────────────────


class TestEnvelopeModel:
    def test_defaults(self):
        """touch_pivots / breakout_pivot 有默认值。"""
        sp = _make_point(0, 100)
        ep = _make_point(15, 130)
        env = _make_env(sp, ep)
        assert env.touch_pivots == ()
        assert env.breakout_pivot is None

    def test_equality_by_start_end_index(self):
        """对齐 v1：start/end index 相同即相等，不受 k/b/weight 影响。"""
        sp = _make_point(0, 100)
        ep = _make_point(15, 130)
        env1 = _make_env(sp, ep, k=2.0, b=100.0, weight=4)
        env2 = _make_env(sp, ep, k=-99.0, b=1.0, weight=2)
        assert env1 == env2
        assert hash(env1) == hash(env2)

    def test_inequality_by_different_end(self):
        sp = _make_point(0, 100)
        env1 = _make_env(sp, _make_point(15, 130))
        env2 = _make_env(sp, _make_point(10, 120))
        assert env1 != env2

    def test_touch_pivots_is_tuple(self):
        """touch_pivots 为不可变 tuple（frozen dataclass 要求 hashable）。"""
        sp = _make_point(0, 100)
        ep = _make_point(15, 130)
        env = _make_env(sp, ep, touch_pivots=(sp, ep), breakout_pivot=None)
        assert isinstance(env.touch_pivots, tuple)
        assert hash(env)  # 含 tuple 字段仍可哈希
