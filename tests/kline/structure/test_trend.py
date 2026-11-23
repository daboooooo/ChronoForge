"""TrendLineBuilder 测试（道氏理论趋势链语义）。

依据定义：
  - 上升趋势：从某个 low 反转点开始，后续一直是 HH 和 HL，直到 LH 出现；
    线段从起点 low 连到最后一个 HH；
  - 下降趋势：从某个 high 反转点开始，后续一直是 LH 和 LL，直到 HL 出现；
    线段从起点 high 连到最后一个 LL；
  - 线段区间内至少包含 min_points（默认 6）个反转点（含两端锚点）。

链式规则：
  - LH 终结上升趋势 → 下降趋势起点 = 上升终点（最后 HH），无终点则 = LH；
  - HL 终结下降趋势 → 上升趋势起点 = 下降终点（最后 LL），无终点则 = HL；
  - 首点开启首个趋势（peak → 下降 / valley → 上升）；
  - 相邻线段共享转折端点；上升趋势中 LL 不终结、下降趋势中 HH 不终结。

注：结构语义测试统一传 ``min_points=2``，min_points 过滤行为由
``TestMinPointsFilter`` 单独覆盖。
"""

from __future__ import annotations

import pytest

from kline_analysis.exceptions import ConfigError
from kline_analysis.structure.models import (
    PointStatus,
    PoleType,
    ReversalPoint,
)
from kline_analysis.structure.trend import TrendLineBuilder


def _pt(index: int, pole: float, pole_type: PoleType) -> ReversalPoint:
    """构造测试用 ReversalPoint（body 取 pole±2）。"""
    if pole_type in (PoleType.HH, PoleType.LH):
        body = pole - 2.0
    else:
        body = pole + 2.0
    return ReversalPoint(
        index=index,
        timestamp=float(index * 3600),
        pole=pole,
        body=body,
        pole_type=pole_type,
        status=PointStatus.CONFIRMED,
    )


def _build(pts: list[ReversalPoint]) -> list:
    """结构语义测试统一入口（min_points=2，不做长度过滤）。"""
    return TrendLineBuilder().build(pts, min_points=2)


def _seq(lines: list) -> list[tuple[str, int, int]]:
    """提取 (direction, start_index, end_index) 序列。"""
    return [
        (l.direction, l.start_point.index, l.end_point.index) for l in lines
    ]


# ──────────────────────────────────────────────────────────
# 边界
# ──────────────────────────────────────────────────────────


class TestEdgeCases:
    def test_empty_points(self):
        assert TrendLineBuilder().build([]) == []

    def test_single_point_no_line(self):
        # 单点开启趋势但无终点（无 HH/LL），不输出线段
        assert TrendLineBuilder().build([_pt(0, 100.0, PoleType.HH)]) == []

    def test_invalid_min_points(self):
        with pytest.raises(ConfigError):
            TrendLineBuilder().build([], min_points=1)
        with pytest.raises(ConfigError):
            TrendLineBuilder().build([], min_points=0)
        with pytest.raises(ConfigError):
            TrendLineBuilder().build([], min_points=-3)

    def test_trend_without_end_no_line(self):
        # 上升趋势无任何 HH（起点后直接 LH）：不输出，且下降起点
        # fallback 到 LH 本身
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 95.0, PoleType.LH),
            _pt(4, 90.0, PoleType.LL),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("down", 2, 4)]

    def test_unconfirmed_not_filtered_by_builder(self):
        # 构建器不过滤 TENTATIVE（调用方负责），按输入原样处理
        p = ReversalPoint(
            index=0,
            timestamp=0.0,
            pole=100.0,
            body=98.0,
            pole_type=PoleType.LL,
            status=PointStatus.TENTATIVE,
        )
        q = _pt(2, 110.0, PoleType.HH)
        lines = _build([p, q])
        assert len(lines) == 1
        assert lines[0].start_point is p


# ──────────────────────────────────────────────────────────
# 趋势链分割（核心语义）
# ──────────────────────────────────────────────────────────


class TestTrendChain:
    def test_full_chain_partition(self):
        # 完整链：up[0→3] + down[3→7] + up[7→10]，线段共享端点
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(1, 110.0, PoleType.HH),
            _pt(2, 105.0, PoleType.HL),
            _pt(3, 120.0, PoleType.HH),
            _pt(4, 112.0, PoleType.LH),
            _pt(5, 95.0, PoleType.LL),
            _pt(6, 100.0, PoleType.LH),
            _pt(7, 90.0, PoleType.LL),
            _pt(8, 105.0, PoleType.HH),
            _pt(9, 98.0, PoleType.HL),
            _pt(10, 125.0, PoleType.HH),
            _pt(11, 118.0, PoleType.LH),
        ]
        lines = _build(pts)
        assert _seq(lines) == [
            ("up", 0, 3),    # LL@0 → 最后 HH@3（LH@4 终结）
            ("down", 3, 7),  # 起点继承 HH@3 → 最后 LL@7（HL@9 终结）
            ("up", 7, 10),   # 起点继承 LL@7 → 最后 HH@10（LH@11 终结）
        ]

    def test_adjacent_lines_share_pivot(self):
        # 相邻线段共享转折端点：上升终于 HH，下降始于同一 HH
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 120.0, PoleType.HH),
            _pt(4, 112.0, PoleType.LH),
            _pt(6, 90.0, PoleType.LL),
            _pt(8, 95.0, PoleType.HL),
        ]
        lines = _build(pts)
        assert _seq(lines) == [
            ("up", 0, 2),
            ("down", 2, 6),  # 起点继承 HH@2
        ]

    def test_first_point_peak_starts_down(self):
        # 首点 peak（默认 HH）开启下降趋势
        pts = [
            _pt(0, 130.0, PoleType.HH),
            _pt(2, 110.0, PoleType.LL),
            _pt(4, 115.0, PoleType.LH),
            _pt(6, 100.0, PoleType.LL),
            _pt(8, 106.0, PoleType.HL),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("down", 0, 6)]

    def test_first_point_valley_starts_up(self):
        # 首点 valley（默认 LL）开启上升趋势
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 120.0, PoleType.HH),
            _pt(8, 115.0, PoleType.LH),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("up", 0, 6)]

    def test_down_start_fallback_to_hl(self):
        # 下降趋势无任何 LL（起点后直接 HL）：不输出，上升起点 = HL 本身
        pts = [
            _pt(0, 130.0, PoleType.HH),
            _pt(2, 128.0, PoleType.HL),
            _pt(4, 140.0, PoleType.HH),
            _pt(6, 132.0, PoleType.LH),
        ]
        lines = _build(pts)
        # 下降 [HH@0] 无 LL 不输出；上升 [HL@2→HH@4]；下降起点 fallback LH@6
        assert _seq(lines) == [("up", 2, 4)]


# ──────────────────────────────────────────────────────────
# 上升趋势
# ──────────────────────────────────────────────────────────


class TestUpLeg:
    def test_consecutive_hhs_extend_end(self):
        # 连续 HH（中间 HL 回调）持续延伸终点到最后一个 HH
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 120.0, PoleType.HH),
            _pt(8, 112.0, PoleType.HL),
            _pt(10, 130.0, PoleType.HH),
            _pt(12, 125.0, PoleType.LH),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("up", 0, 10)]

    def test_hl_continues_without_updating_end(self):
        # HL 延续但不更新终点（终点保持最后一个 HH）
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 108.0, PoleType.LH),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("up", 0, 2)]

    def test_ll_in_upleg_does_not_terminate(self):
        # 上升趋势中的 LL（深度回调）不终结、不更新终点：
        # 之后的 HH 继续延伸终点
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 98.0, PoleType.LL),   # 深度回调跌破起点
            _pt(6, 118.0, PoleType.HH),  # V 型收回，终点后移
            _pt(8, 112.0, PoleType.LH),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("up", 0, 6)]

    def test_ll_in_upleg_then_lh_terminates(self):
    # 上升趋势中 LL 后的反弹峰为 LH → 终结（终点定格在最后 HH）
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 98.0, PoleType.LL),
            _pt(6, 105.0, PoleType.LH),  # 深回调后反弹乏力
            _pt(8, 95.0, PoleType.LL),
        ]
        lines = _build(pts)
        assert _seq(lines) == [
            ("up", 0, 2),
            ("down", 2, 8),  # 下降起点继承 HH@2，终点 LL@8
        ]


# ──────────────────────────────────────────────────────────
# 下降趋势
# ──────────────────────────────────────────────────────────


class TestDownLeg:
    def test_consecutive_lls_extend_end(self):
        pts = [
            _pt(0, 130.0, PoleType.HH),
            _pt(2, 110.0, PoleType.LL),
            _pt(4, 115.0, PoleType.LH),
            _pt(6, 100.0, PoleType.LL),
            _pt(8, 105.0, PoleType.LH),
            _pt(10, 90.0, PoleType.LL),
            _pt(12, 95.0, PoleType.HL),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("down", 0, 10)]

    def test_lh_continues_without_updating_end(self):
        # LH 延续但不更新终点（终点保持最后一个 LL）
        pts = [
            _pt(0, 130.0, PoleType.HH),
            _pt(2, 110.0, PoleType.LL),
            _pt(4, 115.0, PoleType.LH),
            _pt(6, 112.0, PoleType.HL),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("down", 0, 2)]

    def test_hh_in_downleg_does_not_terminate(self):
        # 下降趋势中的 HH（反弹高点）不终结、不更新终点：
        # 之后的 LL 继续延伸终点
        pts = [
            _pt(0, 130.0, PoleType.HH),
            _pt(2, 110.0, PoleType.LL),
            _pt(4, 128.0, PoleType.HH),  # 大反弹（更高高点）
            _pt(6, 105.0, PoleType.LL),   # 继续新低，终点后移
            _pt(8, 110.0, PoleType.HL),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("down", 0, 6)]


# ──────────────────────────────────────────────────────────
# min_points 过滤
# ──────────────────────────────────────────────────────────


class TestMinPointsFilter:
    def test_default_min_points_is_six(self):
        # 6 点腿（含两端锚点）默认输出
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 115.0, PoleType.HH),
            _pt(8, 107.0, PoleType.HL),
            _pt(10, 120.0, PoleType.HH),
        ]
        lines = TrendLineBuilder().build(pts)
        assert _seq(lines) == [("up", 0, 10)]

    def test_four_point_leg_filtered_by_default(self):
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 115.0, PoleType.HH),
        ]
        assert TrendLineBuilder().build(pts) == []

    def test_boundary_inclusive_counting(self):
        # 恰好 6 点：min_points=6 输出，min_points=7 丢弃
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 115.0, PoleType.HH),
            _pt(8, 107.0, PoleType.HL),
            _pt(10, 120.0, PoleType.HH),
        ]
        assert len(TrendLineBuilder().build(pts, min_points=6)) == 1
        assert TrendLineBuilder().build(pts, min_points=7) == []

    def test_active_leg_at_end_filtered(self):
        # 数据结束时的当前腿同样受 min_points 约束
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 115.0, PoleType.HH),
        ]
        assert TrendLineBuilder().build(pts) == []

    def test_filter_applies_to_down_legs(self):
        pts = [
            _pt(0, 130.0, PoleType.HH),
            _pt(2, 110.0, PoleType.LL),
            _pt(4, 115.0, PoleType.LH),
            _pt(6, 100.0, PoleType.LL),
        ]
        assert TrendLineBuilder().build(pts) == []
        lines = TrendLineBuilder().build(pts, min_points=2)
        assert _seq(lines) == [("down", 0, 6)]


# ──────────────────────────────────────────────────────────
# 数据结束与输出排序
# ──────────────────────────────────────────────────────────


class TestEmission:
    def test_active_leg_emitted_at_end(self):
        # 数据结束时延伸中的趋势被输出
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 110.0, PoleType.HH),
            _pt(4, 105.0, PoleType.HL),
            _pt(6, 125.0, PoleType.HH),
        ]
        lines = _build(pts)
        assert _seq(lines) == [("up", 0, 6)]

    def test_sorted_by_start_index(self):
        pts = [
            _pt(0, 100.0, PoleType.LL),
            _pt(2, 120.0, PoleType.HH),
            _pt(4, 112.0, PoleType.LH),
            _pt(6, 90.0, PoleType.LL),
            _pt(8, 95.0, PoleType.HL),
            _pt(10, 110.0, PoleType.HH),
            _pt(12, 105.0, PoleType.LH),
        ]
        lines = _build(pts)
        starts = [l.start_point.index for l in lines]
        assert starts == sorted(starts)


# ──────────────────────────────────────────────────────────
# k / b 计算
# ──────────────────────────────────────────────────────────


class TestLineParams:
    def test_k_b_values(self):
        pts = [
            _pt(10, 100.0, PoleType.LL),
            _pt(30, 140.0, PoleType.HH),
        ]
        (line,) = _build(pts)
        assert line.k == (140.0 - 100.0) / (30 - 10)
        assert line.b == 100.0 - line.k * 10
        assert line.k * 10 + line.b == 100.0
        assert line.k * 30 + line.b == 140.0

    def test_down_leg_k_negative(self):
        pts = [
            _pt(0, 130.0, PoleType.HH),
            _pt(10, 80.0, PoleType.LL),
        ]
        (line,) = _build(pts)
        assert line.direction == "down"
        assert line.k < 0
