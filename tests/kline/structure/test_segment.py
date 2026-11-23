"""SegmentBuilder 测试。"""

from __future__ import annotations

from kline_analysis.structure.models import PointStatus, PoleType, ReversalPoint
from kline_analysis.structure.segment import SegmentBuilder


def _make_point(index: int, pole: float, is_peak: bool = True) -> ReversalPoint:
    return ReversalPoint(
        index=index,
        timestamp=float(index * 3600),
        pole=pole,
        body=pole,
        pole_type=PoleType.HH if is_peak else PoleType.LL,
        status=PointStatus.CONFIRMED,
    )


class TestSegmentBuilder:
    def test_empty_points(self):
        builder = SegmentBuilder()
        assert builder.build([]) == []

    def test_single_point(self):
        builder = SegmentBuilder()
        assert builder.build([_make_point(0, 100)]) == []

    def test_segment_count(self):
        builder = SegmentBuilder()
        points = [
            _make_point(0, 100),
            _make_point(5, 110, is_peak=False),
            _make_point(10, 105),
        ]
        segments = builder.build(points)
        assert len(segments) == 2

    def test_rising_segment(self):
        builder = SegmentBuilder()
        points = [_make_point(0, 100), _make_point(5, 110, is_peak=False)]
        segments = builder.build(points)
        assert segments[0].direction == "rising"
        assert segments[0].k > 0

    def test_falling_segment(self):
        builder = SegmentBuilder()
        points = [_make_point(0, 110), _make_point(5, 100, is_peak=False)]
        segments = builder.build(points)
        assert segments[0].direction == "falling"
        assert segments[0].k < 0

    def test_line_equation(self):
        builder = SegmentBuilder()
        p1 = _make_point(2, 100)
        p2 = _make_point(7, 110, is_peak=False)
        segments = builder.build([p1, p2])
        seg = segments[0]
        # k = (110-100)/(7-2) = 2
        assert abs(seg.k - 2.0) < 1e-9
        # b = 100 - 2*2 = 96
        assert abs(seg.b - 96.0) < 1e-9
        # 验证 y = k*x + b 在起点和终点正确
        assert abs(seg.k * p1.index + seg.b - p1.pole) < 1e-9
        assert abs(seg.k * p2.index + seg.b - p2.pole) < 1e-9
