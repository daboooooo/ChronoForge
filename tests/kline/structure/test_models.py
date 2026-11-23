"""structure 数据模型测试。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from kline_analysis.structure.models import (
    Envelope,
    PointStatus,
    PoleType,
    ReversalPoint,
    Segment,
)


def _make_point(index: int, pole: float, is_peak: bool = True) -> ReversalPoint:
    return ReversalPoint(
        index=index,
        timestamp=float(index * 3600),
        pole=pole,
        body=pole,
        pole_type=PoleType.HH if is_peak else PoleType.LL,
        status=PointStatus.CONFIRMED,
    )


class TestReversalPoint:
    def test_frozen(self):
        p = _make_point(0, 100)
        with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
            p.pole = 200  # type: ignore[misc]

    def test_fields(self):
        p = _make_point(5, 105.5)
        assert p.index == 5
        assert p.pole == 105.5
        assert p.pole_type == PoleType.HH
        assert p.status == PointStatus.CONFIRMED


class TestPointStatus:
    def test_values(self):
        assert PointStatus.CONFIRMED == "confirmed"
        assert PointStatus.TENTATIVE == "tentative"


class TestPoleType:
    def test_values(self):
        assert PoleType.HH == "HH"
        assert PoleType.LH == "LH"
        assert PoleType.HL == "HL"
        assert PoleType.LL == "LL"


class TestSegment:
    def test_frozen(self):
        p1 = _make_point(0, 100)
        p2 = _make_point(5, 110, is_peak=False)
        seg = Segment(start_point=p1, end_point=p2, direction="falling", k=-2.0, b=100)
        with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
            seg.k = 0  # type: ignore[misc]


class TestEnvelope:
    def test_frozen(self):
        p1 = _make_point(0, 100)
        p2 = _make_point(5, 110)
        env = Envelope(start_point=p1, end_point=p2, k=2.0, b=100, weight=3)
        with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
            env.weight = 5  # type: ignore[misc]
