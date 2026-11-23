"""signals.combiner 测试。"""

from __future__ import annotations

import pytest

from kline_analysis.signals.combiner import SignalCombiner
from kline_analysis.signals.models import (
    CombinedSignal,
    Signal,
    SignalDirection,
    SignalSource,
)


def _make_signal(
    score: float = 50.0,
    direction: SignalDirection = SignalDirection.LONG,
    index: int = 10,
) -> Signal:
    return Signal(
        signal_id="",
        index=index,
        timestamp=float(index),
        direction=direction,
        entry_price=100.0,
        source=SignalSource.PATTERN_BREAKOUT,
        score=score,
    )


class TestCombine:
    def test_empty_signals_returns_zero_score(self):
        cs = SignalCombiner().combine([])
        assert cs.score == 0.0
        assert cs.source_signals == ()

    def test_single_signal_passthrough(self):
        sig = _make_signal(score=80.0)
        cs = SignalCombiner().combine([sig])
        # 单信号：S = 1 - (1 - 0.8) = 0.8 → 80 分
        assert cs.score == pytest.approx(80.0, abs=0.01)
        assert cs.direction == SignalDirection.LONG
        assert len(cs.source_signals) == 1

    def test_two_half_score_signals_combine_to_075(self):
        """两个 0.5 分同向信号组合后约为 0.75（75 分）。"""
        sig1 = _make_signal(score=50.0, index=10)
        sig2 = _make_signal(score=50.0, index=11)
        cs = SignalCombiner().combine([sig1, sig2])
        # 1 - (1-0.5)(1-0.5) = 0.75 → 75 分
        assert cs.score == pytest.approx(75.0, abs=0.01)

    def test_two_full_score_signals_combine_to_100(self):
        """两个 100 分信号组合后为 100 分。"""
        sig1 = _make_signal(score=100.0, index=10)
        sig2 = _make_signal(score=100.0, index=11)
        cs = SignalCombiner().combine([sig1, sig2])
        assert cs.score == pytest.approx(100.0, abs=0.01)

    def test_one_full_one_zero_combines_to_100(self):
        """一个 100 分 + 一个 0 分 → 100 分。"""
        sig1 = _make_signal(score=100.0, index=10)
        sig2 = _make_signal(score=0.0, index=11)
        cs = SignalCombiner().combine([sig1, sig2])
        # 1 - (1-1)(1-0) = 1 - 0 = 1.0 → 100 分
        assert cs.score == pytest.approx(100.0, abs=0.01)

    def test_direction_inherited_from_first(self):
        sig1 = _make_signal(score=60.0, direction=SignalDirection.SHORT)
        sig2 = _make_signal(score=70.0, direction=SignalDirection.SHORT)
        cs = SignalCombiner().combine([sig1, sig2])
        assert cs.direction == SignalDirection.SHORT

    def test_source_signals_preserved(self):
        sig1 = _make_signal(score=60.0, index=10)
        sig2 = _make_signal(score=70.0, index=11)
        cs = SignalCombiner().combine([sig1, sig2])
        assert cs.source_signals == (sig1, sig2)

    def test_combined_score_capped_at_100(self):
        """组合分数上限为 100。"""
        # 三个 90 分信号：1 - 0.1^3 = 0.999 → 99.9 分
        sigs = [_make_signal(score=90.0, index=10 + i) for i in range(3)]
        cs = SignalCombiner().combine(sigs)
        assert cs.score <= 100.0
        assert cs.score == pytest.approx(99.9, abs=0.1)


class TestCombineByDirection:
    def test_groups_by_direction(self):
        """combine_by_direction 按方向分组后分别组合。"""
        long_sigs = [
            _make_signal(score=60.0, direction=SignalDirection.LONG, index=10),
            _make_signal(score=70.0, direction=SignalDirection.LONG, index=11),
        ]
        short_sigs = [
            _make_signal(score=50.0, direction=SignalDirection.SHORT, index=12),
        ]
        all_sigs = long_sigs + short_sigs
        results = SignalCombiner().combine_by_direction(all_sigs)
        assert len(results) == 2
        directions = {r.direction for r in results}
        assert directions == {SignalDirection.LONG, SignalDirection.SHORT}
        # LONG: 1 - (1-0.6)(1-0.7) = 1 - 0.12 = 0.88 → 88 分
        long_result = next(r for r in results if r.direction == SignalDirection.LONG)
        assert long_result.score == pytest.approx(88.0, abs=0.1)

    def test_skips_empty_direction(self):
        """无某方向信号时不输出该方向的 CombinedSignal。"""
        sigs = [_make_signal(score=60.0, direction=SignalDirection.LONG)]
        results = SignalCombiner().combine_by_direction(sigs)
        assert len(results) == 1
        assert results[0].direction == SignalDirection.LONG

    def test_empty_input_returns_empty_list(self):
        results = SignalCombiner().combine_by_direction([])
        assert results == []


class TestReturnTypes:
    def test_combine_returns_combined_signal(self):
        sig = _make_signal(score=80.0)
        cs = SignalCombiner().combine([sig])
        assert isinstance(cs, CombinedSignal)

    def test_combine_by_direction_returns_list(self):
        sigs = [_make_signal(score=80.0)]
        results = SignalCombiner().combine_by_direction(sigs)
        assert isinstance(results, list)
        assert all(isinstance(r, CombinedSignal) for r in results)
