"""signals.resonance 测试（Phase 2）。"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from kline_analysis.marketdata.models import Timeframe
from kline_analysis.signals.models import Signal, SignalDirection, SignalSource
from kline_analysis.signals.resonance import (
    RESONANCE_SCORE_BOOST,
    MultiTFAnalysisInput,
    MultiTFContext,
    MultiTimeframeResonance,
    ResonanceLevel,
)

# ---------------------------------------------------------------------------
# 测试数据构造
# ---------------------------------------------------------------------------


def _make_signal(direction: SignalDirection, idx: int = 0) -> Signal:
    """构造测试信号。"""
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return Signal(
        signal_id="",
        index=idx,
        timestamp=ts.timestamp(),
        direction=direction,
        entry_price=100.0,
        source=SignalSource.VEGAS_A,
        score=70.0,
        pattern_type="vegas_a",
    )


def _make_input(
    tf: Timeframe,
    direction: SignalDirection,
    signals_count: int = 1,
) -> MultiTFAnalysisInput:
    """构造单周期分析摘要。"""
    signals = tuple(_make_signal(direction) for _ in range(signals_count))
    return MultiTFAnalysisInput(
        timeframe=tf,
        dominant_direction=direction,
        signals=signals,
    )


def _make_inputs(
    weekly: SignalDirection | None = None,
    daily: SignalDirection | None = None,
    h4: SignalDirection | None = None,
) -> dict[Timeframe, MultiTFAnalysisInput]:
    """构造多周期输入字典。``None`` 表示该周期缺失。"""
    inputs: dict[Timeframe, MultiTFAnalysisInput] = {}
    if weekly is not None:
        inputs[Timeframe.W1] = _make_input(Timeframe.W1, weekly)
    if daily is not None:
        inputs[Timeframe.D1] = _make_input(Timeframe.D1, daily)
    if h4 is not None:
        inputs[Timeframe.H4] = _make_input(Timeframe.H4, h4)
    return inputs


# ---------------------------------------------------------------------------
# MultiTimeframeResonance.check 测试
# ---------------------------------------------------------------------------


class TestResonanceLevel:
    def test_strong_all_three_long(self):
        """三周期全部 LONG → STRONG。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.LONG,
            h4=SignalDirection.LONG,
        )
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.level == ResonanceLevel.STRONG
        assert result.weekly_direction == "long"
        assert result.daily_direction == "long"
        assert result.h4_direction == "long"
        assert result.pending_degraded is False
        assert result.degraded_timeframes == ()

    def test_strong_all_three_short(self):
        """三周期全部 SHORT → STRONG。"""
        inputs = _make_inputs(
            weekly=SignalDirection.SHORT,
            daily=SignalDirection.SHORT,
            h4=SignalDirection.SHORT,
        )
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.level == ResonanceLevel.STRONG
        assert result.score_boost == pytest.approx(
            RESONANCE_SCORE_BOOST["strong"]
        )

    def test_conflict_long_vs_short(self):
        """LONG 与 SHORT 同时出现 → CONFLICT。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.SHORT,
            h4=SignalDirection.LONG,
        )
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.level == ResonanceLevel.CONFLICT
        assert result.score_boost == pytest.approx(
            RESONANCE_SCORE_BOOST["conflict"]
        )

    def test_weak_with_neutral(self):
        """两周期一致，一个 NEUTRAL → WEAK。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.LONG,
            h4=SignalDirection.NEUTRAL,
        )
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.level == ResonanceLevel.WEAK
        assert result.score_boost == pytest.approx(
            RESONANCE_SCORE_BOOST["weak"]
        )

    def test_weak_missing_one(self):
        """两周期一致，第三周期缺失 → WEAK。"""
        inputs = _make_inputs(
            weekly=SignalDirection.SHORT,
            daily=SignalDirection.SHORT,
        )
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.level == ResonanceLevel.WEAK
        assert result.h4_direction == "unknown"

    def test_insufficient_single_timeframe(self):
        """仅一个周期 → INSUFFICIENT。"""
        inputs = _make_inputs(weekly=SignalDirection.LONG)
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.level == ResonanceLevel.INSUFFICIENT

    def test_insufficient_empty_inputs(self):
        """空输入 → INSUFFICIENT。"""
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check({}, ctx)
        assert result.level == ResonanceLevel.INSUFFICIENT
        assert result.score_boost == pytest.approx(
            RESONANCE_SCORE_BOOST["insufficient"]
        )


class TestPendingMaskDegrade:
    def test_pending_degrades_score_boost(self):
        """pending 命中时 score_boost 折半。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.LONG,
            h4=SignalDirection.LONG,
        )
        ctx = MultiTFContext(pending_mask={Timeframe.W1: True})
        result = MultiTimeframeResonance().check(inputs, ctx)
        # 周线 pending → 降级，仅剩日/4H 两个 LONG → 仍为 STRONG（两周期一致）
        # 但 pending_degraded=True，boost 折半
        assert result.pending_degraded is True
        assert "1w" in result.degraded_timeframes
        assert result.weekly_direction == "unknown"
        assert result.score_boost == pytest.approx(
            RESONANCE_SCORE_BOOST["strong"] * 0.5
        )

    def test_pending_excluded_from_direction(self):
        """pending 周期的方向不参与一致性判定。"""
        inputs = _make_inputs(
            weekly=SignalDirection.SHORT,  # pending 后不参与
            daily=SignalDirection.LONG,
            h4=SignalDirection.LONG,
        )
        ctx = MultiTFContext(pending_mask={Timeframe.W1: True})
        result = MultiTimeframeResonance().check(inputs, ctx)
        # 周线 pending 后，日/4H 均 LONG → STRONG（无冲突）
        assert result.level == ResonanceLevel.STRONG
        assert result.weekly_direction == "unknown"
        assert result.pending_degraded is True

    def test_no_pending_no_degrade(self):
        """无 pending 时 pending_degraded=False。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.LONG,
            h4=SignalDirection.LONG,
        )
        ctx = MultiTFContext(pending_mask={Timeframe.W1: False})
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.pending_degraded is False
        assert result.degraded_timeframes == ()
        assert result.score_boost == pytest.approx(
            RESONANCE_SCORE_BOOST["strong"]
        )

    def test_pending_min_boost_floor(self):
        """pending 降级后 score_boost 最低 0.1。"""
        # 构造 INSUFFICIENT + pending → base=0.3, 折半=0.15
        inputs = _make_inputs(weekly=SignalDirection.LONG)
        ctx = MultiTFContext(pending_mask={Timeframe.W1: True})
        result = MultiTimeframeResonance().check(inputs, ctx)
        # 单周期 + pending → INSUFFICIENT，但仍记录降级
        assert result.level == ResonanceLevel.INSUFFICIENT
        assert result.pending_degraded is True
        # INSUFFICIENT base 0.3，pending 折半 0.15 > 0.1 → 取 0.15
        assert result.score_boost == pytest.approx(0.15)


class TestScoreBoostRange:
    @pytest.mark.parametrize(
        "level,expected_boost",
        [
            (ResonanceLevel.STRONG, RESONANCE_SCORE_BOOST["strong"]),
            (ResonanceLevel.WEAK, RESONANCE_SCORE_BOOST["weak"]),
            (ResonanceLevel.CONFLICT, RESONANCE_SCORE_BOOST["conflict"]),
            (ResonanceLevel.INSUFFICIENT, RESONANCE_SCORE_BOOST["insufficient"]),
        ],
    )
    def test_boost_in_zero_to_one(self, level, expected_boost):
        """score_boost 在 [0, 1] 区间。"""
        assert 0.0 <= expected_boost <= 1.0

    def test_strong_boost_is_max(self):
        """STRONG 共振 score_boost = 1.0（最大）。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.LONG,
            h4=SignalDirection.LONG,
        )
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.score_boost == 1.0


class TestResonanceResultFields:
    def test_result_is_frozen(self):
        """ResonanceResult 不可变。"""
        inputs = _make_inputs(weekly=SignalDirection.LONG)
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        with pytest.raises((AttributeError, Exception)):
            result.level = ResonanceLevel.STRONG  # type: ignore[misc]

    def test_directions_string_values(self):
        """direction 字段为字符串（'long'/'short'/'neutral'/'unknown'）。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.SHORT,
            h4=SignalDirection.NEUTRAL,
        )
        ctx = MultiTFContext()
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert result.weekly_direction == "long"
        assert result.daily_direction == "short"
        assert result.h4_direction == "neutral"

    def test_degraded_timeframes_tuple(self):
        """degraded_timeframes 为 tuple 类型。"""
        inputs = _make_inputs(
            weekly=SignalDirection.LONG,
            daily=SignalDirection.LONG,
            h4=SignalDirection.LONG,
        )
        ctx = MultiTFContext(
            pending_mask={Timeframe.W1: True, Timeframe.D1: True}
        )
        result = MultiTimeframeResonance().check(inputs, ctx)
        assert isinstance(result.degraded_timeframes, tuple)
        assert set(result.degraded_timeframes) == {"1w", "1d"}
