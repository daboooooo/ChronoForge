"""signals.models 测试。"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from kline_analysis.signals.models import (
    CombinedSignal,
    ConfirmationResult,
    Signal,
    SignalContext,
    SignalDirection,
    SignalSource,
)


class TestSignalDirection:
    def test_values(self):
        assert SignalDirection.LONG.value == "long"
        assert SignalDirection.SHORT.value == "short"
        assert SignalDirection.NEUTRAL.value == "neutral"


class TestSignalSource:
    def test_values(self):
        assert SignalSource.PATTERN_BREAKOUT.value == "pattern_breakout"
        assert SignalSource.PATTERN_REVERSAL.value == "pattern_reversal"
        assert SignalSource.VEGAS_A.value == "vegas_a_breakout"


class TestSignal:
    def test_frozen(self):
        sig = _make_signal(score=80.0)
        with pytest.raises((AttributeError, Exception)):
            sig.score = 50.0  # type: ignore[misc]

    def test_is_valid_threshold(self):
        assert _make_signal(score=70.0).is_valid is True
        assert _make_signal(score=69.9).is_valid is False

    def test_is_tradable_threshold(self):
        assert _make_signal(score=50.0).is_tradable is True
        assert _make_signal(score=49.9).is_tradable is False
        # is_valid 严格于 is_tradable
        assert _make_signal(score=60.0).is_tradable is True
        assert _make_signal(score=60.0).is_valid is False

    def test_signal_id_deterministic(self):
        """相同输入产生相同 signal_id。"""
        sig1 = _make_signal(score=75.0)
        sig2 = _make_signal(score=75.0)
        assert sig1.signal_id == sig2.signal_id

    def test_signal_id_differs_on_different_input(self):
        sig1 = _make_signal(score=75.0, index=10)
        sig2 = _make_signal(score=75.0, index=11)
        assert sig1.signal_id != sig2.signal_id

        sig3 = _make_signal(score=75.0, direction=SignalDirection.SHORT)
        sig4 = _make_signal(score=75.0, direction=SignalDirection.LONG)
        assert sig3.signal_id != sig4.signal_id

    def test_signal_id_differs_on_pattern_type(self):
        sig1 = _make_signal(score=75.0, pattern_type="head_shoulder_top")
        sig2 = _make_signal(score=75.0, pattern_type="double_top")
        assert sig1.signal_id != sig2.signal_id

    def test_default_optional_fields(self):
        sig = Signal(
            signal_id="x",
            index=0,
            timestamp=0.0,
            direction=SignalDirection.LONG,
            entry_price=100.0,
            source=SignalSource.PATTERN_BREAKOUT,
            score=80.0,
        )
        assert sig.pattern_type == ""
        assert sig.stop_loss_hint is None
        assert sig.target_hint is None
        assert sig.decision_timestamp is None
        assert sig.data_available_until is None

    def test_lookahead_audit_fields(self):
        ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
        sig = Signal(
            signal_id="x",
            index=0,
            timestamp=0.0,
            direction=SignalDirection.LONG,
            entry_price=100.0,
            source=SignalSource.PATTERN_BREAKOUT,
            score=80.0,
            decision_timestamp=ts,
            data_available_until=ts,
        )
        assert sig.decision_timestamp == ts
        assert sig.data_available_until == ts


class TestConfirmationResult:
    def test_frozen(self):
        r = ConfirmationResult(
            confirmed=True,
            close_crosses=True,
            magnitude_ok=True,
            three_day_holds=True,
            volume_confirms=True,
            breakout_magnitude_pct=0.02,
        )
        with pytest.raises((AttributeError, Exception)):
            r.confirmed = False  # type: ignore[misc]

    def test_all_true_means_confirmed(self):
        r = ConfirmationResult(
            confirmed=True,
            close_crosses=True,
            magnitude_ok=True,
            three_day_holds=True,
            volume_confirms=True,
            breakout_magnitude_pct=0.02,
        )
        assert r.confirmed is True

    def test_any_false_means_unconfirmed(self):
        r = ConfirmationResult(
            confirmed=False,
            close_crosses=False,
            magnitude_ok=True,
            three_day_holds=True,
            volume_confirms=True,
            breakout_magnitude_pct=0.0,
        )
        assert r.confirmed is False


class TestCombinedSignal:
    def test_frozen(self):
        sig = _make_signal(score=80.0)
        cs = CombinedSignal(
            direction=SignalDirection.LONG,
            score=0.9,
            source_signals=(sig,),
        )
        with pytest.raises((AttributeError, Exception)):
            cs.score = 0.5  # type: ignore[misc]

    def test_source_signals_is_tuple(self):
        sig1 = _make_signal(score=70.0)
        sig2 = _make_signal(score=80.0, index=11)
        cs = CombinedSignal(
            direction=SignalDirection.LONG,
            score=0.95,
            source_signals=(sig1, sig2),
        )
        assert isinstance(cs.source_signals, tuple)
        assert len(cs.source_signals) == 2


class TestSignalContext:
    def test_construction(self, sample_bars, crypto_profile):
        import numpy as np

        from kline_analysis.indicators.base import IndicatorBundle

        n = len(sample_bars)
        bundle = IndicatorBundle(
            atr_14_raw=np.full(n, 1.0),
            atr_14=np.full(n, 1.2),
            ema_144=np.full(n, 100.0),
            ema_169=np.full(n, 100.0),
            vegas=None,
        )
        ctx = SignalContext(
            bars=sample_bars,
            indicators=bundle,
            profile=crypto_profile,
        )
        assert ctx.bars is sample_bars
        assert ctx.profile is crypto_profile


# ---------------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------------


def _make_signal(
    score: float = 75.0,
    index: int = 10,
    direction: SignalDirection = SignalDirection.LONG,
    pattern_type: str = "head_shoulder_bottom",
) -> Signal:
    return Signal(
        signal_id="",  # 由 __post_init__ 计算
        index=index,
        timestamp=float(index),
        direction=direction,
        entry_price=100.0,
        source=SignalSource.PATTERN_BREAKOUT,
        score=score,
        pattern_type=pattern_type,
    )
