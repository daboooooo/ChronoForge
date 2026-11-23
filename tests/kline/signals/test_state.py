"""signals.state 测试。"""

from __future__ import annotations

import pytest

from kline_analysis.exceptions import StateTransitionError
from kline_analysis.patterns.models import Pattern, PatternDirection
from kline_analysis.signals.state import (
    PatternEvent,
    PatternStateMachine,
    PatternStateManager,
    PatternStatus,
)


def _make_pattern(
    ptype: str = "head_shoulder_top",
    start_index: int = 5,
    end_index: int = 20,
    order: int = 5,
) -> Pattern:
    """构造测试用 Pattern（type/start_index/end_index/order 影响 state key）。"""
    return Pattern(
        type=ptype,
        k=0.0,
        b=105.0,
        start_index=start_index,
        start_timestamp=float(start_index),
        end_index=end_index,
        end_timestamp=float(end_index),
        segments_count=3,
        volatility=0.15,
        sub_scores={"symmetry": 0.8},
        total_score=0.72,
        direction=PatternDirection.SHORT,
        order=order,
    )


class TestInitialState:
    def test_default_initial_is_detected(self):
        sm = PatternStateMachine()
        assert sm.status == PatternStatus.DETECTED

    def test_explicit_initial(self):
        sm = PatternStateMachine(initial=PatternStatus.CONFIRMED)
        assert sm.status == PatternStatus.CONFIRMED


class TestLegalTransitions:
    @pytest.mark.parametrize(
        "from_state,event,to_state",
        [
            (PatternStatus.DETECTED, PatternEvent.CONFIRM, PatternStatus.CONFIRMED),
            (PatternStatus.CONFIRMED, PatternEvent.TRIGGER, PatternStatus.TRIGGERED),
            (PatternStatus.TRIGGERED, PatternEvent.FAIL, PatternStatus.FAILED),
            (PatternStatus.TRIGGERED, PatternEvent.EXPIRE, PatternStatus.EXPIRED),
            (PatternStatus.CONFIRMED, PatternEvent.FAIL, PatternStatus.FAILED),
            (PatternStatus.CONFIRMED, PatternEvent.EXPIRE, PatternStatus.EXPIRED),
            (PatternStatus.DETECTED, PatternEvent.FAIL, PatternStatus.FAILED),
            (PatternStatus.DETECTED, PatternEvent.EXPIRE, PatternStatus.EXPIRED),
        ],
    )
    def test_legal_transition(self, from_state, event, to_state):
        sm = PatternStateMachine(initial=from_state)
        new_state = sm.transition(event)
        assert new_state == to_state
        assert sm.status == to_state


class TestIllegalTransitions:
    @pytest.mark.parametrize(
        "from_state,event",
        [
            # 终态不可再迁移
            (PatternStatus.FAILED, PatternEvent.CONFIRM),
            (PatternStatus.FAILED, PatternEvent.TRIGGER),
            (PatternStatus.FAILED, PatternEvent.FAIL),
            (PatternStatus.FAILED, PatternEvent.EXPIRE),
            (PatternStatus.EXPIRED, PatternEvent.CONFIRM),
            (PatternStatus.EXPIRED, PatternEvent.TRIGGER),
            (PatternStatus.EXPIRED, PatternEvent.FAIL),
            (PatternStatus.EXPIRED, PatternEvent.EXPIRE),
            # 跳跃迁移非法
            (PatternStatus.DETECTED, PatternEvent.TRIGGER),  # 必须先 CONFIRM
        ],
    )
    def test_illegal_raises(self, from_state, event):
        sm = PatternStateMachine(initial=from_state)
        with pytest.raises(StateTransitionError):
            sm.transition(event)


class TestReset:
    def test_reset_from_terminal(self):
        """终态可通过 reset 回到 DETECTED。"""
        sm = PatternStateMachine(initial=PatternStatus.FAILED)
        new_state = sm.reset()
        assert new_state == PatternStatus.DETECTED
        assert sm.status == PatternStatus.DETECTED

    def test_reset_from_any_state(self):
        for state in PatternStatus:
            sm = PatternStateMachine(initial=state)
            assert sm.reset() == PatternStatus.DETECTED

    def test_reset_then_transition_works(self):
        """reset 后状态机可继续正常迁移。"""
        sm = PatternStateMachine(initial=PatternStatus.FAILED)
        sm.reset()
        assert sm.transition(PatternEvent.CONFIRM) == PatternStatus.CONFIRMED


class TestEventReset:
    def test_reset_event_returns_to_detected(self):
        """PatternEvent.RESET 等价于 reset()。"""
        sm = PatternStateMachine(initial=PatternStatus.CONFIRMED)
        new_state = sm.transition(PatternEvent.RESET)
        assert new_state == PatternStatus.DETECTED
        assert sm.status == PatternStatus.DETECTED

    def test_reset_event_works_from_terminal(self):
        sm = PatternStateMachine(initial=PatternStatus.EXPIRED)
        assert sm.transition(PatternEvent.RESET) == PatternStatus.DETECTED


class TestIsTerminal:
    @pytest.mark.parametrize("state", [PatternStatus.FAILED, PatternStatus.EXPIRED])
    def test_terminal_states(self, state):
        sm = PatternStateMachine(initial=state)
        assert sm.is_terminal is True

    @pytest.mark.parametrize(
        "state",
        [PatternStatus.DETECTED, PatternStatus.CONFIRMED, PatternStatus.TRIGGERED],
    )
    def test_non_terminal_states(self, state):
        sm = PatternStateMachine(initial=state)
        assert sm.is_terminal is False


# ---------------------------------------------------------------------------
# PatternStateManager 测试
# ---------------------------------------------------------------------------


class TestPatternStateManager:
    """多形态状态管理器测试。"""

    def test_unknown_pattern_defaults_to_detected(self):
        """未登记的形态默认 DETECTED。"""
        mgr = PatternStateManager()
        p = _make_pattern()
        assert mgr.get_status(p) == PatternStatus.DETECTED
        assert mgr.is_terminal(p) is False
        assert mgr.is_processed(p) is False

    def test_transition_creates_machine_lazily(self):
        """transition 自动创建状态机并迁移。"""
        mgr = PatternStateManager()
        p = _make_pattern()
        new_state = mgr.transition(p, PatternEvent.CONFIRM)
        assert new_state == PatternStatus.CONFIRMED
        assert mgr.get_status(p) == PatternStatus.CONFIRMED

    def test_full_lifecycle_confirmed_to_triggered(self):
        """完整生命周期：DETECTED → CONFIRMED → TRIGGERED。"""
        mgr = PatternStateManager()
        p = _make_pattern()
        assert mgr.transition(p, PatternEvent.CONFIRM) == PatternStatus.CONFIRMED
        assert mgr.transition(p, PatternEvent.TRIGGER) == PatternStatus.TRIGGERED
        assert mgr.is_processed(p) is True
        assert mgr.is_terminal(p) is False

    def test_fail_transition_marks_terminal(self):
        """FAIL 迁移至 FAILED 终态。"""
        mgr = PatternStateManager()
        p = _make_pattern()
        mgr.transition(p, PatternEvent.CONFIRM)
        mgr.transition(p, PatternEvent.FAIL)
        assert mgr.get_status(p) == PatternStatus.FAILED
        assert mgr.is_terminal(p) is True
        assert mgr.is_processed(p) is True

    def test_direct_fail_from_detected(self):
        """DETECTED 可直接 FAIL（确认未通过场景）。"""
        mgr = PatternStateManager()
        p = _make_pattern()
        mgr.transition(p, PatternEvent.FAIL)
        assert mgr.get_status(p) == PatternStatus.FAILED
        assert mgr.is_terminal(p) is True

    def test_multiple_patterns_independent(self):
        """不同形态的状态相互独立。"""
        mgr = PatternStateManager()
        p1 = _make_pattern(ptype="head_shoulder_top", end_index=20)
        p2 = _make_pattern(ptype="double_top", end_index=20)
        p3 = _make_pattern(ptype="head_shoulder_top", end_index=25)

        mgr.transition(p1, PatternEvent.CONFIRM)
        mgr.transition(p1, PatternEvent.TRIGGER)
        mgr.transition(p2, PatternEvent.FAIL)

        assert mgr.get_status(p1) == PatternStatus.TRIGGERED
        assert mgr.get_status(p2) == PatternStatus.FAILED
        assert mgr.get_status(p3) == PatternStatus.DETECTED  # 未处理

    def test_same_pattern_key_across_instances(self):
        """相同 type/start_index/end_index/order 的不同 Pattern 实例共享状态。"""
        mgr = PatternStateManager()
        p1 = _make_pattern(ptype="head_shoulder_top", end_index=20, order=5)
        p2 = _make_pattern(ptype="head_shoulder_top", end_index=20, order=5)

        mgr.transition(p1, PatternEvent.CONFIRM)
        # p2 与 p1 产生相同 key（含 order），应读到 CONFIRMED
        assert mgr.get_status(p2) == PatternStatus.CONFIRMED

    def test_different_order_independent_state(self):
        """P1-16: 同 (type, start, end) 但不同 order 的形态有独立状态机。

        多 order 扫描场景下，同一形态在 order=5 和 order=9 下应有独立状态，
        避免一个 order 的 FAILED 影响另一个 order 的 ACTIVE 形态。
        """
        mgr = PatternStateManager()
        p5 = _make_pattern(ptype="head_shoulder_top", end_index=20, order=5)
        p9 = _make_pattern(ptype="head_shoulder_top", end_index=20, order=9)

        # order=5 FAIL，order=9 应不受影响
        mgr.transition(p5, PatternEvent.FAIL)
        assert mgr.get_status(p5) == PatternStatus.FAILED
        assert mgr.get_status(p9) == PatternStatus.DETECTED  # 独立状态机

        # order=9 CONFIRM，order=5 仍为 FAILED
        mgr.transition(p9, PatternEvent.CONFIRM)
        assert mgr.get_status(p9) == PatternStatus.CONFIRMED
        assert mgr.get_status(p5) == PatternStatus.FAILED  # 不受影响

    def test_reset_single_pattern(self):
        """reset(pattern) 仅重置指定形态。"""
        mgr = PatternStateManager()
        p1 = _make_pattern(ptype="head_shoulder_top", end_index=20)
        p2 = _make_pattern(ptype="double_top", end_index=20)

        mgr.transition(p1, PatternEvent.FAIL)
        mgr.transition(p2, PatternEvent.CONFIRM)

        mgr.reset(p1)
        assert mgr.get_status(p1) == PatternStatus.DETECTED
        assert mgr.get_status(p2) == PatternStatus.CONFIRMED  # 不受影响

    def test_reset_all_patterns(self):
        """reset(None) 清空全部状态。"""
        mgr = PatternStateManager()
        p1 = _make_pattern(ptype="head_shoulder_top", end_index=20)
        p2 = _make_pattern(ptype="double_top", end_index=20)

        mgr.transition(p1, PatternEvent.FAIL)
        mgr.transition(p2, PatternEvent.CONFIRM)
        mgr.transition(p2, PatternEvent.TRIGGER)

        mgr.reset()
        assert mgr.get_status(p1) == PatternStatus.DETECTED
        assert mgr.get_status(p2) == PatternStatus.DETECTED

    def test_illegal_transition_raises(self):
        """非法迁移抛 StateTransitionError。"""
        mgr = PatternStateManager()
        p = _make_pattern()
        mgr.transition(p, PatternEvent.CONFIRM)
        mgr.transition(p, PatternEvent.TRIGGER)
        # TRIGGERED 不可再 CONFIRM
        with pytest.raises(StateTransitionError):
            mgr.transition(p, PatternEvent.CONFIRM)

    def test_processed_states_skipped(self):
        """TRIGGERED / FAILED / EXPIRED 均视为已处理。"""
        mgr = PatternStateManager()
        p = _make_pattern()

        # TRIGGERED
        mgr.transition(p, PatternEvent.CONFIRM)
        mgr.transition(p, PatternEvent.TRIGGER)
        assert mgr.is_processed(p) is True

        mgr.reset(p)

        # FAILED
        mgr.transition(p, PatternEvent.FAIL)
        assert mgr.is_processed(p) is True

        mgr.reset(p)

        # EXPIRED
        mgr.transition(p, PatternEvent.EXPIRE)
        assert mgr.is_processed(p) is True
