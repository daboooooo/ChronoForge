"""形态生命周期状态机。

依据 architecture.md §4.5 与 analysis-engine plan §5.5 / Task 17。

状态迁移图::

    DETECTED ──CONFIRM──▶ CONFIRMED ──TRIGGER──▶ TRIGGERED
        │                     │                       │
        │                     │                       ├──FAIL──▶ FAILED (终态)
        │                     │                       │
        │                     ├──FAIL──▶ FAILED       │
        │                     ├──EXPIRE──▶ EXPIRED    └──EXPIRE──▶ EXPIRED (终态)
        ├──FAIL──▶ FAILED
        └──EXPIRE──▶ EXPIRED

    任意状态 ──RESET──▶ DETECTED（含终态）

设计要点：
- 终态（``FAILED`` / ``EXPIRED``）不可再迁移，除 ``RESET`` 外。
- ``DETECTED`` 不可直接 ``TRIGGER``（必须先 ``CONFIRM``）。
- ``RESET`` 事件等价于 ``reset()`` 方法，便于在事件流中统一处理。
- ``PatternStateManager`` 维护 ``pattern → PatternStateMachine`` 映射，
  跨 ``generate()`` 调用持久化形态状态，支持增量分析场景。
"""

from __future__ import annotations

from enum import Enum
from typing import TYPE_CHECKING

from ..exceptions import StateTransitionError
from .protocols import PatternStateManagerProtocol

if TYPE_CHECKING:
    from ..patterns.models import Pattern


class PatternStatus(str, Enum):
    """形态生命周期状态。"""

    DETECTED = "detected"  # 形态已识别但未确认
    CONFIRMED = "confirmed"  # 突破确认通过
    TRIGGERED = "triggered"  # 信号已触发（产出 Signal）
    FAILED = "failed"  # 失败（假突破、确认未通过等）
    EXPIRED = "expired"  # 过期（超出有效时间窗口）


class PatternEvent(str, Enum):
    """形态状态机事件。"""

    CONFIRM = "confirm"  # 突破确认通过
    TRIGGER = "trigger"  # 信号触发
    FAIL = "fail"  # 失败
    EXPIRE = "expire"  # 过期
    RESET = "reset"  # 重置（任意状态回到 DETECTED）


# ---------------------------------------------------------------------------
# 迁移表
# ---------------------------------------------------------------------------
# 键：(当前状态, 事件) → 目标状态
# 不在表中的 (状态, 事件) 组合为非法迁移
_TRANSITIONS: dict[tuple[PatternStatus, PatternEvent], PatternStatus] = {
    # DETECTED: 可 CONFIRM / FAIL / EXPIRE / RESET
    (PatternStatus.DETECTED, PatternEvent.CONFIRM): PatternStatus.CONFIRMED,
    (PatternStatus.DETECTED, PatternEvent.FAIL): PatternStatus.FAILED,
    (PatternStatus.DETECTED, PatternEvent.EXPIRE): PatternStatus.EXPIRED,
    # CONFIRMED: 可 TRIGGER / FAIL / EXPIRE / RESET
    (PatternStatus.CONFIRMED, PatternEvent.TRIGGER): PatternStatus.TRIGGERED,
    (PatternStatus.CONFIRMED, PatternEvent.FAIL): PatternStatus.FAILED,
    (PatternStatus.CONFIRMED, PatternEvent.EXPIRE): PatternStatus.EXPIRED,
    # TRIGGERED: 可 FAIL / EXPIRE / RESET（已触发后只走向终态）
    (PatternStatus.TRIGGERED, PatternEvent.FAIL): PatternStatus.FAILED,
    (PatternStatus.TRIGGERED, PatternEvent.EXPIRE): PatternStatus.EXPIRED,
    # 终态：仅可 RESET
    (PatternStatus.FAILED, PatternEvent.RESET): PatternStatus.DETECTED,
    (PatternStatus.EXPIRED, PatternEvent.RESET): PatternStatus.DETECTED,
}

# RESET 事件对所有非终态状态也有效
for _s in (PatternStatus.DETECTED, PatternStatus.CONFIRMED, PatternStatus.TRIGGERED):
    _TRANSITIONS[(_s, PatternEvent.RESET)] = PatternStatus.DETECTED

# 终态集合
_TERMINAL_STATES: frozenset[PatternStatus] = frozenset(
    {PatternStatus.FAILED, PatternStatus.EXPIRED}
)


class PatternStateMachine:
    """形态生命周期状态机：``DETECTED → CONFIRMED → TRIGGERED → FAILED/EXPIRED``。

    线程安全说明：本类为单线程设计，不内部加锁。如需跨线程使用，
    调用方应在外部同步。状态机实例对应单个形态的生命周期，
    不应被多个形态共享。

    Args:
        initial: 初始状态，默认 ``DETECTED``。
    """

    def __init__(self, initial: PatternStatus = PatternStatus.DETECTED) -> None:
        self._status: PatternStatus = initial

    @property
    def status(self) -> PatternStatus:
        """当前状态。"""
        return self._status

    @property
    def is_terminal(self) -> bool:
        """是否处于终态（``FAILED`` / ``EXPIRED``）。"""
        return self._status in _TERMINAL_STATES

    def transition(self, event: PatternEvent) -> PatternStatus:
        """按事件迁移状态。

        Args:
            event: 触发的事件。

        Returns:
            迁移后的新状态。

        Raises:
            StateTransitionError: 当前状态不接受该事件（非法迁移）。
        """
        key = (self._status, event)
        new_state = _TRANSITIONS.get(key)
        if new_state is None:
            raise StateTransitionError(
                f"Illegal transition: {self._status.value} + {event.value}"
            )
        self._status = new_state
        return new_state

    def reset(self) -> PatternStatus:
        """重置状态机回到 ``DETECTED``。

        可从任意状态（含终态）重置。重置后状态机可继续正常迁移。
        """
        self._status = PatternStatus.DETECTED
        return self._status


# ---------------------------------------------------------------------------
# 多形态状态管理器
# ---------------------------------------------------------------------------

# 已处理状态集合：这些状态的形态不应再次产出信号
_PROCESSED_STATES: frozenset[PatternStatus] = frozenset(
    {PatternStatus.TRIGGERED, PatternStatus.FAILED, PatternStatus.EXPIRED}
)


class PatternStateManager(PatternStateManagerProtocol):
    """形态状态管理器：维护 ``pattern → PatternStateMachine`` 映射。

    依据 architecture.md §4.5：``PatternStateManager.transition(pattern, event)``
    为多形态状态管理入口，跨 ``SignalGenerator.generate()`` 调用持久化形态状态。

    设计要点：
    - 形态通过稳定 key（``type:start_index:end_index:order``，见 ``_pattern_key``）
      标识，跨 ``generate()`` 调用保持一致（增量分析场景下同一形态的状态可累计迁移）。
    - 未登记的形态默认 ``DETECTED`` 状态，首次 ``transition`` 时自动创建状态机。
    - ``is_processed`` 判断形态是否已处理（``TRIGGERED`` / ``FAILED`` / ``EXPIRED``），
      供 ``SignalGenerator`` 跳过已处理形态，避免重复产出信号。

    线程安全说明：与 ``PatternStateMachine`` 一致，单线程设计，不内部加锁。
    """

    def __init__(self) -> None:
        self._machines: dict[str, PatternStateMachine] = {}

    @staticmethod
    def _pattern_key(pattern: Pattern) -> str:
        """从形态字段计算稳定 key。

        跨 ``generate()`` 调用一致（同一形态的不同实例产生相同 key），
        便于增量分析场景下追踪形态状态。

        P1-16: key 包含 ``order`` 维度，避免不同 order 层级下同一
        (type, start, end) 的形态共享状态机。多 order 扫描场景下，
        同一形态在 order=5 和 order=9 下可能有不同的确认时机和状态，
        若 key 不含 order 会导致状态混乱（一个 FAILED 影响另一个 order
        的 ACTIVE 形态）。
        """
        return f"{pattern.type}:{pattern.start_index}:{pattern.end_index}:{pattern.order}"

    def get_machine(self, pattern: Pattern) -> PatternStateMachine:
        """获取（必要时创建）形态对应的状态机。"""
        key = self._pattern_key(pattern)
        if key not in self._machines:
            self._machines[key] = PatternStateMachine()
        return self._machines[key]

    def get_status(self, pattern: Pattern) -> PatternStatus:
        """获取形态当前状态（未登记返回 ``DETECTED``）。"""
        return self.get_machine(pattern).status

    def transition(
        self, pattern: Pattern, event: PatternEvent
    ) -> PatternStatus:
        """迁移形态状态。

        Args:
            pattern: 待迁移的形态。
            event: 触发的事件。

        Returns:
            迁移后的新状态。

        Raises:
            StateTransitionError: 当前状态不接受该事件（非法迁移）。
        """
        return self.get_machine(pattern).transition(event)

    def is_processed(self, pattern: Pattern) -> bool:
        """形态是否已处理（``TRIGGERED`` / ``FAILED`` / ``EXPIRED``）。

        供 ``SignalGenerator`` 跳过已处理形态，避免重复产出信号。
        """
        return self.get_status(pattern) in _PROCESSED_STATES

    def is_terminal(self, pattern: Pattern) -> bool:
        """形态是否处于终态（``FAILED`` / ``EXPIRED``）。"""
        return self.get_machine(pattern).is_terminal

    def reset(self, pattern: Pattern | None = None) -> None:
        """重置形态状态。

        Args:
            pattern: 指定形态则仅重置该形态；``None`` 则清空全部状态。
        """
        if pattern is None:
            self._machines.clear()
        else:
            self._machines.pop(self._pattern_key(pattern), None)
