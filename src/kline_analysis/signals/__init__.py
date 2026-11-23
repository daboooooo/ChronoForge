"""signals 信号生成模块。

依据 architecture.md §4.5。

核心对象：
- ``Signal`` / ``CombinedSignal`` / ``ConfirmationResult``：数据模型（models.py）
- ``PatternStateMachine`` / ``PatternStateManager``：形态生命周期状态机（state.py）
- ``BreakoutConfirmator`` / ``FalseBreakoutDetector``：突破确认与假突破检测（breakout.py）
- ``SignalCombiner``：同方向信号组合（combiner.py）
- ``SignalGenerator``：信号编排入口（generator.py）

Phase 2 扩展：
- ``VegasSignalScorer`` / ``VegasSignalGenerator``：Vegas A/B/C 信号（vegas.py）
- ``MultiTimeframeResonance``：多周期共振（resonance.py）

依赖方向：``patterns → signals``；``signals`` 不反向依赖 ``analyzer``。
"""

from .breakout import BreakoutConfirmator, FalseBreakoutDetector
from .combiner import SignalCombiner
from .generator import SignalGenerator
from .models import (
    CombinedSignal,
    ConfirmationResult,
    Signal,
    SignalContext,
    SignalDirection,
    SignalSource,
)
from .resonance import (
    MultiTFAnalysisInput,
    MultiTFContext,
    MultiTimeframeResonance,
    ResonanceLevel,
    ResonanceResult,
)
from .state import (
    PatternEvent,
    PatternStateMachine,
    PatternStateManager,
    PatternStatus,
)
from .vegas import VegasSignalConfig, VegasSignalGenerator, VegasSignalScorer

__all__ = [
    "BreakoutConfirmator",
    "CombinedSignal",
    "ConfirmationResult",
    "FalseBreakoutDetector",
    "MultiTFAnalysisInput",
    "MultiTFContext",
    "MultiTimeframeResonance",
    "PatternEvent",
    "PatternStatus",
    "PatternStateManager",
    "PatternStateMachine",
    "ResonanceLevel",
    "ResonanceResult",
    "Signal",
    "SignalCombiner",
    "SignalContext",
    "SignalDirection",
    "SignalGenerator",
    "SignalSource",
    "VegasSignalConfig",
    "VegasSignalGenerator",
    "VegasSignalScorer",
]
