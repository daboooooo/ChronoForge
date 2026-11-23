"""信号模块 Protocol 定义。

依据 architecture.md §6.2 依赖注入原则，``SignalGenerator`` 依赖参数
应使用 Protocol 类型而非具体类，便于测试替身与未来扩展。

实现类显式继承对应 Protocol，便于 mypy 静态检查发现签名漂移
（与 indicators/structure 层的显式继承约定一致）。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..indicators.vegas import VegasChannelResult
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile
    from ..patterns.models import Pattern
    from .models import CombinedSignal, ConfirmationResult, Signal
    from .state import PatternEvent, PatternStatus


class BreakoutConfirmatorProtocol(Protocol):
    """突破确认器接口（``BreakoutConfirmator`` 实现）。"""

    def confirm(
        self,
        pattern: Pattern,
        bars: BarArray,
        indicators: IndicatorBundle,
        profile: MarketProfile,
    ) -> ConfirmationResult:
        """对单个形态执行突破确认（4 条件模型）。"""
        ...


class SignalCombinerProtocol(Protocol):
    """信号组合器接口（``SignalCombiner`` 实现）。"""

    def combine_by_direction(self, signals: list[Signal]) -> list[CombinedSignal]:
        """按方向分组后组合信号。"""
        ...


class FalseBreakoutDetectorProtocol(Protocol):
    """假突破检测器接口（``FalseBreakoutDetector`` 实现）。"""

    def detect(
        self,
        pattern: Pattern,
        bars: BarArray,
        result: ConfirmationResult | None = None,
    ) -> bool:
        """检测是否为假突破。"""
        ...


class VegasSignalGeneratorProtocol(Protocol):
    """Vegas 信号生成器接口（``VegasSignalGenerator`` 实现）。"""

    def generate(
        self,
        bars: BarArray,
        vegas: VegasChannelResult,
        *,
        patterns: list[Pattern] | None = None,
        resonance_score: float = 0.5,
    ) -> list[Signal]:
        """生成 Vegas A/B/C 信号。"""
        ...


class PatternStateManagerProtocol(Protocol):
    """形态状态管理器接口（``PatternStateManager`` 实现）。"""

    def is_processed(self, pattern: Pattern) -> bool:
        """判断形态是否已处理（避免重复产出信号）。"""
        ...

    def transition(self, pattern: Pattern, event: PatternEvent) -> PatternStatus:
        """形态状态迁移。

        Args:
            pattern: 待迁移的形态。
            event: 触发的事件。

        Returns:
            迁移后的新状态。
        """
        ...


class SignalGeneratorProtocol(Protocol):
    """信号生成器接口（``SignalGenerator`` 实现）。"""

    def generate(
        self,
        patterns: list[Pattern],
        indicators: IndicatorBundle,
        bars: BarArray,
        profile: MarketProfile,
        *,
        resonance_score: float = 0.5,
    ) -> list[Signal]:
        """从形态列表生成信号。"""
        ...
