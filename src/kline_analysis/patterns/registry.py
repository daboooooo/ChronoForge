"""PatternRecognizer Protocol 与 PatternRegistry。

依据 architecture.md §4.4 / §6.2 与 analysis-engine plan §5.4 / Task 12。
- ``PatternRecognizer``：形态识别器接口，``recognize(ctx) -> list[Pattern]``。
- ``PatternRegistry``：实例级注册表（禁止全局单例），支持显式注册或装饰器工厂。
- ``create_default_registry``：注册全部 6 类 ZigZag 识别器的工厂函数。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol

from ..exceptions import ConfigError

if TYPE_CHECKING:
    from .context import RecognitionContext
    from .models import Pattern


class PatternRecognizer(Protocol):
    """形态识别器接口。

    实现类通过 ``PatternRegistry`` 实例注册，禁止全局注册表（§6.2 依赖注入）。
    """

    def recognize(self, ctx: RecognitionContext) -> list[Pattern]:
        """识别形态，返回该识别器负责的 ``Pattern`` 列表（可能为空）。"""
        ...


class PatternRegistry:
    """形态识别器注册表。

    实例通过构造函数创建，支持显式注册或 ``register_decorator`` 装饰器工厂。
    重复注册抛 ``ConfigError``；未注册类型查询抛 ``ConfigError``。
    """

    def __init__(self) -> None:
        self._recognizers: dict[str, PatternRecognizer] = {}

    def register(self, pattern_type: str, recognizer: PatternRecognizer) -> None:
        """显式注册识别器。重复注册抛 ``ConfigError``。"""
        if pattern_type in self._recognizers:
            raise ConfigError(f"pattern recognizer '{pattern_type}' already registered")
        self._recognizers[pattern_type] = recognizer

    def register_decorator(
        self, pattern_type: str
    ) -> Callable[[PatternRecognizer], PatternRecognizer]:
        """装饰器工厂：``@registry.register_decorator("xxx")``。"""

        def _decorator(recognizer: PatternRecognizer) -> PatternRecognizer:
            self.register(pattern_type, recognizer)
            return recognizer

        return _decorator

    def list_recognizers(self) -> list[str]:
        """返回已注册形态类型列表。"""
        return list(self._recognizers.keys())

    def get(self, pattern_type: str) -> PatternRecognizer:
        """按类型获取识别器。未注册抛 ``ConfigError``。"""
        if pattern_type not in self._recognizers:
            raise ConfigError(f"pattern recognizer '{pattern_type}' not registered")
        return self._recognizers[pattern_type]


def create_default_registry() -> PatternRegistry:
    """创建默认注册表，注册全部形态识别器（Phase 1）。

    每次调用返回新实例（禁止全局单例，§6.2）。注册的识别器：

    - ``head_shoulder_top`` / ``head_shoulder_bottom``
    - ``double_top`` / ``double_bottom``
    - ``dow_2b_top`` / ``dow_2b_bottom`` / ``dow_123_top`` / ``dow_123_bottom``
    - ``envelope_convergence`` / ``envelope_breakout`` / ``envelope_divergence``

    Note:
        ``CandleRecognizer`` 不在此注册表中。它基于最近 3 根 K 线特征组合
        识别蜡烛形态，不依赖 ZigZag 反转点结构，与 ``PatternRecognizer``
        Protocol 接口（``recognize(ctx) -> list[Pattern]``）不兼容，
        作为独立子系统存在（详见 ``patterns/__init__.py`` 模块文档）。
    """
    from .zigzag.double_top_bottom import DoubleTopBottomRecognizer
    from .zigzag.dow_reversal import DowReversalRecognizer
    from .zigzag.envelope_breakout import EnvelopeBreakoutRecognizer
    from .zigzag.envelope_convergence import EnvelopeConvergenceRecognizer
    from .zigzag.envelope_divergence import EnvelopeDivergenceRecognizer
    from .zigzag.head_shoulder import HeadShoulderRecognizer

    registry = PatternRegistry()
    # Phase 1：头肩顶/底
    registry.register("head_shoulder_top", HeadShoulderRecognizer(is_top=True))
    registry.register("head_shoulder_bottom", HeadShoulderRecognizer(is_top=False))
    # Phase 1：双顶/底
    registry.register("double_top", DoubleTopBottomRecognizer(is_top=True))
    registry.register("double_bottom", DoubleTopBottomRecognizer(is_top=False))
    # Phase 1：道氏 2B/123
    registry.register("dow_2b_top", DowReversalRecognizer(is_top=True, variant="2B"))
    registry.register("dow_2b_bottom", DowReversalRecognizer(is_top=False, variant="2B"))
    registry.register("dow_123_top", DowReversalRecognizer(is_top=True, variant="123"))
    registry.register("dow_123_bottom", DowReversalRecognizer(is_top=False, variant="123"))
    # Phase 1：包络线收敛/平行、突破/接近
    registry.register("envelope_convergence", EnvelopeConvergenceRecognizer())
    registry.register("envelope_breakout", EnvelopeBreakoutRecognizer())
    # 包络线发散（喇叭型）
    registry.register("envelope_divergence", EnvelopeDivergenceRecognizer())
    return registry
