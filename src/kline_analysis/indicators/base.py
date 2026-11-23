"""指标基础框架：Protocol、Registry、Result、Bundle。

依据 architecture.md §4.2 / §6.1 与 analysis-engine plan §5.2。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

import numpy as np

from ..exceptions import ConfigError

if TYPE_CHECKING:
    from ..marketdata.bar_array import BarArray
    from .vegas import MultiVegasChannelResult, VegasChannelResult


class Indicator(Protocol):
    """技术指标计算接口。输入 ``BarArray``，输出与 K 线对齐的指标序列。"""

    def compute(self, bars: BarArray) -> IndicatorResult: ...


@dataclass(frozen=True)
class IndicatorResult:
    """指标计算结果。``values`` 长度与 ``bars`` 一致。"""

    values: np.ndarray
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class IndicatorBundle:
    """L2 指标聚合包，数组长度与 ``bars`` 一致。供 patterns / signals 消费。"""

    atr_14_raw: np.ndarray
    atr_14: np.ndarray  # atr_14_raw × 1.2
    ema_144: np.ndarray
    ema_169: np.ndarray
    vegas: VegasChannelResult  # forward ref，避免循环导入
    # 4 组倍数参数（0.5x/1x/2x/4x）的 Vegas 通道聚合结果，供 UI 4 色绘制。
    # 默认 None 保持向后兼容；pipeline 在计算后注入。
    vegas_multi: MultiVegasChannelResult | None = None


class IndicatorRegistry:
    """指标工厂注册表。实例通过构造函数创建，禁止全局单例。"""

    def __init__(self) -> None:
        self._factories: dict[str, Callable[..., Indicator]] = {}

    def register(self, name: str, factory: Callable[..., Indicator]) -> None:
        """注册指标工厂。重复注册抛 ``ConfigError``。"""
        if name in self._factories:
            raise ConfigError(f"indicator '{name}' already registered")
        self._factories[name] = factory

    def get(self, name: str, **params: Any) -> Indicator:
        """按名称获取指标实例。未注册抛 ``ConfigError``。"""
        if name not in self._factories:
            raise ConfigError(f"indicator '{name}' not registered")
        return self._factories[name](**params)

    def list_indicators(self) -> list[str]:
        """列出已注册指标名。"""
        return list(self._factories.keys())
