"""indicators 模块：技术指标计算。

依据 architecture.md §4.2 与 analysis-engine plan §5.2。
计算与 K 线对齐的技术指标序列，输出 ``IndicatorResult``。

核心对象：
- ``Indicator`` / ``IndicatorResult`` / ``IndicatorBundle`` / ``IndicatorRegistry``：
  指标协议与基础设施（base.py）
- ``ATR``：平均真实波幅（atr.py）
- ``EMA``：指数移动平均（ema.py）
- ``VegasChannel`` / ``VegasChannelResult`` / ``VegasState``：
  Vegas 通道指标（vegas.py）
- ``MultiVegasChannel`` / ``MultiVegasChannelResult`` / ``VEGAS_VARIANTS``：
  4 组倍数参数 Vegas 通道聚合（vegas.py），供 UI 4 色绘制
"""

from .atr import ATR
from .base import Indicator, IndicatorBundle, IndicatorRegistry, IndicatorResult
from .ema import EMA
from .vegas import (
    VEGAS_VARIANTS,
    MultiVegasChannel,
    MultiVegasChannelResult,
    VegasChannel,
    VegasChannelResult,
    VegasState,
)

__all__ = [
    "ATR",
    "EMA",
    "Indicator",
    "IndicatorBundle",
    "IndicatorRegistry",
    "IndicatorResult",
    "MultiVegasChannel",
    "MultiVegasChannelResult",
    "VEGAS_VARIANTS",
    "VegasChannel",
    "VegasChannelResult",
    "VegasState",
]
