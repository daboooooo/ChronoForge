"""市场数据核心模型。

定义跨模块共享的不可变数据对象：``Bar``、``Timeframe``、``Market`` 等。
依据 architecture.md §4.1 与 data-and-market plan §5.2。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, time
from enum import Enum

from ..exceptions import DataValidationError


class Timeframe(str, Enum):
    """K 线周期。值与主流交易所字符串一致。"""

    M5 = "5m"
    M15 = "15m"
    H1 = "1h"
    H4 = "4h"
    D1 = "1d"
    W1 = "1w"
    MN = "1M"


class Market(str, Enum):
    """市场类型。"""

    CN = "CN"
    US = "US"
    HK = "HK"
    FX = "FX"
    FUTURES = "FUTURES"
    CRYPTO = "CRYPTO"


class VolumeQuality(str, Enum):
    """成交量质量分级。影响蜡烛形态量能维度置信度。"""

    RELIABLE = "reliable"
    NOISY = "noisy"
    TICK_ONLY = "tick_only"
    OI_AVAILABLE = "oi_available"


class GapDensity(str, Enum):
    """跳空密度分级。影响数据校验的跳空容忍度。"""

    NONE = "none"
    ALMOST_NONE = "almost_none"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


@dataclass(frozen=True)
class TimeRange:
    """交易时段区间（本地时间）。"""

    start: time
    end: time


@dataclass(frozen=True)
class Bar:
    """单根 K 线（OHLCV）。

    所有字段不可变。``timestamp`` 统一用 UTC 存储，展示层按
    ``MarketProfile.timezone`` 转换。

    不变量（构造时校验）：
    - ``high >= low``
    - 价格非负
    - ``volume >= 0``
    """

    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float | None = None
    symbol: str = ""
    timeframe: Timeframe = Timeframe.H1
    is_closed: bool = True  # P0-3: K 线是否已收盘（默认 True 向后兼容）

    def __post_init__(self) -> None:
        # P0-1: NaN/Inf 防护——NaN 会绕过 < 0 比较（NaN < 0 为 False），
        # 一旦进入指标链路会污染整个递归序列（EMA/ATR 等），必须在源头拒绝。
        for name in ("open", "high", "low", "close", "volume"):
            v = getattr(self, name)
            if math.isnan(v) or math.isinf(v):
                raise DataValidationError(
                    f"Bar {name} 包含 NaN/Inf: {v}"
                )
        # amount 允许 None（未知成交额），但非 None 时校验 NaN/Inf
        if self.amount is not None and (
            math.isnan(self.amount) or math.isinf(self.amount)
        ):
            raise DataValidationError(f"Bar amount 包含 NaN/Inf: {self.amount}")

        if self.high < self.low:
            raise DataValidationError(f"Bar high({self.high}) < low({self.low})")
        if self.open < 0 or self.high < 0 or self.low < 0 or self.close < 0:
            raise DataValidationError(
                f"Bar negative price: o={self.open} h={self.high} l={self.low} c={self.close}"
            )
        if self.volume < 0:
            raise DataValidationError(f"Bar volume({self.volume}) < 0")
