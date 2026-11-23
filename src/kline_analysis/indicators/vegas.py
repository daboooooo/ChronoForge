"""维加斯通道（Vegas Channel）指标。

依据 architecture.md §4.2 与 vegas_channel.md 全文。
标准版：EMA(144) + EMA(169) 构成的通道带。
- 上轨 = max(EMA144, EMA169)
- 下轨 = min(EMA144, EMA169)
- 中轨 = (EMA144 + EMA169) / 2
- 宽度 = (upper − lower) / middle
- 5 状态分类：ABOVE_UPPER / INSIDE_UPPER_MID / INSIDE_MID_LOWER / BELOW_LOWER / CROSSING
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

import numpy as np

from ..constants import DEFAULT_EMA_FAST_PERIOD, DEFAULT_EMA_SLOW_PERIOD
from ..marketdata.bar_array import BarArray
from .base import Indicator, IndicatorResult
from .ema import EMA


class VegasState(str, Enum):
    """维加斯通道 5 状态分类。"""

    ABOVE_UPPER = "above_upper"  # 价格在上轨之上
    INSIDE_UPPER_MID = "inside_upper_mid"  # 价格在中轨与上轨之间
    INSIDE_MID_LOWER = "inside_mid_lower"  # 价格在下轨与中轨之间
    BELOW_LOWER = "below_lower"  # 价格在下轨之下
    CROSSING = "crossing"  # EMA144 与 EMA169 发生交叉


@dataclass(frozen=True)
class VegasChannelResult:
    """维加斯通道计算结果。所有数组长度与 ``bars`` 一致。"""

    upper: np.ndarray
    middle: np.ndarray
    lower: np.ndarray
    state: list[VegasState]
    width: np.ndarray  # (upper - lower) / middle
    # EMA144 - EMA169 差值：>0 多头排列，<0 空头排列，符号变化即金叉/死叉
    # 用于精确判定 EMA 排列与交叉方向，避免用 middle 变化近似（C1 修复）
    diff: np.ndarray


class VegasChannel(Indicator):
    """维加斯通道：EMA(144) + EMA(169) 构成的通道带（1× 标准倍数）。

    实现 vegas_channel.md §2 的 1× 基础通道（上/下/中轨 + 宽度 + 5 状态分类）；
    0.5×/2×/4× 倍数变体由 ``MultiVegasChannel`` 聚合实现。

    Args:
        fast_ema: EMA(144) 计算器。``None`` 时内部创建默认 EMA(144)。
        slow_ema: EMA(169) 计算器。``None`` 时内部创建默认 EMA(169)。
    """

    def __init__(
        self,
        fast_ema: EMA | None = None,
        slow_ema: EMA | None = None,
    ) -> None:
        self._fast_ema = fast_ema or EMA(period=DEFAULT_EMA_FAST_PERIOD)
        self._slow_ema = slow_ema or EMA(period=DEFAULT_EMA_SLOW_PERIOD)
        self.fast_period = self._fast_ema.period
        self.slow_period = self._slow_ema.period

    def compute(self, bars: BarArray) -> IndicatorResult:
        """计算维加斯通道。"""
        n = len(bars)
        if n == 0:
            empty = np.array([])
            return IndicatorResult(
                values=empty,
                metadata={
                    "result": VegasChannelResult(
                        upper=empty.copy(),
                        middle=empty.copy(),
                        lower=empty.copy(),
                        state=[],
                        width=empty.copy(),
                        diff=empty.copy(),
                    )
                },
            )

        ema_fast = self._fast_ema.compute(bars).values
        ema_slow = self._slow_ema.compute(bars).values
        _, _, _, closes, _, _ = bars.to_struct_arrays()

        upper = np.maximum(ema_fast, ema_slow)
        lower = np.minimum(ema_fast, ema_slow)
        middle = (ema_fast + ema_slow) / 2.0
        diff = ema_fast - ema_slow  # 正：多头排列；负：空头排列

        # 宽度 = (upper - lower) / middle，避免除零
        width: np.ndarray = np.full(n, np.nan, dtype=np.float64)
        valid = (middle != 0) & ~np.isnan(middle)
        width[valid] = (upper[valid] - lower[valid]) / np.abs(middle[valid])

        # 状态分类
        states: list[VegasState] = []
        prev_diff: float | None = None
        for i in range(n):
            if np.isnan(ema_fast[i]) or np.isnan(ema_slow[i]):
                states.append(VegasState.CROSSING)
                prev_diff = None
                continue

            cur_diff = ema_fast[i] - ema_slow[i]
            # 交叉检测：diff 符号变化（含 diff==0 或 prev_diff==0 的边界）
            if prev_diff is not None and (
                cur_diff == 0 or prev_diff == 0 or (cur_diff > 0) != (prev_diff > 0)
            ):
                states.append(VegasState.CROSSING)
            elif closes[i] > upper[i]:
                states.append(VegasState.ABOVE_UPPER)
            elif closes[i] >= middle[i]:
                states.append(VegasState.INSIDE_UPPER_MID)
            elif closes[i] >= lower[i]:
                states.append(VegasState.INSIDE_MID_LOWER)
            else:
                states.append(VegasState.BELOW_LOWER)
            prev_diff = cur_diff

        result = VegasChannelResult(
            upper=upper,
            middle=middle,
            lower=lower,
            state=states,
            width=width,
            diff=diff,
        )

        return IndicatorResult(values=upper, metadata={"result": result, "vegas": result})


# ---------------------------------------------------------------------------
# 多组 Vegas 通道（UI 4 色绘制用）
# ---------------------------------------------------------------------------

#: 4 组倍数参数（依据 vegas_channel.md §2.1）：
#: 0.5× 用于 1H，1× 用于 4H/日线（标准），2× 用于日线，4× 辅助。
VEGAS_VARIANTS: list[tuple[str, int, int]] = [
    ("0.5x", 72, 85),
    ("1x", 144, 169),
    ("2x", 288, 338),
    ("4x", 576, 676),
]


@dataclass(frozen=True)
class MultiVegasChannelResult:
    """4 组 Vegas 通道的聚合结果。

    ``variants`` key 为 "0.5x"/"1x"/"2x"/"4x"，value 为对应 ``VegasChannelResult``。
    供 UI 多色绘制使用（依据 vegas_channel.md §2.1）。
    """

    variants: dict[str, VegasChannelResult]


class MultiVegasChannel(Indicator):
    """多组 Vegas 通道聚合计算器。

    一次 ``compute`` 计算 4 组倍数参数（0.5x/1x/2x/4x）的 Vegas 通道，
    供 UI 多色绘制使用。依据 vegas_channel.md §2.1。

    不破坏现有 ``VegasChannel`` 接口；``IndicatorBundle.vegas`` 字段保持
    1× 标准版语义不变，``vegas_multi`` 字段承载本类的结果。

    Args:
        variants: 参数列表，元素为 ``(name, fast_period, slow_period)``。
            默认为 :data:`VEGAS_VARIANTS`。
    """

    def __init__(
        self,
        variants: list[tuple[str, int, int]] | None = None,
    ) -> None:
        self._variants: list[tuple[str, int, int]] = (
            variants if variants is not None else VEGAS_VARIANTS
        )
        self._channels: dict[str, VegasChannel] = {
            name: VegasChannel(fast_ema=EMA(fast), slow_ema=EMA(slow))
            for name, fast, slow in self._variants
        }

    def compute(self, bars: BarArray) -> IndicatorResult:
        """计算全部 4 组 Vegas 通道。

        ``IndicatorResult.values`` 用第一个 variant 的 ``upper`` 作为代表
        （向后兼容 ``IndicatorResult.values`` 语义；调用方应通过 ``metadata`` 获取完整结果）。
        """
        if len(bars) == 0:
            empty_variants: dict[str, VegasChannelResult] = {
                name: VegasChannelResult(
                    upper=np.array([]),
                    middle=np.array([]),
                    lower=np.array([]),
                    state=[],
                    width=np.array([]),
                    diff=np.array([]),
                )
                for name, _, _ in self._variants
            }
            multi = MultiVegasChannelResult(variants=empty_variants)
            return IndicatorResult(
                values=np.array([]),
                metadata={"result": multi, "vegas_multi": multi},
            )

        results: dict[str, VegasChannelResult] = {}
        for name, ch in self._channels.items():
            results[name] = ch.compute(bars).metadata["result"]

        multi = MultiVegasChannelResult(variants=results)
        # values 用第一个 variant 的 upper（dict 保持插入顺序）
        first_name = self._variants[0][0]
        return IndicatorResult(
            values=results[first_name].upper,
            metadata={"result": multi, "vegas_multi": multi},
        )
