"""ATR 指标（Average True Range）。

依据 analysis-engine plan §5.2 / Task 3。
采用 Wilder 平滑法：ATR_today = (ATR_prev × (n−1) + TR_today) / n
输出 ``atr_14_raw`` 与 ``atr_14 = atr_14_raw × 1.2``（与 chart_patterns_reference.md 对齐）。

Phase 2：TR 与 Wilder 平滑递归使用 numba JIT 加速（可选依赖，不可用时回退纯 Python）。
"""

from __future__ import annotations

import weakref
from typing import cast

import numpy as np

from ..marketdata.bar_array import BarArray
from ._numba import HAS_NUMBA, _compute_atr_wilder, _compute_tr
from .base import Indicator, IndicatorResult


class ATR(Indicator):
    """ATR(N) 指标。默认 N=14，``multiplier=1.2`` 对齐形态评分口径。

    结果缓存：同一 ATR 实例对同一 ``bars`` 对象的多次 ``compute`` 调用
    仅计算一次，后续命中缓存直接返回。缓存键为 ``weakref.ref(bars)`` + ``len(bars)``，
    与 EMA 缓存策略一致（P2 性能优化，统一缓存模式）。
    """

    def __init__(self, period: int = 14, multiplier: float = 1.2) -> None:
        self.period = period
        self.multiplier = multiplier
        # 结果缓存：避免同 bars 多次 compute 的重复计算（与 EMA 一致）
        self._cached_bars_ref: weakref.ref[BarArray] | None = None
        self._cached_bars_len: int = -1
        self._cached_result: IndicatorResult | None = None

    def compute(self, bars: BarArray) -> IndicatorResult:
        """计算 ATR 序列。前 ``period-1`` 位为 ``nan``。"""
        # 缓存命中检查：同一 bars 对象（弱引用 + 长度）直接返回缓存结果
        bars_len = len(bars)
        if self._cached_bars_ref is not None:
            cached_bars = self._cached_bars_ref()
            if (
                cached_bars is bars
                and self._cached_bars_len == bars_len
                and self._cached_result is not None
            ):
                return self._cached_result

        n = bars_len
        if n == 0:
            result = IndicatorResult(
                values=np.array([]),
                metadata={
                    "period": self.period,
                    "multiplier": self.multiplier,
                    "atr_raw": np.array([]),
                },
            )
            self._cache(bars, bars_len, result)
            return result

        opens, highs, lows, closes, volumes, _ = bars.to_struct_arrays()

        # True Range（numba 加速，不可用时回退纯 Python）
        tr = _compute_tr(highs, lows, closes)

        # Wilder 平滑（numba 加速，不可用时回退纯 Python）
        atr_raw = _compute_atr_wilder(tr, self.period)

        atr_adjusted = atr_raw * self.multiplier

        result = IndicatorResult(
            values=atr_adjusted,
            metadata={
                "period": self.period,
                "multiplier": self.multiplier,
                "atr_raw": atr_raw,
                "numba_accelerated": HAS_NUMBA,
            },
        )
        self._cache(bars, bars_len, result)
        return result

    def _cache(self, bars: BarArray, bars_len: int, result: IndicatorResult) -> None:
        """更新缓存。"""
        self._cached_bars_ref = weakref.ref(bars)
        self._cached_bars_len = bars_len
        self._cached_result = result

    def compute_raw(self, bars: BarArray) -> np.ndarray:
        """返回未乘 multiplier 的原始 ATR 数组。"""
        return cast(np.ndarray, self.compute(bars).metadata["atr_raw"])
