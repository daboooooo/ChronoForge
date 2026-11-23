"""EMA 指标（Exponential Moving Average）。

依据 analysis-engine plan §5.2 / Task 4 与 vegas_channel.md §2.2。
``EMA_today = α × Price + (1−α) × EMA_yesterday``，``α = 2/(N+1)``。
首根 EMA 取前 N 根的 SMA 初始化。

Phase 2：递归计算使用 numba JIT 加速（可选依赖，不可用时回退纯 Python）。
"""

from __future__ import annotations

import weakref

import numpy as np

from ..exceptions import ConfigError
from ..marketdata.bar_array import BarArray
from ._numba import HAS_NUMBA, _compute_ema
from .base import Indicator, IndicatorResult


class EMA(Indicator):
    """EMA(N) 指标。

    结果缓存：同一 EMA 实例对同一 ``bars`` 对象的多次 ``compute`` 调用
    仅计算一次，后续命中缓存直接返回。缓存键为 ``weakref.ref(bars)`` + ``len(bars)``，
    增量分析追加新 K 线会创建新 ``BarArray``（``append`` 返回新对象），
    自动触发重算。解决 VegasChannel 与 pipeline 重复计算 EMA 的问题（P2）。

    使用 ``weakref`` 替代 ``id(bars)`` 追踪 bars 生命周期：当 bars 被 GC 后
    弱引用失效，不会因新对象复用同一内存地址而导致误命中（P1-H4）。
    """

    def __init__(self, period: int = 144) -> None:
        if period < 1:
            raise ConfigError(f"EMA period must be >= 1, got {period}")
        self.period = period
        # 结果缓存：避免同 bars 多次 compute 的重复计算
        self._cached_bars_ref: weakref.ref[BarArray] | None = None
        self._cached_bars_len: int = -1
        self._cached_result: IndicatorResult | None = None

    def compute(self, bars: BarArray) -> IndicatorResult:
        """计算 EMA 序列。前 ``period-1`` 位为 ``nan``。"""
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
                values=np.array([]), metadata={"period": self.period}
            )
            self._cache(bars, bars_len, result)
            return result

        _, _, _, closes, _, _ = bars.to_struct_arrays()
        alpha = 2.0 / (self.period + 1)

        # numba 加速，不可用时回退纯 Python
        ema = _compute_ema(closes, self.period, alpha)

        result = IndicatorResult(
            values=ema,
            metadata={
                "period": self.period,
                "alpha": alpha,
                "numba_accelerated": HAS_NUMBA,
            },
        )
        self._cache(bars, bars_len, result)
        return result

    def _cache(
        self, bars: BarArray, bars_len: int, result: IndicatorResult
    ) -> None:
        """更新缓存。"""
        self._cached_bars_ref = weakref.ref(bars)
        self._cached_bars_len = bars_len
        self._cached_result = result
