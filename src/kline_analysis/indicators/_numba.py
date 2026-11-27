"""numba 加速热路径（可选依赖）。

依据 analysis-engine plan §5.2 / Phase 2 与 architecture.md §4.2。

为 ATR/EMA 递归计算提供 JIT 加速。numba 不可用时自动回退纯 Python 实现，
确保功能不受影响，仅性能差异。

设计：
- ``HAS_NUMBA``：运行时检测 numba 是否可用
- ``@njit`` 装饰器：numba 可用时使用 nopython mode JIT 编译；
  不可用时退化为 no-op 装饰器，函数保持纯 Python 执行
- 热路径函数只接受 numpy 数组与基本类型，避免 numba 对象模式开销
- ``cache=True``：缓存编译结果，避免重复编译（numba 可用时）

热路径：
- ``_compute_tr``：True Range 计算（ATR 依赖）
- ``_compute_atr_wilder``：Wilder 平滑递归（ATR 依赖）
- ``_compute_ema``：EMA 递归计算

注：ZigZag 极值扫描（``_scan_extrema``）已移至 ``structure/_numba.py``，
保持依赖方向单向（C3 修复）。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import numpy as np

try:
    from numba import njit as _njit

    HAS_NUMBA = True
except ImportError:  # pragma: no cover - 依赖不可用时回退
    HAS_NUMBA = False

    def _njit(*args: Any, **kwargs: Any) -> Any:  # type: ignore[no-redef]
        """numba 不可用时的 no-op 装饰器回退。"""
        if len(args) == 1 and callable(args[0]) and not kwargs:
            return args[0]

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            return func

        return decorator


# 使用 cache=True 避免重复编译（numba 可用时）
_njit_cached = _njit(cache=True) if HAS_NUMBA else _njit


@_njit_cached
def _compute_tr(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
) -> np.ndarray:
    """计算 True Range 序列。

    TR[i] = max(H[i]-L[i], |H[i]-C[i-1]|, |L[i]-C[i-1]|)
    TR[0] = H[0] - L[0]（无前一根收盘价）

    Args:
        highs: 最高价数组。
        lows: 最低价数组。
        closes: 收盘价数组。

    Returns:
        TR 数组，长度与输入一致。
    """
    n = len(highs)
    tr: np.ndarray = np.empty(n, dtype=np.float64)
    if n == 0:
        return tr
    tr[0] = highs[0] - lows[0]
    for i in range(1, n):
        # closes[i-1] 为 NaN 时 TR 应为 NaN（numba 不支持标量 np.isnan，用自反不等式）
        prev_c = closes[i - 1]
        if prev_c != prev_c:
            tr[i] = np.nan
            continue
        hl = highs[i] - lows[i]
        hc = highs[i] - closes[i - 1]
        if hc < 0:
            hc = -hc
        lc = lows[i] - closes[i - 1]
        if lc < 0:
            lc = -lc
        # 手动 max 避免 numba 对 Python 内置 max 的处理开销
        m = hl
        if hc > m:
            m = hc
        if lc > m:
            m = lc
        tr[i] = m
    return tr


@_njit_cached
def _compute_atr_wilder(tr: np.ndarray, period: int) -> np.ndarray:
    """Wilder 平滑计算 ATR。

    ATR[period-1] = mean(TR[:period])  （首个 ATR = 前 period 个 TR 的 SMA）
    ATR[i] = (ATR[i-1] × (period-1) + TR[i]) / period

    前 period-1 位为 nan。

    Args:
        tr: True Range 数组。
        period: 平滑周期（≥ 1）。

    Returns:
        ATR 原始值数组（未乘 multiplier），长度与 tr 一致。
    """
    n = len(tr)
    atr: np.ndarray = np.full(n, np.nan, dtype=np.float64)
    if n < period or period < 1:
        return atr
    # 首个 ATR = 前 period 个 TR 的 SMA
    s = 0.0
    for i in range(period):
        s += tr[i]
    atr[period - 1] = s / period
    # Wilder 递归平滑
    for i in range(period, n):
        atr[i] = (atr[i - 1] * (period - 1) + tr[i]) / period
    return atr


@_njit_cached
def _compute_ema(closes: np.ndarray, period: int, alpha: float) -> np.ndarray:
    """EMA 递归计算。

    EMA[period-1] = mean(closes[:period])  （首根 EMA = 前 period 根 SMA）
    EMA[i] = alpha × closes[i] + (1-alpha) × EMA[i-1]

    前 period-1 位为 nan。

    Args:
        closes: 收盘价数组。
        period: EMA 周期（≥ 1）。
        alpha: 平滑系数 = 2/(period+1)。

    Returns:
        EMA 数组，长度与 closes 一致。
    """
    n = len(closes)
    ema: np.ndarray = np.full(n, np.nan, dtype=np.float64)
    if n < period or period < 1:
        return ema
    # 首根 EMA = 前 period 根收盘价的 SMA
    s = 0.0
    for i in range(period):
        s += closes[i]
    ema[period - 1] = s / period
    # 递归平滑
    one_minus_alpha = 1.0 - alpha
    for i in range(period, n):
        ema[i] = alpha * closes[i] + one_minus_alpha * ema[i - 1]
    return ema
