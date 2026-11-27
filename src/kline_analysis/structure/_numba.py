"""structure 子系统 numba 加速热路径（可选依赖）。

依据 architecture.md §4.3（structure 子系统）与 §6.4（依赖方向单向）。

将 ZigZag Scanner 的极值扫描热路径置于 ``structure`` 子系统内部，
避免 ``structure`` 反向依赖 ``indicators._numba``（C3 修复）。

设计：
- ``HAS_NUMBA``：运行时检测 numba 是否可用
- ``@njit`` 装饰器：numba 可用时使用 nopython mode JIT 编译；
  不可用时退化为 no-op 装饰器，函数保持纯 Python 执行
- ``cache=True``：缓存编译结果，避免重复编译（numba 可用时）

热路径：
- ``_scan_extrema``：ZigZag 局部极值扫描（Scanner 依赖）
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
def _scan_extrema(
    highs: np.ndarray,
    lows: np.ndarray,
    order: int,
    realtime: bool,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """扫描 ZigZag 局部极值点。

    对每个 i ∈ [order, n)：
    - 若 i 是窗口 [i-order, i+order] 内 high 的最大值（且 argmax 落在中心）→ peak
    - 否则若 i 是窗口 [i-order, i+order] 内 low 的最小值（且 argmin 落在中心）→ valley
    - 窗口右侧不足 order 根时裁剪到可用范围（clip 模式），首尾各 order 根仍参与扫描

    tie-breaking：窗口内多个等值最值时首个出现者胜出
    （由 argmax/argmin "first occurrence" 语义保证）。

    Args:
        highs: 最高价数组。
        lows: 最低价数组。
        order: 窗口大小（≥ 1）。
        realtime: 保留参数（历史与实时模式均扫描末段，由上层 Scanner
            根据 is_realtime 决定标记 CONFIRMED 或 TENTATIVE）。

    Returns:
        (indices, prices, is_peaks) 三元组：
        - indices: int64 数组，极点在原序列中的下标
        - prices: float64 数组，极点价格（highs[i] 或 lows[i]）
        - is_peaks: bool 数组，True 表示峰，False 表示谷
        三者长度相同，按 index 升序。
    """
    n = len(highs)
    # 最坏情况：约 n / (order+1) 个极点，预分配 n 防止越界
    max_pts = n
    idx_arr: np.ndarray = np.empty(max_pts, dtype=np.int64)
    price_arr: np.ndarray = np.empty(max_pts, dtype=np.float64)
    is_peak_arr: np.ndarray = np.empty(max_pts, dtype=np.bool_)
    count = 0

    # 常规扫描：i ∈ [order, n)，clip 模式（右侧窗口不足时裁剪到可用范围）
    # tie-breaking：窗口内多个等值最值时首个出现者胜出（argmax/argmin first-occurrence）
    # peak 和 valley 判定互斥（先判 peak，再判 valley）
    for i in range(order, n):
        # 窗口 [i-order, i+order]（右侧自动截断）
        win_start = i - order
        win_end = i + order + 1
        if win_end > n:
            win_end = n

        # 中心点 i 在窗口内的相对位置
        center = i - win_start

        # 峰判定：highs[i] 是窗口最大值，且首个最大值落在中心
        win_high = highs[win_start]
        argmax_rel = 0
        for j in range(1, win_end - win_start):
            v = highs[win_start + j]
            if v > win_high:
                win_high = v
                argmax_rel = j
        if argmax_rel == center and highs[i] == win_high:
            idx_arr[count] = i
            price_arr[count] = highs[i]
            is_peak_arr[count] = True
            count += 1
            continue

        # 谷判定：lows[i] 是窗口最小值，且首个最小值落在中心
        win_low = lows[win_start]
        argmin_rel = 0
        for j in range(1, win_end - win_start):
            v = lows[win_start + j]
            if v < win_low:
                win_low = v
                argmin_rel = j
        if argmin_rel == center and lows[i] == win_low:
            idx_arr[count] = i
            price_arr[count] = lows[i]
            is_peak_arr[count] = False
            count += 1

    return (
        idx_arr[:count].copy(),
        price_arr[:count].copy(),
        is_peak_arr[:count].copy(),
    )
