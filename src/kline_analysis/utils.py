"""跨子系统公共工具函数。

集中存放被多个子系统（marketdata / indicators / structure / patterns / signals）
重复使用的纯函数，避免重复实现导致的语义不一致。

依据 architecture.md §6.4：本模块位于依赖层次最底层，不依赖任何子系统，
所有子系统均可安全导入。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .constants import AVG_VOLUME_WINDOW

if TYPE_CHECKING:
    from .marketdata.bar_array import BarArray


def clamp01(x: float) -> float:
    """将数值截断到 ``[0, 1]``，NaN 归零。

    统一的 clamp 实现，替代 ``patterns/zigzag/_common.py`` 与
    ``signals/vegas.py`` 中的重复定义。NaN 语义：``NaN → 0.0``，
    与原 ``patterns/zigzag/_common.clamp01`` 行为一致。

    Args:
        x: 待截断的数值。

    Returns:
        ``x`` 在 ``[0, 1]`` 区间内的截断值；``NaN`` 返回 ``0.0``。
    """
    if x != x:  # NaN
        return 0.0
    if x < 0.0:
        return 0.0
    if x > 1.0:
        return 1.0
    return float(x)


def avg_volume(
    bars: BarArray,
    end_idx: int,
    window: int = AVG_VOLUME_WINDOW,
) -> float:
    """计算 ``end_idx`` 之前 ``window`` 根 K 线的平均成交量（不含 ``end_idx``）。

    统一的均量计算，替代 ``patterns/candle.py``、``signals/vegas.py``、
    ``signals/breakout.py`` 中的重复实现。
    除零保护：窗口为空时返回 ``0.0``。

    Args:
        bars: K 线数组。
        end_idx: 截止索引（不包含），取 ``bars[max(0, end_idx-window):end_idx]``。
        window: 回看窗口大小，默认 ``AVG_VOLUME_WINDOW``。

    Returns:
        窗口内平均成交量；窗口为空时返回 ``0.0``。
    """
    start = max(0, end_idx - window)
    if end_idx <= start:
        return 0.0
    total = 0.0
    count = 0
    for i in range(start, end_idx):
        total += float(bars[i].volume)
        count += 1
    return total / count if count > 0 else 0.0
