"""K 线包含处理（缠论包含合并）。

依据 data-and-market plan §5.6 / Task 4。
当相邻 K 线存在包含关系时，按趋势方向合并为「母线」：
- 上升趋势：取更高高点 + 更高低点（抬升低点）
- 下降趋势：取更低高点 + 更低低点（降低高点）
"""

from __future__ import annotations

from dataclasses import replace

from ..exceptions import DataValidationError
from .models import Bar


def _is_contained(a: Bar, b: Bar) -> bool:
    """判断 a 与 b 是否存在包含关系（任一方包含另一方）。"""
    return (a.high >= b.high and a.low <= b.low) or (b.high >= a.high and b.low <= a.low)


def _merge_amount(a: float | None, b: float | None) -> float | None:
    """合并 amount：区分 None（未知）与 0（合法零成交额）。"""
    if a is None and b is None:
        return None
    return (a or 0.0) + (b or 0.0)


def merge_bars(bars: list[Bar]) -> list[Bar]:
    """对相邻 K 线执行包含合并。

    Args:
        bars: 原始 K 线列表（按时间升序）。

    Returns:
        合并后的 K 线列表。被包含的 K 线合并到母线中，母线保留首根时间戳与开盘价、
        末根收盘价，成交量求和。

    Raises:
        DataValidationError: 输入 bars 非时间升序。
    """
    if len(bars) <= 1:
        return list(bars)

    # 校验时间升序
    for i in range(1, len(bars)):
        if bars[i].timestamp < bars[i - 1].timestamp:
            raise DataValidationError(
                f"bars[{i}].timestamp {bars[i].timestamp} < "
                f"bars[{i - 1}].timestamp {bars[i - 1].timestamp}"
            )

    result: list[Bar] = [bars[0]]
    for bar in bars[1:]:
        prev = result[-1]
        if _is_contained(prev, bar):
            # 判断趋势方向：看 result 中前一根的方向
            if len(result) >= 2:
                direction_up = result[-2].high <= prev.high
            else:
                direction_up = prev.close >= prev.open

            if direction_up:
                new_high = max(prev.high, bar.high)
                new_low = max(prev.low, bar.low)
            else:
                new_high = min(prev.high, bar.high)
                new_low = min(prev.low, bar.low)

            merged = replace(
                prev,
                high=new_high,
                low=new_low,
                close=bar.close,
                volume=prev.volume + bar.volume,
                amount=_merge_amount(prev.amount, bar.amount),
            )
            result[-1] = merged
        else:
            result.append(bar)

    return result
