"""复权处理。

依据 data-and-market plan §5.6 / Task 6。
向前复权（forward adjustment）：将历史价格调整为与最新价格一致的口径。
- 拆股（split）：历史价格 ÷ ratio
- 分红（dividend）：历史价格 − ratio（ratio 为每股分红金额）
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Literal

from ..exceptions import DataValidationError
from .bar_array import BarArray
from .models import Bar


@dataclass(frozen=True)
class CorporateAction:
    """公司行为事件。"""

    timestamp: datetime
    action_type: Literal["split", "dividend"]
    ratio: float  # split: 拆股比率（如 2 表示 1 拆 2）；dividend: 每股分红金额


def adjust_bars_forward(bars: BarArray, actions: list[CorporateAction]) -> BarArray:
    """对 ``bars`` 执行向前复权。

    Args:
        bars: 原始 K 线数组。
        actions: 公司行为事件列表（按时间升序）。

    Returns:
        复权后的新 ``BarArray``。``actions`` 为空时返回等价 ``BarArray``。

    Raises:
        DataValidationError: action.timestamp 与 bar.timestamp 时区感知不一致。
    """
    if len(bars) == 0 or not actions:
        return bars

    # 校验时区一致性：bar.timestamp 应为 tz-aware（UTC）
    bar_tz = bars[0].timestamp.tzinfo
    if bar_tz is None:
        raise DataValidationError("bar.timestamp must be tz-aware, got naive datetime")

    # 统一 action.timestamp 为 tz-aware UTC
    normalized_actions: list[CorporateAction] = []
    for action in actions:
        if action.timestamp.tzinfo is None:
            raise DataValidationError(
                "action.timestamp must be tz-aware, got naive datetime"
            )
        norm_ts = action.timestamp.astimezone(timezone.utc)
        normalized_actions.append(replace(action, timestamp=norm_ts))

    # 按时间升序排列事件
    sorted_actions = sorted(normalized_actions, key=lambda a: a.timestamp)

    raw_list = list(bars.raw_bars)
    merged_list = list(bars.merged_bars)

    def _adjust_one(bar: Bar) -> Bar:
        new_open, new_high, new_low, new_close = bar.open, bar.high, bar.low, bar.close
        new_volume = bar.volume
        for action in sorted_actions:
            if bar.timestamp >= action.timestamp:
                continue
            if action.action_type == "split":
                if action.ratio <= 0:
                    raise DataValidationError(f"split ratio must be positive, got {action.ratio}")
                new_open /= action.ratio
                new_high /= action.ratio
                new_low /= action.ratio
                new_close /= action.ratio
                # split: 1拆2后历史股数翻倍，volume × ratio
                new_volume *= action.ratio
            elif action.action_type == "dividend":
                new_open -= action.ratio
                new_high -= action.ratio
                new_low -= action.ratio
                new_close -= action.ratio
                # dividend: volume 不变
            else:
                raise DataValidationError(f"unknown action_type: {action.action_type}")
        return replace(
            bar,
            open=new_open,
            high=new_high,
            low=new_low,
            close=new_close,
            volume=new_volume,
        )

    new_raw = [_adjust_one(b) for b in raw_list]
    new_merged = [_adjust_one(b) for b in merged_list]

    return BarArray(
        raw_bars=tuple(new_raw),
        merged_bars=tuple(new_merged),
    )
