"""多周期 K 线聚合。

依据 data-and-market plan §5.6 / Task 5。
将低周期 K 线按日历边界聚合为高周期 K 线：
- ``open`` 取首根、``high`` 取最大、``low`` 取最小、``close`` 取末根、``volume`` 求和
- 周/月按实际日历边界（周按周一、月按自然月）
"""

from __future__ import annotations

import math
from dataclasses import replace
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from ..exceptions import DataValidationError
from .bar_array import BarArray
from .market_profile import MarketProfile
from .models import Bar, Timeframe

# 周期到秒数的映射（用于判断聚合倍数）
_TF_SECONDS: dict[Timeframe, int] = {
    Timeframe.M5: 300,
    Timeframe.M15: 900,
    Timeframe.H1: 3600,
    Timeframe.H4: 14400,
    Timeframe.D1: 86400,
    Timeframe.W1: 604800,
    Timeframe.MN: 2592000,  # 近似值，月聚合按日历边界处理
}

# 用于日历分组的周期
_CALENDAR_TFS = {Timeframe.D1, Timeframe.W1, Timeframe.MN}


def _week_key(ts: datetime) -> tuple[int, int]:
    """返回 (年, ISO 周号)，周一为一周起点。"""
    iso = ts.isocalendar()
    return (iso.year, iso.week)


def _month_key(ts: datetime) -> tuple[int, int]:
    """返回 (年, 月)。"""
    return (ts.year, ts.month)


def _day_key(ts: datetime) -> tuple[int, int, int]:
    """返回 (年, 月, 日)。"""
    return (ts.year, ts.month, ts.day)


def aggregate_bars(
    bars: BarArray,
    target_tf: Timeframe,
    profile: MarketProfile | None = None,
) -> BarArray:
    """将 ``bars`` 聚合到 ``target_tf`` 周期。

    Args:
        bars: 源 K 线数组（周期须低于 ``target_tf``）。
        target_tf: 目标周期。
        profile: 市场画像。提供时按市场本地时区切分日历边界（D1/W1/MN）
            和对齐固定倍数边界；``None`` 时按 UTC 切分（向后兼容）。

    Returns:
        聚合后的新 ``BarArray``。空输入返回空 ``BarArray``。
    """
    if len(bars) == 0:
        return BarArray.from_bars([])

    # 校验所有 bar 的 timeframe 一致
    src_tf = bars[0].timeframe
    for i, bar in enumerate(bars):
        if bar.timeframe != src_tf:
            raise DataValidationError(
                f"bar[{i}] timeframe {bar.timeframe} != bar[0] timeframe {src_tf}"
            )

    src_seconds = _TF_SECONDS.get(src_tf)
    dst_seconds = _TF_SECONDS.get(target_tf)
    if src_seconds is None or dst_seconds is None or src_seconds >= dst_seconds:
        # 源周期 >= 目标周期，无法聚合，原样返回
        return bars

    source = list(bars)
    # 时区转换：提供 profile 时按市场本地时区切分
    tz = ZoneInfo(profile.timezone) if profile else timezone.utc

    # 日历分组（D1/W1/MN）
    if target_tf in _CALENDAR_TFS:
        groups: dict[tuple[int, ...] | int, list[Bar]] = {}
        order: list[tuple[int, ...] | int] = []
        for bar in source:
            local_ts = bar.timestamp.astimezone(tz)
            if target_tf == Timeframe.D1:
                key: tuple[int, ...] = _day_key(local_ts)
            elif target_tf == Timeframe.W1:
                key = _week_key(local_ts)
            else:
                key = _month_key(local_ts)
            if key not in groups:
                groups[key] = []
                order.append(key)
            groups[key].append(bar)
        group_list = [groups[k] for k in order]
    else:
        # 固定倍数分组(M5→M15, H1→H4 等):按目标周期边界对齐
        # 提供 profile 时对齐到市场本地午夜，否则对齐到 UTC epoch
        if profile:
            first_local = source[0].timestamp.astimezone(tz)
            midnight = first_local.replace(hour=0, minute=0, second=0, microsecond=0)
            epoch_start = int(midnight.timestamp())
        else:
            epoch_start = int(source[0].timestamp.timestamp())
            # 对齐到目标周期边界(Unix epoch 起)
            epoch_start -= epoch_start % dst_seconds
        groups = {}
        order = []
        for bar in source:
            bucket = int((bar.timestamp.timestamp() - epoch_start) // dst_seconds)
            if bucket not in groups:
                groups[bucket] = []
                order.append(bucket)
            groups[bucket].append(bar)
        group_list = [groups[k] for k in order]

    aggregated: list[Bar] = []
    for grp in group_list:
        if not grp:
            continue
        first = grp[0]
        last = grp[-1]
        # volume 求和：过滤 NaN（NaN 会污染整组求和）
        vol_sum = 0.0
        for b in grp:
            if not math.isnan(b.volume):
                vol_sum += b.volume
        # amount 求和：区分 None（未知）与 0（合法零成交额）
        amounts = [b.amount for b in grp if b.amount is not None]
        amount_sum = sum(amounts) if amounts else None
        merged = replace(
            first,
            high=max(b.high for b in grp),
            low=min(b.low for b in grp),
            close=last.close,
            volume=vol_sum,
            amount=amount_sum,
            timeframe=target_tf,
        )
        aggregated.append(merged)

    return BarArray.from_bars(aggregated)
