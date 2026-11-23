"""数据归一化加载器。

将用户提供的 pandas 数据（DataFrame / Series）归一化为 ``BarArray``。

支持两种输入：
1. 完整 OHLCV 数据：包含 open/high/low/close 列（volume 缺省为 1）。
2. 仅值序列：只有日期（或 index）与单个值列，近似当做 OHLCV——
   O=H=L=C=值，V=1（用于线形序列如指数、净值、指标值等）。

日期来源：优先取日期列（date/datetime/timestamp/time），否则使用 DataFrame
索引。naive 时间统一按 UTC 处理。
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from ..exceptions import DataValidationError
from .bar_array import BarArray
from .models import Bar, Timeframe

if TYPE_CHECKING:
    import pandas as pd

# 日期列候选名（小写匹配）
_DATE_COLUMNS = ("date", "datetime", "timestamp", "time")
# OHLC 列名（小写匹配）
_PRICE_COLUMNS = ("open", "high", "low", "close")


def _resolve_dates(df: Any) -> list[datetime]:
    """从 DataFrame 中解析时间戳列表。

    优先取日期列，否则使用索引。naive 时间按 UTC 处理。

    Raises:
        DataValidationError: 无可用日期列且索引不可解析为时间。
    """
    import pandas as pd

    date_col = next(
        (c for c in df.columns if str(c).strip().lower() in _DATE_COLUMNS), None
    )
    if date_col is not None:
        raw = df[date_col]
    else:
        raw = df.index
    try:
        parsed = pd.to_datetime(raw)
    except Exception as e:
        raise DataValidationError(
            f"无法解析日期：既无日期列 {_DATE_COLUMNS}，索引也不可解析为时间"
        ) from e
    ts_list = list(parsed)
    if len(ts_list) == 0:
        raise DataValidationError("数据为空，无法构造 K 线")
    result: list[datetime] = []
    for ts in ts_list:
        dt = ts.to_pydatetime()
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        result.append(dt.astimezone(timezone.utc))
    return result


def _frame_to_bars(df: Any, symbol: str, timeframe: Timeframe) -> list[Bar]:
    """将 DataFrame 行转换为 ``Bar`` 列表。

    - 含完整 OHLC 列 → 直接使用（volume 缺省 1，amount 透传）。
    - 否则恰好一个非日期值列 → O=H=L=C=值，V=1。
    - 非有限值（NaN/Inf）的行跳过。
    """
    col_lower = {c: str(c).strip().lower() for c in df.columns}
    price_cols = {
        name: next((c for c, low in col_lower.items() if low == name), None)
        for name in _PRICE_COLUMNS
    }
    has_ohlc = all(v is not None for v in price_cols.values())

    if has_ohlc:
        vol_col = next((c for c, low in col_lower.items() if low == "volume"), None)
        amount_col = next((c for c, low in col_lower.items() if low == "amount"), None)
    else:
        date_cols = {c for c, low in col_lower.items() if low in _DATE_COLUMNS}
        value_cols = [c for c in df.columns if c not in date_cols]
        if len(value_cols) != 1:
            raise DataValidationError(
                "数据列既不是完整 OHLCV，也不是『日期 + 单个值』序列；"
                f"实际列: {list(df.columns)}"
            )
        value_col = value_cols[0]

    dates = _resolve_dates(df)
    bars: list[Bar] = []
    for i, (_, row) in enumerate(df.iterrows()):
        if has_ohlc:
            o, h, low, c = (
                float(row[price_cols[name]]) for name in _PRICE_COLUMNS
            )
            v = float(row[vol_col]) if vol_col is not None else 1.0
            amount = float(row[amount_col]) if amount_col is not None else None
            values = (o, h, low, c, v)
            if amount is not None and not math.isfinite(amount):
                amount = None
        else:
            value = float(row[value_col])
            o = h = low = c = value
            v = 1.0
            amount = None
            values = (value, value, value, value, v)
        # 非有限值行跳过（与适配器行为一致）
        if not all(math.isfinite(x) for x in values):
            continue
        ts = dates[i] if i < len(dates) else None
        if ts is None:
            continue
        bars.append(
            Bar(
                timestamp=ts,
                open=o,
                high=h,
                low=low,
                close=c,
                volume=v,
                amount=amount,
                symbol=symbol,
                timeframe=timeframe,
            )
        )
    return bars


def load_to_bar_array(
    data: pd.DataFrame | pd.Series,
    *,
    symbol: str = "",
    timeframe: Timeframe = Timeframe.D1,
) -> BarArray:
    """将 pandas 数据归一化为 ``BarArray``。

    Args:
        data: ``DataFrame``（OHLCV 或『日期 + 单值』）或 ``Series``
            （索引为日期，值为序列值）。
        symbol: 标的符号（写入每根 Bar）。
        timeframe: K 线周期（默认日线）。

    Returns:
        归一化后的 ``BarArray``。空输入返回空数组。

    Raises:
        DataValidationError: 列结构既非 OHLCV 也非单值序列，
            或日期不可解析。
    """
    import pandas as pd

    if data is None or len(data) == 0:
        return BarArray.from_bars([])
    if isinstance(data, pd.Series):
        name = data.name if data.name is not None else "value"
        data = data.to_frame(name=name)
    if not isinstance(data, pd.DataFrame):
        raise DataValidationError(f"不支持的输入类型: {type(data).__name__}")
    return BarArray.from_bars(_frame_to_bars(data, symbol, timeframe))
