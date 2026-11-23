"""v3 测试共享 fixtures。"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import pytest

from kline_analysis.marketdata.models import Bar, Timeframe


@pytest.fixture
def make_bar() -> Callable[..., Bar]:
    """构造单根 K 线的工厂 fixture。"""

    def _make(
        index: int = 0,
        *,
        open_: float = 100.0,
        high: float = 105.0,
        low: float = 95.0,
        close: float = 102.0,
        volume: float = 1000.0,
        symbol: str = "TEST",
        timeframe: Timeframe = Timeframe.H1,
        base_ts: datetime | None = None,
    ) -> Bar:
        if base_ts is None:
            base_ts = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        ts = base_ts + timedelta(hours=index)
        return Bar(
            timestamp=ts,
            open=open_,
            high=high,
            low=low,
            close=close,
            volume=volume,
            symbol=symbol,
            timeframe=timeframe,
        )

    return _make


@pytest.fixture
def make_bars(make_bar) -> Callable[..., list[Bar]]:
    """构造 K 线列表的工厂 fixture。"""

    def _make(
        n: int = 10,
        *,
        base_price: float = 100.0,
        symbol: str = "TEST",
        timeframe: Timeframe = Timeframe.H1,
        base_ts: datetime | None = None,
    ) -> list[Bar]:
        bars: list[Bar] = []
        price = base_price
        for i in range(n):
            # 简单的震荡价格序列
            osc = 5.0 * ((-1) ** i)
            bars.append(
                make_bar(
                    i,
                    open_=price,
                    high=price + abs(osc) + 1,
                    low=price - abs(osc) - 1,
                    close=price + osc,
                    volume=1000.0 + i * 10,
                    symbol=symbol,
                    timeframe=timeframe,
                    base_ts=base_ts,
                )
            )
            price = price + osc
        return bars

    return _make
