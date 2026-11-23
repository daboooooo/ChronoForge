"""数据源 Protocol。

依据 architecture.md §4.1 / §6.1 与 data-and-market plan §5.5。
所有方法为同步；网络 I/O 在适配器内部阻塞，调用方按需包装线程/异步。
"""

from __future__ import annotations

from datetime import datetime
from typing import Protocol, runtime_checkable

from .adjustment import CorporateAction
from .bar_array import BarArray
from .models import Market, Timeframe


@runtime_checkable
class DataSource(Protocol):
    """数据源接口。不同数据源适配器实现此 Protocol 即可替换。"""

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        """拉取 ``[start, end)`` 区间的 K 线数据。"""
        ...

    def list_symbols(self, market: Market) -> list[str]:
        """列出指定市场的可用标的。"""
        ...

    def fetch_corporate_actions(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> list[CorporateAction]:
        """拉取公司行为事件（split / dividend）。CRYPTO 返回空列表。"""
        ...
