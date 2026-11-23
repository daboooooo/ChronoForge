"""marketdata 模块：K 线获取、校验、缓存、标准化。

作为全平台行情数据的唯一入口，屏蔽不同数据源差异，输出统一 ``BarArray``。
依据 architecture.md §4.1 与 plans/2026-07-27-data-and-market.md。

核心对象：
- ``Bar`` / ``BarArray``：K 线数据模型（models.py / bar_array.py）
- ``Market`` / ``Timeframe``：市场与周期枚举（models.py）
- ``MarketProfile``：市场画像（market_profile.py）
- ``DataSource``：数据源 Protocol（source.py）
- ``DataCache`` / ``CachedDataSource``：本地缓存与缓存装饰器（cache.py）
"""

from .bar_array import BarArray
from .cache import CachedDataSource, DataCache
from .market_profile import MarketProfile
from .models import Bar, Market, Timeframe
from .source import DataSource

__all__ = [
    "Bar",
    "BarArray",
    "CachedDataSource",
    "DataCache",
    "DataSource",
    "Market",
    "MarketProfile",
    "Timeframe",
]
