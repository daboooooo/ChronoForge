"""市场数据适配器工厂。

按 ``Market`` 返回对应适配器实例。适配器实现 ``DataSource`` Protocol。

依据 architecture.md §6.1 与 P4 enhancement plan。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ...exceptions import ConfigError
from ..models import Market

if TYPE_CHECKING:
    from ..source import DataSource


def create_adapter(market: Market) -> DataSource:
    """按市场创建适配器实例。

    使用懒导入：仅在调用对应分支时才 import 适配器模块，
    避免 import 本包时立即触发可选依赖（yfinance/akshare/ccxt）检查。

    Args:
        market: 市场类型。

    Returns:
        对应市场的适配器实例（实现 ``DataSource`` Protocol）。

    Raises:
        ConfigError: 不支持的市场（FX / FUTURES）。
    """
    if market == Market.CRYPTO:
        from .crypto import CryptoAdapter

        return CryptoAdapter()
    if market in (Market.US, Market.HK):
        from .stock_yf import YFinanceAdapter

        return YFinanceAdapter()
    if market == Market.CN:
        from .stock_ak import AkShareAdapter

        return AkShareAdapter()
    raise ConfigError(f"Unsupported market: {market}")
