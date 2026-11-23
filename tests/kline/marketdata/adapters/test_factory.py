"""适配器工厂函数测试。"""

from __future__ import annotations

import pytest

from kline_analysis.exceptions import ConfigError
from kline_analysis.marketdata.adapters import create_adapter
from kline_analysis.marketdata.adapters.crypto import CryptoAdapter
from kline_analysis.marketdata.adapters.stock_ak import AkShareAdapter
from kline_analysis.marketdata.adapters.stock_yf import YFinanceAdapter
from kline_analysis.marketdata.models import Market


class TestCreateAdapterFactory:
    """create_adapter 按 Market 返回对应适配器实例。"""

    def test_create_crypto_adapter(self):
        adapter = create_adapter(Market.CRYPTO)
        assert isinstance(adapter, CryptoAdapter)

    def test_create_us_adapter_returns_yfinance(self):
        adapter = create_adapter(Market.US)
        assert isinstance(adapter, YFinanceAdapter)

    def test_create_hk_adapter_returns_yfinance(self):
        """HK 市场也用 yfinance（Yahoo Finance 支持 HK 股票代码如 0700.HK）。"""
        adapter = create_adapter(Market.HK)
        assert isinstance(adapter, YFinanceAdapter)

    def test_create_cn_adapter_returns_akshare(self):
        adapter = create_adapter(Market.CN)
        assert isinstance(adapter, AkShareAdapter)

    def test_create_fx_adapter_raises(self):
        """FX 市场暂不支持，抛 ConfigError。"""
        with pytest.raises(ConfigError, match="Unsupported market"):
            create_adapter(Market.FX)

    def test_create_futures_adapter_raises(self):
        """FUTURES 市场暂不支持，抛 ConfigError。"""
        with pytest.raises(ConfigError, match="Unsupported market"):
            create_adapter(Market.FUTURES)

    def test_all_adapters_satisfy_protocol(self):
        """所有创建出的适配器应满足 DataSource Protocol。"""
        from kline_analysis.marketdata.source import DataSource

        for market in [Market.CRYPTO, Market.US, Market.HK, Market.CN]:
            adapter = create_adapter(market)
            assert isinstance(adapter, DataSource), (
                f"{market} adapter 应满足 DataSource Protocol"
            )
