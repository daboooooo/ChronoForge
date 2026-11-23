"""CryptoAdapter 测试。"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import patch

import pytest

from kline_analysis.exceptions import DataFetchError
from kline_analysis.marketdata.adapters.crypto import CryptoAdapter
from kline_analysis.marketdata.models import Market, Timeframe


class TestProtocol:
    def test_satisfies_datasource_protocol(self):
        # CryptoAdapter 应满足 DataSource Protocol（结构性检查）
        adapter = CryptoAdapter()
        from kline_analysis.marketdata.source import DataSource

        assert isinstance(adapter, DataSource)


class TestFetchBars:
    def test_fetch_with_mock(self):
        adapter = CryptoAdapter()
        # mock _fetch_ohlcv 返回合成数据
        mock_data = [
            [1700000000000, 100, 105, 95, 102, 1000],
            [1700003600000, 102, 107, 97, 104, 1200],
        ]
        with patch.object(adapter, "_fetch_ohlcv", return_value=mock_data):
            bars = adapter.fetch_bars(
                "BTC/USDT",
                Timeframe.H1,
                datetime(2023, 11, 14, tzinfo=timezone.utc),
                datetime(2023, 11, 15, tzinfo=timezone.utc),
            )
        assert len(bars) == 2
        assert bars[0].open == 100
        assert bars[1].close == 104
        assert bars[0].symbol == "BTC/USDT"

    def test_empty_result(self):
        adapter = CryptoAdapter()
        with patch.object(adapter, "_fetch_ohlcv", return_value=[]):
            bars = adapter.fetch_bars(
                "BTC/USDT",
                Timeframe.H1,
                datetime(2023, 11, 14, tzinfo=timezone.utc),
                datetime(2023, 11, 15, tzinfo=timezone.utc),
            )
        assert len(bars) == 0


class TestFetchOhlcvNanFilter:
    """P0-2: _fetch_ohlcv 应过滤含 None/NaN/Inf 的异常行。

    交易所偶发返回异常数据（停牌、API 故障），若不过滤会构造出含 NaN 的 Bar，
    进而污染指标链路（NaN 在 EMA/ATR 递归中传播）。
    """

    def _make_adapter_with_mock_exchange(self, raw_rows):
        """构造 adapter，其 _get_exchange 返回 mock exchange。

        mock exchange.fetch_ohlcv 依次返回 raw_rows 中的列表，最后返回空列表终止分页。
        """
        adapter = CryptoAdapter()
        mock_exchange = type(
            "MockExchange",
            (),
            {
                "fetch_ohlcv": lambda self, *a, **kw: (
                    raw_rows.pop(0) if raw_rows else []
                ),
            },
        )()
        patcher = patch.object(adapter, "_get_exchange", return_value=mock_exchange)
        patcher.start()
        return adapter, patcher

    def test_filters_none_fields(self):
        """含 None 字段的行应被过滤。"""
        raw = [
            [
                [1700000000000, None, 105, 95, 102, 1000],  # None open
                [1700003600000, 102, 107, 97, 104, 1200],  # 正常
            ]
        ]
        adapter, patcher = self._make_adapter_with_mock_exchange(raw)
        try:
            result = adapter._fetch_ohlcv(
                "BTC/USDT",
                "1h",
                datetime(2023, 11, 14, tzinfo=timezone.utc),
                datetime(2023, 11, 15, tzinfo=timezone.utc),
            )
            assert len(result) == 1, f"None 行应被过滤，实际返回 {len(result)} 行"
        finally:
            patcher.stop()

    def test_filters_nan_values(self):
        """含 NaN 的行应被过滤（float('nan') 经 float() 转换后仍为 NaN）。"""
        raw = [
            [
                [1700000000000, float("nan"), 105, 95, 102, 1000],  # NaN open
                [1700003600000, 102, 107, 97, 104, 1200],  # 正常
                [1700007200000, 104, float("nan"), 99, 101, 1100],  # NaN high
            ]
        ]
        adapter, patcher = self._make_adapter_with_mock_exchange(raw)
        try:
            result = adapter._fetch_ohlcv(
                "BTC/USDT",
                "1h",
                datetime(2023, 11, 14, tzinfo=timezone.utc),
                datetime(2023, 11, 15, tzinfo=timezone.utc),
            )
            assert len(result) == 1, (
                f"含 NaN 的行应被过滤，期望 1 行，实际 {len(result)} 行"
            )
            assert result[0][0] == 1700003600000  # 仅保留正常行
        finally:
            patcher.stop()

    def test_filters_inf_values(self):
        """含 Inf 的行应被过滤。"""
        raw = [
            [
                [1700000000000, 100, 105, 95, float("inf"), 1000],  # Inf close
                [1700003600000, 102, 107, 97, 104, 1200],
            ]
        ]
        adapter, patcher = self._make_adapter_with_mock_exchange(raw)
        try:
            result = adapter._fetch_ohlcv(
                "BTC/USDT",
                "1h",
                datetime(2023, 11, 14, tzinfo=timezone.utc),
                datetime(2023, 11, 15, tzinfo=timezone.utc),
            )
            assert len(result) == 1
            assert result[0][0] == 1700003600000
        finally:
            patcher.stop()

    def test_filters_short_rows(self):
        """长度不足 6 的行应被过滤。"""
        raw = [
            [
                [1700000000000, 100, 105],  # 仅 3 字段
                [1700003600000, 102, 107, 97, 104, 1200],
            ]
        ]
        adapter, patcher = self._make_adapter_with_mock_exchange(raw)
        try:
            result = adapter._fetch_ohlcv(
                "BTC/USDT",
                "1h",
                datetime(2023, 11, 14, tzinfo=timezone.utc),
                datetime(2023, 11, 15, tzinfo=timezone.utc),
            )
            assert len(result) == 1
        finally:
            patcher.stop()


class TestListSymbols:
    def test_non_crypto_returns_empty(self):
        adapter = CryptoAdapter()
        assert adapter.list_symbols(Market.CN) == []

    def test_crypto_with_mock(self):
        adapter = CryptoAdapter()
        mock_markets = {
            "BTC/USDT": {"symbol": "BTC/USDT", "active": True},
            "ETH/USDT": {"symbol": "ETH/USDT", "active": True},
            "OLD/USDT": {"symbol": "OLD/USDT", "active": False},
        }
        with patch.object(adapter, "_fetch_markets", return_value=mock_markets):
            symbols = adapter.list_symbols(Market.CRYPTO)
        assert "BTC/USDT" in symbols
        assert "ETH/USDT" in symbols
        assert "OLD/USDT" not in symbols


class TestCorporateActions:
    def test_returns_empty(self):
        adapter = CryptoAdapter()
        actions = adapter.fetch_corporate_actions(
            "BTC/USDT",
            datetime(2023, 1, 1, tzinfo=timezone.utc),
            datetime(2023, 12, 31, tzinfo=timezone.utc),
        )
        assert actions == []


class TestCcxtMissing:
    def test_import_error_raises_datafetcherror(self):
        adapter = CryptoAdapter()
        # 模拟 ccxt 未安装
        import sys

        original = sys.modules.get("ccxt")
        sys.modules["ccxt"] = None  # type: ignore[assignment]
        try:
            with pytest.raises(DataFetchError):
                adapter._get_exchange()
        finally:
            if original is not None:
                sys.modules["ccxt"] = original
            else:
                sys.modules.pop("ccxt", None)
