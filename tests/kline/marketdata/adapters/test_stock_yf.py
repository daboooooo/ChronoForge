"""YFinanceAdapter 测试（US/HK 市场）。"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from kline_analysis.exceptions import DataFetchError
from kline_analysis.marketdata.adapters.stock_yf import YFinanceAdapter
from kline_analysis.marketdata.models import Market, Timeframe


class TestProtocol:
    def test_satisfies_datasource_protocol(self):
        """YFinanceAdapter 应满足 DataSource Protocol。"""
        from kline_analysis.marketdata.source import DataSource

        adapter = YFinanceAdapter()
        assert isinstance(adapter, DataSource)


class TestFetchBars:
    def _make_mock_df(self) -> pd.DataFrame:
        """构造模拟 yfinance history 返回的 DataFrame。"""
        # yfinance 用 DatetimeIndex（UTC），列名 Open/High/Low/Close/Volume
        idx = pd.DatetimeIndex(
            [pd.Timestamp("2026-01-02"), pd.Timestamp("2026-01-03")],
            name="Date",
        )
        return pd.DataFrame(
            {
                "Open": [100.0, 102.0],
                "High": [105.0, 107.0],
                "Low": [95.0, 97.0],
                "Close": [102.0, 104.0],
                "Volume": [10000, 12000],
            },
            index=idx,
        )

    def test_fetch_with_mock_df(self):
        """fetch_bars 调用 _fetch_yf_df 并转换为 BarArray。"""
        adapter = YFinanceAdapter()
        with patch.object(adapter, "_fetch_yf_df", return_value=self._make_mock_df()):
            bars = adapter.fetch_bars(
                "AAPL",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 2
        assert bars[0].open == 100.0
        assert bars[0].high == 105.0
        assert bars[0].low == 95.0
        assert bars[0].close == 102.0
        assert bars[0].volume == 10000
        assert bars[0].symbol == "AAPL"
        assert bars[0].timeframe == Timeframe.D1
        # 时间戳为 UTC
        assert bars[0].timestamp.tzinfo is not None

    def test_empty_df_returns_empty(self):
        """空 DataFrame 返回空 BarArray。"""
        adapter = YFinanceAdapter()
        empty_df = pd.DataFrame(columns=["Open", "High", "Low", "Close", "Volume"])
        with patch.object(adapter, "_fetch_yf_df", return_value=empty_df):
            bars = adapter.fetch_bars(
                "AAPL",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 0

    def test_none_df_returns_empty(self):
        """_fetch_yf_df 返回 None 时返回空 BarArray。"""
        adapter = YFinanceAdapter()
        with patch.object(adapter, "_fetch_yf_df", return_value=None):
            bars = adapter.fetch_bars(
                "AAPL",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 0

    def test_skips_rows_with_nan_ohlc(self):
        """含 NaN 的 OHLC 行应被跳过（避免污染指标链路）。"""
        adapter = YFinanceAdapter()
        idx = pd.DatetimeIndex(
            [pd.Timestamp("2026-01-02"), pd.Timestamp("2026-01-03")],
            name="Date",
        )
        df = pd.DataFrame(
            {
                "Open": [np.nan, 102.0],
                "High": [105.0, 107.0],
                "Low": [95.0, 97.0],
                "Close": [102.0, 104.0],
                "Volume": [10000, 12000],
            },
            index=idx,
        )
        with patch.object(adapter, "_fetch_yf_df", return_value=df):
            bars = adapter.fetch_bars(
                "AAPL",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 1
        assert bars[0].open == 102.0


class TestListSymbols:
    def test_returns_empty_for_all_markets(self):
        """yfinance 无 symbols API，对所有市场返回空列表。"""
        adapter = YFinanceAdapter()
        assert adapter.list_symbols(Market.US) == []
        assert adapter.list_symbols(Market.HK) == []
        assert adapter.list_symbols(Market.CN) == []


class TestCorporateActions:
    def test_returns_empty(self):
        """yfinance 免费版不提供公司行为，返回空列表。"""
        adapter = YFinanceAdapter()
        actions = adapter.fetch_corporate_actions(
            "AAPL",
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 31, tzinfo=timezone.utc),
        )
        assert actions == []


class TestYFinanceMissing:
    def test_import_error_raises_datafetcherror(self):
        """未安装 yfinance 时，_get_yf 抛 DataFetchError。"""
        adapter = YFinanceAdapter()
        import sys

        original = sys.modules.get("yfinance")
        sys.modules["yfinance"] = None  # type: ignore[assignment]
        try:
            with pytest.raises(DataFetchError, match="yfinance is not installed"):
                adapter._get_yf()
        finally:
            if original is not None:
                sys.modules["yfinance"] = original
            else:
                sys.modules.pop("yfinance", None)


class TestTimeframeMapping:
    @pytest.mark.parametrize(
        "tf,expected",
        [
            (Timeframe.M5, "5m"),
            (Timeframe.M15, "15m"),
            (Timeframe.H1, "60m"),
            (Timeframe.D1, "1d"),
            (Timeframe.W1, "1wk"),
        ],
    )
    def test_timeframe_to_interval(self, tf: Timeframe, expected: str):
        """Timeframe → yfinance interval 映射正确。"""
        from kline_analysis.marketdata.adapters.stock_yf import _TF_TO_INTERVAL

        assert _TF_TO_INTERVAL.get(tf) == expected
