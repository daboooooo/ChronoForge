"""AkShareAdapter 测试（CN A股市场）。"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from kline_analysis.exceptions import DataFetchError
from kline_analysis.marketdata.adapters.stock_ak import AkShareAdapter
from kline_analysis.marketdata.models import Market, Timeframe


class TestProtocol:
    def test_satisfies_datasource_protocol(self):
        """AkShareAdapter 应满足 DataSource Protocol。"""
        from kline_analysis.marketdata.source import DataSource

        adapter = AkShareAdapter()
        assert isinstance(adapter, DataSource)


class TestFetchBars:
    def _make_mock_df(self) -> pd.DataFrame:
        """构造模拟 akshare stock_zh_a_hist 返回的 DataFrame。

        akshare 列名：日期/开盘/收盘/最高/最低/成交量/成交额/振幅/涨跌幅/涨跌额/换手率
        """
        return pd.DataFrame(
            {
                "日期": ["2026-01-02", "2026-01-03"],
                "开盘": [10.0, 10.2],
                "收盘": [10.2, 10.4],
                "最高": [10.5, 10.7],
                "最低": [9.9, 10.1],
                "成交量": [100000, 120000],
            }
        )

    def test_fetch_with_mock_df(self):
        """fetch_bars 调用 _fetch_ak_df 并转换为 BarArray。"""
        adapter = AkShareAdapter()
        with patch.object(adapter, "_fetch_ak_df", return_value=self._make_mock_df()):
            bars = adapter.fetch_bars(
                "000001",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 2
        assert bars[0].open == 10.0
        assert bars[0].high == 10.5
        assert bars[0].low == 9.9
        assert bars[0].close == 10.2
        assert bars[0].volume == 100000
        assert bars[0].symbol == "000001"
        assert bars[0].timeframe == Timeframe.D1
        # 时间戳为 UTC
        assert bars[0].timestamp.tzinfo is not None

    def test_empty_df_returns_empty(self):
        """空 DataFrame 返回空 BarArray。"""
        adapter = AkShareAdapter()
        empty_df = pd.DataFrame(columns=["日期", "开盘", "最高", "最低", "收盘", "成交量"])
        with patch.object(adapter, "_fetch_ak_df", return_value=empty_df):
            bars = adapter.fetch_bars(
                "000001",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 0

    def test_none_df_returns_empty(self):
        """_fetch_ak_df 返回 None 时返回空 BarArray。"""
        adapter = AkShareAdapter()
        with patch.object(adapter, "_fetch_ak_df", return_value=None):
            bars = adapter.fetch_bars(
                "000001",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 0

    def test_skips_rows_with_nan_ohlc(self):
        """含 NaN 的 OHLC 行应被跳过。"""
        adapter = AkShareAdapter()
        df = pd.DataFrame(
            {
                "日期": ["2026-01-02", "2026-01-03"],
                "开盘": [np.nan, 10.2],
                "收盘": [10.2, 10.4],
                "最高": [10.5, 10.7],
                "最低": [9.9, 10.1],
                "成交量": [100000, 120000],
            }
        )
        with patch.object(adapter, "_fetch_ak_df", return_value=df):
            bars = adapter.fetch_bars(
                "000001",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 1
        assert bars[0].open == 10.2

    def test_skips_invalid_date_rows(self):
        """含非法日期字符串的行应被跳过。"""
        adapter = AkShareAdapter()
        df = pd.DataFrame(
            {
                "日期": ["invalid-date", "2026-01-03"],
                "开盘": [10.0, 10.2],
                "收盘": [10.2, 10.4],
                "最高": [10.5, 10.7],
                "最低": [9.9, 10.1],
                "成交量": [100000, 120000],
            }
        )
        with patch.object(adapter, "_fetch_ak_df", return_value=df):
            bars = adapter.fetch_bars(
                "000001",
                Timeframe.D1,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 31, tzinfo=timezone.utc),
            )
        assert len(bars) == 1
        assert bars[0].open == 10.2


class TestListSymbols:
    def test_returns_empty_for_all_markets(self):
        """akshare symbols API 不稳定，对所有市场返回空列表。"""
        adapter = AkShareAdapter()
        assert adapter.list_symbols(Market.CN) == []
        assert adapter.list_symbols(Market.US) == []


class TestCorporateActions:
    def test_returns_empty(self):
        """akshare 复权数据内置（adjust=qfq），返回空列表。"""
        adapter = AkShareAdapter()
        actions = adapter.fetch_corporate_actions(
            "000001",
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 31, tzinfo=timezone.utc),
        )
        assert actions == []


class TestAkShareMissing:
    def test_import_error_raises_datafetcherror(self):
        """未安装 akshare 时，_get_ak 抛 DataFetchError。"""
        adapter = AkShareAdapter()
        import sys

        original = sys.modules.get("akshare")
        sys.modules["akshare"] = None  # type: ignore[assignment]
        try:
            with pytest.raises(DataFetchError, match="akshare is not installed"):
                adapter._get_ak()
        finally:
            if original is not None:
                sys.modules["akshare"] = original
            else:
                sys.modules.pop("akshare", None)


class TestTimeframeMapping:
    @pytest.mark.parametrize(
        "tf,expected",
        [
            (Timeframe.M5, "5"),
            (Timeframe.M15, "15"),
            (Timeframe.H1, "60"),
            (Timeframe.D1, "daily"),
            (Timeframe.W1, "weekly"),
        ],
    )
    def test_timeframe_to_period(self, tf: Timeframe, expected: str):
        """Timeframe → akshare period 映射正确。"""
        from kline_analysis.marketdata.adapters.stock_ak import _TF_TO_PERIOD

        assert _TF_TO_PERIOD.get(tf) == expected
