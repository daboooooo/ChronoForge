"""loader 归一化加载器测试。

覆盖：完整 OHLCV DataFrame、『日期 + 单值』序列（列 / 索引两种形式）、
Series 输入、空输入、非法列结构报错。
"""

import pandas as pd
import pytest

from kline_analysis.exceptions import DataValidationError
from kline_analysis.marketdata.loader import load_to_bar_array
from kline_analysis.marketdata.models import Timeframe


class TestLoadToBarArray:
    def test_empty_input_returns_empty(self):
        result = load_to_bar_array(pd.DataFrame())
        assert len(result) == 0
        result = load_to_bar_array(None)
        assert len(result) == 0

    def test_full_ohlcv_frame(self):
        df = pd.DataFrame(
            {
                "date": ["2024-01-01", "2024-01-02", "2024-01-03"],
                "open": [10.0, 11.0, 12.0],
                "high": [12.0, 12.5, 13.0],
                "low": [9.5, 10.5, 11.5],
                "close": [11.0, 12.0, 12.5],
                "volume": [100.0, 200.0, 300.0],
            }
        )
        result = load_to_bar_array(df, symbol="TEST")
        assert len(result) == 3
        bar = result[0]
        assert bar.open == 10.0
        assert bar.high == 12.0
        assert bar.low == 9.5
        assert bar.close == 11.0
        assert bar.volume == 100.0
        assert bar.symbol == "TEST"
        assert bar.timeframe == Timeframe.D1

    def test_value_series_with_date_column(self):
        """『日期 + 单值』列：O=H=L=C=值，V=1。"""
        df = pd.DataFrame(
            {"date": ["2024-01-01", "2024-01-02"], "value": [100.0, 101.5]}
        )
        result = load_to_bar_array(df)
        assert len(result) == 2
        for bar, expected in zip(result, (100.0, 101.5)):
            assert bar.open == bar.high == bar.low == bar.close == expected
            assert bar.volume == 1.0

    def test_value_series_with_datetime_index(self):
        """无日期列时用索引解析时间。"""
        df = pd.DataFrame(
            {"close_price": [50.0, 51.0]},
            index=pd.to_datetime(["2024-02-01", "2024-02-02"]),
        )
        result = load_to_bar_array(df, timeframe=Timeframe.H1)
        assert len(result) == 2
        bar = result[1]
        assert bar.close == 51.0
        assert bar.volume == 1.0
        assert bar.timeframe == Timeframe.H1

    def test_series_input(self):
        s = pd.Series(
            [7.0, 8.0],
            index=pd.to_datetime(["2024-03-01", "2024-03-02"]),
            name="px",
        )
        result = load_to_bar_array(s)
        assert len(result) == 2
        assert result[0].open == 7.0
        assert result[0].volume == 1.0

    def test_ohlcv_without_volume_defaults_to_1(self):
        df = pd.DataFrame(
            {
                "open": [1.0],
                "high": [2.0],
                "low": [0.5],
                "close": [1.5],
            },
            index=pd.to_datetime(["2024-01-01"]),
        )
        result = load_to_bar_array(df)
        assert len(result) == 1
        assert result[0].volume == 1.0

    def test_nan_value_rows_skipped(self):
        df = pd.DataFrame(
            {"date": ["2024-01-01", "2024-01-02", "2024-01-03"], "value": [1.0, float("nan"), 3.0]}
        )
        result = load_to_bar_array(df)
        assert len(result) == 2
        assert result[1].close == 3.0

    def test_invalid_columns_raise(self):
        df = pd.DataFrame({"a": [1.0], "b": [2.0]})
        with pytest.raises(DataValidationError):
            load_to_bar_array(df)

    def test_unparsable_index_raises(self):
        df = pd.DataFrame({"value": [1.0]}, index=["x", "y"])
        with pytest.raises(DataValidationError):
            load_to_bar_array(df)
