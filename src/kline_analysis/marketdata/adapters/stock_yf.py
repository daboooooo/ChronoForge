"""yfinance 股票适配器（US/HK 市场）。

yfinance 为可选依赖；未安装时调用抛 ``DataFetchError``。
yfinance 免费版不支持 ``list_symbols`` 与 ``corporate_actions``，对应方法返回空。

依据 data-and-market plan §5.5 与 P4 enhancement plan。
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

from ...exceptions import DataFetchError
from ..adjustment import CorporateAction
from ..bar_array import BarArray
from ..models import Bar, Market, Timeframe

# Timeframe → yfinance interval 映射
# yfinance 无 4h / 1M 周期；H4 退化为 1h，MN 不映射（fetch_bars 会用默认 "1d"）
_TF_TO_INTERVAL: dict[Timeframe, str] = {
    Timeframe.M5: "5m",
    Timeframe.M15: "15m",
    Timeframe.H1: "60m",
    Timeframe.H4: "1h",  # yfinance 无 4h，用 1h 近似
    Timeframe.D1: "1d",
    Timeframe.W1: "1wk",
}


class YFinanceAdapter:
    """yfinance 适配器，满足 ``DataSource`` Protocol。

    所有方法为同步阻塞；网络 I/O 在内部完成。
    """

    def __init__(self) -> None:
        self._yf: Any = None  # 懒加载

    def _get_yf(self) -> Any:
        """懒加载 yfinance 模块。

        Raises:
            DataFetchError: yfinance 未安装。
        """
        if self._yf is not None:
            return self._yf
        try:
            import yfinance as yf  # type: ignore[import-not-found]
        except ImportError as e:
            raise DataFetchError(
                "yfinance is not installed. Install with: pip install yfinance"
            ) from e
        self._yf = yf
        return self._yf

    def _fetch_yf_df(
        self,
        symbol: str,
        interval: str,
        start_str: str,
        end_str: str,
    ) -> Any:
        """调用 yfinance.Ticker(symbol).history()，返回 DataFrame（可被 mock 覆盖）。

        分离此方法便于测试 mock，避免依赖真实网络。
        """
        yf = self._get_yf()
        ticker = yf.Ticker(symbol)
        # yfinance history 的 end 为包含日期，调用方传入的 end 已按需求调整
        return ticker.history(start=start_str, end=end_str, interval=interval)

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        """从 yfinance 拉取 K 线数据。

        Args:
            symbol: 股票代码（如 "AAPL"、"0700.HK"）。
            timeframe: K 线周期。
            start: 起始时间（tz-aware）。
            end: 结束时间（tz-aware，[start, end) 半开区间）。

        Returns:
            ``BarArray``，空结果返回空数组。
        """
        interval = _TF_TO_INTERVAL.get(timeframe, "1d")
        # yfinance history 的 end 为 exclusive（官方文档：
        # "end: ... exclusive. For end=2023-01-01, last data point will be 2022-12-31"）。
        # 调用方语义为 [start, end)，直接传 end 即可，无需 +1 天。
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")

        df = self._fetch_yf_df(symbol, interval, start_str, end_str)
        if df is None or df.empty:
            return BarArray.from_bars([])

        bars: list[Bar] = []
        for ts, row in df.iterrows():
            # yfinance 的 ts 是 pandas Timestamp，转 UNIX 秒
            if not hasattr(ts, "timestamp"):
                continue
            ts_unix = float(ts.timestamp())
            o = row.get("Open")
            h = row.get("High")
            low = row.get("Low")
            c = row.get("Close")
            v = row.get("Volume", 0)
            # 过滤 None/NaN/Inf（与 CryptoAdapter._fetch_ohlcv 一致）
            if any(
                x is None or not math.isfinite(float(x))
                for x in (o, h, low, c)
            ):
                continue
            v_f = float(v) if v is not None and math.isfinite(float(v)) else 0.0
            bars.append(
                Bar(
                    timestamp=datetime.fromtimestamp(ts_unix, tz=timezone.utc),
                    open=float(o),
                    high=float(h),
                    low=float(low),
                    close=float(c),
                    volume=v_f,
                    symbol=symbol,
                    timeframe=timeframe,
                )
            )
        return BarArray.from_bars(bars)

    def list_symbols(self, market: Market) -> list[str]:
        """yfinance 无 symbols API，对所有市场返回空列表。"""
        return []

    def fetch_corporate_actions(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> list[CorporateAction]:
        """yfinance 免费版不提供公司行为，返回空列表。"""
        return []
