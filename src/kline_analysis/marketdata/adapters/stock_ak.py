"""akshare A股适配器（CN 市场）。

akshare 为可选依赖；未安装时调用抛 ``DataFetchError``。
akshare 复权数据通过 ``adjust`` 参数内置（默认前复权 qfq），
``fetch_corporate_actions`` 返回空列表。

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

# Timeframe → akshare period 映射
# akshare stock_zh_a_hist 支持 daily / weekly / monthly，以及分钟级 "5"/"15"/"60"
_TF_TO_PERIOD: dict[Timeframe, str] = {
    Timeframe.M5: "5",
    Timeframe.M15: "15",
    Timeframe.H1: "60",
    Timeframe.D1: "daily",
    Timeframe.W1: "weekly",
}


class AkShareAdapter:
    """akshare 适配器，满足 ``DataSource`` Protocol。

    所有方法为同步阻塞；网络 I/O 在内部完成。
    """

    def __init__(self) -> None:
        self._ak: Any = None  # 懒加载

    def _get_ak(self) -> Any:
        """懒加载 akshare 模块。

        Raises:
            DataFetchError: akshare 未安装。
        """
        if self._ak is not None:
            return self._ak
        try:
            import akshare as ak  # type: ignore[import-not-found]
        except ImportError as e:
            raise DataFetchError(
                "akshare is not installed. Install with: pip install akshare"
            ) from e
        self._ak = ak
        return self._ak

    def _fetch_ak_df(
        self,
        symbol: str,
        period: str,
        start_str: str,
        end_str: str,
    ) -> Any:
        """调用 akshare.stock_zh_a_hist，返回 DataFrame（可被 mock 覆盖）。

        分离此方法便于测试 mock，避免依赖真实网络。
        """
        ak = self._get_ak()
        return ak.stock_zh_a_hist(
            symbol=symbol,
            period=period,
            start_date=start_str,
            end_date=end_str,
            adjust="qfq",  # 前复权
        )

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        """从 akshare 拉取 A 股 K 线数据。

        Args:
            symbol: 股票代码（如 "000001"、"600519"）。
            timeframe: K 线周期。
            start: 起始时间（tz-aware）。
            end: 结束时间（tz-aware）。

        Returns:
            ``BarArray``，空结果返回空数组。
        """
        period = _TF_TO_PERIOD.get(timeframe, "daily")
        start_str = start.strftime("%Y%m%d")
        end_str = end.strftime("%Y%m%d")

        df = self._fetch_ak_df(symbol, period, start_str, end_str)
        if df is None or df.empty:
            return BarArray.from_bars([])

        bars: list[Bar] = []
        for _, row in df.iterrows():
            # akshare 列名：日期/开盘/收盘/最高/最低/成交量
            date_str = str(row.get("日期", ""))
            try:
                ts = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            except ValueError:
                # 非法日期格式跳过
                continue
            o = row.get("开盘")
            h = row.get("最高")
            low = row.get("最低")
            c = row.get("收盘")
            v = row.get("成交量", 0)
            # 过滤 None/NaN/Inf（与 CryptoAdapter/YFinanceAdapter 一致）
            if any(
                x is None or not math.isfinite(float(x))
                for x in (o, h, low, c)
            ):
                continue
            v_f = float(v) if v is not None and math.isfinite(float(v)) else 0.0
            bars.append(
                Bar(
                    timestamp=ts,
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
        """akshare symbols API 不稳定，对所有市场返回空列表。"""
        return []

    def fetch_corporate_actions(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> list[CorporateAction]:
        """akshare 复权数据内置（adjust=qfq），返回空列表。"""
        return []
