"""CRYPTO 市场适配器（基于 ccxt）。

依据 data-and-market plan §5.5 / Task 8。
ccxt 为可选依赖；未安装时导入不报错，调用时给出清晰错误提示。
"""

from __future__ import annotations

import math
import warnings
from datetime import datetime, timezone
from typing import cast

from ...exceptions import DataFetchError
from ..adjustment import CorporateAction
from ..bar_array import BarArray
from ..models import Bar, Market, Timeframe


class CryptoAdapter:
    """ccxt-based CRYPTO 适配器，满足 ``DataSource`` Protocol。

    所有方法为同步阻塞；网络 I/O 在内部完成。
    """

    def __init__(self, exchange_id: str = "binance") -> None:
        self._exchange_id = exchange_id
        self._exchange = None  # 懒加载

    def _get_exchange(self):
        """懒加载 ccxt 交易所实例。"""
        if self._exchange is not None:
            return self._exchange
        try:
            import ccxt  # type: ignore[import-not-found]
        except ImportError as e:
            raise DataFetchError(
                "ccxt is not installed. Install with: pip install ccxt"
            ) from e
        if not hasattr(ccxt, self._exchange_id):
            raise DataFetchError(f"unknown exchange: {self._exchange_id}")
        exchange_class = getattr(ccxt, self._exchange_id)
        self._exchange = exchange_class({"enableRateLimit": True})
        return self._exchange

    def _fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str,
        start: datetime,
        end: datetime,
    ) -> list[list]:
        """从交易所拉取 OHLCV（可被 mock 覆盖）。"""
        try:
            exchange = self._get_exchange()
        except DataFetchError:
            raise
        except (ImportError, AttributeError, TypeError, ValueError) as e:
            # 交易所构造阶段的已知异常类型（ccxt 未安装、未知交易所、构造参数错误）
            raise DataFetchError(f"failed to init exchange: {e}") from e
        # 拒绝 naive datetime（由 CLI 入口统一转换）
        if start.tzinfo is None or end.tzinfo is None:
            raise DataFetchError(
                "start/end must be tz-aware datetime, got naive datetime"
            )
        since = int(start.astimezone(timezone.utc).timestamp() * 1000)
        end_ms = int(end.astimezone(timezone.utc).timestamp() * 1000)
        all_data: list[list] = []
        # max_iterations 覆盖 ~28 年 1 分钟数据（10000 × 1000 根）
        # 防止交易所返回不递增时间戳导致死循环
        max_iterations = 10000
        iterations = 0
        # 动态获取 ccxt 异常基类（ccxt 可选依赖）
        # 若 ccxt 可用，收窄为 ccxt.BaseError；否则保留宽捕获作为网络边界
        try:
            import ccxt  # type: ignore[import-not-found]

            _ccxt_errors: tuple = (ccxt.BaseError,)
        except ImportError:
            _ccxt_errors = (Exception,)
        while since < end_ms and iterations < max_iterations:
            iterations += 1
            try:
                data = exchange.fetch_ohlcv(symbol, timeframe, since, limit=1000)
            except _ccxt_errors as e:
                # 包装 ccxt 异常为 DataFetchError
                raise DataFetchError(f"fetch_ohlcv failed: {e}") from e
            if not data:
                break
            # 校验每行长度与字段非 None/NaN/Inf，跳过异常行
            # P0-2: 交易所偶发返回 NaN（停牌/API 故障），NaN 会绕过 is not None 检查
            # （float('nan') is not None 为 True），需显式 math.isfinite 拦截。
            # 拦截在适配器层完成，避免构造含 NaN 的 Bar（Bar.__post_init__ 也会拦截，
            # 但早期过滤更高效，避免逐条构造-抛异常的开销）。
            valid_data = [
                d for d in data
                if len(d) >= 6
                and all(
                    d[i] is not None and math.isfinite(float(d[i]))
                    for i in range(6)
                )
            ]
            all_data.extend(valid_data)
            new_since = data[-1][0] + 1
            if new_since <= since:
                # 时间戳未前进，避免死循环
                break
            since = new_since
            if data[-1][0] >= end_ms:
                break
        if iterations >= max_iterations and since < end_ms:
            # 达到迭代上限但未拉取完整范围：警告调用方数据可能不完整
            warnings.warn(
                f"CryptoAdapter._fetch_ohlcv hit max_iterations={max_iterations} "
                f"before reaching end; returned data may be incomplete. "
                f"Consider splitting the request into smaller time ranges.",
                stacklevel=2,
            )
        return [d for d in all_data if d[0] < end_ms]

    def _fetch_markets(self) -> dict[str, dict]:
        """从交易所拉取市场列表（可被 mock 覆盖）。"""
        exchange = self._get_exchange()
        return cast(dict[str, dict], exchange.load_markets())

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        """拉取 K 线并转换为 ``BarArray``。"""
        raw = self._fetch_ohlcv(symbol, timeframe.value, start, end)
        bars = [
            Bar(
                timestamp=datetime.fromtimestamp(ms / 1000, tz=timezone.utc),
                open=float(o),
                high=float(h),
                low=float(low),
                close=float(c),
                volume=float(v),
                symbol=symbol,
                timeframe=timeframe,
            )
            for ms, o, h, low, c, v in raw
        ]
        return BarArray.from_bars(bars)

    def list_symbols(self, market: Market) -> list[str]:
        """列出 CRYPTO 市场标的。非 CRYPTO 市场返回空列表。"""
        if market != Market.CRYPTO:
            return []
        markets = self._fetch_markets()
        return [m["symbol"] for m in markets.values() if m.get("active", True)]

    def fetch_corporate_actions(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> list[CorporateAction]:
        """CRYPTO 无公司行为，返回空列表。"""
        return []
