"""本地缓存（SQLite-backed）。

依据 architecture.md §4.1 与 data-and-market plan §5.7 / Task 9。
同步接口，默认 ``:memory:``，支持文件路径持久化。

``CachedDataSource`` 将 ``DataCache`` 集成到 ``DataSource`` Protocol，
通过装饰器模式为任意数据源添加 K 线缓存，无需修改 pipeline。
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from ..exceptions import DataValidationError
from .bar_array import BarArray
from .models import Bar, Market, Timeframe

if TYPE_CHECKING:
    from .adjustment import CorporateAction
    from .source import DataSource


class DataCache:
    """SQLite-backed 本地缓存。同步接口，跨线程读取安全。

    Args:
        path: SQLite 数据库路径，默认 ``:memory:``。
        max_entries: 最大缓存条目数。超出时按 ``start_ts`` 删除最旧条目；
            ``None`` 表示无限制（向后兼容）。
    """

    def __init__(self, path: str = ":memory:", max_entries: int | None = None) -> None:
        self._path = path
        self._max_entries = max_entries
        self._lock = threading.Lock()
        self._closed = False
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS bars (
                key TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                start_ts REAL NOT NULL,
                end_ts REAL NOT NULL,
                bars_json TEXT NOT NULL,
                expires_at REAL
            )
            """
        )
        self._conn.commit()

    @staticmethod
    def make_key(
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
        adjustment_type: str = "none",
    ) -> str:
        """生成缓存 key：``symbol:timeframe:start:end:adjustment_type``。

        Raises:
            DataValidationError: ``start`` 或 ``end`` 为 naive datetime。
        """
        if start.tzinfo is None or end.tzinfo is None:
            raise DataValidationError(
                "start/end must be tz-aware datetime, got naive datetime; "
                "use datetime(..., tzinfo=timezone.utc) or CLI auto-converts"
            )
        start_ts = start.astimezone(UTC).timestamp()
        end_ts = end.astimezone(UTC).timestamp()
        return f"{symbol}:{timeframe.value}:{start_ts}:{end_ts}:{adjustment_type}"

    def get(self, key: str) -> BarArray | None:
        """读取缓存。过期或不存在返回 ``None``。"""
        with self._lock:
            if self._closed:
                return None
            cursor = self._conn.execute(
                "SELECT bars_json, expires_at FROM bars WHERE key = ?",
                (key,),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            bars_json, expires_at = row
            if expires_at is not None:
                now = datetime.now(tz=UTC).timestamp()
                if now > expires_at:
                    self._conn.execute("DELETE FROM bars WHERE key = ?", (key,))
                    self._conn.commit()
                    return None
            bars_data = json.loads(bars_json)
            bars = []
            for b in bars_data:
                try:
                    tf = Timeframe(b.get("tf", "1h"))
                except ValueError:
                    # 无效 timeframe 跳过该条目，避免单条损坏导致读取失败
                    continue
                bars.append(
                    Bar(
                        timestamp=datetime.fromtimestamp(b["ts"], tz=ZoneInfo("UTC")),
                        open=b["o"],
                        high=b["h"],
                        low=b["l"],
                        close=b["c"],
                        volume=b["v"],
                        amount=b.get("a"),
                        symbol=b.get("sym", ""),
                        timeframe=tf,
                        is_closed=b.get("ic", True),  # P0-3: 旧缓存无此字段默认 True
                    )
                )
            return BarArray.from_bars(bars)

    def set(
        self,
        key: str,
        bars: BarArray,
        ttl: timedelta,
        *,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> None:
        """写入缓存。

        Args:
            key: 缓存 key（由 ``make_key`` 生成）。
            bars: K 线数组。
            ttl: 生存时间。
            symbol: 标的符号（应与 ``make_key`` 一致）。
            timeframe: K 线周期（应与 ``make_key`` 一致）。
            start: 起始时间（应与 ``make_key`` 一致）。
            end: 结束时间（应与 ``make_key`` 一致）。
        """
        bars_data = [
            {
                "ts": b.timestamp.timestamp(),
                "o": b.open,
                "h": b.high,
                "l": b.low,
                "c": b.close,
                "v": b.volume,
                "a": b.amount,
                "sym": b.symbol,
                "tf": b.timeframe.value,
                "ic": b.is_closed,  # P0-3: 保存闭合状态
            }
            for b in bars
        ]
        bars_json = json.dumps(bars_data)
        expires_at = datetime.now(tz=UTC).timestamp() + ttl.total_seconds()
        # DB metadata 从参数取（与 make_key 一致），而非从 bars[0] 推断
        start_ts = start.astimezone(UTC).timestamp()
        end_ts = end.astimezone(UTC).timestamp()
        with self._lock:
            if self._closed:
                return
            self._conn.execute(
                """
                INSERT OR REPLACE INTO bars
                    (key, symbol, timeframe, start_ts, end_ts, bars_json, expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    symbol,
                    timeframe.value,
                    start_ts,
                    end_ts,
                    bars_json,
                    expires_at,
                ),
            )
            # 容量限制：超出 max_entries 时删除最旧条目
            if self._max_entries is not None:
                cursor = self._conn.execute("SELECT COUNT(*) FROM bars")
                count = cursor.fetchone()[0]
                if count > self._max_entries:
                    # 按 start_ts 升序删除最旧的 (count - max_entries) 条
                    self._conn.execute(
                        """
                        DELETE FROM bars WHERE key IN (
                            SELECT key FROM bars ORDER BY start_ts ASC LIMIT ?
                        )
                        """,
                        (count - self._max_entries,),
                    )
            self._conn.commit()

    def cleanup_expired(self) -> int:
        """主动清理所有过期条目。

        Returns:
            被删除的条目数。
        """
        with self._lock:
            if self._closed:
                return 0
            now = datetime.now(tz=UTC).timestamp()
            cursor = self._conn.execute(
                "DELETE FROM bars WHERE expires_at IS NOT NULL AND expires_at < ?",
                (now,),
            )
            self._conn.commit()
            return cursor.rowcount

    def close(self) -> None:
        """关闭数据库连接。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._conn.close()

    def __enter__(self) -> DataCache:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def __del__(self) -> None:
        """GC 时安全关闭 SQLite 连接，避免资源泄漏。

        ``__init__`` 可能因 OOM 或 SQLite 错误提前失败，此时 ``_conn`` 不存在，
        需用 ``getattr`` 防御。``close()`` 内部有 ``_closed`` 幂等保护，
        但 GC 上下文中任何异常都应静默吞掉（CPython 规范）。
        """
        with contextlib.suppress(Exception):
            self.close()


class CachedDataSource:
    """``DataSource`` 装饰器：为任意数据源添加 K 线缓存。

    依据 architecture.md §4.1：``DataCache`` 通过装饰器模式集成到
    ``DataSource`` Protocol，pipeline 无需感知缓存存在。``fetch_bars``
    命中缓存直接返回，未命中则委托被包装数据源拉取并写入缓存。

    ``list_symbols`` 和 ``fetch_corporate_actions`` 不缓存（低频且
    数据量小），直接委托被包装数据源。

    Args:
        inner: 被包装的数据源（实现 ``DataSource`` Protocol）。
        cache: ``DataCache`` 实例（由调用方管理生命周期）。
        ttl: 缓存生存时间，默认 1 小时。
    """

    def __init__(
        self,
        inner: DataSource,
        cache: DataCache,
        ttl: timedelta = timedelta(hours=1),
    ) -> None:
        self._inner = inner
        self._cache = cache
        self._ttl = ttl

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        """拉取 K 线，优先读缓存，未命中则委托 ``inner`` 并写入缓存。"""
        key = DataCache.make_key(symbol, timeframe, start, end)
        cached = self._cache.get(key)
        if cached is not None:
            return cached
        bars = self._inner.fetch_bars(symbol, timeframe, start, end)
        self._cache.set(
            key,
            bars,
            ttl=self._ttl,
            symbol=symbol,
            timeframe=timeframe,
            start=start,
            end=end,
        )
        return bars

    def list_symbols(self, market: Market) -> list[str]:
        """委托被包装数据源（不缓存）。"""
        return self._inner.list_symbols(market)

    def fetch_corporate_actions(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> list[CorporateAction]:
        """委托被包装数据源（不缓存）。"""
        return self._inner.fetch_corporate_actions(symbol, start, end)
