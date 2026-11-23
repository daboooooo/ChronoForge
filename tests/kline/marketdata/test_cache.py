"""DataCache 测试。"""

from __future__ import annotations

import gc
from datetime import datetime, timedelta, timezone

import pytest

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.cache import CachedDataSource, DataCache
from kline_analysis.marketdata.models import Bar, Market, Timeframe


def _make_bars() -> BarArray:
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return BarArray.from_bars(
        [
            Bar(timestamp=base, open=100, high=105, low=95, close=102, volume=10),
            Bar(
                timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc),
                open=102, high=107, low=97, close=104, volume=12,
            ),
        ]
    )


class TestMakeKey:
    def test_key_format(self):
        key = DataCache.make_key(
            "BTC",
            Timeframe.H1,
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
        assert "BTC" in key
        assert "1h" in key
        assert "none" in key  # default adjustment_type

    def test_key_with_adjustment(self):
        key = DataCache.make_key(
            "BTC",
            Timeframe.D1,
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
            adjustment_type="forward",
        )
        assert "forward" in key


class TestGetSet:
    def test_set_get_roundtrip(self):
        cache = DataCache()
        bars = _make_bars()
        key = "test_key"
        cache.set(
            key, bars, ttl=timedelta(hours=1),
            symbol="TEST", timeframe=Timeframe.H1,
            start=datetime(2026, 1, 1, tzinfo=timezone.utc),
            end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
        result = cache.get(key)
        assert result is not None
        assert len(result) == 2
        assert result[0].open == 100
        assert result[1].close == 104

    def test_get_missing(self):
        cache = DataCache()
        assert cache.get("nonexistent") is None

    def test_ttl_expired(self):
        cache = DataCache()
        bars = _make_bars()
        key = "ttl_key"
        cache.set(
            key, bars, ttl=timedelta(seconds=-1),
            symbol="TEST", timeframe=Timeframe.H1,
            start=datetime(2026, 1, 1, tzinfo=timezone.utc),
            end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
        assert cache.get(key) is None


class TestAdjustmentType:
    def test_different_adjustment_different_key(self):
        k1 = DataCache.make_key(
            "BTC", Timeframe.H1,
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
            adjustment_type="none",
        )
        k2 = DataCache.make_key(
            "BTC", Timeframe.H1,
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
            adjustment_type="forward",
        )
        assert k1 != k2


class TestContextManager:
    """P1-H3: DataCache 上下文管理器。"""

    def test_context_manager_closes_connection(self):
        """with 语句退出后连接应关闭。"""
        with DataCache() as cache:
            assert cache._closed is False
            bars = _make_bars()
            cache.set(
                "key", bars, ttl=timedelta(hours=1),
                symbol="TEST", timeframe=Timeframe.H1,
                start=datetime(2026, 1, 1, tzinfo=timezone.utc),
                end=datetime(2026, 1, 2, tzinfo=timezone.utc),
            )
        # 退出 with 后应已关闭
        assert cache._closed is True
        # 关闭后 get 返回 None
        assert cache.get("key") is None

    def test_context_manager_returns_self(self):
        """__enter__ 应返回 cache 实例自身。"""
        cache = DataCache()
        with cache as ctx:
            assert ctx is cache
        cache.close()

    def test_context_manager_closes_on_exception(self):
        """with 块内抛异常时连接也应关闭。"""
        cache = DataCache()
        with pytest.raises(RuntimeError), cache:
            raise RuntimeError("test error")
        assert cache._closed is True


class TestDelClose:
    """P1: DataCache.__del__ GC 时安全关闭连接。"""

    def test_del_closes_connection(self):
        """P1: GC 时 __del__ 应关闭连接。"""
        cache = DataCache()
        assert cache._closed is False
        # 删除引用触发 GC
        del cache
        gc.collect()

    def test_del_after_explicit_close(self):
        """P1: 显式 close 后 __del__ 不抛异常（幂等）。"""
        cache = DataCache()
        cache.close()
        assert cache._closed is True
        # __del__ 应静默处理已关闭状态
        cache.__del__()

    def test_del_swallows_exceptions(self):
        """P1: __del__ 内部异常应被吞掉，不传播到 GC 上下文。"""
        cache = DataCache()
        # 模拟 close 抛异常：_conn 为 None 时 None.close() 抛 AttributeError
        original_conn = cache._conn
        cache._conn = None  # type: ignore[assignment]  # 故意制造异常
        cache._closed = False
        # __del__ 不应抛异常
        cache.__del__()
        # 清理原始连接（__del__ 内部 close 失败，需手动关闭）
        original_conn.close()


# ---------------------------------------------------------------------------
# CachedDataSource 测试
# ---------------------------------------------------------------------------


class _FakeDataSource:
    """测试用 DataSource 桩，记录 fetch_bars 调用次数。"""

    def __init__(self, bars: BarArray) -> None:
        self._bars = bars
        self.fetch_count = 0
        self.list_symbols_count = 0
        self.fetch_corporate_actions_count = 0

    def fetch_bars(self, symbol, timeframe, start, end) -> BarArray:
        self.fetch_count += 1
        return self._bars

    def list_symbols(self, market) -> list[str]:
        self.list_symbols_count += 1
        return ["BTC", "ETH"]

    def fetch_corporate_actions(self, symbol, start, end) -> list:
        self.fetch_corporate_actions_count += 1
        return []


class TestCachedDataSource:
    """P1: CachedDataSource 装饰器集成 DataCache 到 DataSource Protocol。"""

    def test_cache_hit_avoids_inner_fetch(self):
        """P1: 缓存命中时不调用 inner.fetch_bars。"""
        bars = _make_bars()
        inner = _FakeDataSource(bars)
        cache = DataCache()
        cached = CachedDataSource(inner, cache, ttl=timedelta(hours=1))

        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, tzinfo=timezone.utc)

        # 第一次：缓存未命中，调用 inner
        result1 = cached.fetch_bars("BTC", Timeframe.H1, start, end)
        assert inner.fetch_count == 1
        assert result1[0].open == 100

        # 第二次：缓存命中，不调用 inner
        result2 = cached.fetch_bars("BTC", Timeframe.H1, start, end)
        assert inner.fetch_count == 1  # 仍未增加
        assert result2[0].open == 100

    def test_cache_miss_different_key(self):
        """P1: 不同参数（symbol）应缓存未命中，调用 inner。"""
        bars = _make_bars()
        inner = _FakeDataSource(bars)
        cache = DataCache()
        cached = CachedDataSource(inner, cache, ttl=timedelta(hours=1))

        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, tzinfo=timezone.utc)

        cached.fetch_bars("BTC", Timeframe.H1, start, end)
        cached.fetch_bars("ETH", Timeframe.H1, start, end)
        assert inner.fetch_count == 2  # 不同 symbol 各拉取一次

    def test_list_symbols_delegated(self):
        """P1: list_symbols 直接委托 inner，不缓存。"""
        bars = _make_bars()
        inner = _FakeDataSource(bars)
        cache = DataCache()
        cached = CachedDataSource(inner, cache)

        result = cached.list_symbols(Market.CRYPTO)
        assert result == ["BTC", "ETH"]
        assert inner.list_symbols_count == 1

    def test_fetch_corporate_actions_delegated(self):
        """P1: fetch_corporate_actions 直接委托 inner，不缓存。"""
        bars = _make_bars()
        inner = _FakeDataSource(bars)
        cache = DataCache()
        cached = CachedDataSource(inner, cache)

        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, tzinfo=timezone.utc)
        result = cached.fetch_corporate_actions("BTC", start, end)
        assert result == []
        assert inner.fetch_corporate_actions_count == 1

    def test_implements_datasource_protocol(self):
        """P1: CachedDataSource 应满足 DataSource Protocol（结构子类型）。"""
        from kline_analysis.marketdata.source import DataSource

        bars = _make_bars()
        inner = _FakeDataSource(bars)
        cache = DataCache()
        cached = CachedDataSource(inner, cache)
        # runtime_checkable Protocol 用 isinstance 检查
        assert isinstance(cached, DataSource)

    def test_ttl_expiry_triggers_refetch(self):
        """P1: TTL 过期后应重新拉取。"""
        bars = _make_bars()
        inner = _FakeDataSource(bars)
        cache = DataCache()
        # TTL 为负数，立即过期
        cached = CachedDataSource(inner, cache, ttl=timedelta(seconds=-1))

        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, tzinfo=timezone.utc)

        cached.fetch_bars("BTC", Timeframe.H1, start, end)
        cached.fetch_bars("BTC", Timeframe.H1, start, end)
        # TTL 过期导致两次都调用 inner
        assert inner.fetch_count == 2
