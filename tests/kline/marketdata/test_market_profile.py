"""MarketProfile 与 6 市场预设测试。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone

from kline_analysis.marketdata.market_profile import MARKET_PROFILES, MarketProfile
from kline_analysis.marketdata.models import GapDensity, Market, VolumeQuality


class TestMarketProfiles:
    def test_all_markets_present(self):
        for m in Market:
            assert m in MARKET_PROFILES

    def test_for_market(self):
        p = MarketProfile.for_market(Market.CRYPTO)
        assert p.market == Market.CRYPTO

    def test_for_market_returns_independent_copy(self):
        """for_market 每次返回独立副本，避免全局单例身份依赖。"""
        p1 = MarketProfile.for_market(Market.CN)
        p2 = MarketProfile.for_market(Market.CN)
        # 字段值相等
        assert p1 == p2
        # 但身份不同（不是同一个对象引用）
        assert p1 is not p2
        # 与全局单例也不是同一个对象
        assert p1 is not MARKET_PROFILES[Market.CN]

    def test_crypto_profile(self):
        p = MARKET_PROFILES[Market.CRYPTO]
        assert p.timezone == "UTC"
        assert p.t_plus_1 is False
        assert p.price_limit_pct is None
        assert p.requires_adjustment is False
        assert p.volume_quality == VolumeQuality.NOISY
        assert p.gap_density == GapDensity.NONE

    def test_cn_profile(self):
        p = MARKET_PROFILES[Market.CN]
        assert p.timezone == "Asia/Shanghai"
        assert p.t_plus_1 is True
        assert p.price_limit_pct == 0.10
        assert p.requires_adjustment is True
        assert p.volume_quality == VolumeQuality.RELIABLE


class TestIsTradingHours:
    def test_crypto_always_trading(self):
        p = MARKET_PROFILES[Market.CRYPTO]
        # 任意时刻都应返回 True
        for hour in range(24):
            ts = datetime(2026, 1, 5, hour, 0, tzinfo=timezone.utc)
            assert p.is_trading_hours(ts) is True

    def test_cn_trading_hours(self):
        p = MARKET_PROFILES[Market.CN]
        # 北京时间 10:00 = UTC 02:00（周一）
        ts = datetime(2026, 1, 5, 2, 0, tzinfo=timezone.utc)
        assert p.is_trading_hours(ts) is True

    def test_cn_non_trading_hours(self):
        p = MARKET_PROFILES[Market.CN]
        # 北京时间 12:30（午休）= UTC 04:30
        ts = datetime(2026, 1, 5, 4, 30, tzinfo=timezone.utc)
        assert p.is_trading_hours(ts) is False

    def test_fx_24h(self):
        p = MARKET_PROFILES[Market.FX]
        for hour in range(24):
            ts = datetime(2026, 1, 5, hour, 0, tzinfo=timezone.utc)
            assert p.is_trading_hours(ts) is True


class TestFrozen:
    def test_frozen(self):
        p = MARKET_PROFILES[Market.CN]
        # frozen dataclass 不可修改
        import pytest

        with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
            p.t_plus_1 = False  # type: ignore[misc]
