"""BarValidator 测试。"""

from __future__ import annotations

import math
from datetime import UTC, datetime

import pytest

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market
from kline_analysis.marketdata.validator import BarValidator


def _bars_from(bars: list[Bar]) -> BarArray:
    return BarArray.from_bars(bars)


class TestEmpty:
    def test_empty_valid(self):
        v = BarValidator()
        result = v.validate(BarArray.from_bars([]), MarketProfile.for_market(Market.CRYPTO))
        assert result.valid is True


class TestOHLCLogic:
    def test_high_less_than_low_rejected_by_bar_post_init(self):
        """Bar.__post_init__ 在构造时即拒绝 high < low。"""
        import pytest

        from kline_analysis.exceptions import DataValidationError

        with pytest.raises(DataValidationError, match="high.*low"):
            Bar(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=100,
                high=90,
                low=110,
                close=100,
                volume=10,
            )

    def test_high_less_than_open(self):
        v = BarValidator()
        bars = [
            Bar(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=100,
                high=99,
                low=95,
                close=97,
                volume=10,
            )
        ]
        result = v.validate(_bars_from(bars), MarketProfile.for_market(Market.CRYPTO))
        assert result.valid is False

    def test_valid_ohlc(self):
        v = BarValidator()
        bars = [
            Bar(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=100,
                high=105,
                low=95,
                close=102,
                volume=10,
            )
        ]
        result = v.validate(_bars_from(bars), MarketProfile.for_market(Market.CRYPTO))
        assert result.valid is True


class TestNaN:
    """NaN 检测测试。

    P0-1 后 Bar 构造时即拒绝 NaN/Inf（见 test_models.py::TestBarValidation），
    BarValidator 不再可能收到含 NaN 的 Bar。此处保留类占位以文档化此变更，
    并保留回归测试结构（改用其他类型的首错误验证"不被掩盖"特性）。
    """

    def test_nan_price_rejected_at_construction(self):
        """P0-1: NaN 应在 Bar 构造时被拒绝，BarValidator 无需再检测。"""
        from kline_analysis.exceptions import DataValidationError

        with pytest.raises(DataValidationError, match="NaN|Inf"):
            Bar(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=math.nan,
                high=105,
                low=95,
                close=102,
                volume=10,
            )

    def test_first_bar_error_does_not_mask_later_errors(self):
        """第一个 bar 的错误不应跳过后续 bar 的校验(回归测试)。

        P0-1 后 NaN 在构造时拦截，改用时间戳重复作为首错误验证"不被掩盖"特性。
        """
        v = BarValidator()
        ts1 = datetime(2026, 1, 1, tzinfo=UTC)
        ts2 = datetime(2026, 1, 1, 1, tzinfo=UTC)
        bars = [
            # bar[0] 时间戳重复,应报错
            Bar(timestamp=ts1, open=100, high=105, low=95, close=102, volume=10),
            # bar[1] 时间戳重复 + 跳空,应报错(不被 bar[0] 掩盖)
            Bar(timestamp=ts1, open=200, high=205, low=195, close=202, volume=10),
            # bar[2] 正常但时间戳倒退,应报错
            Bar(timestamp=ts2, open=100, high=105, low=95, close=102, volume=10),
            Bar(timestamp=ts1, open=102, high=107, low=97, close=104, volume=12),
        ]
        result = v.validate(_bars_from(bars), MarketProfile.for_market(Market.CRYPTO))
        assert result.valid is False
        # 应同时检测到多个时间戳错误
        assert any("duplicate" in e or "monotonic" in e for e in result.errors)


class TestTimestamp:
    def test_duplicate_timestamp(self):
        v = BarValidator()
        ts = datetime(2026, 1, 1, tzinfo=UTC)
        bars = [
            Bar(timestamp=ts, open=100, high=105, low=95, close=102, volume=10),
            Bar(timestamp=ts, open=102, high=107, low=97, close=104, volume=12),
        ]
        result = v.validate(_bars_from(bars), MarketProfile.for_market(Market.CRYPTO))
        assert result.valid is False
        assert any("duplicate" in e for e in result.errors)

    def test_non_monotonic(self):
        v = BarValidator()
        bars = [
            Bar(
                timestamp=datetime(2026, 1, 2, tzinfo=UTC),
                open=100,
                high=105,
                low=95,
                close=102,
                volume=10,
            ),
            Bar(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=102,
                high=107,
                low=97,
                close=104,
                volume=12,
            ),
        ]
        result = v.validate(_bars_from(bars), MarketProfile.for_market(Market.CRYPTO))
        assert result.valid is False
        assert any("monotonic" in e for e in result.errors)


class TestGap:
    def test_abnormal_gap_warning(self):
        v = BarValidator()
        bars = [
            Bar(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=100,
                high=105,
                low=95,
                close=100,
                volume=10,
            ),
            Bar(
                timestamp=datetime(2026, 1, 1, 1, tzinfo=UTC),
                open=200,
                high=205,
                low=195,
                close=202,
                volume=10,
            ),
        ]
        result = v.validate(_bars_from(bars), MarketProfile.for_market(Market.CRYPTO))
        # 跳空 100% 远超阈值，应有 warning
        assert len(result.warnings) > 0


class TestTradingHours:
    def test_non_trading_hours_warning(self):
        v = BarValidator()
        # CN 市场，UTC 04:30 = 北京时间 12:30（午休）
        bars = [
            Bar(
                timestamp=datetime(2026, 1, 5, 4, 30, tzinfo=UTC),
                open=100,
                high=105,
                low=95,
                close=102,
                volume=10,
            )
        ]
        result = v.validate(_bars_from(bars), MarketProfile.for_market(Market.CN))
        assert any("trading hours" in w for w in result.warnings)
