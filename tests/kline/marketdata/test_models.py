"""Bar / Timeframe / Market 等基础模型测试。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, time

import pytest

from kline_analysis.exceptions import DataValidationError
from kline_analysis.marketdata.models import (
    Bar,
    GapDensity,
    Market,
    Timeframe,
    TimeRange,
    VolumeQuality,
)


class TestTimeframe:
    def test_values(self):
        assert Timeframe.M5 == "5m"
        assert Timeframe.H1 == "1h"
        assert Timeframe.D1 == "1d"
        assert Timeframe.W1 == "1w"
        assert Timeframe.MN == "1M"

    def test_all_timeframes(self):
        assert len(list(Timeframe)) == 7


class TestMarket:
    def test_values(self):
        assert Market.CN == "CN"
        assert Market.CRYPTO == "CRYPTO"

    def test_all_markets(self):
        assert len(list(Market)) == 6


class TestEnums:
    def test_volume_quality(self):
        assert VolumeQuality.RELIABLE == "reliable"
        assert VolumeQuality.NOISY == "noisy"

    def test_gap_density(self):
        assert GapDensity.NONE == "none"
        assert GapDensity.HIGH == "high"


class TestBar:
    def test_frozen(self):
        bar = Bar(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
        )
        with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
            bar.open = 200  # type: ignore[misc]

    def test_defaults(self):
        bar = Bar(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
        )
        assert bar.amount is None
        assert bar.symbol == ""
        assert bar.timeframe == Timeframe.H1

    def test_with_all_fields(self):
        bar = Bar(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
            amount=50000,
            symbol="BTC/USDT",
            timeframe=Timeframe.H4,
        )
        assert bar.amount == 50000
        assert bar.symbol == "BTC/USDT"
        assert bar.timeframe == Timeframe.H4


class TestTimeRange:
    def test_frozen(self):
        tr = TimeRange(start=time(9, 30), end=time(11, 30))
        assert tr.start == time(9, 30)
        assert tr.end == time(11, 30)


class TestBarValidation:
    """Bar 构造时校验逻辑测试（P0-1: NaN/Inf 防护）。"""

    def _base_kwargs(self):
        return dict(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100.0,
            high=105.0,
            low=95.0,
            close=102.0,
            volume=1000.0,
        )

    def test_high_lt_low_rejected(self):
        """high < low 应抛 DataValidationError。"""
        kw = self._base_kwargs()
        kw["high"], kw["low"] = 95.0, 105.0
        with pytest.raises(DataValidationError, match="high.*low"):
            Bar(**kw)

    def test_negative_price_rejected(self):
        """负价格应抛 DataValidationError。"""
        kw = self._base_kwargs()
        kw["open"] = -1.0
        with pytest.raises(DataValidationError, match="negative"):
            Bar(**kw)

    def test_negative_volume_rejected(self):
        """负成交量应抛 DataValidationError。"""
        kw = self._base_kwargs()
        kw["volume"] = -100.0
        with pytest.raises(DataValidationError, match="volume"):
            Bar(**kw)

    # ---- NaN/Inf 校验（P0-1 新增） ----

    @pytest.mark.parametrize("field", ["open", "high", "low", "close", "volume"])
    def test_nan_price_rejected(self, field):
        """NaN 价格/成交量应被拒绝，避免污染指标链路。"""
        kw = self._base_kwargs()
        kw[field] = float("nan")
        with pytest.raises(DataValidationError, match="NaN|Inf"):
            Bar(**kw)

    @pytest.mark.parametrize("field", ["open", "high", "low", "close", "volume"])
    def test_inf_price_rejected(self, field):
        """Inf 价格/成交量应被拒绝。"""
        kw = self._base_kwargs()
        kw[field] = float("inf")
        with pytest.raises(DataValidationError, match="NaN|Inf"):
            Bar(**kw)

    @pytest.mark.parametrize("field", ["open", "high", "low", "close", "volume"])
    def test_neg_inf_rejected(self, field):
        """-Inf 价格/成交量应被拒绝。"""
        kw = self._base_kwargs()
        kw[field] = float("-inf")
        with pytest.raises(DataValidationError, match="NaN|Inf"):
            Bar(**kw)

    def test_zero_volume_accepted(self):
        """volume=0.0 是合法值（零成交），不应被拒绝。"""
        kw = self._base_kwargs()
        kw["volume"] = 0.0
        bar = Bar(**kw)
        assert bar.volume == 0.0

    def test_zero_price_accepted(self):
        """价格为 0 是合法边界（除权场景），不应被拒绝。"""
        kw = self._base_kwargs()
        kw.update(open=0.0, high=0.0, low=0.0, close=0.0)
        bar = Bar(**kw)
        assert bar.close == 0.0

    def test_none_amount_accepted(self):
        """amount=None 合法（未知成交额），不应触发 NaN 校验。"""
        kw = self._base_kwargs()
        kw["amount"] = None
        bar = Bar(**kw)
        assert bar.amount is None

    def test_nan_amount_rejected(self):
        """amount=NaN 应被拒绝（None 合法但 NaN 非法）。"""
        kw = self._base_kwargs()
        kw["amount"] = float("nan")
        with pytest.raises(DataValidationError, match="NaN|Inf"):
            Bar(**kw)

    def test_inf_amount_rejected(self):
        """amount=Inf 应被拒绝。"""
        kw = self._base_kwargs()
        kw["amount"] = float("inf")
        with pytest.raises(DataValidationError, match="NaN|Inf"):
            Bar(**kw)


class TestBarIsClosed:
    """P0-3: Bar.is_closed 字段测试（K 线闭合状态校验）。

    look-ahead 防护：未收盘 K 线含未来数据（收盘价随行情变化），
    run_incremental 必须拒绝未收盘 K 线。
    """

    def test_default_is_closed_true(self):
        """不传 is_closed 时默认 True（向后兼容历史数据/缓存）。"""
        bar = Bar(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
        )
        assert bar.is_closed is True

    def test_explicit_is_closed_true(self):
        """显式传 is_closed=True。"""
        bar = Bar(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
            is_closed=True,
        )
        assert bar.is_closed is True

    def test_explicit_is_closed_false(self):
        """显式传 is_closed=False（实时未收盘 K 线）。"""
        bar = Bar(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
            is_closed=False,
        )
        assert bar.is_closed is False

    def test_is_closed_frozen(self):
        """is_closed 字段不可变（frozen dataclass）。"""
        bar = Bar(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
            is_closed=False,
        )
        with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
            bar.is_closed = True  # type: ignore[misc]
