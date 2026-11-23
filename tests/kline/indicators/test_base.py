"""IndicatorRegistry / IndicatorBundle 测试。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import numpy as np
import pytest

from kline_analysis.exceptions import ConfigError
from kline_analysis.indicators.atr import ATR
from kline_analysis.indicators.base import (
    IndicatorBundle,
    IndicatorRegistry,
    IndicatorResult,
)


class TestIndicatorResult:
    def test_frozen(self):
        r = IndicatorResult(values=np.array([1, 2, 3]))
        with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
            r.values = np.array([4, 5])  # type: ignore[misc]

    def test_default_metadata(self):
        r = IndicatorResult(values=np.array([1, 2, 3]))
        assert r.metadata == {}


class TestIndicatorRegistry:
    def test_register_and_get(self):
        reg = IndicatorRegistry()
        reg.register("atr", ATR)
        ind = reg.get("atr", period=14)
        assert isinstance(ind, ATR)
        assert ind.period == 14

    def test_duplicate_register(self):
        reg = IndicatorRegistry()
        reg.register("atr", ATR)
        with pytest.raises(ConfigError):
            reg.register("atr", ATR)

    def test_get_unregistered(self):
        reg = IndicatorRegistry()
        with pytest.raises(ConfigError):
            reg.get("nonexistent")

    def test_list_indicators(self):
        reg = IndicatorRegistry()
        reg.register("atr", ATR)
        assert "atr" in reg.list_indicators()


class TestIndicatorBundle:
    def test_construction(self):
        arr = np.array([1, 2, 3])
        bundle = IndicatorBundle(
            atr_14_raw=arr,
            atr_14=arr * 1.2,
            ema_144=arr,
            ema_169=arr,
            vegas=None,  # type: ignore[arg-type]
        )
        assert bundle.atr_14_raw is not None
        assert bundle.vegas is None
