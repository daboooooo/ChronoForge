"""v3 patterns 测试共享 fixtures。"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from kline_analysis.indicators.atr import ATR
from kline_analysis.indicators.base import IndicatorBundle
from kline_analysis.indicators.ema import EMA
from kline_analysis.indicators.vegas import VegasChannel
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.context import PatternConfig, RecognitionContext
from kline_analysis.structure.envelope import EnvelopeFitter
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.segment import SegmentBuilder


@pytest.fixture
def make_bar_seq() -> Callable[..., list[Bar]]:
    """构造 K 线序列的工厂。"""

    def _make(
        closes: list[float],
        *,
        base_price: float = 100.0,
        amplitude: float = 5.0,
        symbol: str = "TEST",
        timeframe: Timeframe = Timeframe.H1,
        base_ts: datetime | None = None,
    ) -> list[Bar]:
        if base_ts is None:
            base_ts = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        bars: list[Bar] = []
        for i, c in enumerate(closes):
            ts = base_ts + timedelta(hours=i)
            high = max(c, base_price) + amplitude
            low = min(c, base_price) - amplitude
            bars.append(
                Bar(
                    timestamp=ts,
                    open=closes[i - 1] if i > 0 else c,
                    high=high,
                    low=low,
                    close=c,
                    volume=1000.0 + i,
                    symbol=symbol,
                    timeframe=timeframe,
                )
            )
        return bars

    return _make


@pytest.fixture
def build_ctx(make_bar_seq) -> Callable[..., RecognitionContext]:
    """构造 RecognitionContext 的工厂。"""

    def _build(
        bars: list[Bar] | None = None,
        closes: list[float] | None = None,
        *,
        is_realtime: bool = False,
        order: int = 5,
    ) -> RecognitionContext:
        if bars is None:
            assert closes is not None
            bars = make_bar_seq(closes)
        ba = BarArray.from_bars(bars)
        # indicators
        atr_raw = ATR(period=14).compute(ba).values
        atr_14 = atr_raw * 1.2
        ema_144 = EMA(period=144).compute(ba).values
        ema_169 = EMA(period=169).compute(ba).values
        vegas = VegasChannel().compute(ba)
        # 用 metadata 中的 vegas 结果取值
        vegas_result = vegas.metadata["result"]
        bundle = IndicatorBundle(
            atr_14_raw=atr_raw,
            atr_14=atr_14,
            ema_144=ema_144,
            ema_169=ema_169,
            vegas=vegas_result,
        )
        # structure
        scanner = ZigZagScanner(is_realtime=is_realtime)
        points = scanner.scan(ba, order=order)
        segments = SegmentBuilder().build(points, ba)
        envelopes = EnvelopeFitter().fit(points, min_points=3)
        config = PatternConfig.realtime() if is_realtime else PatternConfig.historical()
        profile = MarketProfile.for_market(Market.CRYPTO)
        return RecognitionContext(
            bars=ba,
            reversal_points=points,
            segments=segments,
            envelopes=envelopes,
            indicators=bundle,
            config=config,
            market_profile=profile,
            max_index=len(ba) - 1,
        )

    return _build


@pytest.fixture
def crypto_profile() -> MarketProfile:
    return MarketProfile.for_market(Market.CRYPTO)


def _np_close(a: np.ndarray, b: np.ndarray, tol: float = 1e-6) -> bool:
    a_clean = np.where(np.isnan(a), 0.0, a)
    b_clean = np.where(np.isnan(b), 0.0, b)
    return bool(np.allclose(a_clean, b_clean, atol=tol))
