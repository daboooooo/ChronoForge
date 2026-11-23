"""signals 模块测试公共夹具。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.models import Pattern, PatternDirection


@pytest.fixture
def sample_bars() -> BarArray:
    """30 根合成 K 线（用于突破确认等测试）。"""
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100.0 + i,
            high=102.0 + i,
            low=98.0 + i,
            close=101.0 + i,
            volume=1000.0 + i * 10,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(30)
    ]
    return BarArray.from_bars(bars)


@pytest.fixture
def crypto_profile() -> MarketProfile:
    return MarketProfile.for_market(Market.CRYPTO)


@pytest.fixture
def top_pattern() -> Pattern:
    """头肩顶形态样本（end_index=20，direction=SHORT）。"""
    return Pattern(
        type="head_shoulder_top",
        k=0.0,
        b=110.0,  # 颈线 110
        start_index=5,
        start_timestamp=5.0,
        end_index=20,
        end_timestamp=20.0,
        segments_count=3,
        volatility=0.15,
        sub_scores={"symmetry": 0.8, "volume": 0.7, "breakout": 0.6},
        total_score=0.72,
        extra_data={"neckline_rate": 110.0},
        direction=PatternDirection.SHORT,
        order=5,
        has_tentative_points=False,
    )


@pytest.fixture
def bottom_pattern() -> Pattern:
    """双底形态样本（direction=LONG）。"""
    return Pattern(
        type="double_bottom",
        k=0.0,
        b=90.0,  # 颈线 90
        start_index=5,
        start_timestamp=5.0,
        end_index=20,
        end_timestamp=20.0,
        segments_count=2,
        volatility=0.12,
        sub_scores={"symmetry": 0.75, "volume": 0.65, "breakout": 0.55},
        total_score=0.65,
        extra_data={"neckline_rate": 90.0},
        direction=PatternDirection.LONG,
        order=5,
        has_tentative_points=False,
    )
