"""Task 14: 蜡烛形态识别器测试。

覆盖 8 种蜡烛形态：暴涨/暴跌、锤子筑底/敲头、多头/空头吞没、启明星/流星上吊。
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from kline_analysis.indicators.atr import ATR
from kline_analysis.indicators.base import IndicatorBundle
from kline_analysis.indicators.ema import EMA
from kline_analysis.indicators.vegas import VegasChannel
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.candle import CandleRecognizer
from kline_analysis.patterns.models import PatternDirection


@pytest.fixture
def crypto_profile() -> MarketProfile:
    return MarketProfile.for_market(Market.CRYPTO)


@pytest.fixture
def cn_profile() -> MarketProfile:
    return MarketProfile.for_market(Market.CN)


def _make_bars(
    bars_data: list[tuple[float, float, float, float, float]],
    *,
    base_ts: datetime | None = None,
) -> list[Bar]:
    """从 (open, high, low, close, volume) 列表构造 K 线。"""
    if base_ts is None:
        base_ts = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    return [
        Bar(
            timestamp=base_ts + timedelta(hours=i),
            open=d[0],
            high=d[1],
            low=d[2],
            close=d[3],
            volume=d[4],
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i, d in enumerate(bars_data)
    ]


def _build_indicators(bars: list[Bar]) -> IndicatorBundle:
    ba = BarArray.from_bars(bars)
    atr_raw = ATR(period=14).compute(ba).values
    atr_14 = atr_raw * 1.2
    ema_144 = EMA(period=144).compute(ba).values
    ema_169 = EMA(period=169).compute(ba).values
    vegas = VegasChannel().compute(ba)
    vegas_result = vegas.metadata["result"]
    return IndicatorBundle(
        atr_14_raw=atr_raw,
        atr_14=atr_14,
        ema_144=ema_144,
        ema_169=ema_169,
        vegas=vegas_result,
    )


def _pad_front(bars_data: list[tuple], n: int = 20) -> list[Bar]:
    """在数据前补 n 根平坦 K 线，确保 ATR 有足够数据。

    接受 (open, high, low, close, volume) 元组列表，返回 Bar 列表。
    平坦 K 线 range=0.4（high=100.2, low=99.8），确保 ATR 较低。
    """
    bars = _make_bars(bars_data)
    if not bars:
        return bars
    base_ts = bars[0].timestamp - timedelta(hours=n)
    pad = [
        Bar(
            timestamp=base_ts + timedelta(hours=i),
            open=100.0,
            high=100.2,
            low=99.8,
            close=100.0,
            volume=1000.0,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(n)
    ]
    return pad + bars


def test_big_rise_detected(crypto_profile: MarketProfile) -> None:
    """暴涨：Last1 is_big_bang ∧ is_big_body ∧ is_rise。"""
    # 构造 20 根平坦 K 线 + 1 根暴涨大阳线
    # range=30 > ATR×3 ≈ 18，body/range=0.817 > 0.8
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 19 + [(100.0, 125.0, 95.0, 124.5, 5000.0)],
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    assert patterns
    assert any("暴涨" in p.type for p in patterns)
    p = next(pat for pat in patterns if "暴涨" in pat.type)
    assert p.direction == PatternDirection.LONG


def test_big_fall_detected(crypto_profile: MarketProfile) -> None:
    """暴跌：Last1 is_big_bang ∧ is_big_body ∧ 下跌。"""
    # range=30 > ATR×3，body/range=0.817 > 0.8
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 19 + [(100.0, 105.0, 75.0, 75.5, 5000.0)],
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    assert patterns
    assert any("暴跌" in p.type for p in patterns)
    p = next(pat for pat in patterns if "暴跌" in pat.type)
    assert p.direction == PatternDirection.SHORT


def test_bullish_engulfing_detected(crypto_profile: MarketProfile) -> None:
    """多头吞没：Last2 大阴线，Last1 大阳线且 close > Last2.high。"""
    # Last2: 大阴线（open=105, close=95, high=105）
    # Last1: 大阳线（open=94, close=106 > Last2.high=105）
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 18
        + [(105.0, 105.0, 94.0, 95.0, 2000.0)]  # Last2
        + [(94.0, 107.0, 93.0, 106.0, 3000.0)],  # Last1
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    types = [p.type for p in patterns]
    assert "多头吞没" in types, f"expected 多头吞没 in {types}"


def test_bearish_engulfing_detected(crypto_profile: MarketProfile) -> None:
    """空头吞没：Last2 大阳线，Last1 大阴线且 close < Last2.low。"""
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 18
        + [(95.0, 107.0, 94.0, 106.0, 2000.0)]  # Last2: low=94
        + [(106.0, 107.0, 93.0, 93.5, 3000.0)],  # Last1: close=93.5 < 94
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    types = [p.type for p in patterns]
    assert "空头吞没" in types, f"expected 空头吞没 in {types}"


def test_hammer_bottom_detected(crypto_profile: MarketProfile) -> None:
    """锤子筑底：Last2 大阴线，Last1 小实体或下影线。"""
    # Last1: 小实体 + 长下影线
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 18
        + [(105.0, 106.0, 94.0, 95.0, 2000.0)]  # Last2 大阴线
        + [(95.0, 96.0, 88.0, 95.5, 1500.0)],  # Last1 小实体+长下影线
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    types = [p.type for p in patterns]
    assert "锤子筑底" in types, f"expected 锤子筑底 in {types}"


def test_hanging_man_detected(crypto_profile: MarketProfile) -> None:
    """锤子敲头：Last2 大阳线，Last1 小实体或上影线。"""
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 18
        + [(95.0, 106.0, 94.0, 105.0, 2000.0)]  # Last2 大阳线
        + [(105.0, 112.0, 104.5, 105.5, 1500.0)],  # Last1 小实体+长上影线
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    types = [p.type for p in patterns]
    assert "锤子敲头" in types, f"expected 锤子敲头 in {types}"


def test_morning_star_detected(crypto_profile: MarketProfile) -> None:
    """启明星：Last3 大阴线，Last2 小实体/影线，Last1 大阳线。"""
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 17
        + [(105.0, 106.0, 94.0, 95.0, 2000.0)]  # Last3 大阴线
        + [(95.0, 97.0, 93.0, 95.2, 800.0)]  # Last2 小实体（body/range=0.2/4=0.05<0.20）
        + [(95.0, 106.0, 94.0, 105.0, 3000.0)],  # Last1 大阳线
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    types = [p.type for p in patterns]
    assert "启明星" in types, f"expected 启明星 in {types}"


def test_evening_star_detected(crypto_profile: MarketProfile) -> None:
    """流星上吊：Last3 大阳线，Last2 小实体/影线，Last1 大阴线。"""
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 17
        + [(95.0, 106.0, 94.0, 105.0, 2000.0)]  # Last3 大阳线
        + [(105.0, 107.0, 103.0, 105.2, 800.0)]  # Last2 小实体（body/range=0.2/4=0.05<0.20）
        + [(105.0, 106.0, 94.0, 95.0, 3000.0)],  # Last1 大阴线
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    types = [p.type for p in patterns]
    assert "流星上吊" in types, f"expected 流星上吊 in {types}"


def test_candle_scores_in_unit_interval(crypto_profile: MarketProfile) -> None:
    """所有评分在 [0, 1] 区间。"""
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 19 + [(100.0, 125.0, 95.0, 124.5, 5000.0)],
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    assert patterns
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0
        for v in p.sub_scores.values():
            assert 0.0 <= v <= 1.0


def test_no_pattern_in_flat_market(crypto_profile: MarketProfile) -> None:
    """平坦市场不应识别出蜡烛形态。"""
    bars = _pad_front(
        [(100.0, 101.0, 99.0, 100.0, 1000.0)] * 20,
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    assert patterns == []


def test_volume_confidence_low_for_noisy_market(crypto_profile: MarketProfile) -> None:
    """CRYPTO 市场 volume_quality=NOISY，量能置信度标注为 low。"""
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 19 + [(100.0, 125.0, 95.0, 124.5, 5000.0)],
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, crypto_profile)
    assert patterns
    for p in patterns:
        assert p.extra_data["volume_confidence"] == "low"


def test_volume_confidence_normal_for_reliable_market(cn_profile: MarketProfile) -> None:
    """CN 市场 volume_quality=RELIABLE，量能置信度标注为 normal。"""
    bars = _pad_front(
        [(100.0, 102.0, 98.0, 100.0, 1000.0)] * 19 + [(100.0, 125.0, 95.0, 124.5, 5000.0)],
        n=20,
    )
    ba = BarArray.from_bars(bars)
    indicators = _build_indicators(bars)
    rec = CandleRecognizer(is_contain_applied=False)
    patterns = rec.recognize(ba, indicators, cn_profile)
    assert patterns
    for p in patterns:
        assert p.extra_data["volume_confidence"] == "normal"


def test_inclusion_processing() -> None:
    """去包含模式：被包含的 K 线应被剔除。"""
    rec = CandleRecognizer(is_contain_applied=True)
    bars = _make_bars(
        [
            (100.0, 110.0, 90.0, 100.0, 1000.0),  # 大范围
            (99.0, 101.0, 98.0, 100.0, 1000.0),  # 被包含
            (100.0, 105.0, 95.0, 103.0, 1000.0),  # 不被包含
        ]
    )
    result, last_idx = rec._get_recent_bars(BarArray.from_bars(bars))
    # 第二根被第一根包含，应被剔除
    assert len(result) == 2
    assert result[0].high == 110.0
    assert result[1].high == 105.0
    # last_idx 应为最后一根在 merged_bars 中的原始索引（2）
    assert last_idx == 2


# ---------------------------------------------------------------------------
# Warmup 阶段 ATR NaN 跳过测试
# ---------------------------------------------------------------------------


class TestATRNanSkip:
    """CandleRecognizer warmup 跳过逻辑测试。

    依据 patterns/candle.py:111：ATR 为 NaN（warmup 期）或非正时，
    蜡烛形态识别直接返回空列表，避免在指标未就绪时产生伪形态。
    """

    def test_atr_nan_returns_empty(self, crypto_profile: MarketProfile) -> None:
        """ATR 为 NaN（warmup 期）时不产出任何蜡烛形态。"""
        import numpy as np

        # 构造 3 根暴涨 K 线（正常情况下应识别为 big_rise）
        bars = _make_bars(
            [
                (100.0, 102.0, 99.0, 101.0, 1000.0),
                (101.0, 103.0, 100.0, 102.0, 1000.0),
                (102.0, 110.0, 101.0, 109.0, 2000.0),  # 暴涨
            ]
        )
        ba = BarArray.from_bars(bars)
        # 构造 ATR 全为 NaN 的指标包（模拟 warmup 期）
        n = len(bars)
        bundle = IndicatorBundle(
            atr_14_raw=np.full(n, np.nan),
            atr_14=np.full(n, np.nan),
            ema_144=np.full(n, np.nan),
            ema_169=np.full(n, np.nan),
            vegas=None,
        )
        rec = CandleRecognizer()
        patterns = rec.recognize(ba, bundle, crypto_profile)
        assert patterns == [], "ATR 为 NaN 时不应产出任何蜡烛形态"

    def test_atr_zero_returns_empty(self, crypto_profile: MarketProfile) -> None:
        """ATR 为 0（非正）时不产出任何蜡烛形态。"""
        import numpy as np

        bars = _make_bars(
            [
                (100.0, 102.0, 99.0, 101.0, 1000.0),
                (101.0, 103.0, 100.0, 102.0, 1000.0),
                (102.0, 110.0, 101.0, 109.0, 2000.0),
            ]
        )
        ba = BarArray.from_bars(bars)
        n = len(bars)
        bundle = IndicatorBundle(
            atr_14_raw=np.full(n, 0.0),
            atr_14=np.full(n, 0.0),
            ema_144=np.full(n, 100.0),
            ema_169=np.full(n, 100.0),
            vegas=None,
        )
        rec = CandleRecognizer()
        patterns = rec.recognize(ba, bundle, crypto_profile)
        assert patterns == [], "ATR 为 0 时不应产出任何蜡烛形态"

    def test_atr_negative_returns_empty(self, crypto_profile: MarketProfile) -> None:
        """ATR 为负数（异常）时不产出任何蜡烛形态。"""
        import numpy as np

        bars = _make_bars(
            [
                (100.0, 102.0, 99.0, 101.0, 1000.0),
                (101.0, 103.0, 100.0, 102.0, 1000.0),
                (102.0, 110.0, 101.0, 109.0, 2000.0),
            ]
        )
        ba = BarArray.from_bars(bars)
        n = len(bars)
        bundle = IndicatorBundle(
            atr_14_raw=np.full(n, -1.0),
            atr_14=np.full(n, -1.0),
            ema_144=np.full(n, 100.0),
            ema_169=np.full(n, 100.0),
            vegas=None,
        )
        rec = CandleRecognizer()
        patterns = rec.recognize(ba, bundle, crypto_profile)
        assert patterns == [], "ATR 为负数时不应产出任何蜡烛形态"
