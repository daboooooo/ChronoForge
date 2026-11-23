"""Task 11: patterns/context.py 测试。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError

from kline_analysis.patterns.context import PatternConfig, RecognitionContext


def test_pattern_config_historical_defaults() -> None:
    cfg = PatternConfig.historical()
    assert cfg.is_realtime is False
    assert cfg.hs_max_time_span == 500
    assert cfg.hs_pole_order == 2
    # v3 改进版颈线/量能趋势已稳定，默认启用（legacy 仅作对比基线）
    assert cfg.is_legacy_neckline is False
    assert cfg.is_legacy_volume_trend is False


def test_pattern_config_realtime_defaults() -> None:
    cfg = PatternConfig.realtime()
    assert cfg.is_realtime is True
    assert cfg.hs_max_time_span == 200
    assert cfg.hs_pole_order == 3
    # 实时模式缩短窗口
    assert cfg.dt_max_time_span == 200
    assert cfg.dt_check_span == 200


def test_pattern_config_immutable() -> None:
    cfg = PatternConfig.historical()
    import pytest

    with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
        cfg.is_realtime = True  # type: ignore[misc]


def test_recognition_context_is_frozen(make_bar_seq, crypto_profile) -> None:
    """构造一个完整的 RecognitionContext 验证 frozen + 字段。"""
    from kline_analysis.indicators.atr import ATR
    from kline_analysis.indicators.base import IndicatorBundle
    from kline_analysis.indicators.ema import EMA
    from kline_analysis.indicators.vegas import VegasChannel
    from kline_analysis.marketdata.bar_array import BarArray
    from kline_analysis.structure.envelope import EnvelopeFitter
    from kline_analysis.structure.scanner import ZigZagScanner
    from kline_analysis.structure.segment import SegmentBuilder

    bars = make_bar_seq([100 + i for i in range(50)])
    ba = BarArray.from_bars(bars)
    atr_raw = ATR(period=14).compute(ba).values
    bundle = IndicatorBundle(
        atr_14_raw=atr_raw,
        atr_14=atr_raw * 1.2,
        ema_144=EMA(period=144).compute(ba).values,
        ema_169=EMA(period=169).compute(ba).values,
        vegas=VegasChannel().compute(ba).metadata["result"],
    )
    points = ZigZagScanner().scan(ba, order=5)
    segments = SegmentBuilder().build(points, ba)
    envelopes = EnvelopeFitter().fit(points, min_points=3)

    ctx = RecognitionContext(
        bars=ba,
        reversal_points=points,
        segments=segments,
        envelopes=envelopes,
        indicators=bundle,
        config=PatternConfig.historical(),
        market_profile=crypto_profile,
        max_index=len(ba) - 1,
    )
    assert ctx.max_index == 49
    assert len(ctx.reversal_points) == len(points)
    assert ctx.config.is_realtime is False
    import pytest

    with pytest.raises((AttributeError, FrozenInstanceError, TypeError)):
        ctx.max_index = 999  # type: ignore[misc]
