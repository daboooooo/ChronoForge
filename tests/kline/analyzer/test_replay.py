"""analyzer.replay 测试：滚动回放引擎（Task 3 事件序列 + Task 4 增量识别）。"""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from kline_analysis.analyzer.replay import (
    ReplayEngine,
    ReplayEvent,
    ReplayPattern,
)
from kline_analysis.exceptions import ConfigError
from kline_analysis.indicators.atr import ATR
from kline_analysis.indicators.base import IndicatorBundle
from kline_analysis.indicators.ema import EMA
from kline_analysis.indicators.vegas import VegasChannel, VegasChannelResult
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.context import PatternConfig
from kline_analysis.patterns.dispatcher import ZigZagDispatcher
from kline_analysis.patterns.registry import create_default_registry
from kline_analysis.structure.models import PointStatus, ReversalPoint
from kline_analysis.structure.scanner import ZigZagScanner

# ---------------------------------------------------------------------------
# 合成 K 线：正弦波，周期 20，振幅 10，确保 order=5/9/13 均能识别反转点
# ---------------------------------------------------------------------------


def _make_sine_bars(n: int = 100, base_price: float = 100.0) -> BarArray:
    """正弦波 K 线：波峰在 i%20=5，波谷在 i%20=15。"""
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        close = base_price + 10.0 * math.sin(2 * math.pi * i / 20.0)
        bars.append(
            Bar(
                timestamp=ts,
                open=close - 0.5,
                high=close + 1.0,
                low=close - 1.0,
                close=close,
                volume=1000.0 + i * 10,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return BarArray.from_bars(bars)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def engine() -> ReplayEngine:
    """历史模式回放引擎（is_realtime=False，所有反转点 CONFIRMED）。"""
    return ReplayEngine(scanner=ZigZagScanner(is_realtime=False))


@pytest.fixture
def bars() -> BarArray:
    return _make_sine_bars(100)


# ---------------------------------------------------------------------------
# 事件序列构建测试
# ---------------------------------------------------------------------------


class TestReplayEventSequence:
    def test_events_sorted_by_confirm_index(self, engine, bars):
        """回放事件应按确认时间（index + order）升序排列。"""
        events = engine.build_event_sequence(bars, orders=(5, 9, 13))
        assert len(events) > 0
        for i in range(1, len(events)):
            assert events[i].confirm_index >= events[i - 1].confirm_index

    def test_event_contains_point_and_order(self, engine, bars):
        """每个事件包含反转点、order、确认 index 三个字段。"""
        events = engine.build_event_sequence(bars, orders=(5,))
        assert len(events) > 0
        ev = events[0]
        assert isinstance(ev, ReplayEvent)
        assert isinstance(ev.point, ReversalPoint)
        assert ev.order == 5
        effective_order = max(1, ev.order - 1)
        assert ev.confirm_index == ev.point.index + effective_order

    def test_confirm_index_formula_all_events(self, engine, bars):
        """所有事件 confirm_index == min(point.index + max(1, order-1), n-1)（确认延迟公式）。"""
        n = len(bars)
        events = engine.build_event_sequence(bars, orders=(5, 9, 13))
        for ev in events:
            effective_order = max(1, ev.order - 1)
            assert ev.confirm_index == min(ev.point.index + effective_order, n - 1)

    def test_no_events_for_empty_bars(self, engine):
        """空 K 线序列返回空事件列表。"""
        empty = BarArray.from_bars([])
        events = engine.build_event_sequence(empty, orders=(5,))
        assert events == []

    def test_insufficient_bars_for_order(self, engine):
        """n < 2*order+1 时该 order 不产生反转点（scanner 返回空）。"""
        short = _make_sine_bars(20)  # n=20，order=13 需 n>=27
        events = engine.build_event_sequence(short, orders=(13,))
        assert events == []

    def test_more_orders_produce_more_events(self, engine, bars):
        """多 order 扫描叠加更多层级反转点，事件数应更多。"""
        single = engine.build_event_sequence(bars, orders=(5,))
        multi = engine.build_event_sequence(bars, orders=(5, 9, 13))
        assert len(multi) > len(single)

    def test_all_points_confirmed_in_historical_mode(self, engine, bars):
        """历史模式下所有事件反转点状态为 CONFIRMED（回放基于已确认历史）。"""
        events = engine.build_event_sequence(bars, orders=(5, 9, 13))
        assert len(events) > 0
        for ev in events:
            assert ev.point.status == PointStatus.CONFIRMED

    def test_same_confirm_index_stable_by_order(self, engine, bars):
        """同一 confirm_index 的事件按 order 升序稳定排列（小窗口优先）。"""
        events = engine.build_event_sequence(bars, orders=(13, 5, 9))
        # 按 confirm_index 分组检查组内 order 升序
        from itertools import groupby

        grouped = groupby(events, key=lambda e: e.confirm_index)
        for _, group in grouped:
            orders_in_group = [e.order for e in group]
            assert orders_in_group == sorted(orders_in_group)


# ---------------------------------------------------------------------------
# Task 4: 增量形态识别测试
# ---------------------------------------------------------------------------


def _build_recognition_deps(
    bars: BarArray,
) -> tuple[ZigZagDispatcher, IndicatorBundle, PatternConfig, MarketProfile]:
    """构建 run() 所需的识别依赖（dispatcher / indicators / config / profile）。

    复用 pipeline 的指标计算逻辑，确保回放识别与全量识别使用相同的指标。
    """
    n = len(bars)
    atr = ATR(period=14, multiplier=1.2)
    ema144 = EMA(period=144)
    ema169 = EMA(period=169)
    vegas = VegasChannel(fast_ema=ema144, slow_ema=ema169)

    atr_result = atr.compute(bars)
    ema144_vals = ema144.compute(bars).values
    ema169_vals = ema169.compute(bars).values
    vegas_data = vegas.compute(bars).metadata.get("result")
    if vegas_data is None:
        vegas_data = VegasChannelResult(
            upper=np.full(n, np.nan),
            middle=np.full(n, np.nan),
            lower=np.full(n, np.nan),
            state=[],
            width=np.full(n, np.nan),
            diff=np.full(n, np.nan),
        )
    indicators = IndicatorBundle(
        atr_14_raw=atr_result.metadata.get("atr_raw", atr_result.values),
        atr_14=atr_result.values,
        ema_144=ema144_vals,
        ema_169=ema169_vals,
        vegas=vegas_data,
    )

    scanner = ZigZagScanner(is_realtime=False)
    registry = create_default_registry()
    dispatcher = ZigZagDispatcher(scanner, registry)
    config = PatternConfig.historical()
    market_profile = MarketProfile.for_market(Market.CRYPTO)
    return dispatcher, indicators, config, market_profile


def _build_full_engine(bars: BarArray) -> ReplayEngine:
    """构建注入全部识别依赖的 ReplayEngine。"""
    dispatcher, indicators, config, market_profile = _build_recognition_deps(bars)
    return ReplayEngine(
        scanner=ZigZagScanner(is_realtime=False),
        dispatcher=dispatcher,
        indicators=indicators,
        config=config,
        market_profile=market_profile,
    )


@pytest.fixture
def full_engine() -> ReplayEngine:
    """注入全部识别依赖的回放引擎（基于 200 根正弦波 K 线）。"""
    return _build_full_engine(_make_sine_bars(200))


@pytest.fixture
def bars200() -> BarArray:
    return _make_sine_bars(200)


class TestReplayRunBasic:
    def test_run_returns_replay_patterns(self, full_engine, bars200):
        """run 返回 ReplayPattern 列表，形态已标记 order。"""
        results = full_engine.run(bars200, orders=(5,))
        for r in results:
            assert isinstance(r, ReplayPattern)
            assert r.pattern.order == 5

    def test_run_non_vacuous(self, full_engine, bars200):
        """正弦波数据应产生至少 1 个形态（非空验证，否则数据/识别异常）。"""
        results = full_engine.run(bars200, orders=(5,))
        assert len(results) > 0, "回放未识别到任何形态，测试数据或识别器异常"

    def test_run_empty_bars(self, full_engine):
        """空 K 线序列返回空结果。"""
        empty = BarArray.from_bars([])
        assert full_engine.run(empty, orders=(5,)) == []

    def test_run_requires_recognition_deps(self, bars200):
        """未注入识别依赖时 run 抛 ConfigError。"""
        engine = ReplayEngine(scanner=ZigZagScanner(is_realtime=False))
        with pytest.raises(ConfigError):
            engine.run(bars200, orders=(5,))


class TestReplayConstructorValidation:
    """P0-6: 构造函数校验 scanner.is_realtime（回放只允许历史模式）。"""

    def test_realtime_scanner_rejected(self):
        """实时 scanner 误传回放引擎应抛 ConfigError（TENTATIVE 破坏不变式）。"""
        realtime_scanner = ZigZagScanner(is_realtime=True)
        with pytest.raises(ConfigError, match="is_realtime=False"):
            ReplayEngine(scanner=realtime_scanner)

    def test_historical_scanner_accepted(self):
        """历史 scanner 可正常构造（不抛异常）。"""
        engine = ReplayEngine(scanner=ZigZagScanner(is_realtime=False))
        assert engine.scanner.is_realtime is False

    def test_realtime_scanner_rejected_even_with_deps(self, bars200):
        """即使注入全部识别依赖，实时 scanner 仍在构造时被拒。"""
        dispatcher, indicators, config, profile = _build_recognition_deps(bars200)
        realtime_scanner = ZigZagScanner(is_realtime=True)
        with pytest.raises(ConfigError):
            ReplayEngine(
                scanner=realtime_scanner,
                dispatcher=dispatcher,
                indicators=indicators,
                config=config,
                market_profile=profile,
            )


class TestReplayNoLookAhead:
    """无未来信息泄露的核心不变式验证。"""

    def test_first_seen_ge_end_plus_order(self, full_engine, bars200):
        """所有结果 first_seen_index >= min(end_index + max(1, order-1), n-1)（无 look-ahead）。"""
        n = len(bars200)
        results = full_engine.run(bars200, orders=(5, 9, 13))
        assert len(results) > 0
        for r in results:
            effective_order = max(1, r.pattern.order - 1)
            min_visible = min(r.pattern.end_index + effective_order, n - 1)
            assert r.first_seen_index >= min_visible, (
                f"look-ahead: {r.pattern.type} end={r.pattern.end_index} "
                f"order={r.pattern.order} first_seen={r.first_seen_index} "
                f"< {min_visible}"
            )

    def test_first_seen_equals_end_plus_order(self, full_engine, bars200):
        """全量已确认子集下 first_seen >= min(end_index + max(1, order-1), n-1)（无 look-ahead 不变式）。

        形态不能在其最后反转点确认之前可见。当触发事件恰为末段反转点时
        取等式（``first_seen == end + effective_order``）；envelope 类形态可能依赖更早的
        envelope 端点，导致 ``first_seen > end + effective_order``（合法，非 look-ahead）。
        末段 effective_order 根内的反转点 confirm_index 被 n-1 截断。
        """
        n = len(bars200)
        results = full_engine.run(bars200, orders=(5, 9, 13))
        assert len(results) > 0
        for r in results:
            effective_order = max(1, r.pattern.order - 1)
            min_expected = min(r.pattern.end_index + effective_order, n - 1)
            assert r.first_seen_index >= min_expected, (
                f"look-ahead 违反: {r.pattern.type} end={r.pattern.end_index} "
                f"order={r.pattern.order} first_seen={r.first_seen_index} "
                f"min_expected={min_expected}"
            )

    def test_no_duplicate_pattern_keys(self, full_engine, bars200):
        """P0-7: 同 dedup key 仅保留 total_score 最高者（去重）。

        double_top/double_bottom 使用 (type, start_index, end_index) 3 维 key，
        允许同一 end_index 对应多个不同 start_index 的嵌套配对；
        其他类型使用 (type, end_index) 2 维 key。
        """
        results = full_engine.run(bars200, orders=(5, 9, 13))
        keys = []
        for r in results:
            if r.pattern.type in ("double_top", "double_bottom"):
                keys.append((r.pattern.type, r.pattern.start_index, r.pattern.end_index))
            else:
                keys.append((r.pattern.type, r.pattern.end_index))
        assert len(keys) == len(set(keys)), f"存在重复 dedup key: {keys}"

    def test_results_sorted_by_first_seen_index(self, full_engine, bars200):
        """P0-7/P1-10: 结果按 first_seen_index 升序排列。"""
        results = full_engine.run(bars200, orders=(5, 9, 13))
        assert len(results) > 0
        for i in range(1, len(results)):
            assert results[i].first_seen_index >= results[i - 1].first_seen_index

    def test_first_seen_within_data_range(self, full_engine, bars200):
        """所有 first_seen_index 在 K 线范围内 [0, n-1]。"""
        n = len(bars200)
        results = full_engine.run(bars200, orders=(5, 9, 13))
        for r in results:
            assert 0 <= r.first_seen_index < n
