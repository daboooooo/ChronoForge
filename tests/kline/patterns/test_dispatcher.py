"""Task 15: ZigZagDispatcher 测试。

覆盖：
- 多层 order 调度（5/9/13）
- 去重：同 type+end_index 保留 total_score 最高者
- 实时过滤：filter_realtime 按 max_distance 过滤
- top_n 聚合：按方向分组 + 跨方向 top_n
- has_tentative_points 标记
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from kline_analysis.indicators.atr import ATR
from kline_analysis.indicators.base import IndicatorBundle
from kline_analysis.indicators.ema import EMA
from kline_analysis.indicators.vegas import VegasChannel
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Market
from kline_analysis.patterns.context import PatternConfig, RecognitionContext
from kline_analysis.patterns.dispatcher import (
    DEFAULT_ORDERS,
    ZigZagDispatcher,
)
from kline_analysis.patterns.models import Pattern, PatternDirection
from kline_analysis.patterns.registry import create_default_registry
from kline_analysis.structure.envelope import EnvelopeFitter
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.segment import SegmentBuilder

# ---------------------------------------------------------------------------
# 测试数据：构造能产生多种形态的 K 线
# ---------------------------------------------------------------------------


def _head_shoulder_top_bars() -> list:
    """头肩顶 K 线（同 test_zigzag.py）。"""
    from kline_analysis.marketdata.models import Bar, Timeframe

    base = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(60):
        ts = base + timedelta(hours=i)
        close = 100.0
        high = 102.0
        low = 98.0
        if i == 10:
            close = 110.0
            high = 112.0
        elif i == 25:
            close = 120.0
            high = 122.0
        elif i == 40:
            close = 110.0
            high = 112.0
        elif i in (0, 15, 30, 50):
            close = 100.0
            low = 96.0
        bars.append(
            Bar(
                timestamp=ts,
                open=close,
                high=high,
                low=low,
                close=close,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


def _head_shoulder_tentative_bars() -> list:
    """右肩落在末段 order 根内的头肩顶 K 线。

    n=60, order=5 时 TENTATIVE 区间为 idx>=55。右肩 @ idx55 在实时模式下
    被标记为 TENTATIVE，从而使识别到的头肩顶 has_tentative_points=True。

    - 左肩 peak @ idx10 (high=112)
    - 谷1 @ idx20 (low=96)
    - 头部 peak @ idx35 (high=122)
    - 谷2 @ idx50 (low=96)
    - 右肩 peak @ idx55 (high=112) ← 实时模式下 TENTATIVE
    """
    from kline_analysis.marketdata.models import Bar, Timeframe

    base = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    bars: list[Bar] = []
    for i in range(60):
        ts = base + timedelta(hours=i)
        close = 100.0
        high = 102.0
        low = 98.0
        if i == 10:
            close = 110.0
            high = 112.0
        elif i == 35:
            close = 120.0
            high = 122.0
        elif i == 55:
            close = 110.0
            high = 112.0
        elif i in (20, 50):
            close = 100.0
            low = 96.0
        bars.append(
            Bar(
                timestamp=ts,
                open=close,
                high=high,
                low=low,
                close=close,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


def _double_top_bars() -> list:
    """双顶 K 线（让 pole_peaks_valleys(order=2, 严格>) 能选到 head）。

    反转点 peaks 的 pole 设计为 [低, 高, 中, 低]，
    使中间的"高"成为严格内部局部最大 → 被识别为 head，
    再与两侧"中/低"峰配对为双顶（详见 _try_dt_bars.py 的设计说明）。
    """
    from kline_analysis.marketdata.models import Bar, Timeframe

    base = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    bars: list[Bar] = []
    n = 85
    trajectory = [100.0] * n
    for i in range(n):
        if i < 10:
            trajectory[i] = 100.0 + i * 1.0
        elif i == 10:
            trajectory[i] = 110.0
        elif 11 <= i < 20:
            trajectory[i] = 109.3 - (i - 10) * 1.4
        elif i == 20:
            trajectory[i] = 97.0
        elif 21 <= i < 30:
            trajectory[i] = 98.0 + (i - 20) * 1.5
        elif i == 30:
            trajectory[i] = 112.0
        elif 31 <= i < 40:
            trajectory[i] = 111.5 - (i - 30) * 1.5
        elif i == 40:
            trajectory[i] = 97.0
        elif 41 <= i < 50:
            trajectory[i] = 98.0 + (i - 40) * 1.4
        elif i == 50:
            trajectory[i] = 111.0
        elif 51 <= i < 60:
            trajectory[i] = 110.2 - (i - 50) * 1.2
        elif i == 60:
            trajectory[i] = 99.0
        elif 61 <= i < 70:
            trajectory[i] = 100.0 + (i - 60) * 0.7
        elif i == 70:
            trajectory[i] = 107.0
        elif 71 <= i < 80:
            trajectory[i] = 106.0 - (i - 70) * 0.7
        else:
            trajectory[i] = 100.0 + (i - 80) * 0.2

    for i in range(n):
        ts = base + timedelta(hours=i)
        c = trajectory[i]
        o = trajectory[i - 1] if i > 0 else 100.0
        h = max(o, c) + 1.0
        l = min(o, c) - 1.0
        if i in (10, 30, 50, 70):
            h = c + 1.5
        if i in (20, 40, 60):
            l = c - 1.5
        bars.append(
            Bar(
                timestamp=ts,
                open=o,
                high=h,
                low=l,
                close=c,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


# ---------------------------------------------------------------------------
# Dispatcher 构造
# ---------------------------------------------------------------------------


@pytest.fixture
def historical_dispatcher() -> ZigZagDispatcher:
    """历史模式 dispatcher。"""
    scanner = ZigZagScanner(is_realtime=False)
    registry = create_default_registry()
    return ZigZagDispatcher(scanner, registry)


@pytest.fixture
def realtime_dispatcher() -> ZigZagDispatcher:
    """实时模式 dispatcher。"""
    scanner = ZigZagScanner(is_realtime=True)
    registry = create_default_registry()
    return ZigZagDispatcher(scanner, registry)


# ---------------------------------------------------------------------------
# dispatch 测试
# ---------------------------------------------------------------------------


def test_dispatch_returns_list_of_patterns(
    build_ctx, historical_dispatcher: ZigZagDispatcher
) -> None:
    """dispatch 返回 Pattern 列表。"""
    ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
    patterns = historical_dispatcher.dispatch(ctx)
    assert isinstance(patterns, list)
    for p in patterns:
        assert isinstance(p, Pattern)


def test_dispatch_uses_default_orders(
    build_ctx, historical_dispatcher: ZigZagDispatcher
) -> None:
    """默认使用 (5, 9, 13) 三层调度。"""
    assert DEFAULT_ORDERS == (5, 9, 13)
    ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
    patterns = historical_dispatcher.dispatch(ctx)
    # 所有 pattern 的 order 应在 DEFAULT_ORDERS 中
    for p in patterns:
        assert p.order in DEFAULT_ORDERS


def test_dispatch_custom_orders(build_ctx) -> None:
    """自定义 orders 参数。"""
    scanner = ZigZagScanner(is_realtime=False)
    registry = create_default_registry()
    dispatcher = ZigZagDispatcher(scanner, registry)

    ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
    patterns = dispatcher.dispatch(ctx, orders=(5,))
    for p in patterns:
        assert p.order == 5


def test_dispatch_dedup_keeps_max_order(
    build_ctx, historical_dispatcher: ZigZagDispatcher
) -> None:
    """去重：同 dedup key 仅保留 1 个（total_score 最高者，依据 architecture.md §4.4）。

    double_top/double_bottom 使用 (type, start_index, end_index) 3 维 key，
    允许同一 end_index 对应多个不同 start_index 的嵌套配对；
    其他类型使用 (type, end_index) 2 维 key。
    """
    ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
    patterns = historical_dispatcher.dispatch(ctx)
    if not patterns:
        pytest.skip("no patterns detected in head-shoulder data")

    # 去重 key 对齐 deduplicate_patterns（_common.py）
    seen: dict[tuple, int] = {}
    for p in patterns:
        if p.type in ("double_top", "double_bottom"):
            key = (p.type, p.start_index, p.end_index)
        else:
            key = (p.type, p.end_index)
        seen[key] = seen.get(key, 0) + 1
    for key, count in seen.items():
        assert count == 1, f"duplicate pattern key: {key}, count={count}"


def test_dispatch_dedup_logic_unit() -> None:
    """单元测试 deduplicate_patterns 逻辑。"""
    from dataclasses import replace

    from kline_analysis.patterns._common import deduplicate_patterns

    base_pattern = Pattern(
        type="test",
        k=0.0,
        b=100.0,
        start_index=0,
        start_timestamp=0.0,
        end_index=40,
        end_timestamp=0.0,
        segments_count=2,
        volatility=0.1,
        sub_scores={"a": 0.5},
        total_score=0.5,
        direction=PatternDirection.SHORT,
        order=5,
    )

    # 同 type+end_index 不同 order → 保留 total_score 最高者
    p_order5 = base_pattern
    p_order13 = replace(base_pattern, order=13, total_score=0.6)
    result = deduplicate_patterns([p_order5, p_order13])
    assert len(result) == 1
    assert result[0].order == 13
    assert result[0].total_score == 0.6

    # 同 order 同 key → 保留更高分
    p_high = replace(base_pattern, order=5, total_score=0.8)
    p_low = replace(base_pattern, order=5, total_score=0.3)
    result = deduplicate_patterns([p_low, p_high])
    assert len(result) == 1
    assert result[0].total_score == 0.8

    # 不同 type 或 end_index → 都保留
    # 注意：不同 start_index 但相同 (type, end_index) 视为同一形态（按 architecture.md §4.4）
    p_diff_type = replace(base_pattern, type="other")
    p_diff_end = replace(base_pattern, end_index=50)
    result = deduplicate_patterns([base_pattern, p_diff_type, p_diff_end])
    assert len(result) == 3

    # 不同 start_index 但相同 (type, end_index) → 仅保留 1 个（total_score 最高者）
    # 同分时保留先出现者（> 严格比较，不替换）
    p_diff_start = replace(base_pattern, start_index=10, order=13, total_score=0.7)
    result = deduplicate_patterns([base_pattern, p_diff_start])
    assert len(result) == 1
    assert result[0].order == 13
    assert result[0].total_score == 0.7


# ---------------------------------------------------------------------------
# filter_realtime 测试
# ---------------------------------------------------------------------------


def test_filter_realtime_keeps_recent_patterns(
    build_ctx, historical_dispatcher: ZigZagDispatcher
) -> None:
    """filter_realtime 保留 end_index >= max_index - max_distance 的形态。"""
    ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
    patterns = historical_dispatcher.dispatch(ctx)
    if not patterns:
        pytest.skip("no patterns detected")

    max_index = len(ctx.bars) - 1  # 59
    filtered = historical_dispatcher.filter_realtime(patterns, max_index, max_distance=20)
    threshold = max_index - 20  # 39
    for p in filtered:
        assert p.end_index >= threshold


def test_filter_realtime_excludes_stale_patterns() -> None:
    """filter_realtime 剔除过旧的形态。"""
    from dataclasses import replace

    base = Pattern(
        type="test",
        k=0.0,
        b=100.0,
        start_index=0,
        start_timestamp=0.0,
        end_index=0,
        end_timestamp=0.0,
        segments_count=1,
        volatility=0.1,
        sub_scores={},
        total_score=0.5,
    )
    p_recent = replace(base, end_index=55)
    p_stale = replace(base, end_index=10)
    dispatcher = ZigZagDispatcher(ZigZagScanner(), create_default_registry())
    filtered = dispatcher.filter_realtime([p_recent, p_stale], max_index=59, max_distance=20)
    assert p_recent in filtered
    assert p_stale not in filtered


def test_filter_realtime_keeps_tentative_patterns() -> None:
    """filter_realtime 不剔除 has_tentative_points=True 的形态。"""

    base = Pattern(
        type="test",
        k=0.0,
        b=100.0,
        start_index=0,
        start_timestamp=0.0,
        end_index=55,
        end_timestamp=0.0,
        segments_count=1,
        volatility=0.1,
        sub_scores={},
        total_score=0.5,
        has_tentative_points=True,
    )
    dispatcher = ZigZagDispatcher(ZigZagScanner(), create_default_registry())
    filtered = dispatcher.filter_realtime([base], max_index=59, max_distance=20)
    assert len(filtered) == 1
    assert filtered[0].has_tentative_points is True


# ---------------------------------------------------------------------------
# top_n 测试
# ---------------------------------------------------------------------------


def _make_pattern(
    type_str: str,
    direction: PatternDirection,
    score: float,
    end_index: int = 40,
) -> Pattern:
    """构造测试用 Pattern。"""
    return Pattern(
        type=type_str,
        k=0.0,
        b=100.0,
        start_index=0,
        start_timestamp=0.0,
        end_index=end_index,
        end_timestamp=0.0,
        segments_count=2,
        volatility=0.1,
        sub_scores={"a": score},
        total_score=score,
        direction=direction,
        order=5,
    )


def test_top_n_groups_by_direction() -> None:
    """top_n 按方向分组。"""
    patterns = [
        _make_pattern("a", PatternDirection.LONG, 0.8),
        _make_pattern("b", PatternDirection.SHORT, 0.7),
        _make_pattern("c", PatternDirection.NEUTRAL, 0.6),
        _make_pattern("d", PatternDirection.LONG, 0.5),
    ]
    dispatcher = ZigZagDispatcher(ZigZagScanner(), create_default_registry())
    result = dispatcher.top_n(patterns, n=5)
    assert len(result.by_direction[PatternDirection.LONG]) == 2
    assert len(result.by_direction[PatternDirection.SHORT]) == 1
    assert len(result.by_direction[PatternDirection.NEUTRAL]) == 1


def test_top_n_sorts_by_score_descending() -> None:
    """每组按 total_score 降序。"""
    patterns = [
        _make_pattern("a", PatternDirection.LONG, 0.5),
        _make_pattern("b", PatternDirection.LONG, 0.9),
        _make_pattern("c", PatternDirection.LONG, 0.7),
    ]
    dispatcher = ZigZagDispatcher(ZigZagScanner(), create_default_registry())
    result = dispatcher.top_n(patterns, n=5)
    long_list = result.by_direction[PatternDirection.LONG]
    assert long_list[0].total_score == 0.9
    assert long_list[1].total_score == 0.7
    assert long_list[2].total_score == 0.5


def test_top_n_returns_top_n_across_directions() -> None:
    """跨方向取评分最高的 n 个。"""
    patterns = [
        _make_pattern("a", PatternDirection.LONG, 0.9),
        _make_pattern("b", PatternDirection.SHORT, 0.85),
        _make_pattern("c", PatternDirection.NEUTRAL, 0.8),
        _make_pattern("d", PatternDirection.LONG, 0.75),
        _make_pattern("e", PatternDirection.SHORT, 0.7),
        _make_pattern("f", PatternDirection.NEUTRAL, 0.65),
    ]
    dispatcher = ZigZagDispatcher(ZigZagScanner(), create_default_registry())
    result = dispatcher.top_n(patterns, n=3)
    assert len(result.top_n) == 3
    assert result.top_n[0].total_score == 0.9
    assert result.top_n[1].total_score == 0.85
    assert result.top_n[2].total_score == 0.8


def test_top_n_with_empty_list() -> None:
    """空列表返回空的聚合结果。"""
    dispatcher = ZigZagDispatcher(ZigZagScanner(), create_default_registry())
    result = dispatcher.top_n([], n=5)
    assert result.top_n == []
    for direction in (
        PatternDirection.LONG,
        PatternDirection.SHORT,
        PatternDirection.NEUTRAL,
    ):
        assert result.by_direction[direction] == []


def test_top_n_n_zero_returns_empty() -> None:
    """n=0 返回空 top_n。"""
    patterns = [_make_pattern("a", PatternDirection.LONG, 0.9)]
    dispatcher = ZigZagDispatcher(ZigZagScanner(), create_default_registry())
    result = dispatcher.top_n(patterns, n=0)
    assert result.top_n == []
    # by_direction 仍包含分组
    assert len(result.by_direction[PatternDirection.LONG]) == 1


# ---------------------------------------------------------------------------
# 实时模式 has_tentative_points 测试
# ---------------------------------------------------------------------------


def test_realtime_dispatch_excludes_tentative(
    build_ctx, realtime_dispatcher: ZigZagDispatcher
) -> None:
    """实时模式下，TENTATIVE 点被识别器入口统一排除，所有形态 has_tentative_points=False。

    M6 策略：TENTATIVE 点不参与形态识别（look-ahead 防护），因此识别到的
    形态只基于 CONFIRMED 点，``has_tentative_points`` 自然为 False。
    右肩 @ idx55 落在 TENTATIVE 区间（n=60, order=5 → idx>=55），被排除后
    头肩顶可能无法识别（缺少右肩），但其他基于 CONFIRMED 点的形态仍可识别。
    """
    ctx = build_ctx(bars=_head_shoulder_tentative_bars(), is_realtime=True, order=5)
    patterns = realtime_dispatcher.dispatch(ctx)
    # 所有识别到的形态 has_tentative_points 均为 False
    for p in patterns:
        assert p.has_tentative_points is False, (
            f"realtime mode should exclude TENTATIVE points from recognition, "
            f"but {p.type} has has_tentative_points=True"
        )
        assert isinstance(p.has_tentative_points, bool)


def test_historical_dispatch_no_tentative(
    build_ctx, historical_dispatcher: ZigZagDispatcher
) -> None:
    """历史模式下，所有形态 has_tentative_points=False（无 TENTATIVE 点）。"""
    ctx = build_ctx(bars=_head_shoulder_top_bars(), is_realtime=False, order=5)
    patterns = historical_dispatcher.dispatch(ctx)
    if not patterns:
        pytest.skip("no patterns detected in head-shoulder data")
    for p in patterns:
        assert p.has_tentative_points is False, (
            f"historical mode should not produce TENTATIVE points, "
            f"but {p.type} has has_tentative_points=True"
        )


def test_realtime_dispatch_uses_confirmed_points_only(
    build_ctx, realtime_dispatcher: ZigZagDispatcher
) -> None:
    """实时模式下，形态识别仅基于 CONFIRMED 点（TENTATIVE 点被排除）。

    右肩 @ idx55 为 TENTATIVE（order=6 → effective_order=5 → n-5=55），
    被排除后头肩顶识别应失败（缺少右肩）。
    但左肩 @ idx10、头部 @ idx35、谷 @ idx20/idx50 均为 CONFIRMED，
    仍可参与其他形态识别。
    """
    ctx = build_ctx(bars=_head_shoulder_tentative_bars(), is_realtime=True, order=6)
    patterns = realtime_dispatcher.dispatch(ctx, orders=(6,))
    # 头肩顶不应被识别（右肩 idx55 为 TENTATIVE，被排除）
    hs_top = [p for p in patterns if p.type == "head_shoulder_top"]
    assert not hs_top, (
        f"head_shoulder_top should not be detected when right shoulder is TENTATIVE, "
        f"got {[p.type for p in patterns]}"
    )


# ---------------------------------------------------------------------------
# 集成测试：默认 registry 覆盖全部识别器
# ---------------------------------------------------------------------------


def test_default_registry_has_all_recognizers() -> None:
    """create_default_registry 注册全部 11 个识别器。"""
    registry = create_default_registry()
    recognizers = set(registry.list_recognizers())
    expected = {
        # ZigZag 11 个
        "head_shoulder_top",
        "head_shoulder_bottom",
        "double_top",
        "double_bottom",
        "dow_2b_top",
        "dow_2b_bottom",
        "dow_123_top",
        "dow_123_bottom",
        "envelope_convergence",
        "envelope_breakout",
        "envelope_divergence",
    }
    assert recognizers == expected, f"missing: {expected - recognizers}, extra: {recognizers - expected}"


def test_default_registry_returns_new_instance_each_call() -> None:
    """create_default_registry 每次返回新实例（禁止全局单例）。"""
    r1 = create_default_registry()
    r2 = create_default_registry()
    assert r1 is not r2


def test_dispatch_with_double_top(build_ctx, historical_dispatcher: ZigZagDispatcher) -> None:
    """双顶数据应能识别出 double_top。"""
    ctx = build_ctx(bars=_double_top_bars(), order=5)
    patterns = historical_dispatcher.dispatch(ctx)
    types = {p.type for p in patterns}
    assert "double_top" in types, f"expected double_top in {types}"


# ---------------------------------------------------------------------------
# M10 优化：precomputed_order 复用预计算结构
# ---------------------------------------------------------------------------


class TestPrecomputedOrderOptimization:
    """M10：precomputed_order 参数复用预计算结构，避免重复扫描。

    验证：
    - precomputed_order 与 ctx 的 order 匹配时，dispatcher 复用 ctx 中的结构
    - 结果与未优化路径（precomputed_order=None）等价
    - 向后兼容：precomputed_order=None 时行为不变
    """

    def test_precomputed_order_reuses_ctx_structure(
        self, build_ctx, historical_dispatcher: ZigZagDispatcher
    ) -> None:
        """precomputed_order=5 时，order=5 层复用 ctx 中的 reversal_points。"""
        ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
        # 用 mock 包装 scanner，统计 scan 调用次数
        original_scan = historical_dispatcher._scanner.scan
        scan_calls: list[int] = []  # 记录被调用的 order

        def tracking_scan(bars, order):
            scan_calls.append(order)
            return original_scan(bars, order)

        historical_dispatcher._scanner.scan = tracking_scan  # type: ignore[assignment]
        try:
            historical_dispatcher.dispatch(ctx, precomputed_order=5)
        finally:
            historical_dispatcher._scanner.scan = original_scan  # type: ignore[assignment]

        # order=5 应被复用（不调用 scan），仅 order=9 和 13 调用 scan
        assert 5 not in scan_calls, (
            f"order=5 should be reused from ctx, but scan was called for it: {scan_calls}"
        )
        assert 9 in scan_calls, "order=9 should be scanned"
        assert 13 in scan_calls, "order=13 should be scanned"

    def test_no_precomputed_order_scans_all(
        self, build_ctx, historical_dispatcher: ZigZagDispatcher
    ) -> None:
        """precomputed_order=None（默认）时，所有 order 均重新扫描。"""
        ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
        original_scan = historical_dispatcher._scanner.scan
        scan_calls: list[int] = []

        def tracking_scan(bars, order):
            scan_calls.append(order)
            return original_scan(bars, order)

        historical_dispatcher._scanner.scan = tracking_scan  # type: ignore[assignment]
        try:
            historical_dispatcher.dispatch(ctx)  # 不传 precomputed_order
        finally:
            historical_dispatcher._scanner.scan = original_scan  # type: ignore[assignment]

        # 所有 order 均应被扫描
        assert 5 in scan_calls, "order=5 should be scanned when precomputed_order=None"
        assert 9 in scan_calls
        assert 13 in scan_calls

    def test_precomputed_order_equivalent_results(
        self, build_ctx, historical_dispatcher: ZigZagDispatcher
    ) -> None:
        """precomputed_order=5 与 precomputed_order=None 产生等价的形态列表。

        注意：需用与 dispatcher 一致的 envelope 参数构造 ctx，
        否则预计算结构与 dispatcher 新扫描结构不一致。
        """
        bars = BarArray.from_bars(_head_shoulder_top_bars())
        scanner = ZigZagScanner(is_realtime=False)
        points = scanner.scan(bars, order=5)
        segments = SegmentBuilder().build(points, bars)
        # 关键：用与 dispatcher 相同的默认参数
        envelopes = EnvelopeFitter().fit(
            points, min_points=3,
        )
        config = PatternConfig.historical()

        atr_raw = ATR(period=14).compute(bars).values
        ema_144 = EMA(period=144).compute(bars).values
        ema_169 = EMA(period=169).compute(bars).values
        vegas_result = VegasChannel().compute(bars).metadata["result"]
        bundle = IndicatorBundle(
            atr_14_raw=atr_raw,
            atr_14=atr_raw * 1.2,
            ema_144=ema_144,
            ema_169=ema_169,
            vegas=vegas_result,
        )
        profile = MarketProfile.for_market(Market.CRYPTO)
        ctx = RecognitionContext(
            bars=bars,
            reversal_points=points,
            segments=segments,
            envelopes=envelopes,
            indicators=bundle,
            config=config,
            market_profile=profile,
            max_index=len(bars) - 1,
        )

        patterns_optimized = historical_dispatcher.dispatch(ctx, precomputed_order=5)
        patterns_default = historical_dispatcher.dispatch(ctx)

        # 两者的 type + end_index + order + total_score 应一致
        def _signature(patterns):
            return sorted(
                (p.type, p.end_index, p.order, round(p.total_score, 6))
                for p in patterns
            )

        assert _signature(patterns_optimized) == _signature(patterns_default), (
            "precomputed_order=5 should produce equivalent results to default path"
        )

    def test_precomputed_order_not_in_orders_ignored(
        self, build_ctx, historical_dispatcher: ZigZagDispatcher
    ) -> None:
        """precomputed_order 不在 orders 列表中时，所有 order 均重新扫描。"""
        ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
        original_scan = historical_dispatcher._scanner.scan
        scan_calls: list[int] = []

        def tracking_scan(bars, order):
            scan_calls.append(order)
            return original_scan(bars, order)

        historical_dispatcher._scanner.scan = tracking_scan  # type: ignore[assignment]
        try:
            # precomputed_order=7 不在默认 (5,9,13) 中，无影响
            historical_dispatcher.dispatch(ctx, precomputed_order=7)
        finally:
            historical_dispatcher._scanner.scan = original_scan  # type: ignore[assignment]

        # 所有 order 均应被扫描（precomputed_order=7 不匹配任何 order）
        assert 5 in scan_calls
        assert 9 in scan_calls
        assert 13 in scan_calls

    def test_precomputed_order_with_custom_orders(
        self, build_ctx
    ) -> None:
        """precomputed_order 与自定义 orders 配合使用。"""
        ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
        scanner = ZigZagScanner(is_realtime=False)
        dispatcher = ZigZagDispatcher(scanner, create_default_registry())

        original_scan = scanner.scan
        scan_calls: list[int] = []

        def tracking_scan(bars, order):
            scan_calls.append(order)
            return original_scan(bars, order)

        scanner.scan = tracking_scan  # type: ignore[assignment]
        try:
            # 仅调度 order=5，且复用 ctx 预计算结果
            dispatcher.dispatch(ctx, orders=(5,), precomputed_order=5)
        finally:
            scanner.scan = original_scan  # type: ignore[assignment]

        # order=5 被复用，不应调用 scan
        assert scan_calls == [], (
            f"order=5 should be reused, no scan calls expected, got {scan_calls}"
        )
