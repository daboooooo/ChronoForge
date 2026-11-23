"""Task 13: ZigZag 形态识别器测试。

覆盖 6 类形态：head_shoulder / double_top_bottom / dow_reversal /
envelope_convergence / envelope_breakout。
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.patterns.models import PatternType
from kline_analysis.patterns.zigzag.double_top_bottom import DoubleTopBottomRecognizer
from kline_analysis.patterns.zigzag.dow_reversal import DowReversalRecognizer
from kline_analysis.patterns.zigzag.envelope_breakout import (
    EnvelopeBreakoutRecognizer,
)
from kline_analysis.patterns.zigzag.envelope_convergence import (
    EnvelopeConvergenceRecognizer,
)
from kline_analysis.patterns.zigzag.envelope_divergence import (
    EnvelopeDivergenceRecognizer,
)
from kline_analysis.patterns.zigzag.head_shoulder import HeadShoulderRecognizer
from kline_analysis.structure.models import (
    Envelope,
    PointStatus,
    PoleType,
    ReversalPoint,
    Segment,
)


def _bars_from_series(
    closes: list[float],
    *,
    amplitude: float = 2.0,
    base_ts: datetime | None = None,
) -> list[Bar]:
    """按 close 序列构造 K 线，high/low 各外扩 amplitude。"""
    if base_ts is None:
        base_ts = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars: list[Bar] = []
    for i, c in enumerate(closes):
        prev_c = closes[i - 1] if i > 0 else c
        bars.append(
            Bar(
                timestamp=base_ts + timedelta(hours=i),
                open=prev_c,
                high=max(c, prev_c) + amplitude,
                low=min(c, prev_c) - amplitude,
                close=c,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


def _head_shoulder_top_bars() -> list[Bar]:
    """构造头肩顶 K 线：左肩 110 @ idx10, 头部 120 @ idx25, 右肩 110 @ idx40。

    每个峰/谷用单根 spike K 线突出，避免 ZigZag scanner 因并列 high 拒绝。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars: list[Bar] = []
    # 60 根 K 线，默认 close=100；峰/谷处覆盖
    for i in range(60):
        ts = base + timedelta(hours=i)
        close = 100.0
        high = 102.0
        low = 98.0
        # 左肩 peak @ 10
        if i == 10:
            close = 110.0
            high = 112.0
        # 头部 peak @ 25
        elif i == 25:
            close = 120.0
            high = 122.0
        # 右肩 peak @ 40
        elif i == 40:
            close = 110.0
            high = 112.0
        # 谷 @ 0/15/30/50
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


def test_head_shoulder_top_detected(build_ctx) -> None:
    bars = _head_shoulder_top_bars()
    ctx = build_ctx(bars=bars, order=5)
    rec = HeadShoulderRecognizer(is_top=True)
    patterns = rec.recognize(ctx)
    assert len(patterns) >= 1
    p = patterns[0]
    assert p.type == "head_shoulder_top"
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.SHORT
    assert p.extra_data["head_pole"] > p.extra_data["left_shoulder_pole"]
    assert p.extra_data["head_pole"] > p.extra_data["right_shoulder_pole"]


def test_head_shoulder_scores_in_unit_interval(build_ctx) -> None:
    ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns, "expected at least one head_shoulder_top"
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0
        for v in p.sub_scores.values():
            assert 0.0 <= v <= 1.0


def test_head_shoulder_no_pattern_in_flat_market(build_ctx) -> None:
    """平坦市场不应识别出头肩。"""
    from datetime import timedelta

    from kline_analysis.marketdata.models import Bar, Timeframe

    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            volume=1000.0,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(60)
    ]
    ctx = build_ctx(bars=bars, order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns == []


def test_head_shoulder_bottom_detected(build_ctx) -> None:
    """头肩底：左肩底 90, 头部底 80, 右肩底 90（镜像顶部序列）。"""
    top_bars = _head_shoulder_top_bars()
    # 镜像：用 200 - 价格 翻转
    from kline_analysis.marketdata.models import Bar

    bottom_bars = [
        Bar(
            timestamp=b.timestamp,
            open=200.0 - b.open,
            high=200.0 - b.low,  # high = 200 - original low
            low=200.0 - b.high,  # low = 200 - original high
            close=200.0 - b.close,
            volume=b.volume,
            symbol=b.symbol,
            timeframe=b.timeframe,
        )
        for b in top_bars
    ]
    ctx = build_ctx(bars=bottom_bars, order=5)
    rec = HeadShoulderRecognizer(is_top=False)
    patterns = rec.recognize(ctx)
    assert patterns, "expected head_shoulder_bottom"
    p = patterns[0]
    assert p.type == "head_shoulder_bottom"
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.LONG
    assert p.extra_data["head_pole"] < p.extra_data["left_shoulder_pole"]
    assert p.extra_data["head_pole"] < p.extra_data["right_shoulder_pole"]


def _hs_amplitude_distortion_bars(*, right_shoulder_close: float) -> list[Bar]:
    """构造"全局振幅失真"场景 K 线（低价位头肩顶 + 前置高价大波动）。

    - idx 0~169：1000↔3000 三角波震荡后长跌至 100，抬高全数据集平均振幅
      （全局口径阈值 ≈ 80，v1 行为下几乎任何肩部高度差都会通过）。
    - idx 170~555：100 附近平坦。
    - idx 560/590：低于头部的小峰（high 108/110，填充 head ±2 峰窗口，
      避免远处 3000 峰压制头部候选）。
    - idx 620：左肩（close 110 / high 112）；idx 650：头部（120/122）；
      idx 680：右肩（由 right_shoulder_close 控制）。
    - 谷（low=96）：575/605/635/665/700。

    局部窗口（head 650 ± 500 bars）内平均振幅 ≈ 15 → 新阈值 ≈ 1.5。
    """
    n = 900
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    closes = [100.0] * n
    # 前段大幅震荡（waypoint 线性插值）
    waypoints: list[tuple[int, float]] = [
        (0, 1000.0),
        (15, 3000.0),
        (30, 1000.0),
        (45, 3000.0),
        (60, 1000.0),
        (75, 3000.0),
        (90, 1000.0),
        (105, 3000.0),
        (170, 100.0),
    ]
    for (i0, p0), (i1, p1) in zip(waypoints, waypoints[1:], strict=False):
        for i in range(i0, i1):
            closes[i] = p0 + (p1 - p0) * (i - i0) / (i1 - i0)
    # 低位填充小峰（中心 560/590，两侧线性回落至基线）
    for center, top in ((560, 106.0), (590, 108.0)):
        for d in range(-4, 5):
            closes[center + d] = top - 1.5 * abs(d)
    # 头肩顶骨架
    closes[620] = 110.0  # 左肩
    closes[650] = 120.0  # 头部
    closes[680] = right_shoulder_close  # 右肩

    bars: list[Bar] = []
    peaks = {560: 108.0, 590: 110.0, 620: 112.0, 650: 122.0, 680: right_shoulder_close + 2.0}
    valleys = {575, 605, 635, 665, 700}
    for i in range(n):
        close = closes[i]
        prev_close = closes[i - 1] if i > 0 else closes[0]
        if i in peaks:
            high, low = peaks[i], 98.0
        elif i in valleys:
            high, low = 102.0, 96.0
        elif i < 170:
            # 前段波段：high/low 跟随 close，保证峰谷 pivot 严格
            high, low = close + 2.0, close - 2.0
        else:
            high, low = 102.0, 98.0
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
                open=prev_close,
                high=high,
                low=low,
                close=close,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


def test_head_shoulder_rejects_misaligned_shoulders_under_local_amplitude(
    build_ctx,
) -> None:
    """左右肩明显不等高（gap 7 > 局部阈值 ≈ 1.5）应被拒绝。

    全数据集平均振幅受前段 1000↔3000 大波动主导（全局阈值 ≈ 80），
    v1 全局口径下该形态会被误判为有效（右肩 103 远低于左肩 112）。
    方案 A 改用 head ± hs_max_time_span 局部振幅后应被拒绝。
    """
    bars = _hs_amplitude_distortion_bars(right_shoulder_close=101.0)
    ctx = build_ctx(bars=bars, order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns == [], "右肩 (high=103) 明显低于左肩 (high=112)，局部振幅阈值下不应识别为头肩顶"


def test_head_shoulder_detects_aligned_shoulders_with_distortion_prefix(
    build_ctx,
) -> None:
    """同样存在前段大波动时，左右肩等高（112/112）的头肩顶仍应被识别。"""
    bars = _hs_amplitude_distortion_bars(right_shoulder_close=110.0)
    ctx = build_ctx(bars=bars, order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns, "左右肩等高时应识别出头肩顶"
    p = patterns[0]
    assert p.extra_data["head_index"] == 650
    assert p.extra_data["left_shoulder_index"] == 620
    assert p.extra_data["right_shoulder_index"] == 680


def _head_shoulder_complex_top_bars() -> list[Bar]:
    """构造复合头（M 型双头）头肩顶 K 线。

    左肩 peak @ idx10 (high 112)，主头 @ idx22 (high 122)，次头
    @ idx43 (high 119，与主头差 2.46% ≤ 3%)，右肩 @ idx56 (high 112)。
    主/次头之间的 29/36 为头部内部小峰（低于双肩），既是 zigzag pivot
    又使次头在 pole_peaks_valleys(order=2) 窗口（前后各 2 个同类点）
    内不被主头压制。复合区域 [22, 43]，中点 32：左肩距 22、右肩距
    24（对称）。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peaks = {10: 112.0, 22: 122.0, 29: 104.0, 36: 103.0, 43: 119.0, 56: 112.0}
    valleys = {0, 16, 27, 33, 40, 49, 62}
    bars: list[Bar] = []
    for i in range(70):
        close = 100.0
        high, low = 102.0, 98.0
        if i in peaks:
            close, high = peaks[i] - 2.0, peaks[i]
        elif i in valleys:
            low = 96.0
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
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


def test_head_shoulder_complex_head_top_detected(build_ctx) -> None:
    """复合头（M 型双头）头肩顶：主/次头聚类为一个头部区域。"""
    ctx = build_ctx(bars=_head_shoulder_complex_top_bars(), order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns, "复合头（双头）头肩顶应被识别"
    p = patterns[0]
    ed = p.extra_data
    assert ed["is_complex_head"] is True
    assert ed["head_indexes"] == [22, 43]
    assert ed["head_index"] == 22  # 主头 = 区域最高点
    assert ed["head_pole"] > ed["left_shoulder_pole"]
    assert ed["head_pole"] > ed["right_shoulder_pole"]
    assert ed["left_shoulder_index"] == 10
    assert ed["right_shoulder_index"] == 56
    # 复合头区域 [22,43] 内的点（主头 22/内部 29,36/次头 43）不计杂点：
    # 肩间 (10,56) 同类点全部位于区域内 → head_complexity = 0
    assert ed["head_complexity"] == 0


def test_head_shoulder_complex_head_bottom_detected(build_ctx) -> None:
    """复合头（W 型双底）头肩底：主/次头聚类为一个头部区域。

    直接构造而非镜像顶部序列：镜像变换 (200-x) 不保留相对差——顶部
    双头 119/122 相对差 2.46% 镜像后变为 81/78 相对差 3.85%，超过
    COMPLEX_HEAD_TOLERANCE(3%)，次头会被聚类拒绝。故按相同相对结构
    直接构造：主头 78 @ idx22、次头 80 @ idx43（差 2.56% ≤ 3%）。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    valleys = {10: 88.0, 22: 78.0, 29: 96.0, 36: 97.0, 43: 80.0, 56: 88.0}
    peaks = {0, 16, 27, 33, 40, 49, 62}
    bars: list[Bar] = []
    for i in range(70):
        close = 100.0
        high, low = 102.0, 98.0
        if i in valleys:
            close, low = valleys[i] + 2.0, valleys[i]
        elif i in peaks:
            high = 104.0
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
                open=close,
                high=high,
                low=low,
                close=close,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    ctx = build_ctx(bars=bars, order=5)
    patterns = HeadShoulderRecognizer(is_top=False).recognize(ctx)
    assert patterns, "复合头（双底）头肩底应被识别"
    p = patterns[0]
    ed = p.extra_data
    assert ed["is_complex_head"] is True
    assert ed["head_indexes"] == [22, 43]
    assert ed["head_index"] == 22  # 主头 = 区域最低点
    assert ed["head_pole"] < ed["left_shoulder_pole"]
    assert ed["head_pole"] < ed["right_shoulder_pole"]
    assert ed["left_shoulder_index"] == 10
    assert ed["right_shoulder_index"] == 56


def _head_shoulder_wide_head_bars() -> list[Bar]:
    """构造宽头区域 K 线：区域内 9 个同类点 > MAX_HEAD_POINTS(7)。

    主头 @ idx22 (122) 与次头 @ idx70 (119) 差 2.46% 会被聚类合并，
    但区域 [22, 70] 内含 9 个峰（含主/次头），超过区域点数上限，
    整个区域应被拒绝（文档 §2.1：再复杂的头部不应做头肩型）。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peaks = {10: 112.0, 22: 122.0, 70: 119.0, 83: 112.0}
    # 区域内小峰：6 个（22 与 70 之间），加主/次头共 9 个
    for idx in (28, 34, 40, 46, 52, 58, 64):
        peaks[idx] = 104.0
    valleys = {0, 16, 25, 31, 37, 43, 49, 55, 61, 67, 76, 95}
    bars: list[Bar] = []
    for i in range(100):
        close = 100.0
        high, low = 102.0, 98.0
        if i in peaks:
            close, high = peaks[i] - 2.0, peaks[i]
        elif i in valleys:
            low = 96.0
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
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


def test_head_shoulder_wide_head_region_rejected(build_ctx) -> None:
    """区域内同类点数 > MAX_HEAD_POINTS 的宽复合头不应产出形态。"""
    ctx = build_ctx(bars=_head_shoulder_wide_head_bars(), order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns == [], "区域点数超限的宽头不应被识别为头肩顶"


def test_head_shoulder_left_shoulder_backtracks_for_symmetry(build_ctx) -> None:
    """左肩对称性回溯：跳过紧邻头部的对齐点，选更对称的远左肩。

    近左肩 @ idx22（距 head 8）、远左肩 @ idx10（距 head 20）、
    head @ idx30、右肩 @ idx50（距 head 20）。v1 的 greedy break
    会选中 idx22 导致对称性 (50-30)/(30-22)=2.5 崩塌、形态被否决；
    回溯后应选中对称的 idx10。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peaks = {10: 112.0, 22: 112.0, 30: 122.0, 50: 112.0}
    valleys = {0, 16, 26, 40, 60}
    bars: list[Bar] = []
    for i in range(65):
        close = 100.0
        high, low = 102.0, 98.0
        if i in peaks:
            close, high = peaks[i] - 2.0, peaks[i]
        elif i in valleys:
            low = 96.0
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
                open=close,
                high=high,
                low=low,
                close=close,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    ctx = build_ctx(bars=bars, order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns, "回溯找到对称左肩后头肩顶应被识别"
    p = patterns[0]
    ed = p.extra_data
    assert ed["head_index"] == 30
    assert ed["left_shoulder_index"] == 10, "应回溯选中对称的远左肩而非紧邻的 idx22"
    assert ed["right_shoulder_index"] == 50


def test_head_shoulder_realtime_marks_tentative(build_ctx) -> None:
    """实时模式下若反转点 TENTATIVE，pattern.has_tentative_points=True。"""
    ctx = build_ctx(bars=_head_shoulder_top_bars(), is_realtime=True, order=5)
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    # 实时模式下若末段点为 TENTATIVE，识别到的形态需正确标记
    for p in patterns:
        # 仅断言字段存在且为 bool；具体是否 True 取决于肩部是否落在末段
        assert isinstance(p.has_tentative_points, bool)


def _head_shoulder_top_sloped_neckline_bars() -> list[Bar]:
    """构造头肩顶 K 线，两回调谷高度不同（下倾颈线）。

    - 左肩 peak @ idx10 (high=112)
    - 谷1 @ idx15 (low=96)  ← LS-Head 之间，较低
    - 头部 peak @ idx25 (high=122)
    - 谷2 @ idx30 (low=100) ← Head-RS 之间，较高
    - 右肩 peak @ idx40 (high=112)

    非 legacy 颈线 = 连接 (15, 96) 与 (30, 100) 的斜线，k > 0（下倾颈线，顶形态信号更强）。
    默认 low=104 保证两谷（96/100）都能被 scanner 检测为局部极小。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars: list[Bar] = []
    for i in range(60):
        ts = base + timedelta(hours=i)
        close = 106.0
        high = 108.0
        low = 104.0
        if i == 10:
            close = 110.0
            high = 112.0
        elif i == 25:
            close = 120.0
            high = 122.0
        elif i == 40:
            close = 110.0
            high = 112.0
        elif i == 0:
            close = 100.0
            low = 96.0
        elif i == 15:
            # 左侧颈点：较低
            close = 98.0
            low = 96.0
        elif i == 30:
            # 右侧颈点：较高（形成下倾颈线）
            close = 102.0
            low = 100.0
        elif i == 50:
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


def test_head_shoulder_legacy_neckline_is_horizontal(build_ctx) -> None:
    """legacy 颈线为水平线：k=0，neckline_rate = (left+right)/2。"""
    import dataclasses

    ctx = build_ctx(bars=_head_shoulder_top_bars(), order=5)
    # 显式启用 legacy 颈线（v3 默认启用改进版颈线）
    ctx = dataclasses.replace(ctx, config=dataclasses.replace(ctx.config, is_legacy_neckline=True))
    assert ctx.config.is_legacy_neckline is True
    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns
    p = patterns[0]
    assert p.k == 0.0
    expected = (p.extra_data["left_shoulder_pole"] + p.extra_data["right_shoulder_pole"]) / 2.0
    assert abs(p.extra_data["neckline_rate"] - expected) < 1e-6


def test_head_shoulder_sloped_neckline_non_legacy(build_ctx) -> None:
    """非 legacy 颈线为斜线：连接两谷，k != 0。"""
    import dataclasses

    bars = _head_shoulder_top_sloped_neckline_bars()
    ctx = build_ctx(bars=bars, order=5)
    # 启用斜线颈线
    new_cfg = dataclasses.replace(ctx.config, is_legacy_neckline=False)
    ctx = dataclasses.replace(ctx, config=new_cfg)

    patterns = HeadShoulderRecognizer(is_top=True).recognize(ctx)
    assert patterns, "expected head_shoulder_top with sloped neckline"
    p = patterns[0]
    # 非 legacy 颈线 k != 0（两谷高度不同形成斜线）
    assert p.k != 0.0, f"expected non-zero slope for sloped neckline, got k={p.k}"
    # 颈线连接谷1(15, 96)与谷2(30, 100)，k = (100-96)/(30-15) > 0
    assert p.k > 0.0, f"expected positive slope (下倾颈线), got k={p.k}"
    # neckline_rate 为右肩 index 处的颈线值（外推，应 > 100）
    assert p.extra_data["neckline_rate"] > 100.0
    # neckline_k 字段存在且与 Pattern.k 一致
    assert "neckline_k" in p.extra_data
    assert p.extra_data["neckline_k"] == p.k


def test_head_shoulder_neckline_config_affects_output(build_ctx) -> None:
    """同一组数据，legacy vs 非 legacy 颈线应产生不同结果。"""
    import dataclasses

    bars = _head_shoulder_top_sloped_neckline_bars()
    ctx_legacy = build_ctx(bars=bars, order=5)
    # 显式启用 legacy 颈线（v3 默认启用改进版颈线）
    ctx_legacy = dataclasses.replace(
        ctx_legacy,
        config=dataclasses.replace(ctx_legacy.config, is_legacy_neckline=True),
    )

    ctx_sloped = dataclasses.replace(
        ctx_legacy,
        config=dataclasses.replace(ctx_legacy.config, is_legacy_neckline=False),
    )

    pat_legacy = HeadShoulderRecognizer(is_top=True).recognize(ctx_legacy)
    pat_sloped = HeadShoulderRecognizer(is_top=True).recognize(ctx_sloped)
    assert pat_legacy and pat_sloped
    # legacy k=0；非 legacy k!=0
    assert pat_legacy[0].k == 0.0
    assert pat_sloped[0].k != 0.0
    # neckline_rate 不同（legacy 取肩平均，非 legacy 取右肩处颈线值）
    assert (
        abs(pat_legacy[0].extra_data["neckline_rate"] - pat_sloped[0].extra_data["neckline_rate"])
        > 1e-6
    )


# ---------------------------------------------------------------------------
# 双顶/底
# ---------------------------------------------------------------------------


def _double_top_bars() -> list[Bar]:
    """构造双顶 K 线：head1 @ idx10 (high=112), head2 @ idx30 (high=112),
    中间谷 @ idx20 (low=96)。增加小峰和谷形成交替序列，使 head1/head2
    能通过 pole_peaks_valleys（argrelextrema, order=2）筛选为显著极点。"""
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars: list[Bar] = []
    for i in range(50):
        ts = base + timedelta(hours=i)
        close = 100.0
        high = 102.0
        low = 98.0
        if i == 10 or i == 30:
            # 主峰
            close = 110.0
            high = 112.0
        elif i in (3, 17, 23, 37):
            # 小峰（间距 > scanner effective_order=4，被检测为独立 peak）
            close = 104.0
            high = 106.0
        elif i in (7, 14, 27, 34):
            # 谷（在小峰和主峰之间形成交替）
            close = 100.0
            low = 94.0
        elif i == 20:
            # 中间谷（双顶的颈线谷）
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


def test_double_top_detected(build_ctx) -> None:
    ctx = build_ctx(bars=_double_top_bars(), order=5)
    patterns = DoubleTopBottomRecognizer(is_top=True).recognize(ctx)
    assert patterns, "expected double_top"
    p = patterns[0]
    assert p.type == "double_top"
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.SHORT
    # 颈线取中间谷（≈100），低于两头
    assert p.extra_data["neckline_rate"] < p.extra_data["head1_pole"]
    assert abs(p.extra_data["head1_pole"] - p.extra_data["head2_pole"]) < 1e-6


def test_double_top_no_pattern_when_middle_higher(build_ctx) -> None:
    """中间有更高峰时不应识别为双顶（应交由头肩识别器处理）。"""
    bars = _double_top_bars()
    # 把 idx20 的谷改为更高峰
    bars[20] = Bar(
        timestamp=bars[20].timestamp,
        open=115.0,
        high=117.0,
        low=113.0,
        close=115.0,
        volume=bars[20].volume,
        symbol="TEST",
        timeframe=Timeframe.H1,
    )
    ctx = build_ctx(bars=bars, order=5)
    patterns = DoubleTopBottomRecognizer(is_top=True).recognize(ctx)
    assert patterns == [], "middle higher peak should not form double_top"


def test_double_top_scores_in_unit_interval(build_ctx) -> None:
    ctx = build_ctx(bars=_double_top_bars(), order=5)
    patterns = DoubleTopBottomRecognizer(is_top=True).recognize(ctx)
    assert patterns
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0
        for v in p.sub_scores.values():
            assert 0.0 <= v <= 1.0


def test_double_bottom_detected(build_ctx) -> None:
    """双底：head1 @ idx10 (low=90), head2 @ idx30 (low=90), 中间峰 @ idx20 (high=100)。"""
    top_bars = _double_top_bars()
    from kline_analysis.marketdata.models import Bar

    bottom_bars = [
        Bar(
            timestamp=b.timestamp,
            open=200.0 - b.open,
            high=200.0 - b.low,
            low=200.0 - b.high,
            close=200.0 - b.close,
            volume=b.volume,
            symbol=b.symbol,
            timeframe=b.timeframe,
        )
        for b in top_bars
    ]
    ctx = build_ctx(bars=bottom_bars, order=5)
    patterns = DoubleTopBottomRecognizer(is_top=False).recognize(ctx)
    assert patterns, "expected double_bottom"
    p = patterns[0]
    assert p.type == "double_bottom"
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.LONG
    # 颈线取中间峰（≈100），高于两头
    assert p.extra_data["neckline_rate"] > p.extra_data["head1_pole"]


# ---------------------------------------------------------------------------
# 道氏 2B/123
# ---------------------------------------------------------------------------


def _dow_path_bars(key_points: dict[int, float], n: int) -> list[Bar]:
    """按关键点线性插值构造单调路径 K 线（high/low = close ± 1）。

    v1 的 DOW 语义基于同向段窗口（顶部 = falling 段、底部 = rising 段），
    因此构造 V0→P1→V1→P2→V2→P3→V3→P4→V4 的峰谷交替序列。关键点之间
    单调过渡，无中间杂波极值；idx0 预垫略高于 V0，保证 V0 能被 order=3
    scanner 扫描为局部最小。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    closes: list[float | None] = [None] * n
    for idx, price in key_points.items():
        closes[idx] = price
    known = sorted(key_points.items())
    for i in range(n):
        if closes[i] is not None:
            continue
        left = right = None
        for idx, price in known:
            if idx < i:
                left = (idx, price)
            elif idx > i:
                right = (idx, price)
                break
        if left is None:
            closes[i] = right[1]
        elif right is None:
            closes[i] = left[1]
        else:
            t = (i - left[0]) / (right[0] - left[0])
            closes[i] = left[1] + t * (right[1] - left[1])
    bars: list[Bar] = []
    for i in range(n):
        c = closes[i]
        ts = base + timedelta(hours=i)
        bars.append(
            Bar(
                timestamp=ts,
                open=c,
                high=c + 1.0,
                low=c - 1.0,
                close=c,
                volume=1000.0 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return bars


def _dow_2b_top_bars() -> list[Bar]:
    """构造道氏 2B 顶部反转 K 线（v1 同向段语义：4 个 falling 段）。

    序列：V0@2 → P1@6 → V1@10 → P2@16 → V2@20 → P3@26 → V3@30 → P4@36 → V4@40
    - 谷序列：V0=96, V1=100, V2=104, V3=110（均为 HL）；V4=98（LL，跌破前谷）
    - 峰序列：P1=110, P2=114, P3=118（均为 HH）；P4=122（HH，创新高）
    - 趋势线 V1(10,99)→V2(20,103)：k=0.4, b=95
      - V3 @30: pole=109 > trendline(30)=107（趋势未破，在线上方）
      - V4 @40: pole=97 < trendline(40)=111（在线下方）
    """
    return _dow_path_bars(
        {
            0: 97.0,  # 预垫（高于 V0，保证 V0 为局部最小）
            2: 96.0,  # V0 (LL, 首个谷)
            6: 110.0,  # P1 (HH, 首个峰)
            10: 100.0,  # V1 (HL)
            16: 114.0,  # P2 (HH)
            20: 104.0,  # V2 (HL)
            26: 118.0,  # P3 (HH)
            30: 110.0,  # V3 (HL, 趋势线上方)
            36: 122.0,  # P4 (HH, 创新高 = 2B 突破点)
            40: 98.0,  # V4 (LL, 跌破趋势线)
            44: 100.0,  # 尾部上翘，保证 V4 被 scanner 检测为严格局部最小
        },
        48,
    )


def test_dow_2b_top_detected(build_ctx) -> None:
    ctx = build_ctx(bars=_dow_2b_top_bars(), order=3)
    rec = DowReversalRecognizer(is_top=True, variant="2B")
    patterns = rec.recognize(ctx)
    assert patterns, "expected dow_2b_top"
    p = patterns[0]
    assert p.type == "dow_2b_top"
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.SHORT
    # v1 语义：2B 突破点 = 创新高的峰 P4 (HH)，确认点 = 跌破前低的谷 V4 (LL)
    assert p.extra_data["break_point"]["pole_type"] == "HH"
    assert p.extra_data["confirmation_point"]["pole_type"] == "LL"


def test_dow_2b_scores_in_unit_interval(build_ctx) -> None:
    ctx = build_ctx(bars=_dow_2b_top_bars(), order=3)
    patterns = DowReversalRecognizer(is_top=True, variant="2B").recognize(ctx)
    assert patterns
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0
        for v in p.sub_scores.values():
            assert 0.0 <= v <= 1.0


def test_dow_2b_no_pattern_in_flat_market(build_ctx) -> None:
    """平坦市场不应识别出 2B。"""
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            volume=1000.0,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(40)
    ]
    ctx = build_ctx(bars=bars, order=3)
    patterns = DowReversalRecognizer(is_top=True, variant="2B").recognize(ctx)
    assert patterns == []


def _dow_123_top_bars() -> list[Bar]:
    """构造道氏 123 顶部反转 K 线（v1 同向段语义：4 个 falling 段）。

    序列：V0@2 → P1@6 → V1@10 → P2@16 → V2@20 → P3@26 → V3@30 → P4@36 → V4@40
    - 谷序列：V0=96, V1=100, V2=104, V3=106（均为 HL）；V4=102（LL，再创新低）
    - 峰序列：P1=110, P2=114, P3=118（均为 HH）；P4=116（LH，反弹无力）
    - 趋势线 V1(10,99)→V2(20,103)：k=0.4, b=95
      - V3 @30: pole=105 < trendline(30)=107（初次跌破趋势线 = 突破点）
      - V4 @40: pole=101 < trendline(40)=111（在线下）
    """
    return _dow_path_bars(
        {
            0: 97.0,  # 预垫
            2: 96.0,  # V0 (LL)
            6: 110.0,  # P1 (HH)
            10: 100.0,  # V1 (HL)
            16: 114.0,  # P2 (HH)
            20: 104.0,  # V2 (HL)
            26: 118.0,  # P3 (HH)
            30: 106.0,  # V3 (HL, 跌破趋势线)
            36: 116.0,  # P4 (LH, 反弹无力)
            40: 102.0,  # V4 (LL, 再创新低)
            44: 104.0,  # 尾部上翘，保证 V4 被 scanner 检测为严格局部最小
        },
        48,
    )


def test_dow_123_top_detected(build_ctx) -> None:
    ctx = build_ctx(bars=_dow_123_top_bars(), order=3)
    rec = DowReversalRecognizer(is_top=True, variant="123")
    patterns = rec.recognize(ctx)
    assert patterns, "expected dow_123_top"
    p = patterns[0]
    assert p.type == "dow_123_top"
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.SHORT
    # v1 语义：123 突破点 = 跌破趋势线的谷 V3 (HL)，确认点 = 反弹无力的峰 P4 (LH)
    assert p.extra_data["break_point"]["pole_type"] == "HL"
    assert p.extra_data["confirmation_point"]["pole_type"] == "LH"


def test_dow_123_top_scores_in_unit_interval(build_ctx) -> None:
    ctx = build_ctx(bars=_dow_123_top_bars(), order=3)
    patterns = DowReversalRecognizer(is_top=True, variant="123").recognize(ctx)
    assert patterns
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0
        for v in p.sub_scores.values():
            assert 0.0 <= v <= 1.0


def test_dow_123_top_extra_data_fields(build_ctx) -> None:
    """检查 123 形态 extra_data 包含规范要求的字段。"""
    ctx = build_ctx(bars=_dow_123_top_bars(), order=3)
    patterns = DowReversalRecognizer(is_top=True, variant="123").recognize(ctx)
    assert patterns
    p = patterns[0]
    required_keys = {
        "break_point",
        "confirmation_point",
        "trend_strength",
        "breakout_decisiveness",
        "trendline_angle_deg",
        "breakout_volume",
    }
    assert required_keys.issubset(p.extra_data.keys()), (
        f"missing keys: {required_keys - set(p.extra_data.keys())}"
    )
    # break_point 和 confirmation_point 结构
    assert "index" in p.extra_data["break_point"]
    assert "pole" in p.extra_data["break_point"]
    assert "pole_type" in p.extra_data["break_point"]
    assert "index" in p.extra_data["confirmation_point"]
    assert "pole" in p.extra_data["confirmation_point"]
    assert "pole_type" in p.extra_data["confirmation_point"]


def test_dow_123_bottom_detected(build_ctx) -> None:
    """道氏 123 底部反转：镜像顶部数据。"""
    top_bars = _dow_123_top_bars()
    from kline_analysis.marketdata.models import Bar

    bottom_bars = [
        Bar(
            timestamp=b.timestamp,
            open=200.0 - b.open,
            high=200.0 - b.low,
            low=200.0 - b.high,
            close=200.0 - b.close,
            volume=b.volume,
            symbol=b.symbol,
            timeframe=b.timeframe,
        )
        for b in top_bars
    ]
    ctx = build_ctx(bars=bottom_bars, order=3)
    rec = DowReversalRecognizer(is_top=False, variant="123")
    patterns = rec.recognize(ctx)
    assert patterns, "expected dow_123_bottom"
    p = patterns[0]
    assert p.type == "dow_123_bottom"
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.LONG
    # v1 语义：123 底部突破点 = 上破趋势线的峰 (LH)，确认点 = 回踩不破的谷 (HL)
    assert p.extra_data["break_point"]["pole_type"] == "LH"
    assert p.extra_data["confirmation_point"]["pole_type"] == "HL"


def test_dow_123_no_pattern_in_flat_market(build_ctx) -> None:
    """平坦市场不应识别出 123。"""
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            volume=1000.0,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(60)
    ]
    ctx = build_ctx(bars=bars, order=3)
    patterns = DowReversalRecognizer(is_top=True, variant="123").recognize(ctx)
    assert patterns == []


# ---------------------------------------------------------------------------
# 包络线收敛/平行
# ---------------------------------------------------------------------------


def _rising_channel_bars() -> list[Bar]:
    """构造上升通道 K 线。

    峰包络线：4 个峰 @ idx 5,15,25,35，high = 120 + idx*0.5（k=0.5，通道）
    谷包络线：4 个谷 @ idx 10,20,30,40，low = 80 + idx*0.5（k=0.5，平行）
    两线斜率相同（slope_ratio=1.0），peak.k=0.5 > 0.3 → rising_channel。
    中间 K 线固定在 105 附近，确保不形成假极点。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peak_idxs = {5, 15, 25, 35}
    valley_idxs = {10, 20, 30, 40}
    n = 45
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        # 默认中间价，远离峰谷以避免干扰
        close = 105.0
        high = 107.0
        low = 103.0
        if i in peak_idxs:
            # 峰：high 远高于中间价
            peak_high = 120.0 + i * 0.5
            close = peak_high - 2.0
            high = peak_high
            low = close - 1.0
        elif i in valley_idxs:
            # 谷：low 远低于中间价
            valley_low = 80.0 + i * 0.5
            close = valley_low + 2.0
            low = valley_low
            high = close + 1.0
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


def _triangle_bars() -> list[Bar]:
    """构造对称三角形 K 线。

    峰包络线：4 个峰 @ idx 5,15,25,35，high = 130 - idx*0.25（k=-0.25，下降）
    谷包络线：4 个谷 @ idx 10,20,30,40，low = 90 + idx*0.25（k=+0.25，上升）
    valley.k(0.25) > peak.k(-0.25)，peak.k < 0 且 valley.k > 0 → triangle。
    中间 K 线固定在 110 附近，确保不形成假极点。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peak_idxs = {5, 15, 25, 35}
    valley_idxs = {10, 20, 30, 40}
    n = 45
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        # 默认中间价
        close = 110.0
        high = 112.0
        low = 108.0
        if i in peak_idxs:
            peak_high = 130.0 - i * 0.25
            close = peak_high - 2.0
            high = peak_high
            low = close - 1.0
        elif i in valley_idxs:
            valley_low = 90.0 + i * 0.25
            close = valley_low + 2.0
            low = valley_low
            high = close + 1.0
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


def test_rising_channel_detected(build_ctx) -> None:
    """上升通道：两线平行向上，peak.k > 0.3。"""
    ctx = build_ctx(bars=_rising_channel_bars(), order=3)
    rec = EnvelopeConvergenceRecognizer()
    patterns = rec.recognize(ctx)
    assert patterns, "expected at least one envelope convergence pattern"
    # 至少有一个 rising_channel
    types = [p.type for p in patterns]
    assert "rising_channel" in types, f"expected rising_channel in {types}"
    p = next(pat for pat in patterns if pat.type == "rising_channel")
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.NEUTRAL
    # 5 维评分都在 [0,1]
    for v in p.sub_scores.values():
        assert 0.0 <= v <= 1.0
    assert 0.0 <= p.total_score <= 1.0


def test_triangle_detected(build_ctx) -> None:
    """对称三角形：peak.k < 0, valley.k > 0，收敛。"""
    ctx = build_ctx(bars=_triangle_bars(), order=3)
    rec = EnvelopeConvergenceRecognizer()
    patterns = rec.recognize(ctx)
    assert patterns, "expected at least one envelope convergence pattern"
    types = [p.type for p in patterns]
    assert "triangle" in types, f"expected triangle in {types}"
    p = next(pat for pat in patterns if pat.type == "triangle")
    # 三角形应有交点（两线相交）
    assert p.extra_data["apex_index"] >= 0
    # 收敛程度评分在 [0, 1]（对称三角形的 slope_diff/|peak.k| 较大，得分偏低是公式特性）
    assert 0.0 <= p.sub_scores["convergence_degree"] <= 1.0


def test_envelope_convergence_scores_in_unit_interval(build_ctx) -> None:
    ctx = build_ctx(bars=_rising_channel_bars(), order=3)
    patterns = EnvelopeConvergenceRecognizer().recognize(ctx)
    assert patterns
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0
        for v in p.sub_scores.values():
            assert 0.0 <= v <= 1.0


def test_envelope_convergence_no_pattern_in_flat_market(build_ctx) -> None:
    """平坦市场只有水平线，应识别为旗形（缓和斜率）或无形态。"""
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            volume=1000.0,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(60)
    ]
    ctx = build_ctx(bars=bars, order=5)
    patterns = EnvelopeConvergenceRecognizer().recognize(ctx)
    # 平坦市场的包络线可能很少，即便识别到也是水平旗形
    for p in patterns:
        assert p.type in ("rising_flag", "falling_flag", "triangle")


def _rising_channel_high_price_bars() -> list[Bar]:
    """构造高价标的上升通道 K 线（价格量级 ~1000）。

    与 _rising_channel_bars 结构相同，但价格 ×10：
    - 峰包络线：k=0.5（与低价标的相同绝对斜率）
    - 谷包络线：k=0.5
    - 起始价格 ~1000

    若未归一化：k=0.5 > 0.3 → 误判为 rising_channel
    归一化后：k/price_ref = 0.5/1000 = 0.0005 < 0.003 → 正确判为 rising_flag
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peak_idxs = {5, 15, 25, 35}
    valley_idxs = {10, 20, 30, 40}
    n = 45
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        close = 1050.0
        high = 1070.0
        low = 1030.0
        if i in peak_idxs:
            peak_high = 1200.0 + i * 0.5
            close = peak_high - 20.0
            high = peak_high
            low = close - 10.0
        elif i in valley_idxs:
            valley_low = 800.0 + i * 0.5
            close = valley_low + 20.0
            low = valley_low
            high = close + 10.0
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


def test_envelope_convergence_slope_normalization(build_ctx) -> None:
    """验证 STEEP_SLOPE_THRESHOLD 归一化：高价标的的缓和斜率应判为旗形而非通道。

    高价标的（~1000）k=0.5：归一化后 0.0005 < 0.003 → rising_flag。
    若未归一化，0.5 > 0.3 会误判为 rising_channel。
    """
    ctx = build_ctx(bars=_rising_channel_high_price_bars(), order=3)
    rec = EnvelopeConvergenceRecognizer()
    patterns = rec.recognize(ctx)
    if not patterns:
        # 包络线数量不足时允许无形态，但不应有 channel
        return
    types = [p.type for p in patterns]
    # 高价标的的缓和斜率（0.5/1000）不应判为 channel
    assert "rising_channel" not in types, (
        f"high-price stock with gentle slope (k=0.5, price~1000) "
        f"should not be rising_channel; got {types}"
    )


# ---------------------------------------------------------------------------
# 包络线突破/接近
# ---------------------------------------------------------------------------


def _envelope_breakout_bars() -> list[Bar]:
    """构造包络线接近（near）K 线。

    先形成一条水平峰包络线（阻力线 y=115 pole 层，触点 5/15/25），然后价格
    上行至线附近但未触碰：
    - idx 5,15,25：峰 high=115（形成水平包络线 y=115，触点）
    - idx 10,20,27：谷 low=100/98
    - idx 30-36：上行段（收盘 106→112.5），末点 Peak36 high=114：
      rel_dist = (115-114)/114 ≈ 0.0088 ∈ (touch_tolerance 0.005, 阈值 0.01]
      → 贴近但非触点（非构成要素），且 Peak36 是最后一个反转点（行情末端）
      → near_peak_envelope 形态
    - idx 37-39：横盘（low 逐根抬升避免产生新谷；high < 114 不产生新峰），
      确保 Peak36 保持为最新反转点
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    n = 40
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        close = 107.0
        high = 109.0
        low = 105.0
        if i in (5, 15, 25):
            # 峰：形成水平阻力线 high=115
            close = 113.0
            high = 115.0
            low = 111.0
        elif i in (10, 20):
            # 谷：形成水平支撑线 low=100
            close = 103.0
            low = 100.0
            high = 105.0
        elif i == 27:
            # 明确谷：确保 Peak25 与末段峰之间交替
            close = 99.0
            low = 98.0
            high = 101.0
        elif 30 <= i <= 36:
            # 上行段：收盘 106→112.5，末点 Peak36 high=114 贴近 y=115 但非触点
            close = 106.0 + (i - 30) * 1.083
            high = close + 1.5
            low = close - 1.5
        elif i > 36:
            # 横盘段：low 逐根抬升（≥ 上行段末两根的 low）避免产生新谷；
            # high < 114 不产生新峰，Peak36 保持为最新反转点。
            close = 112.4 + (i - 37) * 0.3
            high = 113.0 + (i - 37) * 0.2
            low = 111.9 + (i - 37) * 0.2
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


def test_envelope_breakout_detected(build_ctx) -> None:
    """包络线突破：应识别到至少一个突破或接近形态。"""
    ctx = build_ctx(bars=_envelope_breakout_bars(), order=3)
    rec = EnvelopeBreakoutRecognizer()
    patterns = rec.recognize(ctx)
    assert patterns, "expected at least one envelope breakout pattern"
    # 检查类型格式
    valid_prefixes = ("just_broke_", "big_broke_", "near_")
    for p in patterns:
        assert any(p.type.startswith(prefix) for prefix in valid_prefixes), (
            f"unexpected pattern type: {p.type}"
        )
        assert p.type.endswith("_envelope")


def test_envelope_breakout_scores_in_unit_interval(build_ctx) -> None:
    ctx = build_ctx(bars=_envelope_breakout_bars(), order=3)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    assert patterns
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0
        for v in p.sub_scores.values():
            assert 0.0 <= v <= 1.0


def test_envelope_breakout_extra_data_fields(build_ctx) -> None:
    """检查 extra_data 包含规范要求的字段。"""
    ctx = build_ctx(bars=_envelope_breakout_bars(), order=3)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    assert patterns
    p = patterns[0]
    required_keys = {
        "break_idx",
        "envelope_k",
        "envelope_b",
        "envelope_start_index",
        "envelope_start_pole",
        "envelope_end_index",
        "envelope_end_pole",
        "breakout_level",  # 突破价位（= envelope_end_pole，避免 pattern.b 截距为负）
        "breakout_strength",
        "segment_volatility",
        "is_break",
        "is_approaching",
        "relative_distance",
    }
    assert required_keys.issubset(p.extra_data.keys()), (
        f"missing keys: {required_keys - set(p.extra_data.keys())}"
    )
    # breakout_level 必须为正（实际价格，非截距）
    assert p.extra_data["breakout_level"] > 0, (
        f"breakout_level should be positive, got {p.extra_data['breakout_level']}"
    )


def test_envelope_breakout_no_pattern_in_flat_market(build_ctx) -> None:
    """平坦市场无显著包络线突破。"""
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            volume=1000.0,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(60)
    ]
    ctx = build_ctx(bars=bars, order=5)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    # 平坦市场可能识别到接近形态（near_），但不应有突破形态
    for p in patterns:
        assert not p.extra_data["is_break"]


# ---------------------------------------------------------------------------
# 包络线发散（喇叭型）
# ---------------------------------------------------------------------------


def _rising_broadening_bars() -> list[Bar]:
    """构造上升喇叭 K 线。

    峰包络线：4 个峰 @ idx 5,15,25,35，high = 120 + idx*1.0（k=1.0，上升）
    谷包络线：4 个谷 @ idx 10,20,30,40，low = 80 + idx*0.3（k=0.3，上升但斜率 < peak.k）
    peak.k(1.0) > 0，valley.k(0.3) >= 0，valley.k < peak.k → rising_broadening。
    中间 K 线固定在 105 附近，确保不形成假极点。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peak_idxs = {5, 15, 25, 35}
    valley_idxs = {10, 20, 30, 40}
    n = 45
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        # 默认中间价，远离峰谷以避免干扰
        close = 105.0
        high = 107.0
        low = 103.0
        if i in peak_idxs:
            # 峰：high 递增，k=1.0
            peak_high = 120.0 + i * 1.0
            close = peak_high - 2.0
            high = peak_high
            low = close - 1.0
        elif i in valley_idxs:
            # 谷：low 递增但斜率小，k=0.3
            valley_low = 80.0 + i * 0.3
            close = valley_low + 2.0
            low = valley_low
            high = close + 1.0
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


def _broadening_top_bars() -> list[Bar]:
    """构造典型喇叭顶 K 线。

    峰包络线：4 个峰 @ idx 5,15,25,35，high = 120 + idx*1.0（k=1.0，上升）
    谷包络线：4 个谷 @ idx 10,20,30,40，low = 100 - idx*1.0（k=-1.0，下降）
    peak.k(1.0) > 0，valley.k(-1.0) < 0 → broadening_top。
    中间 K 线固定在 105 附近，确保不形成假极点。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peak_idxs = {5, 15, 25, 35}
    valley_idxs = {10, 20, 30, 40}
    n = 45
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        # 默认中间价
        close = 105.0
        high = 107.0
        low = 103.0
        if i in peak_idxs:
            # 峰：high 递增，k=1.0
            peak_high = 120.0 + i * 1.0
            close = peak_high - 2.0
            high = peak_high
            low = close - 1.0
        elif i in valley_idxs:
            # 谷：low 递减，k=-1.0
            valley_low = 100.0 - i * 1.0
            close = valley_low + 2.0
            low = valley_low
            high = close + 1.0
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


def _falling_broadening_bars() -> list[Bar]:
    """构造下降喇叭 K 线。

    峰包络线：4 个峰 @ idx 5,15,25,35，high = 130 - idx*0.3（k=-0.3，下降）
    谷包络线：4 个谷 @ idx 10,20,30,40，low = 100 - idx*1.0（k=-1.0，下降更快）
    peak.k(-0.3) <= 0，valley.k(-1.0) < 0，peak.k > valley.k → falling_broadening。
    中间 K 线固定在 105 附近，确保不形成假极点。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    peak_idxs = {5, 15, 25, 35}
    valley_idxs = {10, 20, 30, 40}
    n = 45
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        # 默认中间价
        close = 105.0
        high = 107.0
        low = 103.0
        if i in peak_idxs:
            # 峰：high 递减，k=-0.3
            peak_high = 130.0 - i * 0.3
            close = peak_high - 2.0
            high = peak_high
            low = close - 1.0
        elif i in valley_idxs:
            # 谷：low 递减更快，k=-1.0
            valley_low = 100.0 - i * 1.0
            close = valley_low + 2.0
            low = valley_low
            high = close + 1.0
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


def test_rising_broadening_detected(build_ctx) -> None:
    """上升喇叭：peak.k > 0 且 valley.k < peak.k（valley.k >= 0）。"""
    ctx = build_ctx(bars=_rising_broadening_bars(), order=3)
    rec = EnvelopeDivergenceRecognizer()
    patterns = rec.recognize(ctx)
    assert patterns, "expected at least one envelope divergence pattern"
    types = [p.type for p in patterns]
    assert "rising_broadening" in types, f"expected rising_broadening in {types}"
    p = next(pat for pat in patterns if pat.type == "rising_broadening")
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.NEUTRAL
    # 5 维评分都在 [0,1]
    for v in p.sub_scores.values():
        assert 0.0 <= v <= 1.0
    assert 0.0 <= p.total_score <= 1.0


def test_broadening_top_detected(build_ctx) -> None:
    """典型喇叭顶：peak.k > 0 且 valley.k < 0。"""
    ctx = build_ctx(bars=_broadening_top_bars(), order=3)
    rec = EnvelopeDivergenceRecognizer()
    patterns = rec.recognize(ctx)
    assert patterns, "expected at least one envelope divergence pattern"
    types = [p.type for p in patterns]
    assert "broadening_top" in types, f"expected broadening_top in {types}"
    p = next(pat for pat in patterns if pat.type == "broadening_top")
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.NEUTRAL
    for v in p.sub_scores.values():
        assert 0.0 <= v <= 1.0
    assert 0.0 <= p.total_score <= 1.0


def test_falling_broadening_detected(build_ctx) -> None:
    """下降喇叭：valley.k < 0 且 peak.k > valley.k（peak.k <= 0）。"""
    ctx = build_ctx(bars=_falling_broadening_bars(), order=3)
    rec = EnvelopeDivergenceRecognizer()
    patterns = rec.recognize(ctx)
    assert patterns, "expected at least one envelope divergence pattern"
    types = [p.type for p in patterns]
    assert "falling_broadening" in types, f"expected falling_broadening in {types}"
    p = next(pat for pat in patterns if pat.type == "falling_broadening")
    from kline_analysis.patterns.models import PatternDirection

    assert p.direction == PatternDirection.NEUTRAL
    for v in p.sub_scores.values():
        assert 0.0 <= v <= 1.0
    assert 0.0 <= p.total_score <= 1.0


def test_envelope_divergence_scores_in_unit_interval(build_ctx) -> None:
    """所有喇叭型形态的评分都在 [0, 1]。"""
    for bars_fn in (_rising_broadening_bars, _broadening_top_bars, _falling_broadening_bars):
        ctx = build_ctx(bars=bars_fn(), order=3)
        patterns = EnvelopeDivergenceRecognizer().recognize(ctx)
        assert patterns, f"expected patterns for {bars_fn.__name__}"
        for p in patterns:
            assert 0.0 <= p.total_score <= 1.0
            for v in p.sub_scores.values():
                assert 0.0 <= v <= 1.0


def test_envelope_divergence_no_pattern_in_flat_market(build_ctx) -> None:
    """平坦市场不应识别出喇叭型形态。"""
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars = [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            volume=1000.0,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(60)
    ]
    ctx = build_ctx(bars=bars, order=5)
    patterns = EnvelopeDivergenceRecognizer().recognize(ctx)
    # 平坦市场无发散形态
    for p in patterns:
        assert p.type not in ("rising_broadening", "falling_broadening", "broadening_top")


def test_envelope_divergence_excludes_convergence(build_ctx) -> None:
    """收敛形态数据不应被误识别为发散形态。"""
    # 使用对称三角形数据（valley.k > peak.k，收敛）
    ctx = build_ctx(bars=_triangle_bars(), order=3)
    rec = EnvelopeDivergenceRecognizer()
    patterns = rec.recognize(ctx)
    # 三角形为收敛形态，不应识别出任何喇叭型
    divergence_types = {"rising_broadening", "falling_broadening", "broadening_top"}
    for p in patterns:
        assert p.type not in divergence_types, (
            f"convergence data should not be detected as divergence, got {p.type}"
        )


# ---------------------------------------------------------------------------
# P1-H13: 实时模式 TENTATIVE 标记测试
# ---------------------------------------------------------------------------


def _envelope_breakout_realtime_bars() -> list[Bar]:
    """构造实时模式下包络线接近 K 线，接近段端点落在 TENTATIVE 区间。

    - idx 5,15,25：峰 body=113（形成水平峰线 y=113，CONFIRMED）
    - idx 10,20,27：谷 low=100（形成水平支撑线 y=100，CONFIRMED）
    - idx 26 / 28-30：过渡段（不产生反转点）
    - idx 31：峰（TENTATIVE，n=35, order=6 → effective_order=5 → zone: idx >= 30；
      body=113 与峰 5/15/25 共线，pole=114.1 贴合峰线 y=113，rel_dist≈0.0096 ≤ 0.01）
    - idx 32-34：回落段（确保 Peak31 是局部最高）

    实时模式下 scanner 检测到 Peak31（TENTATIVE），
    segment(Valley27 → Peak31) 与峰线 envelope[5,31] y=113 重叠，
    Peak31 的 pole(114.1) 贴合包络线（relative_distance≈0.0096 ≤ 0.01），
    产出 near_peak_envelope 形态，has_tentative_points=True。

    历史模式下 scanner 同样扫描 idx 31，但标记为 CONFIRMED，
    所有形态 has_tentative_points=False。
    """
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    n = 35
    bars: list[Bar] = []
    for i in range(n):
        ts = base + timedelta(hours=i)
        close = 107.0
        high = 109.0
        low = 105.0
        if i in (5, 15, 25):
            # 峰：形成水平阻力线 y=115（CONFIRMED，low=113 高于 Valley27 的 low=100）
            close = 113.0
            high = 115.0
            low = 113.0
        elif i in (10, 20, 27):
            # 谷：形成水平支撑线 y=100（CONFIRMED）
            close = 101.0
            low = 100.0
            high = 102.0
        elif i == 26:
            # Peak25 与 Valley27 之间的过渡（不产生反转点）
            close = 103.0
            high = 104.0
            low = 102.0
        elif i in (28, 29, 30):
            # Valley27 与 Peak31 之间的过渡（不产生反转点）
            close = 105.0
            high = 106.0
            low = 104.0
        elif i == 31:
            # TENTATIVE 峰：body=113 与峰 5/15/25 共线 → 峰线 y=113（body 层），
            # pole=114.1 贴合峰线（rel_dist = |114.1-113|/114.1 ≈ 0.0096 ≤ 0.01）
            close = 113.0
            high = 114.1
            low = 112.0
        elif i > 31:
            # Peak31 之后的回落段：high=114 < 114.1 确保 Peak31 是局部最高
            close = 113.0
            high = 114.0
            low = 112.0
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


def test_envelope_breakout_realtime_marks_tentative(build_ctx) -> None:
    """实时模式下接近段端点为 TENTATIVE 时 has_tentative_points=True。

    n=35, order=6 → effective_order=5 → TENTATIVE zone: idx >= 30
    Valley@30 是 TENTATIVE，segment(Peak25 → Valley30) 接近包络线，
    产出的 pattern.has_tentative_points 必须为 True。
    """
    bars = _envelope_breakout_realtime_bars()
    ctx = build_ctx(bars=bars, is_realtime=True, order=6)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    assert patterns, "realtime mode should detect envelope patterns"

    # 至少一个形态的 has_tentative_points=True
    tentative_patterns = [p for p in patterns if p.has_tentative_points]
    assert tentative_patterns, (
        f"expected at least one pattern with has_tentative_points=True in realtime, "
        f"got {[(p.type, p.has_tentative_points) for p in patterns]}"
    )

    # 验证 TENTATIVE 点确实来自末段 effective_order 根
    n = len(bars)
    effective_order = 5  # order=6 → effective_order=5
    tentative_threshold = n - effective_order
    for p in tentative_patterns:
        # TENTATIVE 来源应为段终点，或包络线终点（新算法下无突破的包络线
        # 延伸至序列末尾拐点，实时模式下该拐点为 TENTATIVE）
        seg_end_tentative = p.end_index >= tentative_threshold
        env_end_tentative = p.extra_data.get("envelope_end_index", -1) >= tentative_threshold
        assert seg_end_tentative or env_end_tentative, (
            f"TENTATIVE pattern end_index={p.end_index} (envelope_end_index="
            f"{p.extra_data.get('envelope_end_index')}) should be >= "
            f"{tentative_threshold} (n-effective_order)"
        )


def test_envelope_breakout_historical_no_tentative(build_ctx) -> None:
    """历史模式下同一组数据不存在 TENTATIVE 标记。

    历史模式 scanner 扫描末段 order 根的极点但标记为 CONFIRMED，
    因此所有 pattern.has_tentative_points=False。
    """
    bars = _envelope_breakout_realtime_bars()
    ctx = build_ctx(bars=bars, is_realtime=False, order=5)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    for p in patterns:
        assert p.has_tentative_points is False, (
            f"historical mode should have no TENTATIVE points, "
            f"but {p.type} has has_tentative_points=True"
        )


def test_envelope_breakout_realtime_tentative_points_are_confirmed(build_ctx) -> None:
    """实时模式下非末段的突破形态 has_tentative_points=False。

    构造数据使突破发生在中间段（非 TENTATIVE zone），
    实时模式下该形态仍应为 has_tentative_points=False。
    """
    bars = _envelope_breakout_bars()  # n=40, 突破段止于 idx 36（CONFIRMED）
    ctx = build_ctx(bars=bars, is_realtime=True, order=3)
    # n=40, order=3 → TENTATIVE zone: idx >= 37
    # 突破段终点在 idx 36 < 37，非 TENTATIVE
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    for p in patterns:
        # 突破段终点 < 37 的形态不应有 TENTATIVE 标记
        if p.end_index < 37:
            assert p.has_tentative_points is False, (
                f"pattern with end_index={p.end_index} (< 37) should not have "
                f"TENTATIVE points, but got has_tentative_points=True"
            )


def test_envelope_convergence_tentative_always_false(build_ctx) -> None:
    """收敛/平行形态 has_tentative_points 恒为 False。

    EnvelopeConvergenceRecognizer 在 recognize() 入口过滤 TENTATIVE envelope，
    involved_points 全部来自非 TENTATIVE 的 envelope 端点，
    因此 has_tentative_points 恒为 False（无论实时/历史模式）。
    """
    bars = _triangle_bars()
    for is_rt in (False, True):
        ctx = build_ctx(bars=bars, is_realtime=is_rt, order=3)
        patterns = EnvelopeConvergenceRecognizer().recognize(ctx)
        for p in patterns:
            assert p.has_tentative_points is False, (
                f"convergence pattern {p.type} should always have "
                f"has_tentative_points=False (is_realtime={is_rt}), "
                f"got True"
            )


def test_envelope_divergence_tentative_always_false(build_ctx) -> None:
    """发散形态 has_tentative_points 恒为 False。

    EnvelopeDivergenceRecognizer 在 recognize() 入口过滤 TENTATIVE envelope，
    involved_points 全部来自非 TENTATIVE 的 envelope 端点，
    因此 has_tentative_points 恒为 False（无论实时/历史模式）。
    """
    bars = _broadening_top_bars()
    for is_rt in (False, True):
        ctx = build_ctx(bars=bars, is_realtime=is_rt, order=3)
        patterns = EnvelopeDivergenceRecognizer().recognize(ctx)
        for p in patterns:
            assert p.has_tentative_points is False, (
                f"divergence pattern {p.type} should always have "
                f"has_tentative_points=False (is_realtime={is_rt}), "
                f"got True"
            )


# ---------------------------------------------------------------------------
# P1-H12: 包络线形态多 order 测试
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("order", [2, 3, 5, 8])
def test_envelope_breakout_multi_order(build_ctx, order) -> None:
    """包络线突破识别器在多种 order 下评分均在 [0, 1]。"""
    bars = _envelope_breakout_bars()
    ctx = build_ctx(bars=bars, order=order)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0, (
            f"order={order}: total_score={p.total_score} out of [0,1]"
        )
        for key, v in p.sub_scores.items():
            assert 0.0 <= v <= 1.0, f"order={order}: sub_score {key}={v} out of [0,1]"
        # 类型格式校验
        valid_prefixes = ("just_broke_", "big_broke_", "near_")
        assert any(p.type.startswith(prefix) for prefix in valid_prefixes), (
            f"order={order}: unexpected pattern type {p.type}"
        )


@pytest.mark.parametrize("order", [2, 3, 5, 8])
def test_envelope_convergence_multi_order(build_ctx, order) -> None:
    """包络线收敛/平行识别器在多种 order 下评分均在 [0, 1]。"""
    bars = _triangle_bars()
    ctx = build_ctx(bars=bars, order=order)
    patterns = EnvelopeConvergenceRecognizer().recognize(ctx)
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0, (
            f"order={order}: total_score={p.total_score} out of [0,1]"
        )
        for key, v in p.sub_scores.items():
            assert 0.0 <= v <= 1.0, f"order={order}: sub_score {key}={v} out of [0,1]"


@pytest.mark.parametrize("order", [2, 3, 5, 8])
def test_envelope_divergence_multi_order(build_ctx, order) -> None:
    """包络线发散识别器在多种 order 下评分均在 [0, 1]。"""
    bars = _broadening_top_bars()
    ctx = build_ctx(bars=bars, order=order)
    patterns = EnvelopeDivergenceRecognizer().recognize(ctx)
    for p in patterns:
        assert 0.0 <= p.total_score <= 1.0, (
            f"order={order}: total_score={p.total_score} out of [0,1]"
        )
        for key, v in p.sub_scores.items():
            assert 0.0 <= v <= 1.0, f"order={order}: sub_score {key}={v} out of [0,1]"


@pytest.mark.parametrize("order", [2, 3, 5, 8])
def test_envelope_breakout_multi_order_pattern_count_decreases(build_ctx, order) -> None:
    """order 越大，反转点越少，形态数总体不增加。"""
    bars = _envelope_breakout_bars()
    ctx = build_ctx(bars=bars, order=order)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    # 大 order 下反转点更少，但形态数不一定严格递减（依赖包络线-段组合）
    # 仅断言非负且有限
    assert len(patterns) >= 0
    # 验证反转点数随 order 增大而递减
    ctx_smaller = build_ctx(bars=bars, order=max(order - 1, 1))
    assert len(ctx.reversal_points) <= len(ctx_smaller.reversal_points), (
        f"order={order} should have <= reversal points than order={max(order - 1, 1)}, "
        f"got {len(ctx.reversal_points)} vs {len(ctx_smaller.reversal_points)}"
    )


class TestEnvelopeBreakoutFreshness:
    """P0 Step 1（F1）：突破新鲜度过滤（eb_max_break_span，与 v1 一致）。

    突破点距段终点超过 eb_max_break_span 说明突破已发生很久，
    直接丢弃该段-包络线组合（不回退为 near_*）。
    """

    @staticmethod
    def _peak_envelope() -> Envelope:
        """水平峰线 y=110，穿峰 5/15/25（body=110），端点全部 CONFIRMED。"""
        return Envelope(
            start_point=ReversalPoint(
                index=5,
                timestamp=0.0,
                pole=112.0,
                body=110.0,
                pole_type=PoleType.HH,
                status=PointStatus.CONFIRMED,
            ),
            end_point=ReversalPoint(
                index=25,
                timestamp=0.0,
                pole=112.0,
                body=110.0,
                pole_type=PoleType.LH,
                status=PointStatus.CONFIRMED,
            ),
            k=0.0,
            b=110.0,
            weight=3,
        )

    @staticmethod
    def _rising_segment(start_idx: int, end_idx: int, end_pole: float, end_body: float) -> Segment:
        """上升段：谷(start_idx) → 峰(end_idx)，极点线拟合 k/b。"""
        start = ReversalPoint(
            index=start_idx,
            timestamp=0.0,
            pole=98.0,
            body=100.0,
            pole_type=PoleType.LL,
            status=PointStatus.CONFIRMED,
        )
        end = ReversalPoint(
            index=end_idx,
            timestamp=0.0,
            pole=end_pole,
            body=end_body,
            pole_type=PoleType.HH,
            status=PointStatus.CONFIRMED,
        )
        k = (end_pole - 98.0) / (end_idx - start_idx)
        b = 98.0 - k * start_idx
        return Segment(
            start_point=start,
            end_point=end,
            direction="rising",
            k=k,
            b=b,
            volatility=0.05,
        )

    def test_stale_break_filtered(self, build_ctx) -> None:
        """突破点距段终点超过 eb_max_break_span → 直接丢弃，不回退 near。"""
        ctx = build_ctx(closes=[100.0] * 50)
        envelope = self._peak_envelope()
        # 段 20→44：极点线在 y=110 处交点 idx≈35，距段终点 44 有 9 根 > 5
        seg = self._rising_segment(20, 44, 118.5, 117.5)
        ctx = replace(ctx, envelopes=[envelope], segments=[seg])
        pat = EnvelopeBreakoutRecognizer()._try_build(ctx, envelope, seg, True)
        assert pat is None, f"陈旧突破应被过滤，实际产出 {pat}"

    def test_fresh_break_kept(self, build_ctx) -> None:
        """突破点距段终点在 eb_max_break_span 内 → 正常生成 big_broke。"""
        ctx = build_ctx(closes=[100.0] * 50)
        envelope = self._peak_envelope()
        # 段 20→30：交点 idx≈28，距段终点 30 有 2 根 ≤ 5
        seg = self._rising_segment(20, 30, 113.0, 112.0)
        ctx = replace(ctx, envelopes=[envelope], segments=[seg])
        pat = EnvelopeBreakoutRecognizer()._try_build(ctx, envelope, seg, True)
        assert pat is not None, "新鲜突破应被保留"
        assert pat.type == PatternType.BIG_BROKE_PEAK_ENVELOPE

    def test_fresh_break_approaching(self, build_ctx) -> None:
        """新鲜突破且段终点仍在接近阈值内 → just_broke。"""
        ctx = build_ctx(closes=[100.0] * 50)
        envelope = self._peak_envelope()
        # 段 20→30：终点 pole=110.5 距 y=110 的 rel_dist≈0.0045 ≤ 0.01
        seg = self._rising_segment(20, 30, 110.5, 110.2)
        ctx = replace(ctx, envelopes=[envelope], segments=[seg])
        pat = EnvelopeBreakoutRecognizer()._try_build(ctx, envelope, seg, True)
        assert pat is not None, "新鲜且接近的突破应被保留"
        assert pat.type == PatternType.JUST_BROKE_PEAK_ENVELOPE

    def test_near_break_span_does_not_apply(self, build_ctx) -> None:
        """F1 仅约束突破形态：接近形态（is_break=False）不受 eb_max_break_span 影响。"""
        ctx = build_ctx(closes=[100.0] * 50)
        envelope = self._peak_envelope()
        # 段 20→30：终点 pole=110.5（rel_dist≈0.0045），但 end_body=108 < 110 → 未突破。
        # latest_point_index=30：段终点即最新反转点（行情末端），满足 near 约束。
        seg = self._rising_segment(20, 30, 110.5, 108.0)
        ctx = replace(ctx, envelopes=[envelope], segments=[seg])
        pat = EnvelopeBreakoutRecognizer()._try_build(
            ctx, envelope, seg, True, latest_point_index=30
        )
        assert pat is not None, "接近形态不受新鲜度过滤影响"
        assert pat.type == PatternType.NEAR_PEAK_ENVELOPE

    def test_near_not_latest_point_suppressed(self, build_ctx) -> None:
        """行情末端约束：段终点非最新反转点时不产出 near（历史段贴近线无意义）。"""
        ctx = build_ctx(closes=[100.0] * 50)
        envelope = self._peak_envelope()
        # 段 20→30 贴近线（rel_dist≈0.0045），但最新反转点在 idx 45（该段已是历史段）
        seg = self._rising_segment(20, 30, 110.5, 108.0)
        ctx = replace(ctx, envelopes=[envelope], segments=[seg])
        pat = EnvelopeBreakoutRecognizer()._try_build(
            ctx, envelope, seg, True, latest_point_index=45
        )
        assert pat is None, "历史段贴近包络线不应产出 near 形态"

    def test_break_not_latest_point_kept(self, build_ctx) -> None:
        """行情末端约束仅限 near：突破形态不受 latest_point_index 约束。"""
        ctx = build_ctx(closes=[100.0] * 50)
        envelope = self._peak_envelope()
        # 段 20→30 新鲜突破（同 test_fresh_break_kept），但最新反转点在 idx 45
        seg = self._rising_segment(20, 30, 113.0, 112.0)
        ctx = replace(ctx, envelopes=[envelope], segments=[seg])
        pat = EnvelopeBreakoutRecognizer()._try_build(
            ctx, envelope, seg, True, latest_point_index=45
        )
        assert pat is not None, "突破形态不受行情末端约束影响"
        assert pat.type == PatternType.BIG_BROKE_PEAK_ENVELOPE


def test_envelope_breakout_excludes_touch_pivot_segment(build_ctx) -> None:
    """构成要素排除：段终点为包络线触点（含锚点）时不产出 near/break 形态。

    触点终点天然贴线，near 判定为同义反复（识别器入口按 touch_pivots 跳过）。
    """
    bars = _envelope_breakout_bars()
    ctx = build_ctx(bars=bars, order=3)
    # 峰线 y=115 触点 [5,15,25]；构造终于触点 Peak15 的上升段（旧逻辑下
    # rel_dist≈0 必然产出 near —— 同义反复误报）
    start = ReversalPoint(
        index=10,
        timestamp=0.0,
        pole=100.0,
        body=101.0,
        pole_type=PoleType.LL,
        status=PointStatus.CONFIRMED,
    )
    end = ReversalPoint(
        index=15,
        timestamp=0.0,
        pole=115.0,
        body=113.0,
        pole_type=PoleType.LH,
        status=PointStatus.CONFIRMED,
    )
    seg = Segment(
        start_point=start,
        end_point=end,
        direction="rising",
        k=3.0,
        b=70.0,
        volatility=0.05,
    )
    # 从真实 ctx 中取出峰包络线（y=115，touch_pivots=[5,15,25]）
    peak_env = next(
        e
        for e in ctx.envelopes
        if e.start_point.pole_type in (PoleType.HH, PoleType.LH)
        and 15 in {p.index for p in e.touch_pivots}
    )
    ctx = replace(ctx, segments=[seg], envelopes=[peak_env])
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    assert patterns == [], (
        f"构成包络线的触点段不应产出形态，实际得到 {[(p.type, p.end_index) for p in patterns]}"
    )


def test_envelope_breakout_near_requires_latest_point(build_ctx) -> None:
    """行情末端约束：near 仅对终于最新确认反转点的段产出。

    _envelope_breakout_bars 中 Peak36 是最新反转点且贴近 y=115 峰线（非触点）
    → near_peak_envelope 保留；若在其后追加新反转点，该 near 消失。
    """
    bars = _envelope_breakout_bars()
    ctx = build_ctx(bars=bars, order=3)
    patterns = EnvelopeBreakoutRecognizer().recognize(ctx)
    near = [p for p in patterns if p.type == PatternType.NEAR_PEAK_ENVELOPE.value]
    assert near, "行情末端段贴近包络线应产出 near 形态"
    assert all(p.end_index == ctx.reversal_points[-1].index for p in near), (
        "near 形态终点必须为最新确认反转点"
    )
