"""ZigZagScanner 测试。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe
from kline_analysis.structure.models import PointStatus, PoleType
from kline_analysis.structure.scanner import ZigZagScanner


def _make_wave_bars(n: int = 50) -> BarArray:
    """构造带有明显波峰波谷的 K 线序列。"""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars = []
    for i in range(n):
        # 正弦波：每 10 根一个完整周期
        wave = 10 * __import__("math").sin(i * 0.628)  # 2π/10
        bars.append(
            Bar(
                timestamp=base + timedelta(hours=i),
                open=100 + wave,
                high=100 + wave + 3,
                low=100 + wave - 3,
                close=100 + wave,
                volume=1000,
                timeframe=Timeframe.H1,
            )
        )
    return BarArray.from_bars(bars)


class TestZigZagScanner:
    def test_finds_peaks_and_valleys(self):
        bars = _make_wave_bars(50)
        scanner = ZigZagScanner()
        points = scanner.scan(bars, order=3)
        assert len(points) > 0
        # 应交替出现峰和谷
        for i in range(1, len(points)):
            prev_is_peak = points[i - 1].pole_type in (PoleType.HH, PoleType.LH)
            curr_is_peak = points[i].pole_type in (PoleType.HH, PoleType.LH)
            assert prev_is_peak != curr_is_peak

    def test_order_filters_small_swings(self):
        bars = _make_wave_bars(50)
        scanner = ZigZagScanner()
        points_small = scanner.scan(bars, order=2)
        points_large = scanner.scan(bars, order=8)
        # 更大的 order 应识别更少的极点
        assert len(points_large) <= len(points_small)

    def test_points_sorted_by_index(self):
        bars = _make_wave_bars(50)
        scanner = ZigZagScanner()
        points = scanner.scan(bars, order=3)
        for i in range(1, len(points)):
            assert points[i].index > points[i - 1].index

    def test_insufficient_bars(self):
        bars = _make_wave_bars(5)  # 少于 2*(order-1)+1
        scanner = ZigZagScanner()
        # order=4 -> effective_order=3 -> 2*3+1=7 > 5
        points = scanner.scan(bars, order=4)
        assert points == []

    def test_realtime_marks_tentative(self):
        """末段 effective_order 根内的极点应标记为 TENTATIVE。

        构造 10 根 K 线,峰值在 i=7,order=4 (effective_order=3):末段 3 根(i=7,8,9)中 i=7 是峰,
        i=7+3=10 >= n=10,故右侧不足 3 根,应标记 TENTATIVE。
        """
        base = datetime(2026, 1, 1, tzinfo=UTC)
        prices = [100, 101, 102, 103, 104, 105, 106, 107, 106, 105]
        bars = BarArray.from_bars(
            [
                Bar(
                    timestamp=base + timedelta(hours=i),
                    open=p,
                    high=p + 1,
                    low=p - 1,
                    close=p,
                    volume=1000,
                    timeframe=Timeframe.H1,
                )
                for i, p in enumerate(prices)
            ]
        )
        scanner = ZigZagScanner(is_realtime=True)
        # order=4 -> effective_order=3
        points = scanner.scan(bars, order=4)
        tentative_points = [p for p in points if p.status == PointStatus.TENTATIVE]
        assert tentative_points, "末段 effective_order 根内应有 TENTATIVE 极点"
        assert any(p.index == 7 for p in tentative_points), "i=7 应是 TENTATIVE 峰"
        # 所有 TENTATIVE 点的 index 都应在末段 effective_order 根内
        n = len(bars)
        assert all(p.index >= n - 3 for p in tentative_points)

    def test_historical_all_confirmed(self):
        bars = _make_wave_bars(50)
        scanner = ZigZagScanner(is_realtime=False)
        points = scanner.scan(bars, order=3)
        assert all(p.status == PointStatus.CONFIRMED for p in points)

    def test_pole_type_classification(self):
        bars = _make_wave_bars(50)
        scanner = ZigZagScanner()
        points = scanner.scan(bars, order=3)
        # 检查 pole_type 是否合理
        peaks = [p for p in points if p.pole_type in (PoleType.HH, PoleType.LH)]
        valleys = [p for p in points if p.pole_type in (PoleType.HL, PoleType.LL)]
        # 第一个 peak 应是 HH（无前值）
        if peaks:
            assert peaks[0].pole_type == PoleType.HH
        if valleys:
            assert valleys[0].pole_type == PoleType.LL  # 对齐 v1：首个 valley 为 LL
