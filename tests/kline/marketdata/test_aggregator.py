"""aggregate_bars 测试。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from kline_analysis.marketdata.aggregator import aggregate_bars
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe


def _make_h1_bars(n: int = 8, base_ts: datetime | None = None) -> BarArray:
    if base_ts is None:
        base_ts = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)  # 周一
    bars = []
    for i in range(n):
        bars.append(
            Bar(
                timestamp=base_ts + timedelta(hours=i),
                open=100 + i,
                high=105 + i,
                low=95 + i,
                close=102 + i,
                volume=100 + i,
                symbol="TEST",
                timeframe=Timeframe.H1,
            )
        )
    return BarArray.from_bars(bars)


class TestAggregateH1ToH4:
    def test_basic_aggregation(self):
        bars = _make_h1_bars(8)
        result = aggregate_bars(bars, Timeframe.H4)
        assert len(result) == 2

    def test_ohlc_correct(self):
        bars = _make_h1_bars(4)
        result = aggregate_bars(bars, Timeframe.H4)
        assert len(result) == 1
        assert result[0].open == 100  # 首根 open
        assert result[0].high == 108  # max high = 105+3
        assert result[0].low == 95  # min low = 95
        assert result[0].close == 105  # 末根 close = 102+3
        assert result[0].volume == 100 + 101 + 102 + 103  # 求和

    def test_timeframe_set(self):
        bars = _make_h1_bars(4)
        result = aggregate_bars(bars, Timeframe.H4)
        assert result[0].timeframe == Timeframe.H4


class TestAggregateH1ToD1:
    def test_calendar_grouping(self):
        # 跨两天的 H1 K 线
        base = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
        bars = []
        # 第一天 0-23h
        for i in range(24):
            bars.append(
                Bar(
                    timestamp=base + timedelta(hours=i),
                    open=100,
                    high=105,
                    low=95,
                    close=102,
                    volume=10,
                    timeframe=Timeframe.H1,
                )
            )
        # 第二天 0-23h
        for i in range(24):
            bars.append(
                Bar(
                    timestamp=base + timedelta(hours=i + 24),
                    open=200,
                    high=205,
                    low=195,
                    close=202,
                    volume=20,
                    timeframe=Timeframe.H1,
                )
            )
        arr = BarArray.from_bars(bars)
        result = aggregate_bars(arr, Timeframe.D1)
        assert len(result) == 2
        assert result[0].open == 100
        assert result[1].open == 200


class TestEdgeCases:
    def test_empty(self):
        result = aggregate_bars(BarArray.from_bars([]), Timeframe.H4)
        assert len(result) == 0

    def test_same_or_higher_timeframe(self):
        bars = _make_h1_bars(4)
        # H1 -> M5 是反向，应原样返回
        result = aggregate_bars(bars, Timeframe.M5)
        assert len(result) == 4  # 原样返回

    def test_alignment_to_target_boundary(self):
        """源数据起始非目标周期边界时,应按目标周期边界对齐分组。

        例:H1→H4,H4 边界为 00:00/04:00/08:00/...
        若 H1 从 01:00 开始 8 根(01,02,03,04,05,06,07,08),
        应聚合为 [01-03], [04-07], [08] 三组,而非 [01-04] 与 [05-08] 两组。
        """
        # 从 01:00 开始的 8 根 H1,open 依次为 100..107
        base = datetime(2026, 1, 5, 1, 0, tzinfo=UTC)
        bars = _make_h1_bars(8, base_ts=base)
        result = aggregate_bars(bars, Timeframe.H4)
        # 应有 3 组:[01-03], [04-07], [08]
        assert len(result) == 3
        # 第一组 3 根(01,02,03),open=100
        assert result[0].open == 100
        # 第二组 4 根(04,05,06,07),open=103
        assert result[1].open == 103
        # 第三组 1 根(08),open=107
        assert result[2].open == 107
