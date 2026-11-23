"""BarArray 测试。"""

from __future__ import annotations

from datetime import UTC

import numpy as np
import pytest

from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.models import Bar, Timeframe


def _make_bars(n: int = 5) -> list[Bar]:
    from datetime import datetime, timedelta

    base = datetime(2026, 1, 1, tzinfo=UTC)
    return [
        Bar(
            timestamp=base + timedelta(hours=i),
            open=100 + i,
            high=105 + i,
            low=95 + i,
            close=102 + i,
            volume=1000 + i,
            amount=50000 + i,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        for i in range(n)
    ]


class TestFromBars:
    def test_construction(self):
        bars = _make_bars(5)
        arr = BarArray.from_bars(bars)
        assert len(arr) == 5
        assert arr.raw_bars == arr.merged_bars

    def test_empty(self):
        arr = BarArray.from_bars([])
        assert len(arr) == 0


class TestAccess:
    def test_getitem(self):
        arr = BarArray.from_bars(_make_bars(3))
        assert arr[0].open == 100
        assert arr[2].close == 104

    def test_getitem_out_of_bounds(self):
        """越界索引应抛 IndexError（tuple 语义）。"""
        arr = BarArray.from_bars(_make_bars(3))
        with pytest.raises(IndexError):
            arr[100]

    def test_negative_index(self):
        """负索引返回倒数对应位置的 bar（tuple 语义）。"""
        arr = BarArray.from_bars(_make_bars(3))
        assert arr[-1].open == 102  # 最后一根
        assert arr[-3].open == 100  # 第一根

    def test_negative_index_out_of_bounds(self):
        """越界负索引应抛 IndexError。"""
        arr = BarArray.from_bars(_make_bars(3))
        with pytest.raises(IndexError):
            arr[-100]

    def test_iter(self):
        arr = BarArray.from_bars(_make_bars(3))
        bars = list(arr)
        assert len(bars) == 3

    def test_len(self):
        arr = BarArray.from_bars(_make_bars(7))
        assert len(arr) == 7


class TestToStructArrays:
    def test_arrays_length(self):
        arr = BarArray.from_bars(_make_bars(5))
        opens, highs, lows, closes, volumes, amounts = arr.to_struct_arrays()
        assert len(opens) == 5
        assert len(highs) == 5

    def test_arrays_values(self):
        arr = BarArray.from_bars(_make_bars(3))
        opens, highs, lows, closes, volumes, amounts = arr.to_struct_arrays()
        np.testing.assert_allclose(opens, [100, 101, 102])
        np.testing.assert_allclose(closes, [102, 103, 104])
        np.testing.assert_allclose(volumes, [1000, 1001, 1002])

    def test_amounts_with_none(self):
        from datetime import datetime

        bars = [
            Bar(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=100,
                high=105,
                low=95,
                close=102,
                volume=1000,
                amount=None,
            )
        ]
        arr = BarArray.from_bars(bars)
        *_, amounts = arr.to_struct_arrays()
        assert np.isnan(amounts[0])

    def test_struct_arrays_cached(self):
        """P1: to_struct_arrays 多次调用返回同一 tuple 引用（cached_property 生效）。"""
        arr = BarArray.from_bars(_make_bars(5))
        first = arr.to_struct_arrays()
        second = arr.to_struct_arrays()
        # cached_property 命中后返回同一对象
        assert first is second, (
            "to_struct_arrays 应通过 cached_property 缓存结果，"
            "同一 BarArray 实例多次调用应返回同一 tuple 引用"
        )
        # 各数组也应为同一引用
        for a, b in zip(first, second, strict=True):
            assert a is b

    def test_struct_arrays_independent_per_instance(self):
        """P1: 不同 BarArray 实例的缓存相互独立。"""
        arr1 = BarArray.from_bars(_make_bars(3))
        arr2 = BarArray.from_bars(_make_bars(3))
        arrays1 = arr1.to_struct_arrays()
        arrays2 = arr2.to_struct_arrays()
        # 不同实例返回不同 tuple（不共享缓存）
        assert arrays1 is not arrays2
        # 但数值应一致
        np.testing.assert_allclose(arrays1[0], arrays2[0])


class TestSlice:
    def test_slice(self):
        arr = BarArray.from_bars(_make_bars(5))
        sub = arr.slice(1, 4)
        assert len(sub) == 3
        assert sub[0].open == 101

    def test_slice_preserves_raw(self):
        arr = BarArray.from_bars(_make_bars(5))
        sub = arr.slice(1, 3)
        assert len(sub.raw_bars) == 2

    def test_slice_invalid_range(self):
        """反向 slice（start >= end）返回空 BarArray，不抛异常。"""
        arr = BarArray.from_bars(_make_bars(5))
        sub = arr.slice(3, 1)
        assert len(sub) == 0
        assert sub.raw_bars == ()
        assert sub.merged_bars == ()

    def test_slice_empty_range(self):
        """start == end 的 slice 也返回空 BarArray。"""
        arr = BarArray.from_bars(_make_bars(5))
        sub = arr.slice(2, 2)
        assert len(sub) == 0

    def test_slice_single_bar(self):
        """单根 K 线数组的 slice 行为。"""
        arr = BarArray.from_bars(_make_bars(1))
        sub = arr.slice(0, 1)
        assert len(sub) == 1
        assert sub[0].open == 100


class TestAppend:
    def test_append_returns_new(self):
        from datetime import datetime

        arr = BarArray.from_bars(_make_bars(3))
        # 构造时间戳递增的 bar（比最后一根晚 1 小时）
        new_bar = Bar(
            timestamp=datetime(2026, 1, 1, 3, 0, tzinfo=UTC),
            open=103,
            high=108,
            low=98,
            close=105,
            volume=1003,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        new_arr = arr.append(new_bar)
        assert len(arr) == 3  # 原实例不变
        assert len(new_arr) == 4

    def test_append_to_single_bar(self):
        """单根 K 线数组追加新 bar 的行为。"""
        from datetime import datetime

        arr = BarArray.from_bars(_make_bars(1))
        # 构造时间戳递增的 bar（比第一根晚 1 小时）
        new_bar = Bar(
            timestamp=datetime(2026, 1, 1, 1, 0, tzinfo=UTC),
            open=110,
            high=115,
            low=105,
            close=112,
            volume=2000,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        new_arr = arr.append(new_bar)
        assert len(arr) == 1  # 原实例不变
        assert len(new_arr) == 2
        assert new_arr[0].open == 100
        assert new_arr[1].open == 110

    def test_append_to_empty(self):
        """空数组追加新 bar 的行为。"""
        from datetime import datetime

        arr = BarArray.from_bars([])
        new_bar = Bar(
            timestamp=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            open=100,
            high=105,
            low=95,
            close=102,
            volume=1000,
            symbol="TEST",
            timeframe=Timeframe.H1,
        )
        new_arr = arr.append(new_bar)
        assert len(arr) == 0  # 原实例不变
        assert len(new_arr) == 1
        assert new_arr[0].open == 100


class TestEmptyArray:
    """空 BarArray 的边界行为。"""

    def test_len_zero(self):
        arr = BarArray.from_bars([])
        assert len(arr) == 0

    def test_iter_empty(self):
        arr = BarArray.from_bars([])
        assert list(arr) == []

    def test_getitem_raises_index_error(self):
        """空数组任意索引访问均抛 IndexError。"""
        arr = BarArray.from_bars([])
        with pytest.raises(IndexError):
            arr[0]
        with pytest.raises(IndexError):
            arr[-1]

    def test_slice_returns_empty(self):
        """空数组的 slice 返回空 BarArray，不抛异常。"""
        arr = BarArray.from_bars([])
        sub = arr.slice(0, 1)
        assert len(sub) == 0
        assert sub.raw_bars == ()
        assert sub.merged_bars == ()

    def test_to_struct_arrays_empty(self):
        """空数组的 to_struct_arrays 返回长度为 0 的数组。"""
        arr = BarArray.from_bars([])
        arrays = arr.to_struct_arrays()
        assert all(len(a) == 0 for a in arrays)

    def test_construct_directly(self):
        """直接构造空 BarArray（无 raw/merged）的行为。"""
        arr = BarArray()
        assert len(arr) == 0
        assert list(arr) == []
