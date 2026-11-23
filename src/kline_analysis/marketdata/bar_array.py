"""BarArray：跨模块统一数据表示。

依据 architecture.md §4.1 / §6.3 与 data-and-market plan §5.4。
内部维护 list + numpy 双视图，按需懒转换；``append`` 返回新实例以保护不可变性。
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, overload

import numpy as np

from .models import Bar

if TYPE_CHECKING:
    import builtins


@dataclass(frozen=True)
class BarArray:
    """K 线数组，跨模块统一数据表示。

    - ``raw_bars``：原始 K 线（未经包含处理）。
    - ``merged_bars``：包含处理后的 K 线（默认等于 raw_bars）。
    - ``to_struct_arrays``：返回 ``(opens, highs, lows, closes, volumes)`` numpy 视图，
      长度与 ``merged_bars`` 一致，供指标计算使用。
    - ``append`` / ``slice`` 返回新实例，不修改原对象（look-ahead 防护）。

    结构化数组缓存：``to_struct_arrays`` 在单次 pipeline 调用中会被 ATR / EMA /
    Vegas / Scanner 等多处重复请求（实测 7+ 次）。由于 ``BarArray`` 为 frozen
    dataclass，``merged_bars`` 不可变，结构化数组可在首次计算后通过
    ``cached_property`` 缓存，后续命中直接返回同一 tuple 引用，消除重复构造开销。
    """

    raw_bars: tuple[Bar, ...] = field(default_factory=tuple)
    merged_bars: tuple[Bar, ...] = field(default_factory=tuple)

    @classmethod
    def from_bars(cls, bars: list[Bar] | tuple[Bar, ...]) -> BarArray:
        """从 K 线列表构造。``merged_bars`` 默认等于 ``raw_bars``。"""
        raw = tuple(bars)
        return cls(raw_bars=raw, merged_bars=raw)

    @cached_property
    def _struct_arrays(self) -> tuple[np.ndarray, ...]:
        """懒构造并缓存结构化数组（P1 性能优化）。

        依据不可变性契约：``merged_bars`` 为 frozen tuple，``Bar`` 为 frozen dataclass，
        因此 ``_struct_arrays`` 在对象生命周期内取值不变，可安全缓存。
        所有调用方（ATR / EMA / Vegas / Scanner 等）均为只读访问，
        不存在就地修改返回数组的场景，缓存同一 tuple 引用是安全的。
        """
        n = len(self.merged_bars)
        opens: np.ndarray = np.empty(n, dtype=np.float64)
        highs: np.ndarray = np.empty(n, dtype=np.float64)
        lows: np.ndarray = np.empty(n, dtype=np.float64)
        closes: np.ndarray = np.empty(n, dtype=np.float64)
        volumes: np.ndarray = np.empty(n, dtype=np.float64)
        amounts: np.ndarray = np.full(n, np.nan, dtype=np.float64)
        for i, bar in enumerate(self.merged_bars):
            opens[i] = bar.open
            highs[i] = bar.high
            lows[i] = bar.low
            closes[i] = bar.close
            volumes[i] = bar.volume
            if bar.amount is not None:
                amounts[i] = bar.amount
        return opens, highs, lows, closes, volumes, amounts

    def to_struct_arrays(self) -> tuple[np.ndarray, ...]:
        """返回 ``(opens, highs, lows, closes, volumes, amounts)`` numpy 数组。

        ``amounts`` 中 ``None`` 转为 ``nan``。长度与 ``merged_bars`` 一致。
        结果在首次计算后缓存：同一 ``BarArray`` 实例多次调用返回同一 tuple 引用，
        消除 pipeline 中 ATR/EMA/Vegas/Scanner 等多次重复构造的开销。
        调用方应仅读取数组，不要就地修改。
        """
        return self._struct_arrays

    def slice(self, start: int, end: int) -> BarArray:
        """返回 ``[start, end)`` 范围的新 ``BarArray``。

        按 ``merged_bars`` 索引切片，``raw_bars`` 按 ``merged_bars[start:end]``
        的时间范围筛选对应子集，确保 raw 与 merged 时间范围一致。
        """
        merged_slice = self.merged_bars[start:end]
        if not merged_slice:
            return BarArray(raw_bars=(), merged_bars=())
        # raw_bars 按时间范围筛选（raw 可能比 merged 长，包含被合并的子 K 线）
        start_ts = merged_slice[0].timestamp
        end_ts = merged_slice[-1].timestamp
        raw_slice = tuple(
            b for b in self.raw_bars if start_ts <= b.timestamp <= end_ts
        )
        return BarArray(
            raw_bars=raw_slice,
            merged_bars=merged_slice,
        )

    def append(self, bar: Bar) -> BarArray:
        """返回追加了 ``bar`` 的新 ``BarArray``，不修改原实例。

        ``raw_bars`` 直接追加；``merged_bars`` 对最后一根执行包含合并，
        维护 ``merged_bars`` 的不变量（已合并母线不包含可合并子线）。
        """
        from .merger import merge_bars

        new_raw = (*self.raw_bars, bar)
        # 对 merged_bars + bar 执行包含合并（仅影响最后一根）
        new_merged = tuple(merge_bars(list(self.merged_bars) + [bar]))
        return BarArray(
            raw_bars=new_raw,
            merged_bars=new_merged,
        )

    def with_merged_bars(self, merged: list[Bar] | tuple[Bar, ...]) -> BarArray:
        """返回用 ``merged`` 替换 ``merged_bars`` 的新实例（``raw_bars`` 不变）。"""
        return BarArray(
            raw_bars=self.raw_bars,
            merged_bars=tuple(merged),
        )

    def __iter__(self) -> Iterator[Bar]:
        return iter(self.merged_bars)

    def __len__(self) -> int:
        return len(self.merged_bars)

    @overload
    def __getitem__(self, i: int) -> Bar: ...
    @overload
    def __getitem__(self, i: builtins.slice) -> tuple[Bar, ...]: ...
    def __getitem__(self, i: int | builtins.slice) -> Bar | tuple[Bar, ...]:
        if isinstance(i, slice):
            return self.merged_bars[i]
        return self.merged_bars[i]
