"""ZigZagScanner：反转点扫描。

依据 architecture.md §4.3 / §7.4 与 analysis-engine plan §5.3 / Task 7。
基于 order 窗口扫描峰谷：实际窗口半径为 ``effective_order = max(1, order - 1)``
（对齐 v1 argrelextrema 语义），极点需在左右各 ``effective_order`` 根 K 线内为最高/最低。
实时模式下末段 ``effective_order`` 根 K 线内的极点标记为 ``TENTATIVE``。

Phase 2：极值扫描热路径使用 numba JIT 加速（可选依赖，不可用时回退纯 Python）。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..exceptions import ConfigError
from ..marketdata.bar_array import BarArray
from ._numba import _scan_extrema
from .models import PointStatus, PoleType, ReversalPoint
from .protocols import ZigZagScannerProtocol

if TYPE_CHECKING:
    import numpy as np


class ZigZagScanner(ZigZagScannerProtocol):
    """ZigZag 反转点扫描器。

    Args:
        is_realtime: 实时模式下末段 ``order`` 根内的极点标记为 ``TENTATIVE``。
    """

    def __init__(self, is_realtime: bool = False) -> None:
        self.is_realtime = is_realtime

    def scan(self, bars: BarArray, order: int) -> list[ReversalPoint]:
        """扫描 ZigZag 反转点。

        Args:
            bars: K 线数组。
            order: 窗口大小，极点需在左右各 ``order`` 根内为极值。必须 >= 1。
                   为与 v1 实现保持一致，底层窗口半径使用 ``order - 1``
                   （v1 中 ``argrelextrema(..., order=order-1)``）。

        Returns:
            交替的峰谷反转点列表（按 index 升序）。

        Raises:
            ConfigError: ``order < 1`` 时抛出（order=0 会退化为所有 K 线均判为极点）。
        """
        if order < 1:
            raise ConfigError(
                f"ZigZag order must be >= 1, got {order} (order=0 would mark every bar as extremum)"
            )

        # 对齐 v1 语义：v1 的 argrelextrema 使用 order - 1 作为窗口半径
        effective_order = max(1, order - 1)

        n = len(bars)
        if n < 2 * effective_order + 1:
            return []

        opens, highs, lows, closes, _, _ = bars.to_struct_arrays()

        # 极值扫描（numba 加速，不可用时回退纯 Python）
        # 返回按 index 升序的 (indices, prices, is_peaks)
        raw_indices, raw_prices, raw_is_peaks = _scan_extrema(
            highs, lows, effective_order, self.is_realtime
        )

        # 合并并确保交替：若连续同类型，保留极值更显著的
        # （_scan_extrema 已按 index 升序返回，这里只需处理交替性）
        alternated: list[tuple[int, float, bool]] = []
        for k in range(len(raw_indices)):
            idx = int(raw_indices[k])
            price = float(raw_prices[k])
            is_peak = bool(raw_is_peaks[k])
            if not alternated:
                alternated.append((idx, price, is_peak))
                continue
            prev_idx, prev_price, prev_is_peak = alternated[-1]
            if is_peak == prev_is_peak:
                # 同类型，保留更极端的
                if (is_peak and price > prev_price) or (not is_peak and price < prev_price):
                    alternated[-1] = (idx, price, is_peak)
            else:
                alternated.append((idx, price, is_peak))

        # 转换为 ReversalPoint，计算 pole_type
        result: list[ReversalPoint] = []
        prev_peak: ReversalPoint | None = None
        prev_valley: ReversalPoint | None = None

        for idx, price, is_peak in alternated:
            bar = bars[idx]
            # 确定状态
            if self.is_realtime and idx >= n - effective_order:
                status = PointStatus.TENTATIVE
            else:
                status = PointStatus.CONFIRMED

            # 确定 pole_type
            if is_peak:
                pole_type = self._pole_type_for_peak(price, prev_peak)
            else:
                pole_type = self._pole_type_for_valley(price, prev_valley)

            point = ReversalPoint(
                index=idx,
                timestamp=bar.timestamp.timestamp(),
                pole=price,
                body=self._calc_body(idx, is_peak, opens, closes),
                pole_type=pole_type,
                status=status,
            )
            result.append(point)
            if is_peak:
                prev_peak = point
            else:
                prev_valley = point

        return result

    @staticmethod
    def _calc_body(idx: int, is_peak: bool, opens: np.ndarray, closes: np.ndarray) -> float:
        """计算反转点的 body 值（对齐 v1_legacy ``pole_body`` 语义）。

        - peak：取 K 线实体上沿 ``max(open, close)``
        - valley：取 K 线实体下沿 ``min(open, close)``

        v1 称此值为 ``pole_body``，区间 ``[body, pole]``（peak）或 ``[pole, body]``
        （valley）用于包络线触点判定和逃逸者约束。
        """
        if is_peak:
            return float(max(opens[idx], closes[idx]))
        return float(min(opens[idx], closes[idx]))

    @staticmethod
    def _pole_type_for_peak(price: float, prev: ReversalPoint | None) -> PoleType:
        if prev is None:
            return PoleType.HH
        return PoleType.HH if price > prev.pole else PoleType.LH

    @staticmethod
    def _pole_type_for_valley(price: float, prev: ReversalPoint | None) -> PoleType:
        if prev is None:
            return PoleType.LL  # 对齐 v1：首个 valley 默认为 Lower Low
        return PoleType.HL if price > prev.pole else PoleType.LL
