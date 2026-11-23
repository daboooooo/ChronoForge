"""ATR 自适应配置生成器：根据波动率与周期动态调整信号确认参数。

依据 docs/plans/2026-08-02-historical-pattern-precision.md Task 9（P2-H ATR 自适应）。

**方案**：根据 ``ATR(14) / close`` 归一化波动率动态调整：
- ``hold_days``：按周期映射（1h→3, 4h→2, 1d→1, 1w→1）
- ``volume_ratio``：ATR/close > 0.05 时降至 1.2（高波动不强制量能）
- ``magnitude_pct``：与 ATR 联动，下限 1%

``AdaptiveConfig`` 为独立 dataclass：
- ``from_atr_ratio`` 工厂方法按波动率生成参数
- ``to_breakout_params`` 返回 ``BreakoutConfirmator`` 所需的参数元组

用法：
    >>> adaptive = AdaptiveConfig.from_atr_ratio(
    ...     atr_ratio=0.025, timeframe="1d", is_realtime=False,
    ... )
    >>> magnitude_pct, hold_days, volume_ratio = adaptive.to_breakout_params()
"""

from __future__ import annotations

from dataclasses import dataclass

from ..constants import (
    TIMEFRAME_HOLD_DAYS,
    VERY_HIGH_VOLATILITY_ATR_RATIO,
    VOLUME_RATIO_HIGH_VOL,
    VOLUME_RATIO_NORMAL,
)


@dataclass(frozen=True)
class AdaptiveConfig:
    """ATR 自适应配置参数。

    由 ``from_atr_ratio`` 根据 ``ATR(14)/close`` 与 ``timeframe`` 生成，
    替代全局固定常量。所有字段为 frozen，避免下游误改。

    字段为信号确认参数：``magnitude_pct`` / ``hold_days`` / ``volume_ratio``，
    通过 ``to_breakout_params`` 注入 ``BreakoutConfirmator``。
    """

    # 信号确认参数（注入 BreakoutConfirmator）
    magnitude_pct: float
    hold_days: int
    volume_ratio: float
    is_realtime: bool
    # 诊断字段（不参与参数生成，便于调试）
    atr_ratio: float
    timeframe: str

    @classmethod
    def from_atr_ratio(
        cls,
        atr_ratio: float,
        timeframe: str,
        is_realtime: bool,
    ) -> AdaptiveConfig:
        """根据 ATR 归一化值生成自适应配置。

        Args:
            atr_ratio: ``ATR(14) / close``，衡量近期波动率。
                典型值：外汇 0.005-0.01、股票 0.01-0.02、加密货币 1d 0.02-0.05、
                加密货币 1h 0.005-0.015。
            timeframe: K 线周期字符串（如 ``"1h"`` / ``"4h"`` / ``"1d"`` / ``"1w"``）。
                决定 ``hold_days`` 基础值。
            is_realtime: 是否实时模式（供调用方选择 ``PatternConfig`` 工厂）。

        Returns:
            ``AdaptiveConfig`` frozen 实例。

        Raises:
            ValueError: ``atr_ratio`` 为负。

        Note:
            未知 ``timeframe`` 回退默认 ``hold_days=3``，不抛异常。
        """
        if atr_ratio < 0:
            raise ValueError(
                f"atr_ratio 不能为负，得到 {atr_ratio}（请检查 ATR 计算或 close 为 0）"
            )

        # hold_days 按周期映射（未知周期默认 3）
        hold_days = TIMEFRAME_HOLD_DAYS.get(timeframe, 3)

        # 量能倍数：高波动放宽
        volume_ratio = (
            VOLUME_RATIO_HIGH_VOL
            if atr_ratio > VERY_HIGH_VOLATILITY_ATR_RATIO
            else VOLUME_RATIO_NORMAL
        )

        # 突破幅度：与 ATR 联动，但至少 1%
        magnitude_pct = max(atr_ratio * 0.8, 0.01)

        return cls(
            magnitude_pct=magnitude_pct,
            hold_days=hold_days,
            volume_ratio=volume_ratio,
            is_realtime=is_realtime,
            atr_ratio=atr_ratio,
            timeframe=timeframe,
        )

    def to_breakout_params(self) -> tuple[float, int, float]:
        """返回 ``BreakoutConfirmator`` 构造参数元组。

        Returns:
            ``(magnitude_pct, hold_days, volume_ratio)`` 三元组，
            可直接 ``BreakoutConfirmator(*adaptive.to_breakout_params())``。
        """
        return (self.magnitude_pct, self.hold_days, self.volume_ratio)


# ---------------------------------------------------------------------------
# ATR 归一化值计算辅助
# ---------------------------------------------------------------------------


def compute_atr_ratio(
    atr_values: list[float] | None,
    closes: list[float],
    window: int = 14,
) -> float:
    """计算 ATR(14) / close 的归一化波动率。

    Args:
        atr_values: ATR 指标值序列（与 closes 等长，前 ``window-1`` 个可能为 NaN）。
        closes: 收盘价序列。
        window: ATR 周期（默认 14）。

    Returns:
        最后一个有效 ATR / 最后一个 close 的比值。
        若 ATR 序列为空或全 NaN，返回 0.0（视为无波动，使用最严阈值）。
        若最后 close 为 0，返回 0.0 避免除零。

    Note:
        此函数仅做归一化计算，不依赖 IndicatorBundle，
        便于在 CLI 中从原始 K 线序列直接计算。
    """
    if not atr_values or not closes:
        return 0.0
    last_close = closes[-1]
    if last_close == 0:
        return 0.0
    # 取最后一个非 NaN 的 ATR 值
    for v in reversed(atr_values):
        if v == v and v > 0:  # NaN check + 正值
            return float(v) / float(last_close)
    return 0.0
