"""数据校验器。

依据 architecture.md §4.1 / §二「失败不静默」与 data-and-market plan §5.6 / Task 3。
检测 OHLC 逻辑错误、NaN、时间戳重复、异常跳空、非交易时间等。
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from .bar_array import BarArray
from .market_profile import MarketProfile


@dataclass(frozen=True)
class ValidationResult:
    """校验结果。``valid=False`` 时 ``errors`` 非空。"""

    valid: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


class BarValidator:
    """K 线数据校验器。

    校验规则：
    1. OHLC 逻辑：``high >= max(open, close)`` 且 ``low <= min(open, close)``
    2. NaN / Inf 检测
    3. 时间戳单调递增、无重复
    4. 异常跳空（按市场 ``price_limit_pct`` 或经验阈值）
    5. 非交易时间（按 ``MarketProfile.is_trading_hours``）
    """

    def validate(self, bars: BarArray, profile: MarketProfile) -> ValidationResult:
        errors: list[str] = []
        warnings: list[str] = []

        if len(bars) == 0:
            return ValidationResult(valid=True)

        prev_close: float | None = None
        prev_ts: float | None = None
        for i, bar in enumerate(bars):
            # 1. NaN / Inf(per-bar 标志:跳过当前 bar 后续检查,但不影响后续 bar)
            bar_has_nan = False
            for name in ("open", "high", "low", "close", "volume"):
                val = getattr(bar, name)
                if math.isnan(val) or math.isinf(val):
                    errors.append(f"bar[{i}] {name}={val} is NaN/Inf")
                    bar_has_nan = True
            if bar_has_nan:
                # NaN bar 不更新 prev_close/prev_ts，避免后续 bar 基于 NaN
                # 计算跳空/单调（NaN 会污染跳空检测：gap_pct = NaN > threshold 静默为 False）
                continue

            # 2. OHLC 逻辑
            if bar.high < bar.low:
                errors.append(f"bar[{i}] high({bar.high}) < low({bar.low})")
            if bar.high < max(bar.open, bar.close):
                errors.append(f"bar[{i}] high({bar.high}) < max(open,close)")
            if bar.low > min(bar.open, bar.close):
                errors.append(f"bar[{i}] low({bar.low}) > min(open,close)")
            # 价格非负（负价格通常为数据源错误或除权未处理）
            if bar.open < 0 or bar.high < 0 or bar.low < 0 or bar.close < 0:
                errors.append(
                    f"bar[{i}] negative price: o={bar.open} h={bar.high} l={bar.low} c={bar.close}"
                )
            if bar.volume < 0:
                errors.append(f"bar[{i}] volume({bar.volume}) < 0")

            # 3. 时间戳单调递增、无重复
            ts = bar.timestamp.timestamp()
            if prev_ts is not None:
                if ts == prev_ts:
                    errors.append(f"bar[{i}] timestamp duplicate with bar[{i - 1}]")
                elif ts < prev_ts:
                    errors.append(f"bar[{i}] timestamp not monotonic")
            prev_ts = ts

            # 4. 异常跳空
            if prev_close is not None and prev_close > 0:
                gap_pct = abs(bar.open - prev_close) / prev_close
                limit = profile.price_limit_pct
                threshold = limit if limit is not None else 0.30
                if gap_pct > threshold * 1.5:
                    warnings.append(
                        f"bar[{i}] abnormal gap {gap_pct:.2%} exceeds {threshold * 1.5:.2%}"
                    )
            prev_close = bar.close

            # 5. 非交易时间（仅 warning）
            if not profile.is_trading_hours(bar.timestamp):
                warnings.append(f"bar[{i}] timestamp not in trading hours")

        return ValidationResult(valid=len(errors) == 0, errors=errors, warnings=warnings)
