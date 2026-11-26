"""配置化交易日历（D06 §2, VALIDATION-002）。

职责：
- 按年份显式配置 NYSE 全日休市日（周末另判），不做规则推算
- is_trading_day() 判定函数
- EARLY_CLOSINGS 提前闭市日参考集合（早闭日仍是交易日）

扩展方式：在 `_NYSE_HOLIDAYS` 中显式新增年份条目（浮动假日与 observed
规则落到具体日期）。当前覆盖 2021–2028（与库内日线数据起点对齐）。
查询未配置年份时显式抛 `ConfigError`（可诊断），不隐式兜底。P1 若引入
正式交易日历库，替换 is_trading_day 实现，接口不变。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta

from chronoforge.exceptions import ConfigError

# ── 配置化假日表（NYSE 官方日历，覆盖 2021–2028） ──────────────────
# 按年份显式列出具体日期；浮动假日（MLK/总统日/感恩节等）与周末 observed
# 规则已在编写时落到日期，运行时不做推算。2021–2025 依据 NYSE Group 官方
# 假日与提前闭市公告（2020-12-28 / 2021-12-27 / 2022-12-21）。

_NYSE_HOLIDAYS: dict[int, frozenset[date]] = {
    2021: frozenset({
        date(2021, 1, 1),    # New Year's Day
        date(2021, 1, 18),   # MLK Day
        date(2021, 2, 15),   # Presidents' Day
        date(2021, 4, 2),    # Good Friday
        date(2021, 5, 31),   # Memorial Day
        date(2021, 7, 5),    # Independence Day observed（7/4 周日）
        date(2021, 9, 6),    # Labor Day
        date(2021, 11, 25),  # Thanksgiving
        date(2021, 12, 24),  # Christmas observed（12/25 周六）
    }),
    2022: frozenset({
        date(2022, 1, 17),   # MLK Day
        date(2022, 2, 21),   # Presidents' Day
        date(2022, 4, 15),   # Good Friday
        date(2022, 5, 30),   # Memorial Day
        date(2022, 6, 20),   # Juneteenth observed（6/19 周日）
        date(2022, 7, 4),    # Independence Day
        date(2022, 9, 5),    # Labor Day
        date(2022, 11, 24),  # Thanksgiving
        date(2022, 12, 26),  # Christmas observed（12/25 周日）
    }),
    2023: frozenset({
        date(2023, 1, 2),    # New Year's observed（1/1 周日）
        date(2023, 1, 16),   # MLK Day
        date(2023, 2, 20),   # Presidents' Day
        date(2023, 4, 7),    # Good Friday
        date(2023, 5, 29),   # Memorial Day
        date(2023, 6, 19),   # Juneteenth
        date(2023, 7, 4),    # Independence Day
        date(2023, 9, 4),    # Labor Day
        date(2023, 11, 23),  # Thanksgiving
        date(2023, 12, 25),  # Christmas
    }),
    2024: frozenset({
        date(2024, 1, 1),    # New Year's Day
        date(2024, 1, 15),   # MLK Day
        date(2024, 2, 19),   # Presidents' Day
        date(2024, 3, 29),   # Good Friday
        date(2024, 5, 27),   # Memorial Day
        date(2024, 6, 19),   # Juneteenth
        date(2024, 7, 4),    # Independence Day
        date(2024, 9, 2),    # Labor Day
        date(2024, 11, 28),  # Thanksgiving
        date(2024, 12, 25),  # Christmas
    }),
    2025: frozenset({
        date(2025, 1, 1),    # New Year's Day
        date(2025, 1, 20),   # MLK Day
        date(2025, 2, 17),   # Presidents' Day
        date(2025, 4, 18),   # Good Friday
        date(2025, 5, 26),   # Memorial Day
        date(2025, 6, 19),   # Juneteenth
        date(2025, 7, 4),    # Independence Day
        date(2025, 9, 1),    # Labor Day
        date(2025, 11, 27),  # Thanksgiving
        date(2025, 12, 25),  # Christmas
    }),
    2026: frozenset({
        date(2026, 1, 1),    # New Year's Day
        date(2026, 1, 19),   # MLK Day（1 月第 3 个周一）
        date(2026, 2, 16),   # Presidents' Day（2 月第 3 个周一）
        date(2026, 4, 3),    # Good Friday
        date(2026, 5, 25),   # Memorial Day（5 月最后一个周一）
        date(2026, 6, 19),   # Juneteenth
        date(2026, 7, 3),    # Independence Day observed（7/4 周六）
        date(2026, 9, 7),    # Labor Day（9 月第 1 个周一）
        date(2026, 11, 26),  # Thanksgiving（11 月第 4 个周四）
        date(2026, 12, 25),  # Christmas
    }),
    2027: frozenset({
        date(2027, 1, 1),    # New Year's Day
        date(2027, 1, 18),   # MLK Day
        date(2027, 2, 15),   # Presidents' Day
        date(2027, 3, 26),   # Good Friday
        date(2027, 5, 31),   # Memorial Day
        date(2027, 6, 18),   # Juneteenth observed（6/19 周六）
        date(2027, 7, 5),    # Independence Day observed（7/4 周日）
        date(2027, 9, 6),    # Labor Day
        date(2027, 11, 25),  # Thanksgiving
        date(2027, 12, 24),  # Christmas observed（12/25 周六）
        date(2027, 12, 31),  # New Year's Day 2028 observed（2028/1/1 周六）
    }),
    2028: frozenset({
        date(2028, 1, 17),   # MLK Day（1 月第 3 个周一）
        date(2028, 2, 21),   # Presidents' Day（2 月第 3 个周一）
        date(2028, 4, 14),   # Good Friday（Easter 2028-04-16）
        date(2028, 5, 29),   # Memorial Day（5 月最后一个周一）
        date(2028, 6, 19),   # Juneteenth（周一）
        date(2028, 7, 4),    # Independence Day（周二）
        date(2028, 9, 4),    # Labor Day（9 月第 1 个周一）
        date(2028, 11, 23),  # Thanksgiving（11 月第 4 个周四）
        date(2028, 12, 25),  # Christmas（周一）
    }),
}

# ── 提前闭市日（早闭，参考集合） ──────────────────────────────────
# 早闭日仍是交易日，不影响 is_trading_day；仅供需要半日交易语义的调用方参考。

EARLY_CLOSINGS: frozenset[date] = frozenset({
    date(2021, 11, 26),  # Thanksgiving 次日
    date(2022, 11, 25),  # Thanksgiving 次日
    date(2023, 7, 3),    # Independence Day 前一日
    date(2023, 11, 24),  # Thanksgiving 次日
    date(2024, 7, 3),    # Independence Day 前一日
    date(2024, 11, 29),  # Thanksgiving 次日
    date(2024, 12, 24),  # Christmas Eve
    date(2025, 7, 3),    # Independence Day 前一日
    date(2025, 11, 28),  # Thanksgiving 次日
    date(2025, 12, 24),  # Christmas Eve
    date(2026, 11, 27),  # Thanksgiving 次日
    date(2026, 12, 24),  # Christmas Eve
    date(2027, 11, 26),  # Thanksgiving 次日
    date(2028, 7, 3),    # Independence Day 前一日（7/4 周二）
    date(2028, 11, 24),  # Thanksgiving 次日
})


@dataclass(frozen=True)
class MarketCalendar:
    """按年份显式配置的美股交易日历。

    Attributes:
        holidays_by_year: 年份 → 全日休市日集合。未配置的年份查询显式失败。
    """

    holidays_by_year: Mapping[int, frozenset[date]]

    def holidays_for(self, year: int) -> frozenset[date]:
        """返回指定年份的假日集合；未配置年份抛 ConfigError。"""
        try:
            return self.holidays_by_year[year]
        except KeyError:
            known = ", ".join(str(y) for y in sorted(self.holidays_by_year))
            raise ConfigError(
                f"US market calendar has no holidays configured for {year}; "
                f"known years: {known}"
            ) from None

    def is_trading_day(self, d: date) -> bool:
        """周末或该年假日 → False；未配置年份显式抛 ConfigError。"""
        holidays = self.holidays_for(d.year)
        if d.weekday() >= 5:  # Saturday=5, Sunday=6
            return False
        return d not in holidays


US_MARKET_CALENDAR = MarketCalendar(holidays_by_year=_NYSE_HOLIDAYS)


def is_early_close(d: date) -> bool:
    """是否为提前闭市日（13:00 ET 收盘；仍是交易日）。"""
    return d in EARLY_CLOSINGS


def next_early_close(d: date, horizon_days: int = 400) -> date | None:
    """返回 d 起（含当日）horizon_days 内最近的早闭日；无则 None。"""
    for offset in range(horizon_days + 1):
        candidate = d + timedelta(days=offset)
        if candidate in EARLY_CLOSINGS:
            return candidate
    return None


def next_market_holiday(d: date, horizon_days: int = 400) -> date | None:
    """返回 d 之后 horizon_days 内最近的 NYSE 全日休市日；无则 None。"""
    for offset in range(1, horizon_days + 1):
        candidate = d + timedelta(days=offset)
        if candidate.weekday() >= 5:
            continue
        if candidate in US_MARKET_CALENDAR.holidays_for(candidate.year):
            return candidate
    return None


def is_trading_day(d: date) -> bool:
    """判断是否为交易日（配置化日历；未配置年份显式失败）。

    Args:
        d: 待判定的日期。

    Returns:
        True 表示交易日，False 表示非交易日。

    Raises:
        ConfigError: 该年份未在假日表中配置。
    """
    return US_MARKET_CALENDAR.is_trading_day(d)
