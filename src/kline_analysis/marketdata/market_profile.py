"""市场画像与 6 市场预设。

依据 architecture.md §4.1 与 data-and-market plan §5.3。
为 ``BarValidator`` / ``patterns`` / ``signals`` 提供市场规则上下文。
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, time
from types import MappingProxyType
from zoneinfo import ZoneInfo

from .models import GapDensity, Market, TimeRange, VolumeQuality


@dataclass(frozen=True)
class MarketProfile:
    """市场画像：描述单个市场的交易规则与数据特性。

    所有字段不可变。``is_trading_hours`` 接受 UTC ``datetime``，内部按
    ``timezone`` 转换为本地时间后判断。
    """

    market: Market
    timezone: str  # IANA timezone, e.g. "Asia/Shanghai"
    trading_sessions: tuple[TimeRange, ...]  # 本地时间交易时段
    t_plus_1: bool  # T+1 结算
    price_limit_pct: float | None  # 涨跌停限制（0.1 表示 10%）；None 表示无限制
    requires_adjustment: bool  # 是否需要除权除息复权
    volume_quality: VolumeQuality
    gap_density: GapDensity
    session_close_time: time  # 收盘确认时间（本地）

    def is_trading_hours(self, timestamp: datetime) -> bool:
        """判断 UTC ``timestamp`` 是否在本地交易时段内。

        24h 市场（CRYPTO / FX）始终返回 True。
        """
        if not self.trading_sessions:
            return True
        local = timestamp.astimezone(ZoneInfo(self.timezone))
        local_time = local.time()
        for session in self.trading_sessions:
            if session.start <= session.end:
                if session.start <= local_time <= session.end:
                    return True
            else:
                # 跨午夜（如 FX 夜盘）
                if local_time >= session.start or local_time <= session.end:
                    return True
        return False

    @classmethod
    def for_market(cls, market: Market) -> MarketProfile:
        """按市场类型返回预设画像。

        每次返回 frozen 副本（``replace`` 浅拷贝），避免调用方依赖全局单例身份
        （``is`` 比较、共享可变状态扩展等）。``MarketProfile`` 为 frozen dataclass，
        所有字段均为不可变类型，浅拷贝即足够安全。
        """
        return replace(MARKET_PROFILES[market])


# ---------------------------------------------------------------------------
# 6 市场预设
# ---------------------------------------------------------------------------

_CN_SESSIONS = (
    TimeRange(start=time(9, 30), end=time(11, 30)),
    TimeRange(start=time(13, 0), end=time(15, 0)),
)
_US_SESSIONS = (TimeRange(start=time(9, 30), end=time(16, 0)),)
_HK_SESSIONS = (
    TimeRange(start=time(9, 30), end=time(12, 0)),
    TimeRange(start=time(13, 0), end=time(16, 0)),
)
# 24h 市场：用一个跨越全天的区间表示
_FULL_DAY = (TimeRange(start=time(0, 0), end=time(23, 59, 59)),)


MARKET_PROFILES: MappingProxyType[Market, MarketProfile] = MappingProxyType(
    {
        Market.CN: MarketProfile(
            market=Market.CN,
            timezone="Asia/Shanghai",
            trading_sessions=_CN_SESSIONS,
            t_plus_1=True,
            price_limit_pct=0.10,
            requires_adjustment=True,
            volume_quality=VolumeQuality.RELIABLE,
            gap_density=GapDensity.MEDIUM,
            session_close_time=time(15, 0),
        ),
        Market.US: MarketProfile(
            market=Market.US,
            timezone="America/New_York",
            trading_sessions=_US_SESSIONS,
            t_plus_1=True,
            price_limit_pct=None,
            requires_adjustment=True,
            volume_quality=VolumeQuality.RELIABLE,
            gap_density=GapDensity.MEDIUM,
            session_close_time=time(16, 0),
        ),
        Market.HK: MarketProfile(
            market=Market.HK,
            timezone="Asia/Hong_Kong",
            trading_sessions=_HK_SESSIONS,
            t_plus_1=False,
            price_limit_pct=None,
            requires_adjustment=True,
            volume_quality=VolumeQuality.RELIABLE,
            gap_density=GapDensity.MEDIUM,
            session_close_time=time(16, 0),
        ),
        Market.FX: MarketProfile(
            market=Market.FX,
            timezone="UTC",
            trading_sessions=_FULL_DAY,
            t_plus_1=False,
            price_limit_pct=None,
            requires_adjustment=False,
            volume_quality=VolumeQuality.TICK_ONLY,
            gap_density=GapDensity.NONE,
            session_close_time=time(23, 59, 59),
        ),
        Market.FUTURES: MarketProfile(
            market=Market.FUTURES,
            timezone="America/Chicago",
            trading_sessions=_FULL_DAY,
            t_plus_1=False,
            price_limit_pct=None,
            requires_adjustment=False,
            volume_quality=VolumeQuality.OI_AVAILABLE,
            gap_density=GapDensity.LOW,
            session_close_time=time(16, 0),
        ),
        Market.CRYPTO: MarketProfile(
            market=Market.CRYPTO,
            timezone="UTC",
            trading_sessions=_FULL_DAY,
            t_plus_1=False,
            price_limit_pct=None,
            requires_adjustment=False,
            volume_quality=VolumeQuality.NOISY,
            gap_density=GapDensity.NONE,
            session_close_time=time(23, 59, 59),
        ),
    }
)
