"""signals 数据模型。

依据 architecture.md §4.5 与 analysis-engine plan §5.5 / Task 16。

核心模型：
- ``Signal``：分析信号（方向、强度、来源）。不含交易指令。
- ``CombinedSignal``：同方向信号组合结果。
- ``ConfirmationResult``：突破确认 4 条件结果。
- ``SignalContext``：信号生成上下文。

所有模型为 frozen dataclass，避免下游误改。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..indicators.base import IndicatorBundle
    from ..marketdata.bar_array import BarArray
    from ..marketdata.market_profile import MarketProfile


# ---------------------------------------------------------------------------
# 评分阈值（依据 plan §Task 16 验收标准）
# ---------------------------------------------------------------------------
# score 为 0-100 分制
VALID_THRESHOLD = 70.0  # >= 70 视为有效信号
TRADABLE_THRESHOLD = 50.0  # >= 50 视为可交易信号


class SignalDirection(str, Enum):
    """信号方向。"""

    LONG = "long"
    SHORT = "short"
    NEUTRAL = "neutral"


class SignalSource(str, Enum):
    """信号来源。"""

    PATTERN_BREAKOUT = "pattern_breakout"  # 形态突破
    PATTERN_REVERSAL = "pattern_reversal"  # 形态反转（道氏 2B/123）
    VEGAS_A = "vegas_a_breakout"  # Vegas A 类：突破通道
    VEGAS_B = "vegas_b_pullback"  # Vegas B 类：通道内回踩
    VEGAS_C = "vegas_c_crossover"  # Vegas C 类：均线穿越
    INDICATOR = "indicator"  # 通用指标信号
    VOLUME = "volume"  # 量能信号


@dataclass(frozen=True)
class Signal:
    """分析信号：方向、强度、形态来源。不含交易指令或仓位建议。

    评分体系（0-100 分制）：
    - ``score >= 70``：``is_valid=True``（有效信号）
    - ``score >= 50``：``is_tradable=True``（可交易信号）
    - ``score < 50``：信号过弱，不参与交易决策

    Look-ahead 防护：
    - ``timestamp``：信号触发时刻（突破日 K 线的 Unix 时间戳）
    - ``first_seen_index``：信号**首次可执行**的 K 线索引。形态信号为 3 日原则
      确认时刻（``post_start + hold_days - 1``）；Vegas/指标信号默认等于 ``index``。
    - ``first_seen_timestamp``：信号首次可执行的 Unix 时间戳，默认等于 ``timestamp``。
      **回测应从此时刻而非 ``timestamp`` 起算持有期**，避免 look-ahead bias。
    - ``decision_timestamp``：做出决策的时间点（= ``first_seen_timestamp``）
    - ``data_available_until``：本次决策可用的数据截止时间

    ``signal_id`` 为确定性 ID：相同关键字段（index/direction/source/pattern_type/
    entry_price）产生相同 ID，便于幂等去重与跨周期关联。
    若构造时传入空字符串，则自动计算；传入非空则保留（持久化场景）。
    """

    signal_id: str
    index: int
    timestamp: float
    direction: SignalDirection
    entry_price: float
    source: SignalSource
    score: float
    pattern_type: str = ""
    stop_loss_hint: float | None = None  # 形态结构推导的止损参考位（分析结论，非交易指令）
    target_hint: float | None = None  # 形态结构推导的目标参考位（分析结论，非交易指令）
    decision_timestamp: float | None = None  # Look-ahead 防护审计（UNIX 秒）
    data_available_until: float | None = None  # Look-ahead 防护审计（UNIX 秒）
    first_seen_index: int | None = None  # 首次可执行 K 线索引（None → index）
    first_seen_timestamp: float | None = None  # 首次可执行 Unix 秒（None → timestamp）

    def __post_init__(self) -> None:
        # 若未指定 signal_id（空串），则基于关键字段确定性计算
        if not self.signal_id:
            object.__setattr__(self, "signal_id", self._compute_id())
        # first_seen_index / first_seen_timestamp 默认回退到 index / timestamp
        if self.first_seen_index is None:
            object.__setattr__(self, "first_seen_index", self.index)
        if self.first_seen_timestamp is None:
            object.__setattr__(self, "first_seen_timestamp", self.timestamp)

    def _compute_id(self) -> str:
        """基于关键字段计算确定性 signal_id（SHA1 前 16 位）。"""
        raw = (
            f"{self.index}|{self.timestamp}|{self.direction.value}|"
            f"{self.source.value}|{self.pattern_type}|{self.entry_price}"
        )
        return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]

    @property
    def is_valid(self) -> bool:
        """``score >= 70`` 视为有效信号。"""
        return self.score >= VALID_THRESHOLD

    @property
    def is_tradable(self) -> bool:
        """``score >= 50`` 视为可交易信号。"""
        return self.score >= TRADABLE_THRESHOLD


@dataclass(frozen=True)
class ConfirmationResult:
    """突破确认 4 条件结果。

    依据 architecture.md §7.5 收盘价确认哲学：
    1. ``close_crosses``：收盘价越过突破位（收盘价原则）
    2. ``magnitude_ok``：突破幅度达标（ATR 归一化）
    3. ``three_day_holds``：突破后 3 日内未跌回形态内（3 日原则）
    4. ``volume_confirms``：成交量配合（放量突破）

    ``confirmed`` 为 4 条件全部满足的合成结论。
    ``breakout_magnitude_pct`` 为实际突破幅度（相对价格，用于调试/审计）。
    ``confirmation_index`` 为确认时刻的 K 线索引（``post_start + hold_days - 1``），
    即 3 日原则检查的最后一根 K 线收盘时刻。``confirmed=False`` 时为 ``None``。
    回测应从此索引而非 ``post_start``（突破日）起算持有期，避免 look-ahead bias。
    """

    confirmed: bool
    close_crosses: bool
    magnitude_ok: bool
    three_day_holds: bool
    volume_confirms: bool
    breakout_magnitude_pct: float
    confirmation_index: int | None = None


@dataclass(frozen=True)
class CombinedSignal:
    """同方向信号组合结果。

    ``score`` 按 ``S_combined = 1 - Π(1 - S_i)`` 计算（概率并集模型），
    输入信号需归一化到 [0, 1] 后参与计算，最终 score 再映射回 [0, 100]。
    """

    direction: SignalDirection
    score: float
    source_signals: tuple[Signal, ...]


@dataclass(frozen=True)
class SignalContext:
    """信号生成上下文：当前 K 线序列、指标包与市场画像。

    用于 ``SignalGenerator.generate`` 与 ``BreakoutConfirmator.confirm``，
    避免长参数列表，便于扩展。
    """

    bars: BarArray
    indicators: IndicatorBundle
    profile: MarketProfile
