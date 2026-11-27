"""信号回测引擎。

基于 ``ui/data/*.json`` 中已序列化的信号与 K 线数据，
模拟信号触发后的价格演进，统计胜率/盈亏比/期望值。

回测不依赖 v3 pipeline 运行时，仅消费 JSON 产物，
避免 look-ahead 风险（决策时数据与回测数据分离）。

提供两类回测策略：
- ``backtest_fixed_hold``：固定持有期，到期按收盘价平仓
- ``backtest_sl_tp``：逐根 K 线检查 stop_loss / target_hint 触发

聚合工具：
- ``aggregate_stats``：胜率/平均收益/盈亏比/期望值
- ``aggregate_by_score_tier``：按信号 score 分层（>=70 / 50-70 / <50）
- ``aggregate_by_pattern_type``：按 pattern_type 分组
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from kline_analysis.signals.models import TRADABLE_THRESHOLD, VALID_THRESHOLD

# ---------------------------------------------------------------------------
# 数据模型
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BacktestBar:
    """回测用 K 线（从 JSON 加载）。"""

    time: int  # UNIX 秒
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass(frozen=True)
class BacktestSignal:
    """回测用信号（从 JSON 加载）。

    仅保留回测需要的字段，neutral 方向或缺 entry_price 的信号在加载阶段被过滤。
    ``first_seen_timestamp`` 为信号首次可执行时刻（3 日原则确认后），
    回测从此时刻起算持有期。未指定时 ``__post_init__`` 回退到 ``timestamp``，
    避免默认 0.0 导致回测从数据集起点起算（look-ahead bias）。
    """

    signal_id: str
    index: int
    timestamp: float
    direction: str  # "long" / "short"（neutral 已过滤）
    source: str
    score: float
    pattern_type: str
    entry_price: float
    stop_loss_hint: float | None
    target_hint: float | None
    is_valid: bool
    is_tradable: bool
    first_seen_timestamp: float | None = None  # None → __post_init__ 回退到 timestamp

    def __post_init__(self) -> None:
        # 默认回退到 timestamp，避免 0.0 导致回测从数据集起点起算（B2 修复）
        if self.first_seen_timestamp is None:
            object.__setattr__(self, "first_seen_timestamp", self.timestamp)


@dataclass(frozen=True)
class BacktestResult:
    """单信号回测结果。"""

    signal_id: str
    direction: str
    entry_price: float
    exit_price: float
    pnl_pct: float  # 收益百分比（LONG: (exit-entry)/entry; SHORT: (entry-exit)/entry）
    is_win: bool  # pnl_pct > 0
    hold_bars: int  # 实际持有根数
    strategy: str  # 策略名（"fixed_hold" / "sl_tp"）
    exit_reason: str  # 退出原因（"hold_expired" / "stop_loss" / "take_profit"）


@dataclass(frozen=True)
class BacktestStats:
    """回测统计汇总。"""

    total: int
    wins: int
    losses: int
    win_rate: float  # wins / total
    avg_pnl_pct: float  # 平均收益百分比
    avg_win_pct: float  # 平均盈利百分比
    avg_loss_pct: float  # 平均亏损百分比（负数）
    profit_loss_ratio: float  # avg_win_pct / abs(avg_loss_pct)；无亏损时为 inf
    expectancy: float  # 期望值 = win_rate * avg_win - (1-win_rate) * |avg_loss|


# ---------------------------------------------------------------------------
# 数据加载器
# ---------------------------------------------------------------------------


def _parse_backtest_bar(b: list[float] | dict[str, Any]) -> BacktestBar:
    """解析单根 K 线，兼容两种 JSON 格式。

    - list: ``[time, open, high, low, close, volume]``（prepare_chart_data.py 实际产物）
    - dict: ``{"time": ..., "open": ..., ...}``（测试用例友好格式）
    """
    if isinstance(b, list):
        # 补齐 volume 缺省为 0
        vol = float(b[5]) if len(b) > 5 else 0.0
        return BacktestBar(
            time=int(b[0]),
            open=float(b[1]),
            high=float(b[2]),
            low=float(b[3]),
            close=float(b[4]),
            volume=vol,
        )
    return BacktestBar(
        time=int(b["time"]),
        open=float(b["open"]),
        high=float(b["high"]),
        low=float(b["low"]),
        close=float(b["close"]),
        volume=float(b.get("volume", 0.0)),
    )


def load_backtest_data(
    json_path: Path,
) -> tuple[list[BacktestSignal], list[BacktestBar]]:
    """从 ui/data/*.json 加载信号与 K 线数据。

    Args:
        json_path: JSON 文件路径（由 prepare_chart_data.py 生成）。

    Returns:
        (signals, bars) 元组。signals 按原始顺序，bars 按 time 升序。
        neutral 方向或缺 entry_price 的信号会被过滤。

    Raises:
        FileNotFoundError: 文件不存在。
    """
    raw = json.loads(json_path.read_text())

    bars = [_parse_backtest_bar(b) for b in raw.get("ohlc", [])]

    signals = [
        BacktestSignal(
            signal_id=s["signal_id"],
            index=int(s["index"]),
            timestamp=float(s["timestamp"]),
            direction=s["direction"],
            source=s["source"],
            score=float(s["score"]),
            pattern_type=s.get("pattern_type", ""),
            entry_price=float(s["entry_price"]),
            stop_loss_hint=s.get("stop_loss_hint"),
            target_hint=s.get("target_hint"),
            is_valid=bool(s.get("is_valid", False)),
            is_tradable=bool(s.get("is_tradable", False)),
            first_seen_timestamp=float(s.get("first_seen_timestamp", s["timestamp"])),
        )
        for s in raw.get("signals", [])
        if s.get("entry_price") is not None and s["direction"] != "neutral"
    ]

    return signals, bars


# ---------------------------------------------------------------------------
# 回测策略
# ---------------------------------------------------------------------------


def _find_start_idx(signal: BacktestSignal, bars: list[BacktestBar]) -> int:
    """找到 ``time >= signal.first_seen_timestamp`` 的第一根 K 线索引。

    使用 ``first_seen_timestamp``（3 日原则确认时刻）而非 ``timestamp``（突破日），
    避免 look-ahead bias（回测持有期不应从突破日而应从确认可执行日起算）。

    Returns:
        K 线索引。

    Raises:
        ValueError: ``first_seen_timestamp`` 超出所有 K 线时间范围
            （信号确认时刻晚于最后一根 K 线，数据不一致）。
            P1-14: 旧逻辑返回 ``None`` 让调用方静默跳过，可能隐藏数据问题；
            新逻辑抛异常强制调用方显式处理（批量回测应 try/except 跳过）。
    """
    target = signal.first_seen_timestamp
    assert target is not None  # __post_init__ 已保证回退到 timestamp
    for i, b in enumerate(bars):
        if b.time >= target:
            return i
    last_time = bars[-1].time if bars else "N/A"
    raise ValueError(
        f"信号 {signal.signal_id} 的 first_seen_timestamp={target} "
        f"超出 K 线范围（最后一根 time={last_time}），"
        f"无法定位回测入场点（数据不一致）"
    )


def backtest_fixed_hold(
    signal: BacktestSignal,
    bars: list[BacktestBar],
    hold_bars: int = 10,
) -> BacktestResult | None:
    """固定持有期回测：信号触发后持有 ``hold_bars`` 根 K 线后平仓。

    Args:
        signal: 回测信号（已过滤 neutral）。
        bars: K 线序列（按 time 升序）。
        hold_bars: 持有根数，默认 10。

    Returns:
        回测结果；若 K 线不足以持有则返回 None。
        入场点超出数据范围时抛 ``ValueError``（数据不一致，P1-14）。
    """
    start_idx = _find_start_idx(signal, bars)
    exit_idx = start_idx + hold_bars
    if exit_idx >= len(bars):
        return None

    entry_price = signal.entry_price
    exit_price = bars[exit_idx].close

    if signal.direction == "long":
        pnl_pct = (exit_price - entry_price) / entry_price
    else:  # short
        pnl_pct = (entry_price - exit_price) / entry_price

    return BacktestResult(
        signal_id=signal.signal_id,
        direction=signal.direction,
        entry_price=entry_price,
        exit_price=exit_price,
        pnl_pct=pnl_pct,
        is_win=pnl_pct > 0,
        hold_bars=hold_bars,
        strategy="fixed_hold",
        exit_reason="hold_expired",
    )


def backtest_sl_tp(
    signal: BacktestSignal,
    bars: list[BacktestBar],
    max_hold: int = 20,
) -> BacktestResult | None:
    """止损止盈触发回测。

    逐根 K 线检查是否触发 stop_loss / target_hint：
    - LONG：low <= stop_loss 触发止损；high >= target 触发止盈
    - SHORT：high >= stop_loss 触发止损；low <= target 触发止盈

    若未触发，持有到 max_hold 根后按收盘价平仓。

    Args:
        signal: 回测信号。
        bars: K 线序列。
        max_hold: 最大持有根数。

    Returns:
        回测结果；K 线不足返回 None。
        入场点超出数据范围时抛 ``ValueError``（数据不一致，P1-14）。
    """
    start_idx = _find_start_idx(signal, bars)
    sl = signal.stop_loss_hint
    tp = signal.target_hint
    entry_price = signal.entry_price

    upper = min(max_hold + 1, len(bars) - start_idx)
    for offset in range(1, upper):
        bar = bars[start_idx + offset]
        if signal.direction == "long":
            if sl is not None and bar.low <= sl:
                exit_price = sl
                return BacktestResult(
                    signal_id=signal.signal_id,
                    direction=signal.direction,
                    entry_price=entry_price,
                    exit_price=exit_price,
                    pnl_pct=(exit_price - entry_price) / entry_price,
                    is_win=False,
                    hold_bars=offset,
                    strategy="sl_tp",
                    exit_reason="stop_loss",
                )
            if tp is not None and bar.high >= tp:
                exit_price = tp
                return BacktestResult(
                    signal_id=signal.signal_id,
                    direction=signal.direction,
                    entry_price=entry_price,
                    exit_price=exit_price,
                    pnl_pct=(exit_price - entry_price) / entry_price,
                    is_win=True,
                    hold_bars=offset,
                    strategy="sl_tp",
                    exit_reason="take_profit",
                )
        else:  # short
            if sl is not None and bar.high >= sl:
                exit_price = sl
                return BacktestResult(
                    signal_id=signal.signal_id,
                    direction=signal.direction,
                    entry_price=entry_price,
                    exit_price=exit_price,
                    pnl_pct=(entry_price - exit_price) / entry_price,
                    is_win=False,
                    hold_bars=offset,
                    strategy="sl_tp",
                    exit_reason="stop_loss",
                )
            if tp is not None and bar.low <= tp:
                exit_price = tp
                return BacktestResult(
                    signal_id=signal.signal_id,
                    direction=signal.direction,
                    entry_price=entry_price,
                    exit_price=exit_price,
                    pnl_pct=(entry_price - exit_price) / entry_price,
                    is_win=True,
                    hold_bars=offset,
                    strategy="sl_tp",
                    exit_reason="take_profit",
                )

    # 未触发 SL/TP，按 max_hold 收盘价平仓
    exit_idx = min(start_idx + max_hold, len(bars) - 1)
    if exit_idx <= start_idx:
        return None
    exit_price = bars[exit_idx].close
    if signal.direction == "long":
        pnl_pct = (exit_price - entry_price) / entry_price
    else:
        pnl_pct = (entry_price - exit_price) / entry_price

    return BacktestResult(
        signal_id=signal.signal_id,
        direction=signal.direction,
        entry_price=entry_price,
        exit_price=exit_price,
        pnl_pct=pnl_pct,
        is_win=pnl_pct > 0,
        hold_bars=exit_idx - start_idx,
        strategy="sl_tp",
        exit_reason="hold_expired",
    )


# ---------------------------------------------------------------------------
# 统计聚合
# ---------------------------------------------------------------------------


def aggregate_stats(results: list[BacktestResult]) -> BacktestStats:
    """聚合回测结果为统计汇总。

    空列表返回全零统计（profit_loss_ratio=0.0 而非 inf，避免空集歧义）。
    """
    if not results:
        return BacktestStats(0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)

    wins = [r for r in results if r.is_win]
    losses = [r for r in results if not r.is_win]
    total = len(results)
    win_rate = len(wins) / total
    avg_pnl = sum(r.pnl_pct for r in results) / total
    avg_win = sum(r.pnl_pct for r in wins) / len(wins) if wins else 0.0
    avg_loss = sum(r.pnl_pct for r in losses) / len(losses) if losses else 0.0
    pl_ratio = avg_win / abs(avg_loss) if avg_loss != 0 else float("inf")
    expectancy = win_rate * avg_win - (1 - win_rate) * abs(avg_loss)

    return BacktestStats(
        total=total,
        wins=len(wins),
        losses=len(losses),
        win_rate=win_rate,
        avg_pnl_pct=avg_pnl,
        avg_win_pct=avg_win,
        avg_loss_pct=avg_loss,
        profit_loss_ratio=pl_ratio,
        expectancy=expectancy,
    )


def aggregate_by_score_tier(
    results: list[BacktestResult],
    signals: list[BacktestSignal],
) -> dict[str, BacktestStats]:
    """按 score 分层统计：valid(>=VALID) / tradable(TRADABLE-VALID) / weak(<TRADABLE)。

    阈值由 ``signals.models.VALID_THRESHOLD`` (默认 70) 与 ``TRADABLE_THRESHOLD``
    (默认 50) 决定，tier 名称动态生成以保持与阈值同步。

    results 中 signal_id 在 signals 中找不到的项被跳过。
    """
    valid_key = f"valid(>={VALID_THRESHOLD:g})"
    tradable_key = f"tradable({TRADABLE_THRESHOLD:g}-{VALID_THRESHOLD:g})"
    weak_key = f"weak(<{TRADABLE_THRESHOLD:g})"
    sig_map = {s.signal_id: s for s in signals}
    tiers: dict[str, list[BacktestResult]] = defaultdict(list)
    for r in results:
        sig = sig_map.get(r.signal_id)
        if sig is None:
            continue
        if sig.score >= VALID_THRESHOLD:
            tiers[valid_key].append(r)
        elif sig.score >= TRADABLE_THRESHOLD:
            tiers[tradable_key].append(r)
        else:
            tiers[weak_key].append(r)
    return {tier: aggregate_stats(rs) for tier, rs in tiers.items()}


def aggregate_by_pattern_type(
    results: list[BacktestResult],
    signals: list[BacktestSignal],
) -> dict[str, BacktestStats]:
    """按 pattern_type 分组统计。

    缺 pattern_type 的信号归入 "unknown"。results 中 signal_id
    在 signals 中找不到的项被跳过。
    """
    sig_map = {s.signal_id: s for s in signals}
    groups: dict[str, list[BacktestResult]] = defaultdict(list)
    for r in results:
        sig = sig_map.get(r.signal_id)
        if sig is None:
            continue
        groups[sig.pattern_type or "unknown"].append(r)
    return {pt: aggregate_stats(rs) for pt, rs in groups.items()}
