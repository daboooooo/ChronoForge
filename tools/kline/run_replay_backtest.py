"""回放 vs 全量识别 回测对比脚本（Task 5）。

验证滚动回放消除未来信息泄露后，回测胜率从畸高（~89%）回归合理区间（50-65%）。

流程：
1. 从 ``ui/data/*.json`` 加载 K 线（ohlc）
2. 全量识别（有泄露）：dispatcher.dispatch + SignalGenerator → 信号
3. 回放识别（无泄露）：ReplayEngine.run + SignalGenerator → 信号
4. 用相同回测策略（fixed_hold）分别回测，对比胜率

用法：
    .venv/bin/python benchmark/run_replay_backtest.py \\
        [--data-dir ui/data] [--files BTC_USDT-1d_order5.json ...] \\
        [--hold-bars 10] [--orders 5 9 13]
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "src"))

import numpy as np

from kline_analysis.analyzer.replay import ReplayEngine
from kline_analysis.indicators.atr import ATR
from kline_analysis.indicators.base import IndicatorBundle
from kline_analysis.indicators.ema import EMA
from kline_analysis.indicators.vegas import VegasChannel, VegasChannelResult
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Bar, Market, Timeframe
from kline_analysis.patterns.context import PatternConfig, RecognitionContext
from kline_analysis.patterns.dispatcher import ZigZagDispatcher
from kline_analysis.patterns.registry import create_default_registry
from kline_analysis.signals.backtest import (
    BacktestBar,
    BacktestSignal,
    aggregate_stats,
    backtest_fixed_hold,
)
from kline_analysis.signals.breakout import BreakoutConfirmator
from kline_analysis.signals.combiner import SignalCombiner
from kline_analysis.signals.generator import SignalGenerator
from kline_analysis.signals.models import TRADABLE_THRESHOLD, VALID_THRESHOLD
from kline_analysis.structure.envelope import DEFAULT_ENVELOPE_WINDOW, EnvelopeFitter
from kline_analysis.structure.scanner import ZigZagScanner
from kline_analysis.structure.segment import SegmentBuilder

# ---------------------------------------------------------------------------
# 数据加载与转换
# ---------------------------------------------------------------------------


def _load_bars_from_json(json_path: Path) -> tuple[BarArray, list[BacktestBar], str, str]:
    """从 ui/data JSON 加载 K 线，返回 (v3 BarArray, 回测 bars, symbol, timeframe)。

    timeframe 从文件名解析（如 BTC_USDT-1d_order5.json → "1d"）。
    """
    raw = json.loads(json_path.read_text())
    ohlc = raw.get("ohlc", [])
    symbol = raw.get("symbol", json_path.stem.split("_")[0]).replace("/", "_")

    # timeframe 从文件名解析：XXX-1d_orderN.json
    stem = json_path.stem
    tf_str = "1d"
    for part in stem.split("-"):
        if "_order" in part:
            tf_str = part.split("_")[0]
            break
    try:
        timeframe = Timeframe(tf_str)
    except ValueError:
        timeframe = Timeframe.D1

    v3_bars: list[Bar] = []
    bt_bars: list[BacktestBar] = []
    for b in ohlc:
        t = int(b[0])
        o, h, lo, c = float(b[1]), float(b[2]), float(b[3]), float(b[4])
        v = float(b[5]) if len(b) > 5 else 0.0
        ts = datetime.fromtimestamp(t, tz=UTC)
        v3_bars.append(
            Bar(
                timestamp=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=v,
                symbol=symbol,
                timeframe=timeframe,
            )
        )
        bt_bars.append(BacktestBar(time=t, open=o, high=h, low=lo, close=c, volume=v))
    return BarArray.from_bars(v3_bars), bt_bars, symbol, tf_str


def _signal_to_backtest(sig) -> BacktestSignal | None:
    """v3 Signal → BacktestSignal；过滤 neutral / 无 entry_price。"""
    direction = sig.direction.value if hasattr(sig.direction, "value") else str(sig.direction)
    if direction == "neutral" or sig.entry_price is None:
        return None
    score = float(sig.score)
    return BacktestSignal(
        signal_id=sig.signal_id,
        index=int(sig.index),
        timestamp=float(sig.timestamp),
        direction=direction,
        source=sig.source.value if hasattr(sig.source, "value") else str(sig.source),
        score=score,
        pattern_type=sig.pattern_type or "",
        entry_price=float(sig.entry_price),
        stop_loss_hint=sig.stop_loss_hint,
        target_hint=sig.target_hint,
        is_valid=score >= VALID_THRESHOLD,
        is_tradable=score >= TRADABLE_THRESHOLD,
        first_seen_timestamp=sig.first_seen_timestamp,
    )


# ---------------------------------------------------------------------------
# 依赖构建
# ---------------------------------------------------------------------------


def _build_deps(bars: BarArray, timeframe: str):
    """构建回放与全量识别共享的依赖组件。"""
    from kline_analysis.constants import (
        DEFAULT_ATR_MULTIPLIER,
        DEFAULT_ATR_PERIOD,
        DEFAULT_EMA_FAST_PERIOD,
        DEFAULT_EMA_SLOW_PERIOD,
    )

    n = len(bars)
    atr = ATR(period=DEFAULT_ATR_PERIOD, multiplier=DEFAULT_ATR_MULTIPLIER)
    ema144 = EMA(period=DEFAULT_EMA_FAST_PERIOD)
    ema169 = EMA(period=DEFAULT_EMA_SLOW_PERIOD)
    vegas = VegasChannel(fast_ema=ema144, slow_ema=ema169)

    atr_result = atr.compute(bars)
    ema144_vals = ema144.compute(bars).values
    ema169_vals = ema169.compute(bars).values
    vegas_data = vegas.compute(bars).metadata.get("result")
    if vegas_data is None:
        vegas_data = VegasChannelResult(
            upper=np.full(n, np.nan),
            middle=np.full(n, np.nan),
            lower=np.full(n, np.nan),
            state=[],
            width=np.full(n, np.nan),
            diff=np.full(n, np.nan),
        )
    indicators = IndicatorBundle(
        atr_14_raw=atr_result.metadata.get("atr_raw", atr_result.values),
        atr_14=atr_result.values,
        ema_144=ema144_vals,
        ema_169=ema169_vals,
        vegas=vegas_data,
    )

    scanner = ZigZagScanner(is_realtime=False)
    segment_builder = SegmentBuilder()
    envelope_fitter = EnvelopeFitter()
    registry = create_default_registry()
    dispatcher = ZigZagDispatcher(
        scanner,
        registry,
        segment_builder,
        envelope_fitter,
    )
    config = PatternConfig.historical()
    market_profile = MarketProfile.for_market(Market.CRYPTO)
    signal_generator = SignalGenerator(
        confirmator=BreakoutConfirmator(),
        combiner=SignalCombiner(),
    )
    return dispatcher, indicators, config, market_profile, scanner, signal_generator


# ---------------------------------------------------------------------------
# 全量识别（有泄露）vs 回放识别（无泄露）
# ---------------------------------------------------------------------------


def _full_scan_signals(
    bars, dispatcher, indicators, config, market_profile, scanner, signal_generator, orders
):
    """全量识别：dispatcher.dispatch（使用全段反转点，有未来信息泄露）。"""
    n = len(bars)
    max_index = n - 1
    # 用默认 order 构建结构（与 pipeline._analyze 一致）
    points = scanner.scan(bars, orders[0])
    segments = dispatcher._segment_builder.build(points, bars)
    envelopes = dispatcher._envelope_fitter.fit(
        points, window_size=DEFAULT_ENVELOPE_WINDOW, min_points=3
    )
    ctx = RecognitionContext(
        bars=bars,
        reversal_points=points,
        segments=segments,
        envelopes=envelopes,
        indicators=indicators,
        config=config,
        market_profile=market_profile,
        max_index=max_index,
    )
    patterns = dispatcher.dispatch(ctx, orders=orders)
    signals = signal_generator.generate(patterns, indicators, bars, market_profile)
    # 仅保留 pattern_breakout 源（vegas 信号不受回放影响，排除以公平对比）
    return [s for s in signals if _is_pattern_source(s)]


def _replay_signals(
    bars, dispatcher, indicators, config, market_profile, scanner, signal_generator, orders
):
    """回放识别：ReplayEngine.run（仅用已确认反转点，无未来信息泄露）。"""
    engine = ReplayEngine(
        scanner=scanner,
        dispatcher=dispatcher,
        indicators=indicators,
        config=config,
        market_profile=market_profile,
    )
    replay_patterns = engine.run(bars, orders=orders)
    patterns = [rp.pattern for rp in replay_patterns]
    signals = signal_generator.generate(patterns, indicators, bars, market_profile)
    return [s for s in signals if _is_pattern_source(s)]


def _is_pattern_source(sig) -> bool:
    """是否为形态突破源信号（排除 vegas 等其他源）。"""
    src = sig.source.value if hasattr(sig.source, "value") else str(sig.source)
    return "pattern" in src.lower() or "breakout" in src.lower()


# ---------------------------------------------------------------------------
# 回测对比
# ---------------------------------------------------------------------------


def _backtest_signals(signals, bt_bars, hold_bars):
    """将 v3 信号转 BacktestSignal 并执行 fixed_hold 回测（颈线入场价）。

    返回 (stats, 总信号数, 实际回测数)。使用 signal.entry_price（颈线/突破线）
    作入场价，与现有 backtest_report.json 口径一致。

    P1-8: 旧逻辑返回 (stats, len(bt_sigs))，信号数为过滤后总数而非实际回测数。
    新逻辑返回三元组，调用方可据此判断数据质量。
    """
    bt_sigs = [_signal_to_backtest(s) for s in signals]
    bt_sigs = [s for s in bt_sigs if s is not None]
    # P1-14: _find_start_idx 找不到入场点时抛 ValueError，批量回测跳过
    # P1-7: 记录跳过数，避免静默吞异常
    results = []
    skipped = 0
    for s in bt_sigs:
        try:
            r = backtest_fixed_hold(s, bt_bars, hold_bars)
            if r:
                results.append(r)
        except ValueError:
            skipped += 1
    return aggregate_stats(results), len(bt_sigs), len(results), skipped


def _backtest_realistic_entry(signals, bt_bars, hold_bars):
    """用突破 K 线收盘价作入场价的 fixed_hold 回测（真实可执行入场）。

    信号触发于突破 K 线（index），实际交易只能在突破确认后以该 K 线收盘价入场，
    而非颈线价位。此口径消除"颈线入场"方法论导致的胜率高估。

    返回 (stats, 信号数)。
    """
    wins, losses, pnls = 0, 0, []
    n_bars = len(bt_bars)
    for s in signals:
        d = s.direction.value if hasattr(s.direction, "value") else str(s.direction)
        if d == "neutral":
            continue
        idx = int(s.index)
        if idx >= n_bars:
            continue
        exit_idx = idx + hold_bars
        if exit_idx >= n_bars:
            continue
        entry = bt_bars[idx].close  # 突破 K 线收盘价
        exit_price = bt_bars[exit_idx].close
        pnl = (exit_price - entry) / entry if d == "long" else (entry - exit_price) / entry
        pnls.append(pnl)
        if pnl > 0:
            wins += 1
        else:
            losses += 1

    total = len(pnls)
    if total == 0:
        return aggregate_stats([]), 0
    win_rate = wins / total
    avg_pnl = sum(pnls) / total
    win_pnls = [p for p in pnls if p > 0]
    loss_pnls = [p for p in pnls if p <= 0]
    avg_win = sum(win_pnls) / len(win_pnls) if win_pnls else 0.0
    avg_loss = sum(loss_pnls) / len(loss_pnls) if loss_pnls else 0.0
    from kline_analysis.signals.backtest import BacktestStats

    stats = BacktestStats(
        total=total,
        wins=wins,
        losses=losses,
        win_rate=win_rate,
        avg_pnl_pct=avg_pnl,
        avg_win_pct=avg_win,
        avg_loss_pct=avg_loss,
        profit_loss_ratio=(avg_win / abs(avg_loss) if avg_loss != 0 else float("inf")),
        expectancy=win_rate * avg_win - (1 - win_rate) * abs(avg_loss),
    )
    return stats, total


def run_comparison(json_path: Path, hold_bars: int, orders) -> dict:
    """对单个文件运行全量 vs 回放对比（双入场价口径）。"""
    bars, bt_bars, symbol, tf_str = _load_bars_from_json(json_path)
    deps = _build_deps(bars, tf_str)
    dispatcher, indicators, config, market_profile, scanner, signal_generator = deps

    # 全量识别（Task 2 已修正信号时机；识别器对 end_index 处形态不使用未来反转点）
    full_sigs = _full_scan_signals(
        bars,
        dispatcher,
        indicators,
        config,
        market_profile,
        scanner,
        signal_generator,
        orders,
    )
    # 回放识别（无泄露不变式：first_seen >= end_index + order，Task 4 已验证）
    replay_sigs = _replay_signals(
        bars,
        dispatcher,
        indicators,
        config,
        market_profile,
        scanner,
        signal_generator,
        orders,
    )

    # 双入场价口径
    # P1-8: _backtest_signals 返回 (stats, 总数, 回测数, 跳过数)
    full_neck, full_n, full_bt, full_skip = _backtest_signals(full_sigs, bt_bars, hold_bars)
    full_real, _ = _backtest_realistic_entry(full_sigs, bt_bars, hold_bars)
    replay_neck, replay_n, replay_bt, replay_skip = _backtest_signals(
        replay_sigs, bt_bars, hold_bars
    )
    replay_real, _ = _backtest_realistic_entry(replay_sigs, bt_bars, hold_bars)

    return {
        "file": json_path.name,
        "symbol": symbol,
        "timeframe": tf_str,
        "bars": len(bt_bars),
        "orders": list(orders),
        "full_scan": {
            "signals": full_n,
            "backtested": full_bt,
            "skipped": full_skip,
            "neckline_entry_win_rate": round(full_neck.win_rate, 4),
            "breakout_close_entry_win_rate": round(full_real.win_rate, 4),
        },
        "replay": {
            "signals": replay_n,
            "backtested": replay_bt,
            "skipped": replay_skip,
            "neckline_entry_win_rate": round(replay_neck.win_rate, 4),
            "breakout_close_entry_win_rate": round(replay_real.win_rate, 4),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="回放 vs 全量识别 回测对比")
    parser.add_argument("--data-dir", default="ui/data", help="JSON 数据目录")
    parser.add_argument(
        "--files",
        nargs="*",
        default=None,
        help="指定文件名（如 BTC_USDT-1d_order5.json）；默认取代表性子集",
    )
    parser.add_argument("--hold-bars", type=int, default=10, help="固定持有期")
    parser.add_argument(
        "--orders",
        type=int,
        nargs="+",
        default=[5, 9, 13],
        help="ZigZag order 层级",
    )
    parser.add_argument(
        "--output",
        default="benchmark/replay_backtest_report.json",
        help="输出 JSON 路径",
    )
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    if args.files:
        json_files = [data_dir / f for f in args.files]
    else:
        # 代表性子集：BTC/ETH 1d order5（每个 symbol 取一份，ohlc 相同）
        defaults = ["BTC_USDT-1d_order5.json", "ETH_USDT-1d_order5.json"]
        json_files = [data_dir / f for f in defaults if (data_dir / f).exists()]

    json_files = [f for f in json_files if f.exists()]
    if not json_files:
        print(f"未找到数据文件: {args.files or defaults} in {data_dir}")
        return 1

    orders = tuple(args.orders)
    print(f"对比 {len(json_files)} 个文件，orders={orders}，hold={args.hold_bars}")
    results = []
    for f in json_files:
        print(f"  处理 {f.name} ...", flush=True)
        r = run_comparison(f, args.hold_bars, orders)
        results.append(r)
        print(
            f"    全量: signals={r['full_scan']['signals']} "
            f"backtested={r['full_scan']['backtested']} "
            f"skipped={r['full_scan']['skipped']} "
            f"颈线win={r['full_scan']['neckline_entry_win_rate']:.4f} "
            f"收盘win={r['full_scan']['breakout_close_entry_win_rate']:.4f} | "
            f"回放: signals={r['replay']['signals']} "
            f"backtested={r['replay']['backtested']} "
            f"skipped={r['replay']['skipped']} "
            f"颈线win={r['replay']['neckline_entry_win_rate']:.4f} "
            f"收盘win={r['replay']['breakout_close_entry_win_rate']:.4f}"
        )

    # 汇总（验收基于真实入场价 = 突破 K 线收盘）
    if results:
        avg_full_neck = sum(r["full_scan"]["neckline_entry_win_rate"] for r in results) / len(
            results
        )
        avg_full_real = sum(r["full_scan"]["breakout_close_entry_win_rate"] for r in results) / len(
            results
        )
        avg_replay_neck = sum(r["replay"]["neckline_entry_win_rate"] for r in results) / len(
            results
        )
        avg_replay_real = sum(r["replay"]["breakout_close_entry_win_rate"] for r in results) / len(
            results
        )
        summary = {
            "files": len(results),
            "methodology_note": (
                "颈线入场价口径高估胜率（SHORT 信号颈线远高于突破收盘价）；"
                "突破K线收盘价口径为真实可执行入场，是泄露验收基准。"
                "Task 2 已修正信号时机（end_index+order+1），Task 4 已验证回放"
                "first_seen>=end_index+order 无泄露不变式。"
            ),
            "avg_full_scan_neckline_win_rate": round(avg_full_neck, 4),
            "avg_full_scan_breakout_close_win_rate": round(avg_full_real, 4),
            "avg_replay_neckline_win_rate": round(avg_replay_neck, 4),
            "avg_replay_breakout_close_win_rate": round(avg_replay_real, 4),
            "per_file": results,
        }
        Path(args.output).write_text(json.dumps(summary, indent=2, ensure_ascii=False))
        print("\n汇总（真实入场价=突破收盘）:")
        print(f"  全量 win_rate={avg_full_real:.4f} | 回放 win_rate={avg_replay_real:.4f}")
        print(f"  （颈线口径: 全量={avg_full_neck:.4f} 回放={avg_replay_neck:.4f}，方法论高估）")
        print(f"报告: {args.output}")

        # 验收：真实入场价口径下回放胜率应在合理区间 0.50-0.70
        if 0.50 <= avg_replay_real <= 0.70:
            print(f"✓ 验收通过：回放真实入场胜率 {avg_replay_real:.4f} ∈ [0.50, 0.70]，合理区间")
        elif avg_replay_real < 0.50:
            print(f"✗ 验收告警：回放真实入场胜率 {avg_replay_real:.4f} < 0.50，偏低")
        else:
            print(f"✗ 验收告警：回放真实入场胜率 {avg_replay_real:.4f} > 0.70，可能仍有泄露")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
