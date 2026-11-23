"""批量信号回测脚本。

遍历 ``ui/data/*.json``，对每个文件执行 fixed_hold + sl_tp 双策略回测，
输出汇总报告（JSON）。

用法：
    .venv/bin/python benchmark/run_backtest.py [--data-dir ui/data] \\
        [--hold-bars 10] [--max-hold 20] \\
        [--output benchmark/backtest_report.json]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "src"))

from kline_analysis.signals.backtest import (
    BacktestStats,
    aggregate_by_pattern_type,
    aggregate_by_score_tier,
    aggregate_stats,
    backtest_fixed_hold,
    backtest_sl_tp,
    load_backtest_data,
)


def _stats_to_dict(s: BacktestStats) -> dict:
    """将 BacktestStats 序列化为 JSON 友好的字典。"""
    return {
        "total": s.total,
        "wins": s.wins,
        "losses": s.losses,
        "win_rate": round(s.win_rate, 4),
        "avg_pnl_pct": round(s.avg_pnl_pct, 4),
        "avg_win_pct": round(s.avg_win_pct, 4),
        "avg_loss_pct": round(s.avg_loss_pct, 4),
        "profit_loss_ratio": (
            round(s.profit_loss_ratio, 4)
            if s.profit_loss_ratio != float("inf")
            else None
        ),
        "expectancy": round(s.expectancy, 4),
    }


def run_backtest_for_file(
    json_path: Path, hold_bars: int = 10, max_hold: int = 20
) -> dict:
    """对单个 JSON 文件执行双策略回测。

    Args:
        json_path: ui/data/*.json 文件路径。
        hold_bars: 固定持有期根数。
        max_hold: SL/TP 最大持有根数。

    Returns:
        包含 file/signals/fixed_hold/sl_tp 字段的字典。
    """
    signals, bars = load_backtest_data(json_path)
    if not signals or not bars:
        return {
            "file": json_path.name,
            "signals": 0,
            "fixed_hold": None,
            "sl_tp": None,
        }

    # P1-14: _find_start_idx 找不到入场点时抛 ValueError（数据不一致），
    # 批量回测用 try/except 跳过异常信号而非终止整批。
    # P1-7: 记录跳过数，避免静默吞异常掩盖数据质量问题。
    fh_results = []
    fh_skipped = 0
    for s in signals:
        try:
            r = backtest_fixed_hold(s, bars, hold_bars)
            if r:
                fh_results.append(r)
        except ValueError:
            fh_skipped += 1  # 信号 first_seen_timestamp 超出 K 线范围
    st_results = []
    st_skipped = 0
    for s in signals:
        try:
            r = backtest_sl_tp(s, bars, max_hold)
            if r:
                st_results.append(r)
        except ValueError:
            st_skipped += 1  # 同上

    return {
        "file": json_path.name,
        "signals": len(signals),
        # P1-7/8: 记录实际回测数与跳过数，便于判断数据质量
        "fh_backtested": len(fh_results),
        "fh_skipped": fh_skipped,
        "st_backtested": len(st_results),
        "st_skipped": st_skipped,
        "fixed_hold": {
            "stats": _stats_to_dict(aggregate_stats(fh_results)),
            "by_tier": {
                k: _stats_to_dict(v)
                for k, v in aggregate_by_score_tier(fh_results, signals).items()
            },
            "by_pattern": {
                k: _stats_to_dict(v)
                for k, v in aggregate_by_pattern_type(fh_results, signals).items()
            },
        },
        "sl_tp": {
            "stats": _stats_to_dict(aggregate_stats(st_results)),
            "by_tier": {
                k: _stats_to_dict(v)
                for k, v in aggregate_by_score_tier(st_results, signals).items()
            },
            "by_pattern": {
                k: _stats_to_dict(v)
                for k, v in aggregate_by_pattern_type(st_results, signals).items()
            },
        },
    }


def _aggregate_overall(stats_list: list[dict]) -> dict | None:
    """简单平均聚合各文件统计。

    加权聚合需要原始 results，此处用简单平均近似（各文件信号数差异不大时近似有效）。
    """
    if not stats_list:
        return None
    n = len(stats_list)
    return {
        "win_rate": round(sum(s["win_rate"] for s in stats_list) / n, 4),
        "avg_pnl_pct": round(sum(s["avg_pnl_pct"] for s in stats_list) / n, 4),
        "avg_win_pct": round(sum(s["avg_win_pct"] for s in stats_list) / n, 4),
        "avg_loss_pct": round(sum(s["avg_loss_pct"] for s in stats_list) / n, 4),
        "profit_loss_ratio": round(
            sum(s["profit_loss_ratio"] or 0 for s in stats_list) / n, 4
        ),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="批量信号回测")
    parser.add_argument("--data-dir", default="ui/data", help="JSON 数据目录")
    parser.add_argument("--hold-bars", type=int, default=10, help="固定持有期根数")
    parser.add_argument("--max-hold", type=int, default=20, help="SL/TP 最大持有根数")
    parser.add_argument(
        "--output", default="benchmark/backtest_report.json",
        help="输出 JSON 路径",
    )
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    json_files = sorted(data_dir.glob("*.json"))
    json_files = [f for f in json_files if f.name != "manifest.json"]

    print(f"Backtesting {len(json_files)} files...")
    results = [
        run_backtest_for_file(f, args.hold_bars, args.max_hold) for f in json_files
    ]

    # 汇总：各文件 stats 简单平均
    all_fh = [
        r["fixed_hold"]["stats"] for r in results
        if r.get("fixed_hold") and r["fixed_hold"].get("stats")
    ]
    all_st = [
        r["sl_tp"]["stats"] for r in results
        if r.get("sl_tp") and r["sl_tp"].get("stats")
    ]
    # P1-7: 汇总跳过数，跳过比例过高时告警
    total_fh_skipped = sum(r.get("fh_skipped", 0) for r in results)
    total_st_skipped = sum(r.get("st_skipped", 0) for r in results)
    total_fh_backtested = sum(r.get("fh_backtested", 0) for r in results)
    total_st_backtested = sum(r.get("st_backtested", 0) for r in results)
    summary = {
        "total_files": len(json_files),
        "total_signals": sum(r["signals"] for r in results),
        "fh_backtested": total_fh_backtested,
        "fh_skipped": total_fh_skipped,
        "st_backtested": total_st_backtested,
        "st_skipped": total_st_skipped,
        "fixed_hold_overall": _aggregate_overall(all_fh),
        "sl_tp_overall": _aggregate_overall(all_st),
        "per_file": results,
    }

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False))
    print(f"Report saved to {output_path}")
    print(f"Total signals: {summary['total_signals']}")
    print(
        f"FH backtested: {total_fh_backtested}, skipped: {total_fh_skipped}"
    )
    print(
        f"ST backtested: {total_st_backtested}, skipped: {total_st_skipped}"
    )
    # 跳过比例超过 20% 时告警（数据质量问题）
    total_signals = summary["total_signals"]
    if total_signals > 0:
        skip_ratio = max(total_fh_skipped, total_st_skipped) / total_signals
        if skip_ratio > 0.2:
            print(
                f"WARNING: {skip_ratio:.1%} signals skipped due to "
                f"first_seen_timestamp out of range (data inconsistency)"
            )
    if summary["fixed_hold_overall"]:
        fh = summary["fixed_hold_overall"]
        print(
            f"Fixed-hold: win_rate={fh['win_rate']}, "
            f"avg_pnl={fh['avg_pnl_pct']}, "
            f"PL_ratio={fh['profit_loss_ratio']}"
        )
    if summary["sl_tp_overall"]:
        st = summary["sl_tp_overall"]
        print(
            f"SL/TP:      win_rate={st['win_rate']}, "
            f"avg_pnl={st['avg_pnl_pct']}, "
            f"PL_ratio={st['profit_loss_ratio']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
