#!/usr/bin/env python3
"""BTCUSDT 均值回归策略参数网格搜索。

方法论（防过拟合）：
  - 训练集 2021-01 ~ 2024-12：网格搜索，按收益率排名
  - 验证集 2025-01 ~ 数据末尾：检验样本外表现，两段均为独立 100k 起步
  - 选参标准：训练期收益高 + 验证期收益为正 + 参数邻域稳健

用法：
    python3 scripts/btcusdt_param_opt.py [--top 20]
"""

from __future__ import annotations

import itertools

import btcusdt_mean_reversion_backtest as bt

# ── 网格 ────────────────────────────────────────────────────────────

GRID_SIGNAL = {
    "lookback_sell": [3, 5, 7, 10],
    "threshold_sell": [0.05, 0.08, 0.10, 0.15, 0.20],
    "lookback_buy": [5, 7, 10, 15, 20],
    "threshold_buy": [-0.05, -0.08, -0.10, -0.15, -0.20],
}
GRID_RATIO = {
    "sell_ratio": [0.20, 0.10, 1 / 15, 0.05],
    "buy_ratio": [0.10, 0.05, 1 / 30, 0.025],
}
INITIAL_CAPITAL = 100_000.0
VALIDATION_START_YEAR = 2025


def max_drawdown(equity: list[float]) -> float:
    peak = equity[0]
    mdd = 0.0
    for e in equity:
        peak = max(peak, e)
        if peak > 0:
            mdd = max(mdd, (peak - e) / peak)
    return mdd


def sub_signals(signals: dict, start: int, end: int | None = None) -> dict:
    return {k: v[start:end] for k, v in signals.items()}


def main() -> None:
    df = bt.load_ohlcv(
        bt.Path(__file__).parent.parent / "data" / "canonical" / "OHLCV"
        / "entity=CCXT-BINANCE:BTCUSDT:USDT:SPOT"
    )
    dates = df["event_time"].to_list()
    split_idx = next(i for i, d in enumerate(dates) if d.year >= VALIDATION_START_YEAR)
    n = len(dates)
    print(f"数据 {dates[0]} → {dates[-1]}，共 {n} 天")
    print(f"训练集 {dates[0]} → {dates[split_idx - 1]}（{split_idx} 天），"
          f"验证集 {dates[split_idx]} → {dates[-1]}（{n - split_idx} 天）")

    # 基准：买入持有
    for label, a, b in [("训练", 0, split_idx), ("验证", split_idx, n)]:
        bh = dates[b - 1] and df["close"][b - 1] / df["close"][a] - 1
        print(f"  买入持有[{label}]：{bh:+.1%}")
    print()

    results = []
    sig_keys = list(GRID_SIGNAL)
    ratio_keys = list(GRID_RATIO)
    n_combo = 1
    for v in GRID_SIGNAL.values():
        n_combo *= len(v)
    n_combo *= 1
    total = n_combo
    for v in GRID_RATIO.values():
        total *= len(v)
    print(f"网格总量：{total} 组参数，开始搜索...")

    done = 0
    for sig_vals in itertools.product(*GRID_SIGNAL.values()):
        sig_params = dict(zip(sig_keys, sig_vals, strict=False))
        signals = bt.compute_signals(df, **sig_params)
        train_sig = sub_signals(signals, 0, split_idx)
        val_sig = sub_signals(signals, split_idx)
        for ratio_vals in itertools.product(*GRID_RATIO.values()):
            ratio_params = dict(zip(ratio_keys, ratio_vals, strict=False))
            tr = bt.run_backtest(train_sig, initial_capital=INITIAL_CAPITAL, **ratio_params)
            va = bt.run_backtest(val_sig, initial_capital=INITIAL_CAPITAL, **ratio_params)
            results.append({
                **sig_params, **ratio_params,
                "train_ret": tr["final_equity"] / INITIAL_CAPITAL - 1,
                "train_mdd": max_drawdown(tr["equity"]),
                "val_ret": va["final_equity"] / INITIAL_CAPITAL - 1,
                "val_mdd": max_drawdown(va["equity"]),
            })
            done += 1
            if done % 1000 == 0:
                print(f"  进度 {done}/{total}")

    both_pos = sum(1 for r in results if r["train_ret"] > 0 and r["val_ret"] > 0)
    print(f"\n训练期收益>0 且 验证期收益>0 的参数组合：{both_pos}/{total}")

    top = max(int("20"), 1)
    print(f"\n按训练期收益 Top {top}（附验证期表现）：")
    header = (f"{'ls':>3} {'ts':>5} {'lb':>3} {'tb':>6} {'sell_r':>7} {'buy_r':>7} "
              f"{'训练收益':>9} {'训练MDD':>8} {'验证收益':>9} {'验证MDD':>8}")
    print(header)
    print("-" * len(header))
    for r in sorted(results, key=lambda x: -x["train_ret"])[:top]:
        print(f"{r['lookback_sell']:>3} {r['threshold_sell']:>5.0%} "
              f"{r['lookback_buy']:>3} {r['threshold_buy']:>6.0%} "
              f"{r['sell_ratio']:>7.3f} {r['buy_ratio']:>7.3f} "
              f"{r['train_ret']:>+9.1%} {r['train_mdd']:>8.1%} "
              f"{r['val_ret']:>+9.1%} {r['val_mdd']:>8.1%}")

    print(f"\n训练期收益>0 中，按验证期收益 Top {top}：")
    print(header)
    print("-" * len(header))
    positive_train = [r for r in results if r["train_ret"] > 0]
    for r in sorted(positive_train, key=lambda x: -x["val_ret"])[:top]:
        print(f"{r['lookback_sell']:>3} {r['threshold_sell']:>5.0%} "
              f"{r['lookback_buy']:>3} {r['threshold_buy']:>6.0%} "
              f"{r['sell_ratio']:>7.3f} {r['buy_ratio']:>7.3f} "
              f"{r['train_ret']:>+9.1%} {r['train_mdd']:>8.1%} "
              f"{r['val_ret']:>+9.1%} {r['val_mdd']:>8.1%}")


if __name__ == "__main__":
    main()
