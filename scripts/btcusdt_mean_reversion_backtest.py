#!/usr/bin/env python3
"""BTCUSDT 1D 均值回归策略回测。

策略逻辑（经审计修订 + 网格搜索调参，见 btcusdt_param_opt.py）：
  - 卖出信号：回看10个交易日累计涨幅 > 8%，触发日收盘卖出当前持仓市值的 10%
  - 买入信号：回看5个交易日累计跌幅 > 10%，触发日收盘买入当前账户总权益的 20%
  - 可选 Vegas 通道（EMA144/169 隧道）买入过滤：BUY_FILTER =
    "none"/"above_tunnel"/"tunnel_rising"/"both"，默认 none。
    实测过滤不增收益但将验证期回撤从 24.6% 降至 12.4%，作可选风控开关
  - 同日同时满足双向信号时，先卖后买
  - 调参方法：训练集 2021-2024 优化 + 验证集 2025-2026 检验，
    验证期策略 +12.8% vs 买入持有 -24.5%

数据：从 ChronoForge canonical OHLCV 读取 BTC/USDT 1D K线
输出：3个子图 — K线（蜡烛图）、累计买卖资金曲线、账户总价值曲线
"""

from __future__ import annotations

import glob
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import polars as pl

# ── 参数 ────────────────────────────────────────────────────────────

LOOKBACK_SELL = 10       # 回看N日涨幅
THRESHOLD_SELL = 0.08    # 涨幅阈值 8%
SELL_RATIO = 0.10        # 每次卖出当前持仓市值的 10%

LOOKBACK_BUY = 5         # 回看N日跌幅
THRESHOLD_BUY = -0.10    # 跌幅阈值 -10%
BUY_RATIO = 0.20         # 每次买入当前账户总权益的 20%

INITIAL_CAPITAL = 100_000.0  # 初始资金 (USDT)
FEE_RATE = 0.001             # 手续费率 0.1%（双边）
BUY_FILTER = "none"          # Vegas 通道买入过滤: none/above_tunnel/tunnel_rising/both


# ── 数据加载 ────────────────────────────────────────────────────────

def load_ohlcv(data_dir: str | Path) -> pl.DataFrame:
    """从 ChronoForge canonical OHLCV 加载 BTC/USDT 1D 数据。"""
    pattern = str(Path(data_dir) / "**" / "*.parquet")
    rows = []
    for filepath in glob.glob(pattern, recursive=True):
        try:
            df = pl.read_parquet(
                filepath,
                columns=["event_time", "open", "high", "low", "close", "volume"],
            )
            if "event_time" in df.columns and len(df) > 0:
                rows.append(df)
        except Exception:
            pass
    if not rows:
        raise RuntimeError(f"未在 {data_dir} 中找到 OHLCV parquet 文件")
    df = pl.concat(rows).select(
        event_time=pl.col("event_time").cast(pl.Date),
        open=pl.col("open").cast(pl.Float64),
        high=pl.col("high").cast(pl.Float64),
        low=pl.col("low").cast(pl.Float64),
        close=pl.col("close").cast(pl.Float64),
        volume=pl.col("volume").cast(pl.Float64),
    ).sort("event_time").filter(pl.col("close") > 0)
    return df


# ── 策略信号 ────────────────────────────────────────────────────────

def _ema_series(values: list[float], period: int) -> list[float]:
    """标准 EMA：前 period 个 SMA 作种子，之后递归平滑。"""
    if len(values) < period:
        return [0.0] * len(values)
    k = 2.0 / (period + 1)
    out = [0.0] * len(values)
    seed = sum(values[:period]) / period
    out[period - 1] = seed
    prev = seed
    for i in range(period, len(values)):
        prev = values[i] * k + prev * (1 - k)
        out[i] = prev
    return out


def compute_signals(
    df: pl.DataFrame,
    *,
    lookback_sell: int = LOOKBACK_SELL,
    threshold_sell: float = THRESHOLD_SELL,
    lookback_buy: int = LOOKBACK_BUY,
    threshold_buy: float = THRESHOLD_BUY,
    buy_filter: str = BUY_FILTER,
) -> dict:
    """计算买卖信号，返回包含信号标记的字典。

    每个交易日 j 独立判断：以其为终点的回看窗口累计涨跌幅是否超过阈值。
    不回填历史区间，避免未来函数（lookahead bias）。

    buy_filter：Vegas 通道（EMA144/EMA169 隧道）买入侧辅助过滤
      - "none"          不过滤
      - "above_tunnel"  价格在隧道上方（多头趋势未破坏）才允许买入
      - "tunnel_rising" 隧道上轨 EMA169 处于上升（近 slope_window 日）
      - "both"          两者同时满足
    预热期（前 warmup+slope_window 日）内不做过滤，保持与基线可比。
    """
    n = len(df)
    dates = df["event_time"].to_list()
    closes = df["close"].to_list()

    sell_signal = [False] * n
    buy_signal = [False] * n

    # 卖出信号：当日往前 lookback_sell 日累计涨幅 > threshold_sell
    for j in range(lookback_sell, n):
        start_price = closes[j - lookback_sell]
        if start_price > 0 and closes[j] / start_price - 1.0 > threshold_sell:
            sell_signal[j] = True

    # 买入信号：当日往前 lookback_buy 日累计跌幅 < threshold_buy
    for j in range(lookback_buy, n):
        start_price = closes[j - lookback_buy]
        if start_price > 0 and closes[j] / start_price - 1.0 < threshold_buy:
            buy_signal[j] = True

    # Vegas 通道买入侧过滤
    if buy_filter != "none":
        ema144 = _ema_series(closes, 144)
        ema169 = _ema_series(closes, 169)
        warmup = 169
        slope_window = 20
        for j in range(n):
            if not buy_signal[j] or j < warmup:
                continue
            if buy_filter in ("above_tunnel", "both"):
                if not closes[j] > max(ema144[j], ema169[j]):
                    buy_signal[j] = False
                    continue
            if buy_filter in ("tunnel_rising", "both"):
                if j < warmup + slope_window or ema169[j] <= ema169[j - slope_window]:
                    buy_signal[j] = False

    return {
        "dates": dates,
        "closes": closes,
        "sell_signal": sell_signal,
        "buy_signal": buy_signal,
    }


# ── 回测引擎 ────────────────────────────────────────────────────────

def run_backtest(
    signals: dict,
    *,
    initial_capital: float = INITIAL_CAPITAL,
    sell_ratio: float = SELL_RATIO,
    buy_ratio: float = BUY_RATIO,
    fee_rate: float = FEE_RATE,
) -> dict:
    """执行回测，返回账户快照。

    - 卖出：当前持仓市值（position × price）的 sell_ratio
    - 买入：当前账户总权益（现金 + 持仓市值）的 buy_ratio
    - 双边手续费 fee_rate；同日双向信号先卖后买
    """
    dates = signals["dates"]
    closes = signals["closes"]
    sell_sig = signals["sell_signal"]
    buy_sig = signals["buy_signal"]
    n = len(dates)

    cash = initial_capital           # 可用现金
    position = 0.0                   # 持仓 BTC 数量

    equity = []            # 账户总价值 (现金 + 持仓市值)
    cum_buy_cost = []      # 累计买入花费
    cum_sell_revenue = []  # 累计卖出收入（扣除手续费后）
    trade_log = []         # 交易记录
    cum_buy = 0.0
    cum_sell = 0.0

    for i in range(n):
        price = closes[i]
        day = dates[i]

        # --- 卖出：当前持仓市值的 sell_ratio ---
        if sell_sig[i] and position > 0:
            sell_btc_amount = position * sell_ratio
            sell_value = sell_btc_amount * price
            revenue = sell_value * (1 - fee_rate)
            cash += revenue
            position -= sell_btc_amount
            cum_sell += revenue
            trade_log.append({
                "date": day, "type": "SELL",
                "price": price, "amount_btc": sell_btc_amount,
                "amount_usd": revenue,
                "cash": cash, "position": position,
                "equity": cash + position * price,
            })

        # --- 买入：当前账户总权益的 buy_ratio ---
        if buy_sig[i]:
            buy_amount_usd = (cash + position * price) * buy_ratio
            if cash >= buy_amount_usd > 0:
                buy_btc_amount = buy_amount_usd * (1 - fee_rate) / price
                cash -= buy_amount_usd
                position += buy_btc_amount
                cum_buy += buy_amount_usd
                trade_log.append({
                    "date": day, "type": "BUY",
                    "price": price, "amount_btc": buy_btc_amount,
                    "amount_usd": buy_amount_usd,
                    "cash": cash, "position": position,
                    "equity": cash + position * price,
                })

        equity.append(cash + position * price)
        cum_buy_cost.append(cum_buy)
        cum_sell_revenue.append(cum_sell)

    return {
        "dates": dates,
        "closes": closes,
        "equity": equity,
        "cum_buy_cost": cum_buy_cost,
        "cum_sell_revenue": cum_sell_revenue,
        "trade_log": trade_log,
        "final_equity": equity[-1] if equity else INITIAL_CAPITAL,
        "final_cash": cash,
        "final_position": position,
    }


# ── 绘图 ────────────────────────────────────────────────────────────

def plot_results(df: pl.DataFrame, result: dict, save_path: str | Path | None = None):
    """绘制3个子图。"""
    dates = result["dates"]
    closes = result["closes"]
    equity = result["equity"]
    cum_buy = result["cum_buy_cost"]
    cum_sell = result["cum_sell_revenue"]
    trade_log = result["trade_log"]

    fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(16, 12), sharex=True)
    fig.suptitle("BTCUSDT Mean Reversion Backtest", fontsize=16, fontweight="bold")

    # ── 子图1: K线（蜡烛图，红涨绿跌）──
    x = mdates.date2num(dates)
    opens = df["open"].to_list()
    highs = df["high"].to_list()
    lows = df["low"].to_list()

    up = [c >= o for c, o in zip(closes, opens, strict=False)]
    UP_COLOR, DOWN_COLOR = "#d62728", "#2ca02c"
    body_colors = [UP_COLOR if u else DOWN_COLOR for u in up]

    ax1.vlines(x, lows, highs, color=body_colors, linewidth=0.5, zorder=2)
    body_width = 0.7
    body_bottom = [min(o, c) for o, c in zip(opens, closes, strict=False)]
    body_height = [max(abs(c - o), closes[-1] * 1e-4) for o, c in zip(opens, closes, strict=False)]
    ax1.bar(x, body_height, bottom=body_bottom, width=body_width,
            color=body_colors, edgecolor="none", zorder=3)

    # 标记买卖点
    buy_trades = [t for t in trade_log if t["type"] == "BUY"]
    sell_trades = [t for t in trade_log if t["type"] == "SELL"]

    if buy_trades:
        buy_dates = [t["date"] for t in buy_trades]
        buy_prices = [t["price"] for t in buy_trades]
        ax1.scatter(buy_dates, buy_prices, color="#1f77b4", marker="^", s=60, zorder=5, label="Buy")
    if sell_trades:
        sell_dates = [t["date"] for t in sell_trades]
        sell_prices = [t["price"] for t in sell_trades]
        ax1.scatter(sell_dates, sell_prices, color="#ff7f0e", marker="v",
                    s=60, zorder=5, label="Sell")

    ax1.set_ylabel("Price (USDT)")
    ax1.set_title("Candlestick (1D) with Trade Signals")
    ax1.legend(loc="upper left")
    ax1.grid(True, alpha=0.3)

    # ── 子图2: 累计买卖资金曲线 ──
    ax2.plot(mdates.date2num(dates), cum_buy, color="green", linewidth=1.0,
             label="Cumulative Buy Cost")
    ax2.plot(mdates.date2num(dates), cum_sell, color="red", linewidth=1.0,
             label="Cumulative Sell Revenue")
    ax2.set_ylabel("USDT")
    ax2.set_title("Cumulative Buy/Sell Capital Used")
    ax2.legend(loc="upper left")
    ax2.grid(True, alpha=0.3)

    # ── 子图3: 账户总价值和盈亏 ──
    profit = [e - INITIAL_CAPITAL for e in equity]
    ax3_twin = ax3.twinx()
    ax3.plot(mdates.date2num(dates), equity, color="blue", linewidth=1.0, label="Total Equity")
    ax3.axhline(y=INITIAL_CAPITAL, color="gray", linestyle="--", alpha=0.5,
                label=f"Initial Capital (${INITIAL_CAPITAL:,.0f})")
    ax3_twin.plot(mdates.date2num(dates), profit, color="purple", linewidth=0.8,
                  alpha=0.7, label="P&L")
    ax3.set_ylabel("Equity (USDT)")
    ax3_twin.set_ylabel("P&L (USDT)")
    ax3.set_title("Account Equity & P&L")
    # 合并两个y轴的图例
    lines_3, labels_3 = ax3.get_legend_handles_labels()
    lines_t, labels_t = ax3_twin.get_legend_handles_labels()
    ax3.legend(lines_3 + lines_t, labels_3 + labels_t, loc="upper left")
    ax3.grid(True, alpha=0.3)

    ax3.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    ax3.xaxis.set_major_locator(mdates.MonthLocator(interval=6))
    plt.setp(ax3.get_xticklabels(), rotation=45, ha="right")

    plt.tight_layout()
    default_path = Path(__file__).parent / "btcusdt_backtest.png"
    output_path = Path(save_path or default_path)
    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return output_path


# ── 统计摘要 ────────────────────────────────────────────────────────

def print_summary(result: dict):
    """打印回测统计摘要。"""
    trades = result["trade_log"]
    n_buy = sum(1 for t in trades if t["type"] == "BUY")
    n_sell = sum(1 for t in trades if t["type"] == "SELL")
    total_buy = sum(t["amount_usd"] for t in trades if t["type"] == "BUY")
    total_sell = sum(t["amount_usd"] for t in trades if t["type"] == "SELL")
    total_fees = (total_buy + total_sell) * FEE_RATE / (1 - FEE_RATE)
    final_equity = result["final_equity"]
    total_return = (final_equity - INITIAL_CAPITAL) / INITIAL_CAPITAL * 100
    total_pnl = final_equity - INITIAL_CAPITAL

    print("=" * 70)
    print("  BTCUSDT Mean Reversion Backtest Summary")
    print("=" * 70)
    print(f"  初始资金:       ${INITIAL_CAPITAL:,.2f}")
    print(f"  最终权益:       ${final_equity:,.2f}")
    print(f"  总收益率:       {total_return:+.2f}%")
    print(f"  总盈亏:         ${total_pnl:,.2f}")
    print(f"  最终现金:       ${result['final_cash']:,.2f}")
    print(f"  最终持仓(BTC):  {result['final_position']:.6f}")
    print(f"  买入交易次数:   {n_buy}")
    print(f"  卖出交易次数:   {n_sell}")
    print(f"  累计买入金额:   ${total_buy:,.2f}")
    print(f"  累计卖出金额:   ${total_sell:,.2f}")
    print(f"  估算总手续费:   ${total_fees:,.2f}")
    print("=" * 70)

    if trades:
        print("\n最近10笔交易:")
        print(f"  {'Date':<12} {'Type':<6} {'Price':>12} {'BTC':>12} {'USD':>14}")
        print("  " + "-" * 58)
        for t in trades[-10:]:
            print(f"  {str(t['date'])[:10]:<12} {t['type']:<6} "
                  f"${t['price']:>10,.2f} {t['amount_btc']:>10.6f} ${t['amount_usd']:>12,.2f}")


# ── 主函数 ──────────────────────────────────────────────────────────

def main():
    # 数据目录
    data_dir = (Path(__file__).parent.parent / "data" / "canonical" / "OHLCV"
                / "entity=CCXT-BINANCE:BTCUSDT:USDT:SPOT")

    print(f"Loading OHLCV data from: {data_dir}")
    df = load_ohlcv(data_dir)
    print(f"Loaded {len(df)} rows, date range: {df['event_time'].min()} → {df['event_time'].max()}")

    # 计算信号
    print("Computing signals...")
    signals = compute_signals(df)
    n_buy_signals = sum(signals["buy_signal"])
    n_sell_signals = sum(signals["sell_signal"])
    print(f"  Buy signals (days): {n_buy_signals} (filter={BUY_FILTER})")
    print(f"  Sell signals (days): {n_sell_signals}")

    # 回测
    print("Running backtest...")
    result = run_backtest(signals)

    # 统计摘要
    print_summary(result)

    # 绘图
    output_path = plot_results(df, result)
    print(f"\nChart saved to: {output_path}")


if __name__ == "__main__":
    main()
