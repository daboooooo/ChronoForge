#!/usr/bin/env python3
"""SOFR / EFFR / 2年期美债收益率(DGS2) 与标普500 叠加对比与资金面量化分析。

数据来源：本地 ChronoForge 数据库（只读）
    - fred_series_DGS2     : 2年期美国国债收益率（白色线，市场定价）
    - fred_series_EFFR     : 有效联邦基金利率（蓝色线，美联储政策）
    - fred_series_SOFR     : 有担保隔夜融资利率（青色虚线，回购市场）
    - fred_series_SOFRVOL  : SOFR 成交量（资金面活跃度）
    - fred_series_RRPONTSYD: 隔夜逆回购余额（准备金充裕度）
    - fred_series_IORB     : 准备金余额利率（走廊上沿）
    - YAHOO:^GSPC          : 标普500 日频收盘（橙色线，右轴）

理论依据：
    SOFR 与 EFFR 分别代表有担保（国债回购）与无担保（联邦基金）隔夜资金价格。
    长期样本两者水平几乎同步（日变动相关约 0.9，政策变动日同日相关约 0.99）；
    近三年因准备金稀缺与季末/月末尖峰，日变动相关降至约 0.7。利差 SOFR−EFFR
    主要反映准备金松紧、逆回购余额与季节性，是资金面“压力计”，而不是美股
    方向的有效领先信号。本脚本把利差与标普500走势放在同一时间轴上，并给出
    相关、事件研究与 regime 读数。

输出：
    1. 终端：最新利差与分位、资金面 regime、SOFR/EFFR 关系、利差与标普500
       的相关性与事件研究、历次政策动作的领先验证、下次议息概率
    2. PNG 叠加图（默认 output/rate_2y_effr.png，--output 可改）

用法:
    python scripts/plot_rates_2y_effr.py                 # 默认近 3 年
    python scripts/plot_rates_2y_effr.py --years 5       # 近 5 年（覆盖 2021 以来完整 regime）
    python scripts/plot_rates_2y_effr.py --start 2022-01-01
    python scripts/plot_rates_2y_effr.py --show          # 存图后弹窗
"""

from __future__ import annotations

import argparse
import contextlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from chronoforge.config.settings import Settings  # noqa: E402
from chronoforge.models.identity import encode_entity_dir  # noqa: E402
from chronoforge.wiring import open_meta, open_query_service  # noqa: E402

# ── 路径锚定 ─────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_ROOT / "output"

# ── 常量 ─────────────────────────────────────────────────────────────
DATASET_2Y = "fred_series_DGS2"
DATASET_EFFR = "fred_series_EFFR"
DATASET_SOFR = "fred_series_SOFR"
DATASET_SOFRVOL = "fred_series_SOFRVOL"
DATASET_RRP = "fred_series_RRPONTSYD"
DATASET_IORB = "fred_series_IORB"
SPX_ENTITY = "YAHOO:^GSPC:SPOT"

BP = 100.0  # 1% = 100bp
POLICY_STEP_BP = 25.0  # 一次标准议息动作 = 25bp
MOVE_MIN_BP = 20.0  # |EFFR 日变动| >= 20bp 计为一次政策动作（过滤 ±1bp 噪声）
MOM_WINDOW = 30  # 短期动量观察窗（交易日）
LEAD_MAX_LAG = 60  # 领先-滞后相关最大滞后（交易日）
LEAD_WINDOWS = (15, 30, 60, 90)  # 历次政策动作前 DGS2 提前走向的观察窗（交易日）
SPREAD_WARN_BP = 12.0  # 与日报资金面规则一致：走廊预警阈值
SPREAD_STRESS_BP = 17.0  # 与日报资金面规则一致：极端阈值

BG = "#0b0e14"
GRID = "#1f2733"
WHITE = "#ffffff"
BLUE = "#3d9bff"
CYAN = "#22d3ee"
ORANGE = "#f7931a"
PURPLE = "#a06bff"
MUTED = "#8b98a9"
HIKE = "#ff5c5c"
CUT = "#3ddc97"
TEXT = "#c9d4e3"
QE_SHADE = "#16324d"
ME_SHADE = "#1a222d"


# ── 数据读取 ─────────────────────────────────────────────────────────
def load_series(service: object, dataset_id: str, entity_id: str,
                start: datetime | None) -> pd.Series:
    """经只读 QueryService 读取单个 FRED 序列。

    NUMBER 视图是全部 entity 的并集，必须按 hive 分区列 entity 过滤，
    否则会混入 ETF 资产等其他 NUMBER 数据集。
    """
    result = service.query(  # type: ignore[attr-defined]
        dataset_id,
        columns=["observation_time", "value", "revision_time"],
        start=start,
        filters={"entity": entity_id},
    )
    df = result.frame.to_pandas()
    if df.empty:
        raise SystemExit(f"本地数据库中 {dataset_id} 无数据（请先 backfill）")
    # 同一观测日多版本时保留 revision_time 最新的一行
    df = df.sort_values("revision_time").drop_duplicates(
        "observation_time", keep="last"
    )
    s = df.set_index(pd.to_datetime(df["observation_time"]))["value"].sort_index()
    s.index = s.index.normalize()
    return s.astype(float)


def load_yahoo(data_dir: Path, entity_id: str, start: datetime | None) -> pd.Series:
    """直读 Yahoo 日频 canonical 分区（只读，绕过无法注册的全局 ohlcv 视图）。"""
    import duckdb

    pattern = f"{data_dir}/canonical/OHLCV/entity={encode_entity_dir(entity_id)}/**/*.parquet"
    con = duckdb.connect()
    try:
        df = con.execute(
            f"SELECT event_time, close FROM read_parquet('{pattern}', "
            "hive_partitioning=1) WHERE event_time >= ? ORDER BY event_time",
            [start],
        ).pl()
    finally:
        con.close()
    if df.is_empty():
        raise SystemExit(f"本地数据库中 {entity_id} 日频数据为空（请先 backfill）")
    pdf = df.to_pandas()
    s = pdf.set_index(pd.to_datetime(pdf["event_time"]))["close"].sort_index()
    s.index = s.index.normalize()
    return s.astype(float)


# ── 组装与派生指标 ───────────────────────────────────────────────────
def day_type_flags(index: pd.DatetimeIndex) -> pd.DataFrame:
    """按自然日历标记季末最后 3 个交易日、月末最后 3 个交易日、季初前 2 个交易日。"""
    months = pd.period_range(index.min(), index.max(), freq="M")
    last3: set[pd.Timestamp] = set()
    first2: set[pd.Timestamp] = set()
    for m in months:
        bd = pd.bdate_range(m.start_time, m.end_time)
        last3.update(bd[-3:])
        first2.update(bd[:2])
    is_last3 = index.isin(pd.DatetimeIndex(sorted(last3)))
    is_first2 = index.isin(pd.DatetimeIndex(sorted(first2)))
    qe_month = index.month.isin([3, 6, 9, 12])
    post_q = index.month.isin([1, 4, 7, 10])
    daytype = np.select(
        [is_last3 & qe_month, is_last3 & ~qe_month, is_first2 & post_q],
        ["quarter-end", "month-end", "post-quarter"],
        default="normal",
    )
    return pd.DataFrame({"daytype": daytype}, index=index)


def build_frame(
    start: datetime | None,
    *,
    settings: Any = None,
    meta: Any = None,
    service: Any = None,
    con: Any = None,
) -> pd.DataFrame:
    """对齐利率、资金面辅助序列与标普500；利率交易日定基准，股指按日前值填充。

    settings/meta/service/con 注入（L3 报告链同进程）时复用不关闭；
    缺省自开自关。
    """
    owned_meta = meta is None
    if owned_meta:
        settings = settings or Settings.load()
        meta = open_meta(settings)  # 读命令：不做启动修复
    with contextlib.ExitStack() as stack:
        if owned_meta:
            stack.callback(meta.close)
        if service is None:
            service, con = open_query_service(settings, meta)
            stack.callback(con.close)
        dgs2 = load_series(service, DATASET_2Y, "DGS2", start).rename("dgs2")
        effr = load_series(service, DATASET_EFFR, "EFFR", start).rename("effr")
        sofr = load_series(service, DATASET_SOFR, "SOFR", start).rename("sofr")
        sofrvol = load_series(service, DATASET_SOFRVOL, "SOFRVOL", start).rename("sofrvol")
        rrp = load_series(service, DATASET_RRP, "RRPONTSYD", start).rename("rrp")
        iorb = load_series(service, DATASET_IORB, "IORB", start).rename("iorb")
        spx = load_yahoo(settings.data_dir, SPX_ENTITY, start).rename("spx")

    frame = pd.concat([dgs2, effr, sofr], axis=1, join="inner").dropna()
    # 标普500 每日均有收盘；按利率交易日对齐，极端缺失日前值填充
    frame["spx"] = spx.reindex(frame.index).ffill()
    frame = frame.dropna(subset=["spx"])
    for aux in (sofrvol, rrp, iorb):
        frame[aux.name] = aux.reindex(frame.index).ffill()

    frame["spread_bp"] = (frame["sofr"] - frame["effr"]) * BP
    frame["term_bp"] = (frame["dgs2"] - frame["effr"]) * BP
    frame["si_bp"] = (frame["sofr"] - frame["iorb"]) * BP
    frame["r_spx"] = np.log(frame["spx"]).diff() * BP
    frame["rv20"] = frame["r_spx"].rolling(20).std() * np.sqrt(252)
    frame["dd60"] = frame["spx"] / frame["spx"].rolling(60, min_periods=20).max() - 1
    for h in (5, 20):
        frame[f"fwd{h}"] = (frame["spx"].shift(-h) / frame["spx"] - 1) * BP

    flags = day_type_flags(frame.index)
    frame = frame.join(flags)
    median = frame.groupby("daytype")["spread_bp"].transform("median")
    frame["spread_adj_bp"] = frame["spread_bp"] - median
    return frame


# ── 分析 ─────────────────────────────────────────────────────────────
def policy_moves(effr: pd.Series) -> pd.DataFrame:
    """识别政策动作日（|ΔEFFR| >= MOVE_MIN_BP）。"""
    delta = effr.diff()
    out = pd.DataFrame(
        {
            "date": delta.index,
            "delta_bp": (delta * BP).round(0),
            "rate_after": effr.values,
        }
    )
    return out[out["delta_bp"].abs() >= MOVE_MIN_BP].reset_index(drop=True)


def best_lead_lag(frame: pd.DataFrame) -> tuple[int, float]:
    """DGS2 变动领先 EFFR 变动的最佳滞后（交易日）及相关系数。

    corr(DGS2_t, EFFR_{t+lag})，lag=0..LEAD_MAX_LAG。EFFR 仅在议息日
    跳变（样本窗内仅约 8 个动作日），日变动相关被噪声稀释，故采用
    5 个交易日滚动累计变动。
    """
    chg = frame[["dgs2", "effr"]].diff().rolling(5).sum().dropna()
    x = chg["dgs2"].to_numpy()
    y = chg["effr"].to_numpy()
    best_lag, best_corr = 0, 0.0
    for lag in range(0, LEAD_MAX_LAG + 1):
        if len(x) - lag < 30:
            break
        c = float(np.corrcoef(x[: len(x) - lag], y[lag:])[0, 1])
        if c > best_corr:
            best_corr, best_lag = c, lag
    return best_lag, best_corr


def historical_lead_check(moves: pd.DataFrame, frame: pd.DataFrame) -> pd.DataFrame:
    """历次政策动作前 N 个交易日 DGS2 的提前变动，验证「白线先动」。

    对 LEAD_WINDOWS 中每个窗口（15/30/60/90 交易日），统计动作生效前一日
    相对窗口起点的 DGS2 变动（bp）以及方向是否与政策动作同向，全部列
    编入同一张表（lead{w}_bp / ok{w}）。样本起点不足时窗口自动钳制。
    """
    rows = []
    dgs2 = frame["dgs2"]
    for _, m in moves.iterrows():
        d = m["date"]
        pos = dgs2.index.get_indexer([d], method="nearest")[0]
        if pos < 1:
            continue
        now = dgs2.iloc[pos - 1]  # 动作生效前一日
        row: dict = {
            "date": d.strftime("%Y-%m-%d"),
            "effr_bp": int(m["delta_bp"]),
        }
        for w in LEAD_WINDOWS:
            prev = dgs2.iloc[max(0, pos - w - 1)]
            lead_bp = round((now - prev) * BP, 0)
            row[f"lead{w}_bp"] = int(lead_bp)
            # 持平（0bp）记为不可判定，不计入同向率
            row[f"ok{w}"] = (
                (m["delta_bp"] > 0) == (lead_bp > 0) if lead_bp != 0 else False
            )
            row[f"flat{w}"] = lead_bp == 0
        rows.append(row)
    return pd.DataFrame(rows)


def next_meeting_probabilities(frame: pd.DataFrame, moves: pd.DataFrame) -> dict:
    """启发式三分类概率：下次议息会议 hold / hike / cut。

    核心信号 s（bp）= 尚未被 EFFR 兑现的 2Y 定价变动，取两项均值：
      s_mom  : 近 30 个交易日 DGS2 变动
      s_gap  : 最近一次政策动作以来 DGS2 变动 − 该次动作幅度
    每 25bp ≈ 一次标准动作；以 s/25 为对数几率做 softmax 三分类：
    hold 基线对数几率 1；同向方向按幅度加分，反向方向按 0.8 倍幅度减分
    （强单向信号下，对立结果的概率应被压到个位数）。
    """
    dgs2 = frame["dgs2"]
    s_mom = (dgs2.iloc[-1] - dgs2.iloc[-1 - MOM_WINDOW]) * BP

    if not moves.empty:
        last = moves.iloc[-1]
        since = dgs2[dgs2.index > last["date"]]
        if len(since) >= 2:
            s_gap = (since.iloc[-1] - dgs2.asof(last["date"])) * BP - last["delta_bp"]
        else:
            s_gap = 0.0
    else:
        s_gap = s_mom

    signal = 0.5 * s_mom + 0.5 * s_gap
    up = max(0.0, signal) / POLICY_STEP_BP
    down = max(0.0, -signal) / POLICY_STEP_BP
    logits = np.array([1.0, up - 0.8 * down, down - 0.8 * up])
    probs = np.exp(logits - logits.max())
    probs /= probs.sum()
    return {
        "s_mom_bp": round(s_mom, 1),
        "s_gap_bp": round(s_gap, 1),
        "signal_bp": round(signal, 1),
        "hold": probs[0],
        "hike": probs[1],
        "cut": probs[2],
    }


def funding_regime(frame: pd.DataFrame) -> dict:
    """基于利差、RRP、SOFRVOL 与 SOFR-IORB 的资金面 regime 判定。"""
    last = frame.iloc[-1]
    spread = float(last["spread_bp"])
    sv_pct = float((frame["sofrvol"] <= last["sofrvol"]).mean())
    rrp_pct = float((frame["rrp"] <= last["rrp"]).mean())
    si_bp = float(last["si_bp"]) if pd.notna(last["si_bp"]) else None

    if spread >= SPREAD_STRESS_BP:
        label = "极端紧张"
    elif spread >= SPREAD_WARN_BP:
        label = "走廊预警"
    elif spread >= 5 or (
        spread > 0 and last["rrp"] < 50 and sv_pct > 0.75
    ):
        label = "融资偏紧"
    elif spread <= -2:
        label = "准备金充裕"
    else:
        label = "中性"
    return {
        "label": label,
        "spread_bp": spread,
        "spread_pct": float((frame["spread_bp"] <= spread).mean()),
        "spread_adj_bp": float(last["spread_adj_bp"]),
        "sofrvol": float(last["sofrvol"]),
        "sofrvol_pct": sv_pct,
        "rrp": float(last["rrp"]),
        "rrp_pct": rrp_pct,
        "si_bp": si_bp,
    }


def sofr_effr_link(frame: pd.DataFrame) -> dict:
    """SOFR 与 EFFR 的水平/变动同步性，以及政策变动日的同日相关。"""
    chg = frame[["sofr", "effr"]].diff().dropna()
    corr = float(chg["sofr"].corr(chg["effr"]))
    beta = float(np.polyfit(chg["effr"], chg["sofr"], 1)[0])
    move = chg[chg["effr"].abs() >= 0.01]  # >= 1bp
    move_corr = float(move["sofr"].corr(move["effr"])) if len(move) > 2 else float("nan")
    level_corr = float(frame["sofr"].corr(frame["effr"]))
    return {
        "level_corr": level_corr,
        "chg_corr": corr,
        "beta": beta,
        "r2": corr ** 2,
        "move_corr": move_corr,
        "move_n": int(len(move)),
    }


def equity_link(frame: pd.DataFrame) -> dict:
    """利差与标普500方向/波动的相关，以及普通日利差走阔的事件研究。"""
    dspread = frame["spread_bp"].diff()
    normal = frame[frame["daytype"] == "normal"]
    event = normal[normal["spread_bp"] > 5]
    d_event = normal[dspread.loc[normal.index] >= 2]

    monthly = frame.resample("ME").agg(
        spread=("spread_bp", "mean"), spx=("spx", "last")
    )
    monthly["ret"] = monthly["spx"].pct_change() * BP
    monthly["ret_next"] = monthly["ret"].shift(-1)

    def _fwd(seg: pd.DataFrame, h: int) -> dict:
        x = seg[f"fwd{h}"].dropna()
        return {
            "mean": float(x.mean()) if len(x) else float("nan"),
            "hit": float((x > 0).mean()) if len(x) else float("nan"),
            "n": int(len(x)),
        }

    return {
        "corr_d_spx": float(frame["r_spx"].corr(dspread)),
        "corr_lvl_spx": float(frame["r_spx"].corr(frame["spread_bp"])),
        "corr_rv": float(frame["rv20"].corr(frame["spread_bp"])),
        "corr_month_next": float(monthly["spread"].corr(monthly["ret_next"])),
        "event_spread5": {
            "n": int(len(event)),
            "fwd5": _fwd(event, 5),
            "fwd20": _fwd(event, 20),
        },
        "event_dspread2": {
            "n": int(len(d_event)),
            "fwd5": _fwd(d_event, 5),
            "fwd20": _fwd(d_event, 20),
        },
        "base5": _fwd(normal, 5),
        "base20": _fwd(normal, 20),
    }


# ── 绘图 ─────────────────────────────────────────────────────────────
def _shade(ax: plt.Axes, dates: pd.DatetimeIndex, color: str, alpha: float) -> None:
    """把连续交易日合并成区间后画竖向阴影（允许周末/假日 3 天间隔）。"""
    if len(dates) == 0:
        return
    ordered = sorted(dates)
    start = prev = ordered[0]
    for d in ordered[1:]:
        if (d - prev).days <= 3:
            prev = d
        else:
            ax.axvspan(start, prev + timedelta(days=1), color=color, alpha=alpha, lw=0)
            start = prev = d
    ax.axvspan(start, prev + timedelta(days=1), color=color, alpha=alpha, lw=0)


def plot(frame: pd.DataFrame, moves: pd.DataFrame, probs: dict,
         regime: dict, output: Path) -> None:
    # 探测可用中文字体：PingFang SC 仅到 Semibold(600)，无 Bold(700)，
    # 故下文统一用 fontweight=600 取代 "bold"，避免 findfont 告警。
    _cjk_candidates = ["PingFang SC", "Heiti SC", "Songti SC",
                       "Arial Unicode MS", "DejaVu Sans"]
    _chosen_font = "DejaVu Sans"
    for _fname in _cjk_candidates:
        try:
            matplotlib.font_manager.findfont(
                matplotlib.font_manager.FontProperties(family=_fname),
                fallback_to_default=False,
            )
            _chosen_font = _fname
            break
        except Exception:
            continue
    plt.rcParams["font.family"] = _chosen_font
    plt.rcParams["axes.unicode_minus"] = False

    fig, (ax, axb) = plt.subplots(
        2, 1, figsize=(14, 9.5), height_ratios=[3.2, 1.25], sharex=True,
        gridspec_kw={"hspace": 0.06},
    )
    fig.patch.set_facecolor(BG)
    for a in (ax, axb):
        a.set_facecolor(BG)
        for spine in a.spines.values():
            spine.set_color(GRID)
        a.tick_params(colors=TEXT, labelsize=10)
        a.grid(color=GRID, lw=0.7, alpha=0.7)

    # 季末/月末阴影：解释利差的季节性尖峰
    idx = frame.index
    _shade(ax, idx[frame["daytype"] == "quarter-end"], QE_SHADE, 0.55)
    _shade(ax, idx[frame["daytype"] == "month-end"], ME_SHADE, 0.55)
    _shade(axb, idx[frame["daytype"] == "quarter-end"], QE_SHADE, 0.55)
    _shade(axb, idx[frame["daytype"] == "month-end"], ME_SHADE, 0.55)

    # 政策动作日竖线 + EFFR 上的标记
    for _, m in moves.iterrows():
        color = HIKE if m["delta_bp"] > 0 else CUT
        ax.axvline(m["date"], color=color, lw=0.8, ls="--", alpha=0.35)
        ax.scatter(
            m["date"], m["rate_after"], marker="^" if m["delta_bp"] > 0 else "v",
            s=70, color=color, zorder=5,
        )

    line_dgs2, = ax.plot(frame.index, frame["dgs2"], color=WHITE, lw=2.0,
                         label="2年期美债收益率 DGS2（市场先定价）")
    line_effr, = ax.plot(frame.index, frame["effr"], color=BLUE, lw=2.0,
                         label="有效联邦基金利率 EFFR（美联储后跟随）")
    line_sofr, = ax.plot(frame.index, frame["sofr"], color=CYAN, lw=1.8,
                         ls="--", label="有担保隔夜融资利率 SOFR（回购市场）")

    # 标普500：数量级与利率差异大，用独立右轴
    ax2 = ax.twinx()
    ax2.set_facecolor(BG)
    for spine in ax2.spines.values():
        spine.set_color(GRID)
    line_spx, = ax2.plot(frame.index, frame["spx"], color=ORANGE, lw=1.8,
                         alpha=0.9, label="标普500 收盘价（右轴）")
    ax2.tick_params(colors=ORANGE, labelsize=10)
    ax2.set_ylabel("标普500", color=ORANGE, fontsize=11)
    ax2.set_ylim(frame["spx"].min() * 0.97, frame["spx"].max() * 1.05)

    # 右端最新值标注
    last_d = frame.index[-1]
    last = frame.iloc[-1]
    for col, color, dy in (("dgs2", WHITE, 0), ("effr", BLUE, -12), ("sofr", CYAN, 12)):
        ax.annotate(f"{last[col]:.2f}%", xy=(last_d, last[col]),
                    xytext=(8, dy), textcoords="offset points", color=color,
                    fontsize=11, va="center", fontweight=600)
    ax2.annotate(f"{last['spx']:,.0f}", xy=(last_d, last["spx"]),
                 xytext=(8, 0), textcoords="offset points", color=ORANGE,
                 fontsize=11, va="center", fontweight=600)

    title = (f"SOFR−EFFR {regime['spread_bp']:+.0f}bp"
             f"（{regime['spread_pct']:.0%}分位） │ 资金面：{regime['label']} │ "
             f"下次议息：不变 {probs['hold']:.0%}")
    ax.set_title("SOFR / EFFR / 2年期美债收益率 vs 标普500", color=TEXT,
                 fontsize=15, pad=28, fontweight=600)
    ax.text(0.5, 1.02, title, transform=ax.transAxes, ha="center",
            color=TEXT, fontsize=11)
    ax.set_ylabel("利率 %", color=TEXT, fontsize=11)
    leg = ax.legend(
        [line_dgs2, line_effr, line_sofr, line_spx],
        [line_dgs2.get_label(), line_effr.get_label(), line_sofr.get_label(),
         line_spx.get_label()],
        loc="upper left", facecolor=BG, edgecolor=GRID,
        labelcolor=TEXT, fontsize=10,
    )
    for txt in leg.get_texts():
        txt.set_color(TEXT)
    lo = frame[["dgs2", "effr", "sofr"]].min().min()
    hi = frame[["dgs2", "effr", "sofr"]].max().max()
    ax.set_ylim(lo - 0.4, hi + 0.6)

    # 下方面板：SOFR−EFFR（资金面溢价）与 DGS2−EFFR（期限利差）
    axb.fill_between(frame.index, frame["spread_bp"], 0,
                     where=frame["spread_bp"] >= 0, color=HIKE, alpha=0.35, lw=0)
    axb.fill_between(frame.index, frame["spread_bp"], 0,
                     where=frame["spread_bp"] < 0, color=CUT, alpha=0.30, lw=0)
    line_s, = axb.plot(frame.index, frame["spread_bp"], color=PURPLE, lw=1.3,
                       label="SOFR−EFFR（资金面溢价）")
    line_t, = axb.plot(frame.index, frame["term_bp"], color=MUTED, lw=1.0,
                       ls="--", label="DGS2−EFFR（期限利差）")
    axb.axhline(0, color=GRID, lw=1)
    axb.set_ylabel("利差 bp", color=TEXT, fontsize=10)
    legb = axb.legend(
        [line_s, line_t], [line_s.get_label(), line_t.get_label()],
        loc="upper left", facecolor=BG, edgecolor=GRID,
        labelcolor=TEXT, fontsize=9, ncol=2,
    )
    for txt in legb.get_texts():
        txt.set_color(TEXT)
    axb.annotate(f"{last['spread_bp']:+.0f}bp",
                 xy=(last_d, last["spread_bp"]), xytext=(8, 6),
                 textcoords="offset points", color="#c9b3ff", fontsize=10,
                 va="center", fontweight=600)
    axb.annotate(f"{last['term_bp']:+.0f}bp",
                 xy=(last_d, last["term_bp"]), xytext=(8, -10),
                 textcoords="offset points", color=MUTED, fontsize=10, va="center")
    axb.text(0.01, 0.04, "阴影：季末 / 月末最后 3 个交易日", transform=axb.transAxes,
             color=MUTED, fontsize=8)

    # 按样本跨度自动选择月份刻度间隔，避免长样本标签重叠
    span_months = (frame.index[-1].to_period("M") - frame.index[0].to_period("M")).n
    interval = max(1, int(round(span_months / 12)))
    axb.xaxis.set_major_locator(mdates.MonthLocator(interval=interval))
    axb.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    axb.set_xlim(frame.index[0], frame.index[-1] + timedelta(days=20))

    fig.savefig(output, facecolor=BG, bbox_inches="tight", pad_inches=0.3, dpi=150)
    plt.close(fig)


# ── 终端报告 ─────────────────────────────────────────────────────────
def _lead_cell(lead_bp: int, aligned: bool, flat: bool) -> str:
    """单窗口统计单元格：↗️涨 / ↘️跌 / ↔️持平，✅同向 / ❌背离 / ⚪不可判定。

    固定 11 个终端显示列，配合 3 空格分隔形成 14 列等宽槽位。
    """
    if flat:
        return "↔️   0bp ⚪"
    trend = "↗️" if lead_bp > 0 else "↘️"
    mark = "✅" if aligned else "❌"
    return f"{trend}{lead_bp:>+4}bp {mark}"


def report(frame: pd.DataFrame, lead: tuple[int, float], hist: pd.DataFrame,
           probs: dict, link: dict, eq: dict, regime: dict, output: Path) -> None:
    last = frame.iloc[-1]
    cal_days = int(round(lead[0] * 365 / 252))
    line = "=" * 72
    print(f"\n{line}\nDGS2 / EFFR / SOFR / 标普500 截至 {frame.index[-1]:%Y-%m-%d}\n{line}")
    print(f"  DGS2 = {last['dgs2']:.2f}%   EFFR = {last['effr']:.2f}%"
          f"   SOFR = {last['sofr']:.2f}%")
    print(f"  SOFR−EFFR = {last['spread_bp']:+.0f}bp"
          f"（历史 {regime['spread_pct']:.0%} 分位，季调后 {last['spread_adj_bp']:+.0f}bp）"
          f"   DGS2−EFFR = {last['term_bp']:+.0f}bp")
    rrp_txt = f"${regime['rrp']:,.0f}bn（{regime['rrp_pct']:.0%} 分位）"
    si_txt = f"   SOFR−IORB = {regime['si_bp']:+.0f}bp" if regime["si_bp"] is not None else ""
    print(f"  SOFRVOL = {regime['sofrvol']:,.0f}（{regime['sofrvol_pct']:.0%} 分位）"
          f"   RRP = {rrp_txt}{si_txt}")
    print(f"  资金面 regime：{regime['label']}")

    spx_20d = (last["spx"] / frame["spx"].iloc[-1 - MOM_WINDOW] - 1)
    print(f"  标普500 = {last['spx']:,.0f}（近{MOM_WINDOW}个交易日 {spx_20d:+.1%}，"
          f"距60日高点 {last['dd60']:.1%}，20日已实现波动 {last['rv20']:.1f}%）")

    print(f"\n{line}\nSOFR 与 EFFR 关系\n{line}")
    print(f"  水平相关 {link['level_corr']:.4f}   日变动相关 {link['chg_corr']:.3f}"
          f"   ΔSOFR ≈ {link['beta']:.3f}×ΔEFFR（R²={link['r2']:.2f}）")
    print(f"  政策变动日（|ΔEFFR|≥1bp，n={link['move_n']}）同日相关 {link['move_corr']:.3f}"
          f" → 政策利率几乎 1:1 传导")
    if link["chg_corr"] < 0.8:
        print("  注：样本内利差尖峰较多，日变动同步性低于长期水平；"
              "政策变动日仍近乎 1:1 传导。")
    s = frame["spread_bp"]
    print(f"  利差分布（样本内）：均值 {s.mean():+.1f}bp，标准差 {s.std():.1f}bp，"
          f"区间 {s.min():+.0f}~{s.max():+.0f}bp；"
          f"负/零/正占比 {(s < 0).mean():.0%}/{(s == 0).mean():.0%}/{(s > 0).mean():.0%}")
    ann = frame.groupby(frame.index.year)["spread_bp"].agg(["mean"]).round(1)
    print("  年度均值：" + "  ".join(f"{y}:{v['mean']:+.1f}bp" for y, v in ann.iterrows()))

    print(f"\n{line}\n利差与标普500：相关与事件研究\n{line}")
    print(f"  corr(Δ利差, 标普日收益) = {eq['corr_d_spx']:+.3f}"
          f"   corr(利差水平, 标普日收益) = {eq['corr_lvl_spx']:+.3f}")
    print(f"  corr(利差, 20日已实现波动) = {eq['corr_rv']:+.3f}"
          f"   corr(月均利差, 次月收益) = {eq['corr_month_next']:+.3f}")
    e5, ed2 = eq["event_spread5"], eq["event_dspread2"]
    print(f"  普通日利差>+5bp（n={e5['n']}）：未来5日 {e5['fwd5']['mean']:+.2f}%"
          f"（胜率 {e5['fwd5']['hit']:.0%}） vs 基线 {eq['base5']['mean']:+.2f}%"
          f"（{eq['base5']['hit']:.0%}）")
    print(f"    未来20日 {e5['fwd20']['mean']:+.2f}% vs 基线 {eq['base20']['mean']:+.2f}%")
    print(f"  普通日Δ利差≥+2bp（n={ed2['n']}）：未来5日 {ed2['fwd5']['mean']:+.2f}%"
          f"   未来20日 {ed2['fwd20']['mean']:+.2f}%")
    print("  结论：利差是资金面/季节性压力计，对美股方向无稳定预测力；"
          "更高利差 ≠ 未来下跌。")

    # 利率与政策定价：DGS2 领先 EFFR 的验证
    print(f"\n{line}\n利率与政策定价：DGS2 领先 EFFR 验证\n{line}")
    print(f"  领先-滞后分析：DGS2 日变动领先 EFFR 约 {lead[0]} 个交易日"
          f"（≈{cal_days} 个自然日），最大相关系数 {lead[1]:.2f}"
          f"{'（相关性较弱，仅作参考）' if lead[1] < 0.3 else ''}")

    win_label = "/".join(str(w) for w in LEAD_WINDOWS)
    print(f"\n  政策动作前 DGS2 的提前走向（{win_label} 个交易日）")
    if not hist.empty:
        head_slots = "".join("    " + f"前{w}日" + "    " for w in LEAD_WINDOWS)
        print("  日期" + " " * 9 + "政策动作" + " " * 8 + "│" + head_slots)
        print("  " + "─" * 70)
        for _, r in hist.iterrows():
            hike = r["effr_bp"] > 0
            action = f"{' + 加息' if hike else ' - 降息'} {abs(r['effr_bp']):>3}bp"
            cells = "   ".join(
                _lead_cell(r[f"lead{w}_bp"], r[f"ok{w}"], r[f"flat{w}"])
                for w in LEAD_WINDOWS
            )
            print(f"  {r['date']}   {action}   │ {cells}")
        rate_slots = []
        for w in LEAD_WINDOWS:
            valid = ~hist[f"flat{w}"]
            if valid.any():
                ok = int(hist.loc[valid, f"ok{w}"].sum())
                n = int(valid.sum())
                rate_slots.append(f"{ok / n:.0%}({ok}/{n})")
            else:
                rate_slots.append("—")
        print("  同向率" + " " * 23 + "│ "
              + "   ".join(f"{s:<11}" for s in rate_slots))
        print("  图例：↗️ DGS2 上行  ↘️ 下行  ↔️ 持平  "
              "✅ 与政策动作同向  ❌ 背离  ⚪ 不可判定")

    print(f"\n{line}\n下次议息会议概率（启发式，非利率期货隐含）\n{line}")
    outcomes = [
        (" ✋", "不变    ", "hold"),
        (" + ", "加息    ", "hike"),
        (" - ", "降息    ", "cut"),
    ]
    top_key = max(("hold", "hike", "cut"), key=lambda k: probs[k])
    for icon, label, key in outcomes:
        star = "⭐" if key == top_key else "  "
        print(f"  {star} {icon} {label}: {probs[key]:.1%}")
    print(f"\n图表已保存：{output.resolve()}\n")


# ── CLI ──────────────────────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--years", type=float, default=3.0, help="回看年数（默认 3）")
    p.add_argument("--start", type=str, default=None, help="起始日期 YYYY-MM-DD")
    p.add_argument("--output", type=str, default=None,
                   help="输出 PNG 路径（默认 output/rate_2y_effr.png）")
    p.add_argument("--show", action="store_true", help="存图后弹窗显示")
    return p.parse_args()


def run(
    *,
    start: datetime | None = None,
    years: float = 3.0,
    output: str | None = None,
    show: bool = False,
    settings: Any = None,
    meta: Any = None,
    service: Any = None,
    con: Any = None,
) -> Path:
    """执行绘图与分析（L3：报告链同进程调用，共享连接/缓存）。"""
    if start is None:
        start = datetime.now() - timedelta(days=int(years * 365))

    frame = build_frame(
        start, settings=settings, meta=meta, service=service, con=con
    )
    if len(frame) < MOM_WINDOW + 5:
        raise SystemExit(f"有效数据仅 {len(frame)} 行，不足以分析")

    moves = policy_moves(frame["effr"])
    lead = best_lead_lag(frame)
    hist = historical_lead_check(moves, frame)
    probs = next_meeting_probabilities(frame, moves)
    link = sofr_effr_link(frame)
    eq = equity_link(frame)
    regime = funding_regime(frame)

    out = OUTPUT_DIR / "rate_2y_effr.png" if output is None else Path(output)
    out.parent.mkdir(parents=True, exist_ok=True)

    plot(frame, moves, probs, regime, out)
    report(frame, lead, hist, probs, link, eq, regime, out)

    if show:
        import os
        os.system(f'open "{out}"')
    return out


def main() -> None:
    args = parse_args()
    start = (
        datetime.fromisoformat(args.start)
        if args.start
        else None
    )
    run(
        start=start,
        years=args.years,
        output=args.output,
        show=args.show,
    )


if __name__ == "__main__":
    main()
