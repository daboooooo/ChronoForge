"""TGA 预测精简板块：读取最新 SUCCESS forecast run，产出日报数据块。

数据来源（与 scripts/tga_report.py 同源，2024 Phase 4 口径的精简版）：
- ForecastStore（meta/chronoforge.db forecast_runs）→ 最新 SUCCESS run 元数据；
- meta/tga.duckdb 视图 tga_forecast / tga_forecast_components → 预测与组件；
- DerivedStore tga_daily_balance → 当前 TGA 状况；
- tga_forecast.financing_pressure → Refunding 现金余额假设 vs 情景锚点；
- BacktestStore → 回测/DM 只压缩为一行能力边界。

scripts/ 下的 tga_* 模块使用同级导入，不是包；此处沿用 facts.py 对
export_data.py 的按文件路径 importlib 加载模式，并把 scripts/ 加入 sys.path。
失败统一抛 TgaFactsError，由调用方写入数据缺口，不阻断日报。
"""

from __future__ import annotations

import importlib.util
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from chronoforge.cli._wiring import open_meta, open_query_service
from chronoforge.config.settings import Settings
from chronoforge.report.metrics import value_at_or_before

PROJECT_ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = PROJECT_ROOT / "scripts"

FLOWS_CAP = 30  # 日报只展示前 30 天逐日现金流（JSON 存全量，见 flows_total）

_CATEGORY_LABELS = {
    "TAX": "税收收入",
    "DEBT_ISSUANCE": "国债发行",
    "DEBT_REDEMPTION": "国债偿还",
    "BENEFIT": "福利支出",
    "INTEREST": "国债利息",
    "REFUND": "退税",
    "OTHER": "其他",
    "UNCLASSIFIED": "未识别",
}
_SCENARIO_LABELS = {
    "base": "基准",
    "liquidity_easing": "宽松",
    "liquidity_tightening": "收紧",
}
_DISCLAIMER = (
    "T+7～T+90 数值是情景锚点 / 条件路径，不是点位预测；"
    "不构成交易建议，也不能替代财政部官方预测。"
)

_MODULES: dict[str, Any] = {}


class TgaFactsError(RuntimeError):
    """TGA 板块数据不可用（无 SUCCESS run / 视图缺失 / 余额为空等）。"""


def category_label(category: str) -> str:
    return _CATEGORY_LABELS.get(category, category)


def scenario_label(scenario: str) -> str:
    return _SCENARIO_LABELS.get(scenario, scenario)


def _load_script(name: str) -> Any:
    """按文件路径加载 scripts/{name}.py（同级导入经 sys.path 解析）。"""
    if name in _MODULES:
        return _MODULES[name]
    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))
    spec = importlib.util.spec_from_file_location(
        f"chronoforge_report_tga_{name}", SCRIPTS_DIR / f"{name}.py"
    )
    if spec is None or spec.loader is None:
        raise TgaFactsError(f"无法加载 scripts/{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    _MODULES[name] = module
    return module


def _iso(d: Any) -> str:
    return d.isoformat() if hasattr(d, "isoformat") else str(d)


def _b(value: Any) -> float | None:
    """USD Million → Billion（2 位小数）；None 原样返回。"""
    if value is None:
        return None
    return round(float(value) / 1000.0, 2)


def build_tga_facts(report_day: date) -> dict[str, Any]:
    """装配 TGA 精简板块；失败抛 TgaFactsError（调用方转为数据缺口）。"""
    tga_store = _load_script("tga_store")
    tga_forecast = _load_script("tga_forecast")
    tga_backtest = _load_script("tga_backtest")

    settings = Settings.load()
    data_dir = tga_store.resolve_data_dir(settings)

    meta = open_meta(settings)
    run: dict[str, Any]
    bt_run: dict[str, Any] | None = None
    eval_rows = pl.DataFrame()
    dm_rows = pl.DataFrame()
    pressure: dict[str, Any] | None = None
    base_fcst = pl.DataFrame()
    boundary = pl.DataFrame()
    try:
        forecast_store = tga_store.ForecastStore(data_dir, meta)
        run = forecast_store.latest_success_run()
        if run is None:
            raise TgaFactsError("没有 SUCCESS 的 forecast run；请先运行 scripts/tga_forecast.py")

        backtest_store = tga_store.BacktestStore(data_dir, meta)
        bt_run = backtest_store.latest_success_run()
        if bt_run is not None:
            bt_id = str(bt_run["backtest_run_id"])
            eval_rows = backtest_store.read("tga_forecast_eval").filter(
                pl.col("run_id") == bt_id
            )
            try:
                dm_rows = backtest_store.read("tga_dm_tests").filter(
                    pl.col("run_id") == bt_id
                )
            except Exception:  # 旧数据无 DM 产物
                dm_rows = pl.DataFrame()

    finally:
        meta.close()

    # 视图连接（独立于 meta；SQL union_by_name）。
    # 报告是只读链路：目录缺失时显式报缺口，不在报告进程里隐式 rebuild_views。
    tga_db = Path(settings.meta_dir) / "tga.duckdb"
    if not tga_db.exists():
        raise TgaFactsError(
            f"缺少 TGA 查询目录 {tga_db}；请先运行 scripts/tga_store.py rebuild-views"
        )
    con = tga_store.open_tga_view_connection(settings)
    try:
        run_id = str(run["forecast_run_id"])
        comps = con.execute(
            "SELECT * FROM tga_forecast_components WHERE run_id = ?", [run_id]
        ).pl()
        fcst = con.execute(
            "SELECT * FROM tga_forecast WHERE run_id = ?", [run_id]
        ).pl()
    finally:
        con.close()

    if fcst.is_empty():
        raise TgaFactsError(f"tga_forecast 视图无 run_id={run_id} 的行")

    base_fcst = (
        fcst.filter(pl.col("scenario") == "base")
        if "scenario" in fcst.columns
        else fcst
    ).sort("target_date")
    boundary = base_fcst.filter(pl.col("is_horizon_boundary")).sort("horizon")
    through = date.fromisoformat(str(run["data_cutoff_date"]))

    # 融资压力：需要 QueryService（canonical Refunding），重开一次 meta
    if not boundary.is_empty():
        meta = open_meta(settings)
        try:
            service, _ = open_query_service(settings, meta)
            pressure = tga_forecast.financing_pressure(
                service, through, boundary.row(-1, named=True)["target_date"], base_fcst
            )
        finally:
            meta.close()

    balance = tga_store.DerivedStore(data_dir).read("tga_daily_balance").sort("date")
    bal_pit = balance.filter(pl.col("date") <= through)
    if bal_pit.is_empty():
        raise TgaFactsError("tga_daily_balance 在数据截止日前无行")

    # 双口径并列：cutoff 与预测同截止日（PIT）；latest 为库内最新余额。
    cutoff_status = _status_block(bal_pit)
    latest_status = (
        _status_block(balance) if not balance.is_empty() else dict(cutoff_status)
    )
    horizon_rows = _horizon_rows(fcst, boundary)

    return {
        "run": {
            "origin_date": str(run["origin_date"]),
            "data_cutoff_date": str(run["data_cutoff_date"]),
            "model_version": str(run["model_version"]),
        },
        "status": {"latest": latest_status, "cutoff": cutoff_status},
        "stale": _stale_block(
            latest_status, cutoff_status, horizon_rows, report_day
        ),
        "horizon_rows": horizon_rows,
        "flows_rows": _flows_rows(base_fcst, comps),
        "composition": _composition_rows(comps),
        "pressure": _pressure_block(pressure),
        "drivers": _drivers_line(comps),
        "known_share": _known_share(comps),
        "capability_line": _capability_line(tga_backtest, bt_run, eval_rows, dm_rows),
        "disclaimer": _DISCLAIMER,
        "report_day": report_day.isoformat(),
    }


def _status_block(bal: pl.DataFrame) -> dict[str, Any]:
    """余额快照与 1/7/30 个**自然日**变化（与 metrics 同一日历口径）。

    此前按「观测条数回退」，在日频（仅工作日）序列上会把 7 日算成 11 天、
    30 日算成 6 周，甚至出现符号相反；此处统一改为
    「最新观测 − 该日往前 N 个自然日的最近观测」。
    """
    pairs = [
        (row["date"], float(row["closing"])) for row in bal.iter_rows(named=True)
    ]
    if not pairs:
        raise TgaFactsError("tga_daily_balance 无可用观测")
    last_day, last_value = pairs[-1]

    def chg(days: int) -> float | None:
        base = value_at_or_before(pairs, last_day - timedelta(days=days))
        if base is None or base[0] == last_day:
            return None
        return round((last_value - base[1]) / 1000.0, 2)

    return {
        "tga_b": round(last_value / 1000.0, 2),
        "date": _iso(last_day),
        "chg_1d_b": chg(1),
        "chg_7d_b": chg(7),
        "chg_30d_b": chg(30),
    }


def _stale_block(
    latest: dict[str, Any],
    cutoff: dict[str, Any],
    horizon_rows: list[dict[str, Any]],
    report_day: date,
) -> dict[str, Any]:
    """预测陈旧度与已到期 horizon（供缺口与醒目提示使用）。"""
    cutoff_day = date.fromisoformat(str(cutoff["date"]))
    latest_day = date.fromisoformat(str(latest["date"]))
    stale_days = (report_day - cutoff_day).days
    expired = [
        int(row["horizon"])
        for row in horizon_rows
        if date.fromisoformat(str(row["target_date"])) < report_day
    ]
    return {
        "stale_days": stale_days,
        "is_stale": stale_days > 7,
        "cutoff_behind_latest_days": (latest_day - cutoff_day).days,
        "expired_horizons": expired,
    }


def _horizon_rows(fcst: pl.DataFrame, boundary: pl.DataFrame) -> list[dict[str, Any]]:
    """5 档 horizon × 情景并表（金额 B，锚定 base 的边界行）。"""
    scenarios = (
        sorted(fcst["scenario"].unique().to_list())
        if "scenario" in fcst.columns
        else ["base"]
    )
    rows: list[dict[str, Any]] = []
    for anchor in boundary.iter_rows(named=True):
        horizon = anchor["horizon"]
        values: dict[str, float | None] = {}
        for scenario in scenarios:
            hit = fcst.filter(
                (pl.col("scenario") == scenario)
                & (pl.col("is_horizon_boundary"))
                & (pl.col("horizon") == horizon)
            )
            values[scenario] = _b(hit["predicted_tga"][0]) if hit.height else None
        rows.append({
            "horizon": int(horizon),
            "target_date": _iso(anchor["target_date"]),
            "values": values,
            "scenarios": scenarios,
        })
    return rows


def _flows_rows(base_fcst: pl.DataFrame, comps: pl.DataFrame) -> list[dict[str, Any]]:
    """逐日现金流（base 情景；日报截断到前 FLOWS_CAP 行，JSON 存全量）。"""
    base_comps = (
        comps.filter(pl.col("scenario") == "base")
        if "scenario" in comps.columns
        else comps
    )
    flows = (
        base_comps.group_by("target_date")
        .agg(
            pl.col("predicted").filter(pl.col("predicted") > 0).sum().alias("income"),
            pl.col("predicted").filter(pl.col("predicted") < 0).sum().alias("outlay"),
            pl.col("event_key").drop_nulls().alias("events"),
        )
        .sort("target_date")
    )
    net_by_day = {
        row["target_date"]: row["daily_net"] for row in base_fcst.iter_rows(named=True)
    }
    rows: list[dict[str, Any]] = []
    for row in flows.iter_rows(named=True):
        day = row["target_date"]
        events = sorted({str(e).split(":")[0] for e in row["events"]})
        rows.append({
            "date": _iso(day),
            "income_b": _b(row["income"]),
            "outlay_b": _b(row["outlay"]),
            "net_b": _b(net_by_day.get(day, 0.0)),
            "events": events,
        })
    return rows


def _composition_rows(comps: pl.DataFrame) -> list[dict[str, Any]]:
    """现金流构成（base 情景，窗口合计，金额 B）。"""
    base_comps = (
        comps.filter(pl.col("scenario") == "base")
        if "scenario" in comps.columns
        else comps
    )
    agg = base_comps.group_by("category").agg(
        pl.col("predicted").sum().alias("net"),
        pl.col("predicted").filter(pl.col("predicted") > 0).sum().alias("inflow"),
        pl.col("predicted").filter(pl.col("predicted") < 0).sum().alias("outflow"),
    ).sort("net")
    return [
        {
            "label": category_label(row["category"]),
            "inflow_b": _b(row["inflow"]),
            "outlay_b": _b(row["outflow"]),
            "net_b": _b(row["net"]),
        }
        for row in agg.iter_rows(named=True)
    ]


def _pressure_block(pressure: dict[str, Any] | None) -> dict[str, Any] | None:
    if not pressure:
        return None
    return {
        "cash_target_b": _b(pressure["cash_target"]),
        "predicted_b": _b(pressure["predicted_tga"]),
        "gap_b": _b(pressure["gap"]),
        "period_end": _iso(pressure["period_end"]),
        "publication_time": _iso(pressure["publication_time"]),
    }


def _drivers_line(comps: pl.DataFrame) -> str:
    base_comps = (
        comps.filter(pl.col("scenario") == "base")
        if "scenario" in comps.columns
        else comps
    )
    agg = base_comps.group_by("category").agg(
        pl.col("predicted").sum().alias("net")
    ).sort(pl.col("net").abs(), descending=True)
    parts = [
        f"{category_label(row['category'])}（净额 {_b(row['net'])} B）"
        for row in agg.head(3).iter_rows(named=True)
    ]
    return "、".join(parts)


def _known_share(comps: pl.DataFrame) -> float | None:
    total = comps["predicted"].abs().sum()
    if not total:
        return None
    known = comps.filter(pl.col("source_type").str.starts_with("KNOWN_"))[
        "predicted"
    ].abs().sum()
    return round(float(known) / float(total) * 100.0, 1)


def _capability_line(
    tga_backtest: Any,
    bt_run: dict[str, Any] | None,
    eval_rows: pl.DataFrame,
    dm_rows: pl.DataFrame,
) -> str:
    """回测表现 + DM 检验压缩为一行能力边界（精简版）。"""
    if bt_run is None or eval_rows.is_empty():
        return "尚未运行 Walk-forward 回测；只能作解释性参考，不得宣称优于 Naive。"
    metrics = tga_backtest.eval_metrics(eval_rows)
    main_label = tga_backtest.MODEL_VERSION
    parts: list[str] = []
    for horizon in sorted(metrics["horizon"].unique().to_list()):
        sub = metrics.filter(pl.col("horizon") == horizon)
        main = sub.filter(pl.col("model_version") == main_label)
        naive = sub.filter(pl.col("model_version") == "naive")
        if main.height and naive.height:
            parts.append(
                f"T+{horizon} MAE {_b(main['mae'][0])} B vs Naive {_b(naive['mae'][0])} B"
            )
    parts.append(_dm_summary(dm_rows))
    return "；".join(parts) + "；不可用于交易决策。"


def _dm_summary(dm_rows: pl.DataFrame) -> str:
    """DM 检验结论压缩（相对 Naive，移植 tga_report._naive_dm_text）。"""
    if dm_rows.is_empty() or "benchmark" not in dm_rows.columns:
        return "DM 检验产物暂缺"
    rows = dm_rows.filter(pl.col("benchmark") == "naive").sort("horizon")
    if rows.is_empty():
        return "DM 检验产物暂缺（无 Naive 对照）"
    insig, worse, better = [], [], []
    for row in rows.iter_rows(named=True):
        tag = f"T+{row['horizon']}"
        if not row["significant_bonf"]:
            insig.append(tag)
        elif (row["mean_loss_diff"] or 0.0) > 0:
            worse.append(tag)
        else:
            better.append(tag)
    parts = []
    if insig:
        parts.append("、".join(insig) + " 差距不显著")
    if worse:
        parts.append("、".join(worse) + " 显著更差（Bonferroni 5%）")
    if better:
        parts.append("、".join(better) + " 显著更优（Bonferroni 5%）")
    return "DM：" + ("；".join(parts) if parts else "无结果")
