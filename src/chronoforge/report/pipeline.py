"""日报生成主流程：交易日检查 → 装配 facts → 模板文案 → 三件产物。"""

from __future__ import annotations

import json
import os
import shutil
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import structlog

from chronoforge.quality.calendar import is_early_close, is_trading_day
from chronoforge.report.facts import PROJECT_ROOT, build_facts
from chronoforge.report.freshness import build_freshness, build_gaps
from chronoforge.report.metrics import compute_metrics
from chronoforge.report.narrative import build_narrative
from chronoforge.report.render import (
    dump_json,
    render_html,
    render_index,
    render_json,
    render_markdown,
)
from chronoforge.report.session import shift_trading_days, us_report_date, weekday_cn

logger = structlog.get_logger()

DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "reports" / "daily_liquidity"
ECHARTS_SOURCE = PROJECT_ROOT / "visualization" / "vendor" / "echarts.min.js"
BATCH_STATUS_PATH = PROJECT_ROOT / "var" / "run" / "daily_update.json"

# 产物保留：默认保留 180 天（约 6 个月）的三件套；index.html 始终保留。
REPORT_RETENTION_DAYS = 180


@dataclass(frozen=True)
class ReportResult:
    status: str  # generated | degraded | skipped
    report_date: date
    html_path: Path | None = None
    markdown_path: Path | None = None
    json_path: Path | None = None
    message: str = ""


def record_manual_report_result(
    report_day: date, exit_code: int, status_path: Path | None = None
) -> bool:
    """手动生成日报后回写同时点批次状态里的 report 结果。

    只在默认输出目录场景由入口脚本调用；用 finished_at 的美东日期与
    report_day 对齐，避免把历史补跑结果写成当前批次状态。
    """
    path = status_path or BATCH_STATUS_PATH
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    finished = data.get("finished_at")
    if not isinstance(finished, str):
        return False
    try:
        finished_dt = datetime.strptime(
            finished, "%Y-%m-%dT%H:%M:%SZ"
        ).replace(tzinfo=UTC)
    except ValueError:
        return False
    if finished_dt.astimezone(ZoneInfo("America/New_York")).date() != report_day:
        return False
    status = {0: "generated_or_skipped", 2: "degraded", 3: "failed"}.get(
        exit_code, "unknown"
    )
    data["report"] = {"exit_code": exit_code, "status": status}
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)
    return True


def _degraded_facts(report_day: date, exc: Exception) -> dict[str, Any]:
    """数据链路整体不可用时的最小 facts：所有指标显式缺失，仍产出报告。"""
    rows = build_freshness({}, report_day)
    gaps = build_gaps(rows)
    gaps.append(
        {
            "kind": "data_build_error",
            "label": "数据装配失败",
            "expected_asof": report_day.isoformat(),
            "actual_asof": None,
            "detail": f"{type(exc).__name__}: {exc}",
        }
    )
    return {
        "schema_version": "1.0",
        "report_date": report_day.isoformat(),
        "generated_at": None,
        "mode": "template",
        "payload_meta": {"data_cutoff": None},
        "cutoffs": {},
        "calendar": {
            "early_close": is_early_close(report_day),
            "early_close_time_et": "13:00" if is_early_close(report_day) else None,
            "next_early_close": None,
            "next_holiday": None,
        },
        "batch_status": None,
        "freshness": [r.to_dict() for r in rows],
        "freshness_summary": {
            "core_total": sum(1 for r in rows if r.core),
            "core_ok": 0,
            "core_lagged": 0,
            "core_missing": sum(1 for r in rows if r.core),
            "total": len(rows),
            "ok": 0,
            "lagged": 0,
            "missing": len(rows),
        },
        "metrics": compute_metrics({}),
        "rules": {
            "window_years": 2,
            "asof": None,
            "rows": [],
            "transitions": [],
            "stats": {},
            "deleted": [],
        },
        "previous": None,
        "gaps": gaps,
        "charts": {
            "reserve": {"t": [], "v": [], "thresholds": [3.0, 3.2], "bands": {}, "turning": None},
            "three_pool": {
                "t": [],
                "reserve": [],
                "tga": [],
                "onrrp": [],
                "onrrp_zero": False,
                "zero_since": None,
            },
            "decomp": {"t": [], "series": {}, "onrrp_zero": False},
            "funding": {
                "t": [],
                "spread": [],
                "srf_t": [],
                "srf": [],
                "thresholds": {},
                "coincident": [],
                "stats": {},
            },
            "tga_daily": {
                "t": [],
                "v": [],
                "tax_dates": [],
                "next_tax": None,
                "tax_effect": {},
                "forecast_origin": None,
            },
            "tga_forecast": {"run_date": None, "scenarios": {}},
            "reserve_forecast": [],
        },
        "source": {
            "payload": "visualization/export_data.py::build_payload",
            "error": f"{type(exc).__name__}: {exc}",
        },
    }


def _ensure_assets(output_dir: Path) -> None:
    assets = output_dir / "assets"
    assets.mkdir(parents=True, exist_ok=True)
    target = assets / "echarts.min.js"
    if target.exists() and target.stat().st_size > 0:
        return
    if not ECHARTS_SOURCE.exists():
        raise FileNotFoundError(f"缺少 ECharts 资源: {ECHARTS_SOURCE}")
    shutil.copyfile(ECHARTS_SOURCE, target)


def _tmp_path(path: Path) -> Path:
    """唯一临时文件名：并发运行不会共用同一个 .tmp（避免搬走他人半截文件）。"""
    return path.with_name(f"{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}")


def _write_atomic(path: Path, content: str) -> None:
    tmp = _tmp_path(path)
    try:
        tmp.write_text(content, encoding="utf-8")
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _write_set(contents: dict[Path, str]) -> None:
    """三件产物一起落盘：先全部写临时文件，再统一 replace。

    任何一步渲染/写临时文件失败都会清掉临时文件，已有产物保持原样，
    不会出现「html 更新了、json 还是旧的」这种半份产物。
    """
    staged: list[tuple[Path, Path]] = []
    try:
        for path, content in contents.items():
            tmp = _tmp_path(path)
            tmp.write_text(content, encoding="utf-8")
            staged.append((tmp, path))
        for tmp, path in staged:
            os.replace(tmp, path)
    finally:
        for tmp, _ in staged:
            tmp.unlink(missing_ok=True)


def _prune_reports(out_dir: Path, report_day: date) -> list[str]:
    """删除超出保留窗口的日报三件套；返回被删除的日期。

    以三种后缀中任一存在的日期为准（不只依赖 .json），避免孤儿 md/html
    永久滞留；index.html 的 stem 不是日期，天然跳过。
    """
    cutoff = report_day - timedelta(days=REPORT_RETENTION_DAYS)
    days: set[date] = set()
    for suffix in (".json", ".md", ".html"):
        for path in out_dir.glob(f"*{suffix}"):
            try:
                days.add(date.fromisoformat(path.stem))
            except ValueError:
                continue
    removed: list[str] = []
    for day in sorted(d for d in days if d < cutoff):
        for suffix in (".json", ".md", ".html"):
            (out_dir / f"{day.isoformat()}{suffix}").unlink(missing_ok=True)
        removed.append(day.isoformat())
    return removed


def _index_entries(out_dir: Path) -> list[dict[str, Any]]:
    """扫描历史 JSON，供索引页使用；坏文件跳过而不是让整页失败。"""
    entries: list[dict[str, Any]] = []
    for path in out_dir.glob("*.json"):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        day = data.get("report_date") or path.stem
        metrics = data.get("metrics") or {}
        reserve = metrics.get("reserve") or {}
        summary = data.get("freshness_summary") or {}
        entries.append(
            {
                "date": str(day),
                "status": str(data.get("status") or "unknown"),
                "generated_at": data.get("generated_at"),
                "reserve_t": reserve.get("level_t"),
                "reserve_chg_4w_b": reserve.get("chg_4w_b"),
                "core_ok": summary.get("core_ok"),
                "core_total": summary.get("core_total"),
                "gaps": len(data.get("gaps") or []),
            }
        )
    entries.sort(key=lambda item: item["date"], reverse=True)
    return entries


def _health_reasons(facts: dict[str, Any], report_day: date) -> list[str]:
    """数据健康度：核心序列陈旧/缺失、批次非当日成功 → 报告应标降级。

    容忍 1–2 天的发布节奏滞后（如 EFFR/SRF 次日更新）；超过 2 天或序列缺失
    视为真实退化，避免「数据已停更但每天仍 exit 0」。
    """
    reasons: list[str] = []
    for row in facts.get("freshness") or []:
        if not row.get("core"):
            continue
        status = row.get("status")
        if status == "missing":
            reasons.append(f"核心序列 {row.get('series')} 缺失")
        elif status == "lagged" and int(row.get("lag_days") or 0) > 2:
            reasons.append(f"核心序列 {row.get('series')} 滞后 {row.get('lag_days')} 天")
    batch = facts.get("batch_status") or {}
    batch_status = str(batch.get("status") or "missing")
    # ok_with_warnings（仅 PARTIAL 告警）属成功态，不触发降级
    if batch_status not in {"success", "ok", "ok_with_warnings"}:
        reasons.append(f"最近批次状态 {batch_status}")
    finished = str(batch.get("finished_at") or "")[:10]
    if finished and finished < report_day.isoformat():
        reasons.append(f"批次状态停留在 {finished}")
    return reasons


def run_report(
    report_day: date | None = None,
    output_dir: Path | None = None,
    *,
    service: Any = None,
    con: Any = None,
    meta: Any = None,
) -> ReportResult:
    """生成单日日报。

    默认报告日 = 美东当日；当日为非交易日时自动回补上一交易日的缺失日报
    （该日报已存在则返回 skipped——报告中心已最新，无需生成），避免静默
    跳过造成「报告没生成」的误会。显式传入 ``report_day`` 不做回补，
    保持历史回补/重跑的确定性。

    L3 同进程注入：service/con/meta 齐备时穿透 build_facts → export_data，
    复用报告链（scripts/run_report_chain.py）已打开的连接与缓存。
    """
    out_dir = Path(output_dir) if output_dir else DEFAULT_OUTPUT_DIR
    if not out_dir.is_absolute():
        out_dir = PROJECT_ROOT / out_dir

    backfilled = False
    if report_day is None:
        today = us_report_date()
        if not is_trading_day(today):
            candidate = shift_trading_days(today, -1)
            if (out_dir / f"{candidate.isoformat()}.html").is_file():
                logger.info(
                    "report.skipped_up_to_date",
                    today=today.isoformat(),
                    report_date=candidate.isoformat(),
                )
                return ReportResult(
                    status="skipped",
                    report_date=candidate,
                    message=(
                        f"今日 {today.isoformat()}（{weekday_cn(today)}）非美股交易日；"
                        f"上一交易日 {candidate.isoformat()} 日报已存在，无需生成"
                    ),
                )
            logger.info(
                "report.backfill_last_trading_day",
                today=today.isoformat(),
                report_date=candidate.isoformat(),
            )
            day = candidate
            backfilled = True
        else:
            day = today
    else:
        day = report_day

    if not is_trading_day(day):
        logger.info(
            "report.skipped_non_trading_day",
            report_date=day.isoformat(),
            weekday=weekday_cn(day),
        )
        return ReportResult(
            status="skipped",
            report_date=day,
            message=f"{day.isoformat()}（{weekday_cn(day)}）不是美股交易日，未生成日报",
        )

    out_dir.mkdir(parents=True, exist_ok=True)
    _ensure_assets(out_dir)

    status = "generated"
    try:
        facts = build_facts(day, out_dir, service=service, con=con, meta=meta)
    except Exception as exc:  # 数据链路失败仍需产出报告（显式缺口）
        logger.error("report.data_build_failed", report_date=day.isoformat(), exc_info=True)
        facts = _degraded_facts(day, exc)
        status = "degraded"
    else:
        reasons = _health_reasons(facts, day)
        if reasons:
            status = "degraded"
            logger.warning(
                "report.degraded_health",
                report_date=day.isoformat(),
                reasons=reasons,
            )
    facts["status"] = status

    narrative = build_narrative(facts)
    html_path = out_dir / f"{day.isoformat()}.html"
    md_path = out_dir / f"{day.isoformat()}.md"
    json_path = out_dir / f"{day.isoformat()}.json"
    audit = render_json(facts, narrative, day)
    audit["status"] = status

    try:
        _write_set(
            {
                html_path: render_html(facts, narrative, day),
                md_path: render_markdown(facts, narrative, day),
                json_path: dump_json(audit),
            }
        )
        _write_atomic(
            out_dir / "index.html",
            render_index(_index_entries(out_dir), day),
        )
    except Exception:
        logger.error("report.write_failed", report_date=day.isoformat(), exc_info=True)
        raise

    removed = _prune_reports(out_dir, day)
    if removed:
        logger.info("report.pruned", report_date=day.isoformat(), removed=removed)

    logger.info(
        "report.generated",
        report_date=day.isoformat(),
        status=status,
        html=str(html_path),
        gaps=len(facts.get("gaps", [])),
    )
    message = f"已生成 {day.isoformat()} 日报（{status}）"
    if backfilled:
        message += "，非交易日自动回补"
    return ReportResult(
        status=status,
        report_date=day,
        html_path=html_path,
        markdown_path=md_path,
        json_path=json_path,
        message=message,
    )
