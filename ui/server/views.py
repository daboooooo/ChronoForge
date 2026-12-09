"""只读视图：health / overview / reports（M1，全部只读，不写 data/ meta/ reports/ var/）。

数据来源（ui/DESIGN.md §7.1）：
- health：var/run 锁目录（update-write.lock / hourly-update.lock）
- overview：var/run/daily_update.json、meta/chronoforge.db run_log（SQLite 只读）、
  reports/ 各分类产物 mtime/计数、visualization/data.json meta
- reports：复用 scripts/generate_report.py::scan_reports 同款 glob（按路径 importlib
  加载，沿用 generate_report.py 加载子报告脚本的先例，保证口径单一）

时间口径：一律返回产物内的原始字符串（run_log started_at / manifest generated_at /
data.json generated_at），不做时区换算——各资产口径不一（UTC / 美东 / naive），统一
转换留待 M4 打磨阶段处理（DESIGN.md §9.8）。
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from types import ModuleType
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
RUN_DIR = ROOT / "var" / "run"
META_DB = ROOT / "meta" / "chronoforge.db"
REPORTS_DIR = ROOT / "reports"
VIZ_DATA = ROOT / "visualization" / "data.json"
GENERATE_REPORT_PATH = ROOT / "scripts" / "generate_report.py"


@lru_cache(maxsize=1)
def _load_generate_report() -> ModuleType:
    """按路径加载 scripts/generate_report.py（scripts/ 不是包，复用其先例）。"""
    spec = importlib.util.spec_from_file_location("ui_generate_report", GENERATE_REPORT_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"无法加载报告入口脚本: {GENERATE_REPORT_PATH}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        payload: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return payload


def _iso_mtime(path: Path) -> str:
    return datetime.fromtimestamp(path.stat().st_mtime, tz=UTC).isoformat()


def health() -> dict[str, Any]:
    version = "unknown"
    try:
        from importlib.metadata import version as _version

        version = _version("chronoforge")
    except Exception:  # pragma: no cover - 元数据缺失时不阻塞 health
        pass
    return {
        "ok": True,
        "version": version,
        "locks": {
            "write": (RUN_DIR / "update-write.lock").is_dir(),
            "loop": (RUN_DIR / "hourly-update.lock").is_dir(),
        },
    }


def _latest_by_mtime(paths: list[Path]) -> Path | None:
    return max(paths, key=lambda p: p.stat().st_mtime) if paths else None


def _latest_liquidity() -> dict[str, Any] | None:
    files = [p for p in (REPORTS_DIR / "daily_liquidity").glob("*.html") if p.name != "index.html"]
    latest = _latest_by_mtime(files)
    if latest is None:
        return None
    return {"title": latest.stem, "path": latest.name, "mtime": _iso_mtime(latest)}


def _latest_kline_run() -> dict[str, Any] | None:
    manifests = sorted((REPORTS_DIR / "kline_analysis").glob("*/manifest.json"))
    latest = _latest_by_mtime(manifests)
    if latest is None:
        return None
    data = _read_json(latest) or {}
    totals = data.get("totals", {})
    return {
        "run_id": data.get("run_id", latest.parent.name),
        "generated_at": data.get("generated_at"),
        "ok": totals.get("ok"),
        "skipped": totals.get("skipped"),
        "error": totals.get("error"),
    }


def _latest_fdam_card() -> dict[str, Any] | None:
    files = list((REPORTS_DIR / "fdam").glob("fdam_card_*.html"))
    latest = _latest_by_mtime(files)
    if latest is None:
        return None
    return {"title": latest.stem, "path": latest.name, "mtime": _iso_mtime(latest)}


def _viz_meta() -> dict[str, Any] | None:
    data = _read_json(VIZ_DATA)
    if data is None:
        return None
    meta = data.get("meta", {})
    return {"generated_at": meta.get("generated_at"), "data_cutoff": meta.get("data_cutoff")}


def _recent_runs(limit: int = 10) -> list[dict[str, Any]]:
    if not META_DB.is_file():
        return []
    rows: list[dict[str, Any]] = []
    conn = sqlite3.connect(f"file:{META_DB}?mode=ro", uri=True)
    try:
        cursor = conn.execute(
            "SELECT dataset_id, status, started_at, ended_at, output_count, "
            "latency_ms, checkpoint_after FROM run_log "
            "ORDER BY started_at DESC LIMIT ?",
            (limit,),
        )
        for r in cursor.fetchall():
            rows.append(
                {
                    "dataset_id": r[0],
                    "status": r[1],
                    "started_at": r[2],
                    "ended_at": r[3],
                    "output_count": r[4],
                    "latency_ms": r[5],
                    "checkpoint_after": r[6],
                }
            )
    except sqlite3.Error:
        return []
    finally:
        conn.close()
    return rows


def overview() -> dict[str, Any]:
    batch = _read_json(RUN_DIR / "daily_update.json")
    reports_scan = scan_reports()
    counts: dict[str, int] = {}
    for entry in reports_scan:
        counts[entry["category"]] = counts.get(entry["category"], 0) + 1
    return {
        "batch": batch,
        "latest_liquidity": _latest_liquidity(),
        "latest_kline_run": _latest_kline_run(),
        "latest_fdam_card": _latest_fdam_card(),
        "viz_meta": _viz_meta(),
        "report_counts": counts,
        "report_total": len(reports_scan),
        "recent_runs": _recent_runs(),
    }


def scan_reports() -> list[dict[str, Any]]:
    """全部已生成报告索引（复用 generate_report.py::scan_reports 的 glob 口径）。"""
    module = _load_generate_report()
    entries: list[dict[str, Any]] = []
    for e in module.scan_reports(ROOT):
        rel = e.path.relative_to(REPORTS_DIR).as_posix()
        entries.append(
            {
                "title": e.title,
                "category": e.category,
                "web_path": f"/reports/{rel}",
                "mtime": _iso_mtime(e.path),
                "size": e.path.stat().st_size,
            }
        )
    entries.sort(key=lambda x: x["mtime"], reverse=True)
    return entries
