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
import re
import sqlite3
import sys
import time
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from types import ModuleType
from typing import Any

import duckdb

from chronoforge.models.identity import partition_time_field  # type: ignore[import-untyped]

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


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


@lru_cache(maxsize=1)
def _load_dataset_stats() -> ModuleType:
    """按路径加载 scripts/dataset_stats.py（复用其两级注册表匹配）。"""
    spec_path = (ROOT / "scripts" / "dataset_stats.py").as_posix()
    spec = importlib.util.spec_from_file_location("ui_dataset_stats", spec_path)
    if spec is None or spec.loader is None:
        raise RuntimeError("无法加载 dataset_stats.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def stats_match(
    idx: dict[str, list[dict[str, Any]]],
    ctype: str,
    entity: str,
    interval: str,
) -> list[dict[str, Any]]:
    return list(_load_dataset_stats().match_datasets(idx, ctype, entity, interval))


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


# ── 数据集统计（M4 / P5，DESIGN.md §7.1 审计 M-4：DuckDB in-memory 直扫，
#    口径同 dataset_stats.py，不解析其文本快照，不触碰 query.duckdb catalog） ──

CANONICAL_DIR = ROOT / "data" / "canonical"
DATASETS_TTL_S = 600  # 全量扫描实测 ~30s，60s TTL 重算占空比过高（§12 补记）
_datasets_cache: dict[str, dict[str, Any]] = {}  # type → {"computed_at", "rows"}
TYPE_RE = re.compile(r"^[A-Z_]{1,64}$")


def _registry_index() -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
    """复用 dataset_stats.py 的两级匹配：构建其 idx 结构（SQLite 只读）+ 详情表。"""
    _load_dataset_stats()
    idx: dict[str, list[dict[str, Any]]] = {}
    detail: dict[str, dict[str, Any]] = {}
    if not META_DB.is_file():
        return idx, detail
    conn = sqlite3.connect(f"file:{META_DB}?mode=ro", uri=True)
    try:
        cur = conn.execute(
            "SELECT dataset_id, source_id, canonical_type, entity_id, params_json, "
            "frequency, status FROM dataset_registry WHERE enabled = 1"
        )
        for did, src, ctype, entity, params_json, freq, status in cur.fetchall():
            try:
                params = json.loads(params_json or "{}")
            except json.JSONDecodeError:
                params = {}
            params = params if isinstance(params, dict) else {}
            idx.setdefault(ctype, []).append(
                {
                    "dataset_id": did,
                    "source_id": src,
                    "entity_id": entity,
                    "interval": params.get("interval"),
                    "params": params,
                }
            )
            detail[did] = {"frequency": freq, "status": status, "entity_id": entity}
    except sqlite3.Error:
        return idx, detail
    finally:
        conn.close()
    return idx, detail


def _type_has_interval(type_dir: Path) -> bool:
    for p in type_dir.glob("entity=*/**/*.parquet"):
        cols = {
            r[0] for r in duckdb.sql(
                f"DESCRIBE SELECT * FROM read_parquet('{p.as_posix()}')"
            ).fetchall()
        }
        return "interval" in cols
    return False


def _scan_type(type_name: str) -> dict[str, Any]:
    """单类型全量直扫：entity(/interval) 分组行数与时间范围 + 注册表关联。

    时间列按 canonical 类型取 partition_time_field（OHLCV=event_time、
    FLOW/NUMBER=observation_time、TREASURY_AUCTION=auction_date 等）；
    列在 parquet 中缺失时退化为仅统计行数（与 dataset_stats.py 同口径）。
    """
    type_dir = CANONICAL_DIR / type_name
    glob = (type_dir / "**" / "*.parquet").as_posix()
    if not next(type_dir.glob("entity=*/**/*.parquet"), None):
        return {"computed_at": _now_iso(), "rows": []}
    has_interval = _type_has_interval(type_dir)
    time_field = partition_time_field(type_name) or ""
    probe_file = next(type_dir.glob("entity=*/**/*.parquet")).as_posix()
    probe_cols = {
        r[0] for r in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{probe_file}')").fetchall()
    }
    if time_field not in probe_cols:
        time_field = ""
    time_cols = (
        f", min({time_field}) AS mn, max({time_field}) AS mx"
        if time_field
        else ", NULL AS mn, NULL AS mx"
    )
    rows_raw = duckdb.sql(
        f"SELECT entity{', interval' if has_interval else ''}, count(*) AS n{time_cols} "
        f"FROM read_parquet('{glob}', hive_partitioning = true) "
        f"GROUP BY entity{', interval' if has_interval else ''} ORDER BY entity"
    ).fetchall()
    idx, detail = _registry_index()
    rows: list[dict[str, Any]] = []
    for entity, *rest in rows_raw:
        interval, n, mn, mx = (rest if has_interval else (None, *rest))
        # 两级关联（复用 dataset_stats.py::match_datasets：精确匹配 → 标识符分段消歧）
        matched = stats_match(idx, type_name, entity, interval or "")
        datasets = [
            {
                "dataset_id": d["dataset_id"],
                "source_id": d["source_id"],
                "entity_id": d["entity_id"],
                "frequency": detail.get(d["dataset_id"], {}).get("frequency"),
                "status": detail.get(d["dataset_id"], {}).get("status"),
            }
            for d in matched
        ]
        rows.append(
            {
                "type": type_name,
                "entity": entity,
                "interval": interval,
                "rows": n,
                "first": mn.isoformat() if mn else None,
                "last": mx.isoformat() if mx else None,
                "datasets": datasets,
                "entity_ids": sorted({d["entity_id"] for d in datasets if d["entity_id"]}),
            }
        )
    rows.sort(key=lambda r: (r["entity"], r["interval"] or ""))
    return {"computed_at": _now_iso(), "rows": rows}


def dataset_types() -> list[str]:
    return sorted(
        d.name for d in CANONICAL_DIR.iterdir()
        if d.is_dir() and TYPE_RE.fullmatch(d.name)
    )


def datasets(types: list[str] | None = None, refresh: bool = False) -> dict[str, Any]:
    """canonical 分组统计（按类型缓存 TTL 600s，refresh 强制重扫指定类型）。"""
    all_types = dataset_types()
    if types:
        bad = [t for t in types if not TYPE_RE.fullmatch(t)]
        if bad:
            raise ValueError(f"非法类型: {bad}")
        missing = [t for t in types if t not in all_types]
        if missing:
            raise ValueError(f"类型不存在: {missing}")
    else:
        types = all_types
    now = time.time()
    result_rows: list[dict[str, Any]] = []
    computed: dict[str, str] = {}
    for t in types:
        cached = _datasets_cache.get(t)
        if refresh or cached is None or now - cached["computed_ts"] > DATASETS_TTL_S:
            cached = {"computed_ts": now, "computed_at": _now_iso(), "rows": _scan_type(t)["rows"]}
            _datasets_cache[t] = cached
        result_rows += cached["rows"]
        computed[t] = cached["computed_at"]
    return {
        "types": all_types,
        "computed": computed,
        "total_rows": len(result_rows),
        "rows": result_rows,
        "snapshot": _stats_snapshot_info(),
    }


def _stats_snapshot_info() -> dict[str, Any]:
    """dataset_stats_ui.txt 快照头部（仅供留档参考，不作为数据源）。"""
    p = RUN_DIR / "dataset_stats_ui.txt"
    if not p.is_file():
        return {"exists": False}
    try:
        head = p.read_text(encoding="utf-8").splitlines()[:3]
        generated = next(
            (line.split(":", 1)[1].strip() for line in head if line.startswith("# 生成时间")),
            None,
        )
        return {"exists": True, "generated_at": generated, "mtime": _iso_mtime(p)}
    except OSError:
        return {"exists": False}
