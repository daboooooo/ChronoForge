"""K线形态浏览器只读视图（M3，DESIGN.md §7.1 / P4）。

数据来源（全部只读）：
- runs：reports/kline_analysis/*/manifest.json
- datasets / patterns / signals / structure / series：
  reports/kline_analysis/<run>/datasets/<key>.json
- bars：canonical_entity 映射（dataset.json 内含，与 entity= 分区目录名一致）→
  DuckDB in-memory 直扫 data/canonical/OHLCV/entity=<enc>/**（审计 L-4：不依赖
  meta/query.duckdb catalog，规避跨进程 catalog 锁）

路径安全：run_id / key / canonical_entity / timeframe 均为本地生成产物内容，
仍做字符集白名单校验（防路径穿越），非法即 404/400。
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from .views import REPORTS_DIR, ROOT, _read_json

KLINE_DIR = REPORTS_DIR / "kline_analysis"
OHLCV_DIR = ROOT / "data" / "canonical" / "OHLCV"
DEFAULT_BARS = 120
MAX_BARS = 500

RUN_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,64}$")
KEY_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")
ENTITY_RE = re.compile(r"^[A-Za-z0-9\-:.^_]{1,128}$")
TF_RE = re.compile(r"^[0-9]{1,3}[mhdw]{1}$")


class KlineNotFound(LookupError):
    """run / 数据集 / 实体分区不存在。"""


class KlineBadParam(ValueError):
    """参数非法。"""


def _run_dir(run_id: str) -> Path:
    if not RUN_ID_RE.fullmatch(run_id):
        raise KlineBadParam(f"非法 run_id: {run_id!r}")
    d = KLINE_DIR / run_id
    if not d.is_dir():
        raise KlineNotFound(f"run 不存在: {run_id}")
    return d


def _dataset_path(run_dir: Path, key: str) -> Path:
    if not KEY_RE.fullmatch(key):
        raise KlineBadParam(f"非法数据集 key: {key!r}")
    p = run_dir / "datasets" / f"{key}.json"
    if not p.is_file():
        raise KlineNotFound(f"数据集不存在: {key}")
    return p


def runs() -> list[dict[str, Any]]:
    """全部 run 列表（按 generated_at 倒序）。"""
    out: list[dict[str, Any]] = []
    for d in KLINE_DIR.glob("*/"):
        manifest = _read_json(d / "manifest.json")
        if manifest is None:
            continue
        totals = manifest.get("totals", {})
        datasets_dir = d / "datasets"
        ds_count = len(list(datasets_dir.glob("*.json"))) if datasets_dir.is_dir() else 0
        out.append(
            {
                "run_id": manifest.get("run_id", d.name),
                "generated_at": manifest.get("generated_at"),
                "ok": totals.get("ok"),
                "skipped": totals.get("skipped"),
                "error": totals.get("error"),
                "dataset_count": ds_count,
            }
        )
    out.sort(key=lambda x: x.get("generated_at") or "", reverse=True)
    return out


def datasets(run_id: str) -> list[dict[str, Any]]:
    """该 run 的数据集清单（含 summary 摘要），按 symbol 排序。"""
    run_dir = _run_dir(run_id)
    out: list[dict[str, Any]] = []
    for p in sorted((run_dir / "datasets").glob("*.json")):
        data = _read_json(p)
        if data is None:
            continue
        ds = data.get("dataset", {})
        out.append(
            {
                "key": p.stem,
                "dataset_id": ds.get("dataset_id"),
                "source_id": ds.get("source_id"),
                "symbol": ds.get("symbol"),
                "canonical_entity": ds.get("canonical_entity"),
                "timeframe": ds.get("timeframe"),
                "summary": data.get("summary", {}),
            }
        )
    out.sort(key=lambda x: (x.get("symbol") or "", x.get("timeframe") or ""))
    return out


def dataset_detail(run_id: str, key: str) -> dict[str, Any]:
    """单数据集全量：patterns / signals / structure / summary / series。"""
    data = _read_json(_dataset_path(_run_dir(run_id), key))
    if data is None:
        raise KlineNotFound(f"数据集不可读: {key}")
    return data


_SECONDS_TO_INTERVAL = {
    60: "1m", 300: "5m", 900: "15m", 3600: "1h", 14400: "4h", 86400: "1d", 604800: "1w",
}


def _infer_interval(data: dict[str, Any], timeframe: str) -> str:
    """从 series 时间戳中位数间距推断分析口径的 K 线周期。

    背景：个别 run 的 dataset json 存在 timeframe 标注与实际分析数据不一致
    （如 20261209T145236Z 的 *1d* json 实际含 4h bars）。指标序列（EMA/Vegas）
    与形态时间均基于实际口径，bars 查询必须用同一周期才能对齐叠层。
    推断失败时回退 json 的 timeframe（仍需通过字符集校验）。
    """
    ts = (data.get("series") or {}).get("timestamps") or []
    gaps: list[int] = []
    for prev, cur in zip(ts[-21:], ts[-20:], strict=False):
        try:
            a = datetime.fromisoformat(prev)
            b = datetime.fromisoformat(cur)
            gaps.append(int((b - a).total_seconds()))
        except (ValueError, TypeError):
            continue
    if gaps:
        gaps.sort()
        median = gaps[len(gaps) // 2]
        if median in _SECONDS_TO_INTERVAL:
            return _SECONDS_TO_INTERVAL[median]
    if TF_RE.fullmatch(timeframe):
        return timeframe
    raise KlineBadParam(f"无法推断 K 线周期（timeframe={timeframe!r}，series 间距无匹配）")


def bars(run_id: str, key: str, limit: int = DEFAULT_BARS) -> dict[str, Any]:
    """最近 N 根 canonical OHLCV（DuckDB in-memory 直扫分区）+ 数据集内指标序列。

    interval 以 series 时间戳推断为准（见 _infer_interval），保证与形态/指标对齐。
    """
    limit = max(1, min(int(limit), MAX_BARS))
    data = dataset_detail(run_id, key)
    ds = data.get("dataset", {})
    entity = ds.get("canonical_entity") or ""
    timeframe = ds.get("timeframe") or ""
    if not ENTITY_RE.fullmatch(entity):
        raise KlineBadParam(f"数据集内 canonical_entity 非法: {entity!r}")
    interval = _infer_interval(data, timeframe)
    entity_dir = OHLCV_DIR / f"entity={entity}"
    if not entity_dir.is_dir():
        raise KlineNotFound(f"canonical 分区不存在: entity={entity}")
    glob = (entity_dir / "**" / "*.parquet").as_posix()
    query = (
        "SELECT event_time, open, high, low, close, volume "
        f"FROM read_parquet('{glob}', hive_partitioning = true) "
        f"WHERE interval = '{interval}' "
        "ORDER BY event_time DESC "
        f"LIMIT {limit}"
    )
    rows = duckdb.sql(query).fetchall()
    bars_out = [
        {
            "t": dt.replace(tzinfo=UTC).isoformat(),
            "o": o,
            "h": h,
            "l": low,
            "c": c,
            "v": v,
        }
        for dt, o, h, low, c, v in reversed(rows)
    ]
    return {
        "key": key,
        "dataset": ds,
        "interval": interval,
        "bars": bars_out,
        "indicators": data.get("series", {}),
        "pattern_count": len(data.get("patterns", [])),
    }


def stats(run_id: str) -> dict[str, Any]:
    """跨 symbol 汇总当前 run 的 patterns（按 形态×方向 计数），并标注 json 截断的数据集。"""
    run_dir = _run_dir(run_id)
    agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    scanned = 0
    truncated: list[str] = []
    for p in (run_dir / "datasets").glob("*.json"):
        data = _read_json(p)
        if data is None:
            continue
        scanned += 1
        if data.get("patterns_truncated") or data.get("signals_truncated"):
            truncated.append(p.stem)
        symbol = data.get("dataset", {}).get("symbol") or p.stem
        for pat in data.get("patterns", []):
            k = (pat.get("type_label") or pat.get("type") or "?",
                 pat.get("direction_label") or pat.get("direction") or "?",
                 pat.get("type") or "?")
            entry = agg.setdefault(k, {"count": 0, "symbols": set(), "max_score": 0.0})
            entry["count"] += 1
            entry["symbols"].add(symbol)
            entry["max_score"] = max(entry["max_score"], float(pat.get("score") or 0))
    rows = [
        {
            "type_label": k[0],
            "type": k[2],
            "direction_label": k[1],
            "count": v["count"],
            "symbols": sorted(v["symbols"]),
            "max_score": round(v["max_score"], 3),
        }
        for k, v in agg.items()
    ]
    rows.sort(key=lambda r: r["count"], reverse=True)
    return {"run_id": run_id, "scanned_datasets": scanned,
            "truncated_datasets": sorted(truncated), "rows": rows}


def dataset_payload(run_id: str, key: str) -> dict[str, Any]:
    """patterns/signals/structure 组合载荷（供 P4 主视图，避免多次端点往返）。"""
    data = dataset_detail(run_id, key)
    return {
        "key": key,
        "dataset": data.get("dataset", {}),
        "summary": data.get("summary", {}),
        "structure": {
            "last_pole_type": data.get("structure", {}).get("last_pole_type"),
            "last_segment_direction": data.get("structure", {}).get("last_segment_direction"),
            # 全量透传（需求变更 2026-12-12：原 [-40:] 截断导致窗口内更早极点画不出），
            # UI 按显示窗口过滤
            "reversal_points": data.get("structure", {}).get("reversal_points") or [],
            "segments": data.get("structure", {}).get("segments") or [],
            "envelopes": data.get("structure", {}).get("envelopes") or [],
        },
        "patterns": data.get("patterns", []),
        "signals": data.get("signals", []),
    }
