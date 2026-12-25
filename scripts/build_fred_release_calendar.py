#!/usr/bin/env python3
"""FRED 发布日程构建（P2/L6）：序列 → release 归属 + 最近发布日。

产物 `var/run/fred_release_calendar.json`：

    {
      "generated_at": "2026-12-25T...",
      "series": {
        "CPIAUCSL": {"release_id": 454, "release_name": "Average Price Data",
                     "last_release": "2026-12-10", "jaccard": 0.92},
        ...
      }
    }

归属推导（无需人工映射，全部来自 FRED API）：
1. `/releases/dates` 全量分页 → release_id → 历史发布日集合（日期 = 发布日，
   与序列 vintage 同轴，已对 CPI/PCE/SOFR 等核对）；
2. 每序列 `/series/observations` realtime 窗 [today-400d, today] → vintage
   日集合（= 近 400 天发布日）；
3. Jaccard 最高且 ≥0.6 的 release = 归属；`last_release` = vintages ∩ 归属
   release 日期的最大值。无 vintage（停更/日度无窗口）或归属不达标 →
   release_id=None → 运行时 fail-open（该序列不 skip）。

请求数 ≈ 10（releases/dates 分页）+ 93（observations）≈ 103，fred 限流
114/min 契约下 ~1 分钟。由 scripts/hourly_update.sh 在批次前调用（缓存
超过 --max-age-hours 才重建）；FetchStage 只读缓存。

用法：
    uv run python scripts/build_fred_release_calendar.py
    uv run python scripts/build_fred_release_calendar.py --output var/run/x.json
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import httpx  # noqa: E402

from chronoforge.config.settings import Settings  # noqa: E402, I001

DEFAULT_OUTPUT = PROJECT_ROOT / "var" / "run" / "fred_release_calendar.json"
VINTAGE_WINDOW_DAYS = 400
MIN_JACCARD = 0.6
PAGE_SIZE = 1000


def _fred_releases_dates(client: httpx.Client, api_key: str) -> dict[int, set[str]]:
    """/releases/dates 全量分页 → release_id → 历史发布日集合。"""
    rel_dates: dict[int, set[str]] = {}
    offset = 0
    while True:
        resp = client.get(
            "/releases/dates",
            params={"api_key": api_key, "file_type": "json", "limit": PAGE_SIZE, "offset": offset},
        )
        resp.raise_for_status()
        body = resp.json()
        for row in body.get("release_dates", []):
            rel_dates.setdefault(int(row["release_id"]), set()).add(row["date"])
        if offset + PAGE_SIZE >= int(body.get("count", 0)) or not body.get("release_dates"):
            break
        offset += PAGE_SIZE
    return rel_dates


def _series_vintages(
    client: httpx.Client, api_key: str, series_id: str, today: date
) -> set[str]:
    """单序列近 400 天 vintage 日集合（realtime_start 字段）。"""
    resp = client.get(
        "/series/observations",
        params={
            "api_key": api_key,
            "file_type": "json",
            "series_id": series_id,
            "observation_start": str(today - timedelta(days=VINTAGE_WINDOW_DAYS)),
            "realtime_start": str(today - timedelta(days=VINTAGE_WINDOW_DAYS)),
        },
    )
    resp.raise_for_status()
    return {
        row["realtime_start"]
        for row in resp.json().get("observations", [])
        if row.get("realtime_start")
    }


def _fred_series_ids(meta_db: Path) -> list[str]:
    """dataset_registry 中 source_id='fred' 的启用序列（entity_id = series_id）。"""
    con = sqlite3.connect(f"file:{meta_db}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "SELECT entity_id FROM dataset_registry "
            "WHERE source_id = 'fred' AND enabled = 1"
        ).fetchall()
    finally:
        con.close()
    return sorted({str(row[0]) for row in rows})


def build(api_key: str, meta_db: Path, today: date) -> dict:
    """构建归属表；返回 calendar dict。"""
    client = httpx.Client(base_url="https://api.stlouisfed.org/fred", timeout=60)
    rel_dates = _fred_releases_dates(client, api_key)
    series_out: dict[str, dict] = {}
    for series_id in _fred_series_ids(meta_db):
        vintages = _series_vintages(client, api_key, series_id, today)
        if not vintages:
            series_out[series_id] = {
                "release_id": None,
                "release_name": None,
                "last_release": None,
                "jaccard": 0.0,
            }
            continue
        best_jaccard = 0.0
        best_release_id: int | None = None
        for release_id, release_dates in rel_dates.items():
            inter = len(vintages & release_dates)
            if not inter:
                continue
            jaccard = inter / len(vintages | release_dates)
            if jaccard > best_jaccard:
                best_jaccard = jaccard
                best_release_id = release_id
        if best_release_id is None or best_jaccard < MIN_JACCARD:
            series_out[series_id] = {
                "release_id": None,
                "release_name": None,
                "last_release": None,
                "jaccard": round(best_jaccard, 3),
            }
            continue
        last_release = max(
            (v for v in vintages if v in rel_dates[best_release_id]), default=None
        )
        series_out[series_id] = {
            "release_id": best_release_id,
            "release_name": None,  # 由调用方按需补（/releases 目录再 1 请求）
            "last_release": last_release,
            "jaccard": round(best_jaccard, 3),
        }
        time.sleep(0.55)  # fred 限流 114/min 契约留余量
    return {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "window_days": VINTAGE_WINDOW_DAYS,
        "min_jaccard": MIN_JACCARD,
        "series": series_out,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument(
        "--max-age-hours",
        type=float,
        default=None,
        help="已有缓存不超过该小时数则跳过重建（幂等刷新）",
    )
    args = parser.parse_args()

    if (
        args.max_age_hours is not None
        and args.output.exists()
    ):
        try:
            existing = json.loads(args.output.read_text(encoding="utf-8"))
            generated = datetime.fromisoformat(str(existing.get("generated_at", "")))
            age_hours = (datetime.now() - generated).total_seconds() / 3600
            if age_hours <= args.max_age_hours:
                print(f"cache fresh ({age_hours:.1f}h <= {args.max_age_hours}h): {args.output}")
                return 0
        except (ValueError, TypeError):
            pass

    settings = Settings.load()
    api_key = settings.fred_api_key.get_secret_value()
    today = date.today()
    print(f"building FRED release calendar ({today}) ...")
    calendar = build(api_key, settings.meta_dir / "chronoforge.db", today)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.output.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(calendar, indent=1), encoding="utf-8")
    tmp.replace(args.output)
    assigned = sum(1 for v in calendar["series"].values() if v["release_id"])
    print(
        f"written {args.output}: {assigned}/{len(calendar['series'])} series assigned"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
