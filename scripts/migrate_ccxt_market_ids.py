#!/usr/bin/env python3
"""ccxt dataset_id 市场类型迁移（一次性）。

背景：
    dataset_id 旧格式 `CCXT:{compact}:OHLCV:1d` 未携带市场类型，导致现货
    (`BTC/USDT`) 与永续 (`BTC/USDT:USDT`) 只能靠 symbol 记法区分；永续的
    canonical 实体又被连接器硬编码为 `:SPOT`。本脚本做两件事：

    1. 现货改名：`CCXT:{compact}:OHLCV:1d` → `CCXT:{compact}:SPOT:OHLCV:1d`
       （registry / run_log / checkpoints / quality_flags / raw 目录同步；
       canonical 实体不变）。params_json 补 `market_type: "spot"`。
    2. 永续删除：symbol 含 ":" 的旧数据集（29 个）按**精确 dataset_id**
       删除 registry 行、run_log/checkpoints/quality_flags、raw 与
       canonical 实体目录（默认先备份）。

默认 dry-run；`--apply` 才写入，且必须提供 `--backup-dir`。

用法：
    uv run python scripts/migrate_ccxt_market_ids.py \
        --backup-dir var/backup/ccxt-market-2026-11-20            # dry-run
    uv run python scripts/migrate_ccxt_market_ids.py \
        --backup-dir var/backup/ccxt-market-2026-11-20 --apply    # 执行
"""

from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from chronoforge.cli._wiring import open_meta
from chronoforge.config.settings import Settings

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ID = "ccxt"
CANONICAL_TYPE = "OHLCV"


def resolve_data_dir(settings: Settings) -> Path:
    """将 Settings.data_dir 锚定为绝对路径（相对路径基于仓库根）。"""
    data_dir = Path(settings.data_dir)
    if not data_dir.is_absolute():
        data_dir = PROJECT_ROOT / data_dir
    return data_dir.resolve()


def load_ccxt_datasets(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    cur = conn.execute(
        "SELECT dataset_id, entity_id, params_json, enabled "
        "FROM dataset_registry WHERE source_id = ? AND canonical_type = ? "
        "ORDER BY dataset_id",
        (SOURCE_ID, CANONICAL_TYPE),
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def classify(row: dict[str, Any]) -> tuple[str, str | None, dict[str, Any]]:
    """返回 (kind, new_dataset_id, params)；kind ∈ spot / futures / done。"""
    try:
        params = json.loads(str(row["params_json"] or "{}"))
    except json.JSONDecodeError:
        params = {}
    symbol = str(params.get("symbol") or "")
    if ":" in symbol:
        return "futures", None, params
    parts = str(row["dataset_id"]).split(":")
    compact = parts[1] if len(parts) > 1 else ""
    new_id = f"CCXT:{compact}:SPOT:OHLCV:1d"
    if new_id == row["dataset_id"]:
        return "done", new_id, params
    return "spot", new_id, params


def canonical_entity_dir(
    data_dir: Path, params: dict[str, Any], symbol: str
) -> Path | None:
    exchange = str(params.get("exchange") or "")
    if not exchange or not symbol:
        return None
    compact = symbol.replace("/", "")
    return (
        data_dir
        / "canonical"
        / CANONICAL_TYPE
        / f"entity=CCXT-{exchange.upper()}:{compact}:SPOT"
    )


def backup_meta(conn: sqlite3.Connection, target: Path) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    dst = sqlite3.connect(str(target))
    try:
        conn.backup(dst)
    finally:
        dst.close()
    return target


def copy_tree(src: Path, dst: Path) -> bool:
    if not src.is_dir():
        return False
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst)
    return True


def rename_dataset(
    conn: sqlite3.Connection,
    old_id: str,
    new_id: str,
    params: dict[str, Any],
    data_dir: Path,
) -> None:
    """现货改名：先插新行 → 改子表 → 删旧行（兼容 FK 开启）。"""
    new_params = {**params, "market_type": "spot"}
    conn.execute(
        "INSERT INTO dataset_registry ("
        "dataset_id, source_id, canonical_type, entity_id, params_json, "
        "frequency, continuity_model, status, available_from, available_to, "
        "revision_supported, enabled, created_at) "
        "SELECT ?, source_id, canonical_type, entity_id, ?, frequency, "
        "continuity_model, status, available_from, available_to, "
        "revision_supported, enabled, created_at "
        "FROM dataset_registry WHERE dataset_id = ?",
        (new_id, json.dumps(new_params), old_id),
    )
    for table in ("run_log", "checkpoints", "quality_flags"):
        conn.execute(
            f"UPDATE {table} SET dataset_id = ? WHERE dataset_id = ?",
            (new_id, old_id),
        )
    conn.execute("DELETE FROM dataset_registry WHERE dataset_id = ?", (old_id,))

    raw_old = data_dir / "raw" / SOURCE_ID / old_id
    raw_new = data_dir / "raw" / SOURCE_ID / new_id
    if raw_old.is_dir() and not raw_new.exists():
        raw_old.rename(raw_new)


def delete_dataset(conn: sqlite3.Connection, dataset_id: str, data_dir: Path) -> None:
    for table in ("quality_flags", "run_log", "checkpoints"):
        conn.execute(f"DELETE FROM {table} WHERE dataset_id = ?", (dataset_id,))
    conn.execute("DELETE FROM dataset_registry WHERE dataset_id = ?", (dataset_id,))

    raw_dir = data_dir / "raw" / SOURCE_ID / dataset_id
    if raw_dir.is_dir():
        shutil.rmtree(raw_dir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="ccxt dataset_id 市场类型迁移")
    parser.add_argument(
        "--backup-dir", type=Path, required=True, help="备份目录（meta + 删除项目录）"
    )
    parser.add_argument(
        "--apply", action="store_true", help="执行迁移（缺省仅 dry-run）"
    )
    args = parser.parse_args()

    settings = Settings.load()
    data_dir = resolve_data_dir(settings)
    meta = open_meta(settings)
    conn = meta.connection
    try:
        rows = load_ccxt_datasets(conn)
        if not rows:
            print("未发现 ccxt OHLCV 数据集，无需迁移")
            return 0

        spot: list[tuple[dict[str, Any], str, dict[str, Any]]] = []
        futures: list[tuple[dict[str, Any], dict[str, Any]]] = []
        done = 0
        for row in rows:
            kind, new_id, params = classify(row)
            if kind == "spot" and new_id:
                spot.append((row, new_id, params))
            elif kind == "futures":
                futures.append((row, params))
            else:
                done += 1

        print(f"ccxt OHLCV 数据集: {len(rows)}")
        print(f"  待改名（现货）: {len(spot)}")
        print(f"  待删除（永续）: {len(futures)}")
        print(f"  已是新格式/跳过: {done}")
        if spot:
            print("\n改名示例:")
            for row, new_id, _params in spot[:5]:
                print(f"  {row['dataset_id']} -> {new_id}")
        if futures:
            print("\n删除示例:")
            for row, params in futures[:5]:
                print(
                    f"  {row['dataset_id']} (symbol={params.get('symbol')!r}, "
                    f"exchange={params.get('exchange')!r})"
                )

        if not args.apply:
            print("\n[dry-run] 未写入。加 --apply 执行（会先备份）。")
            return 0

        backup_dir = args.backup_dir
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        backup_root = backup_dir / stamp
        mapping = {
            "generated_at": datetime.now(UTC).isoformat(),
            "renamed": {row["dataset_id"]: new_id for row, new_id, _ in spot},
            "deleted": [row["dataset_id"] for row, _ in futures],
        }
        backup_root.mkdir(parents=True, exist_ok=True)
        backup_meta(conn, backup_root / "chronoforge.db")
        (backup_root / "mapping.json").write_text(
            json.dumps(mapping, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        # 先备份待删除的 raw / canonical（删除不可逆）
        for row, params in futures:
            symbol = str(params.get("symbol") or "")
            raw_dir = data_dir / "raw" / SOURCE_ID / str(row["dataset_id"])
            copy_tree(raw_dir, backup_root / "deleted_raw" / str(row["dataset_id"]))
            entity_dir = canonical_entity_dir(data_dir, params, symbol)
            if entity_dir is not None:
                copy_tree(
                    entity_dir,
                    backup_root / "deleted_canonical" / entity_dir.name,
                )

        try:
            for row, new_id, params in spot:
                rename_dataset(conn, str(row["dataset_id"]), new_id, params, data_dir)
            for row, params in futures:
                dataset_id = str(row["dataset_id"])
                symbol = str(params.get("symbol") or "")
                entity_dir = canonical_entity_dir(data_dir, params, symbol)
                if entity_dir is not None and entity_dir.is_dir():
                    shutil.rmtree(entity_dir, ignore_errors=True)
                delete_dataset(conn, dataset_id, data_dir)
            conn.commit()
        except Exception:
            conn.rollback()
            print(
                f"迁移失败，数据库已回滚；文件备份在 {backup_root}",
                file=sys.stderr,
            )
            raise

        print(
            f"\n完成：改名 {len(spot)}，删除 {len(futures)}，跳过 {done}。"
            f"\n备份：{backup_root}"
        )
        return 0
    finally:
        meta.close()


if __name__ == "__main__":
    raise SystemExit(main())
