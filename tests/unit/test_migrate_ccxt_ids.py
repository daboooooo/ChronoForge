"""迁移脚本：分类、改名、删除与幂等（临时 SQLite + 临时目录）。"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

import migrate_ccxt_market_ids as mi  # noqa: E402

_SCHEMA = """
CREATE TABLE dataset_registry(
  dataset_id TEXT PRIMARY KEY, source_id TEXT NOT NULL,
  canonical_type TEXT NOT NULL, entity_id TEXT NOT NULL,
  params_json TEXT NOT NULL, frequency TEXT,
  continuity_model TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'UNKNOWN',
  available_from TEXT, available_to TEXT,
  revision_supported INT NOT NULL DEFAULT 0, enabled INT NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL
);
CREATE TABLE run_log(run_id TEXT PRIMARY KEY, dataset_id TEXT NOT NULL);
CREATE TABLE checkpoints(
  source_id TEXT NOT NULL, dataset_id TEXT NOT NULL, last_cursor TEXT NOT NULL,
  last_success_time TEXT NOT NULL, PRIMARY KEY(source_id, dataset_id)
);
CREATE TABLE quality_flags(
  record_key TEXT NOT NULL, rule_id TEXT NOT NULL, dataset_id TEXT NOT NULL,
  run_id TEXT NOT NULL, PRIMARY KEY(record_key, rule_id, run_id)
);
"""


def _conn() -> sqlite3.Connection:
    con = sqlite3.connect(":memory:")
    con.executescript(_SCHEMA)
    return con


def _insert(con: sqlite3.Connection, dataset_id: str, symbol: str) -> None:
    con.execute(
        "INSERT INTO dataset_registry VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            dataset_id, "ccxt", "OHLCV", symbol.replace("/", ""),
            json.dumps({"symbol": symbol, "exchange": "binance", "interval": "1d"}),
            "1d", "ALWAYS_OPEN", "COMPLETE", None, None, 0, 1,
            "2026-11-01T00:00:00",
        ),
    )
    con.execute("INSERT INTO run_log VALUES (?,?)", (f"run-{dataset_id}", dataset_id))
    con.execute(
        "INSERT INTO checkpoints VALUES (?,?,?,?)",
        ("ccxt", dataset_id, "2026-11-17", "2026-11-18T00:00:00"),
    )
    con.execute(
        "INSERT INTO quality_flags VALUES (?,?,?,?)",
        (f"rk-{dataset_id}", "Q-X", dataset_id, f"run-{dataset_id}"),
    )


def test_classify_spot_futures_and_done() -> None:
    spot = {"dataset_id": "CCXT:BTCUSDT:OHLCV:1d",
            "params_json": json.dumps({"symbol": "BTC/USDT"})}
    fut = {"dataset_id": "CCXT:BTCUSDT:USDT:OHLCV:1d",
           "params_json": json.dumps({"symbol": "BTC/USDT:USDT"})}
    done = {"dataset_id": "CCXT:BTCUSDT:SPOT:OHLCV:1d",
            "params_json": json.dumps({"symbol": "BTC/USDT"})}

    assert mi.classify(spot)[:2] == ("spot", "CCXT:BTCUSDT:SPOT:OHLCV:1d")
    assert mi.classify(fut)[0] == "futures" and mi.classify(fut)[1] is None
    assert mi.classify(done)[0] == "done"


def test_rename_moves_registry_children_and_raw(tmp_path) -> None:
    con = _conn()
    old_id = "CCXT:BTCUSDT:OHLCV:1d"
    new_id = "CCXT:BTCUSDT:SPOT:OHLCV:1d"
    _insert(con, old_id, "BTC/USDT")
    raw_old = tmp_path / "raw" / "ccxt" / old_id
    raw_old.mkdir(parents=True)

    mi.rename_dataset(
        con, old_id, new_id,
        {"symbol": "BTC/USDT", "exchange": "binance", "interval": "1d"},
        tmp_path,
    )
    con.commit()

    row = con.execute(
        "SELECT params_json FROM dataset_registry WHERE dataset_id = ?", (new_id,)
    ).fetchone()
    assert row is not None
    assert json.loads(row[0])["market_type"] == "spot"
    assert con.execute(
        "SELECT COUNT(*) FROM dataset_registry WHERE dataset_id = ?", (old_id,)
    ).fetchone()[0] == 0
    for table in ("run_log", "checkpoints", "quality_flags"):
        assert con.execute(
            f"SELECT COUNT(*) FROM {table} WHERE dataset_id = ?", (new_id,)
        ).fetchone()[0] == 1
        assert con.execute(
            f"SELECT COUNT(*) FROM {table} WHERE dataset_id = ?", (old_id,)
        ).fetchone()[0] == 0
    assert (tmp_path / "raw" / "ccxt" / new_id).is_dir()
    assert not raw_old.exists()
    con.close()


def test_delete_removes_rows_and_raw(tmp_path) -> None:
    con = _conn()
    dataset_id = "CCXT:BTCUSDT:USDT:OHLCV:1d"
    _insert(con, dataset_id, "BTC/USDT:USDT")
    raw_dir = tmp_path / "raw" / "ccxt" / dataset_id
    raw_dir.mkdir(parents=True)

    mi.delete_dataset(con, dataset_id, tmp_path)
    con.commit()

    for table in ("dataset_registry", "run_log", "checkpoints", "quality_flags"):
        assert con.execute(
            f"SELECT COUNT(*) FROM {table} WHERE dataset_id = ?", (dataset_id,)
        ).fetchone()[0] == 0
    assert not raw_dir.exists()
    con.close()


def test_canonical_entity_dir_built_from_exchange_and_symbol(tmp_path) -> None:
    path = mi.canonical_entity_dir(
        tmp_path, {"exchange": "binance"}, "BTC/USDT:USDT"
    )
    assert path is not None
    assert path.name == "entity=CCXT-BINANCE:BTCUSDT:USDT:SPOT"
    assert mi.canonical_entity_dir(tmp_path, {}, "BTC/USDT") is None
