"""ui/server/kline.py stats() 截断口径测试（server 为包，sys.path 注入 ui/）。"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ui"))

from server import kline as kl  # noqa: E402


@pytest.fixture()
def run_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    rd = tmp_path / "kline_analysis" / "run_x"
    (rd / "datasets").mkdir(parents=True)
    monkeypatch.setattr(kl, "KLINE_DIR", tmp_path / "kline_analysis")
    return rd


def _write_ds(run_dir: Path, key: str, n_patterns: int, truncated: bool) -> None:
    payload = {
        "dataset": {"symbol": key.split("_")[0], "canonical_entity": "E", "timeframe": "1d"},
        "summary": {"trend": "多头", "pattern_count": n_patterns},
        "patterns": [
            {"type": "double_bottom", "type_label": "双重底", "direction": "long",
             "direction_label": "看多", "score": 0.9}
            for _ in range(n_patterns)
        ],
        "signals": [],
        "patterns_truncated": truncated,
        "signals_truncated": False,
    }
    (run_dir / "datasets" / f"{key}.json").write_text(json.dumps(payload), encoding="utf-8")


def test_stats_reports_truncated_datasets(run_dir) -> None:
    """修复前：stats() 无 truncated_datasets 键（KeyError）。"""
    _write_ds(run_dir, "AAA_1d", 3, truncated=True)
    _write_ds(run_dir, "BBB_1d", 3, truncated=False)
    out = kl.stats("run_x")
    assert out["truncated_datasets"] == ["AAA_1d"]
    assert out["scanned_datasets"] == 2
    assert out["rows"][0]["count"] == 6  # 截断标记只做提示，不改计数
