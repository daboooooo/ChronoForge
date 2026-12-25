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


def test_dataset_payload_includes_segments_and_envelopes(run_dir) -> None:
    """可选图层需求：payload.structure 必须透传 segments/envelopes（前端图层的数据源）。"""
    payload = {
        "dataset": {"symbol": "AAA", "canonical_entity": "E", "timeframe": "1d"},
        "summary": {},
        "structure": {
            "last_pole_type": "high",
            "reversal_points": [{"time": "2026-01-01T00:00:00+00:00", "pole": 1.0}],
            "segments": [{
                "start_index": 1, "end_index": 2,
                "start_time": "2026-01-01T00:00:00+00:00",
                "end_time": "2026-01-02T00:00:00+00:00",
                "direction": "rising", "k": 1.0, "b": 2.0,
            }],
            "envelopes": [{
                "start_index": 1, "end_index": 5,
                "start_time": "2026-01-01T00:00:00+00:00",
                "end_time": "2026-01-05T00:00:00+00:00",
                "k": 0.5, "b": 3.0, "weight": 3,
            }],
        },
        "patterns": [],
        "signals": [],
    }
    (run_dir / "datasets" / "AAA_1d.json").write_text(json.dumps(payload), encoding="utf-8")
    out = kl.dataset_payload("run_x", "AAA_1d")
    assert len(out["structure"]["segments"]) == 1
    assert out["structure"]["segments"][0]["direction"] == "rising"
    assert len(out["structure"]["envelopes"]) == 1
    assert out["structure"]["envelopes"][0]["weight"] == 3
    assert out["structure"]["last_pole_type"] == "high"  # 既有字段不回归


def test_dataset_payload_keeps_all_reversal_points(run_dir) -> None:
    """需求变更 2026-12-12：reversal_points 全量透传（原 [-40:] 截断，
    显示窗口内的更早极点在浏览器上画不出来）。"""
    pts = [{"time": f"2026-01-{d:02d}T00:00:00+00:00", "pole": 1.0 + d}
           for d in range(1, 46)]  # 45 个 > 40 截断线
    payload = {
        "dataset": {"symbol": "AAA", "canonical_entity": "E", "timeframe": "1d"},
        "summary": {},
        "structure": {"reversal_points": pts, "segments": [], "envelopes": []},
        "patterns": [],
        "signals": [],
    }
    (run_dir / "datasets" / "AAA_1d.json").write_text(json.dumps(payload), encoding="utf-8")
    out = kl.dataset_payload("run_x", "AAA_1d")
    assert len(out["structure"]["reversal_points"]) == 45  # 修复前：40
