"""指标层：准备金预测 h=1 的显式选择。"""

from __future__ import annotations

from chronoforge.report.metrics import compute_metrics


def test_reserve_forecast_picks_h1_explicitly() -> None:
    payload = {
        "reserve_forecast": {
            "run_date": "2026-11-04",
            "origin_date": "2026-11-04",
            "model_version": "reserve-structural-0.1.2",
            "forecast": [
                # 顺序故意把 h=2 放在前面：不得依赖列表首项
                {"t": "2026-11-18", "h": 2, "v": 3_000_000, "lo": 2_900_000,
                 "hi": 3_100_000},
                {"t": "2026-11-11", "h": 1, "v": 3_100_000, "lo": 3_000_000,
                 "hi": 3_200_000},
            ],
        }
    }
    out = compute_metrics(payload)["reserve_forecast"]
    assert out["h1"]["target_date"] == "2026-11-11"
    assert out["h1"]["predicted_t"] == 3.1
    assert out["h1"]["lower_t"] == 3.0
    assert out["h1"]["upper_t"] == 3.2


def test_reserve_forecast_without_h_field_falls_back_to_first() -> None:
    payload = {
        "reserve_forecast": {
            "forecast": [{"t": "2026-11-11", "v": 3_100_000, "lo": None, "hi": None}],
        }
    }
    out = compute_metrics(payload)["reserve_forecast"]
    assert out["h1"]["target_date"] == "2026-11-11"
    assert out["h1"]["lower_t"] is None
