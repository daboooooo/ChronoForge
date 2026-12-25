"""FDAM 卡片警告透出测试：rho 超范围警告应进入 payload 与 HTML。"""

from __future__ import annotations

import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import card_renderer  # noqa: E402
import fdam_attention  # noqa: E402


def test_collect_model_warnings_dedupes_rho_warning() -> None:
    results = {
        "regimes_pri": {
            "Pre-GFC": {
                "模型C 利率平滑": {"rho_warning": "ρ=1.23 超出 [0,1) 合理范围"},
                "模型C 另一模型": {"rho_warning": "ρ=1.23 超出 [0,1) 合理范围"},
            },
            "Pandemic": {"模型C 利率平滑": {"rho_warning": None}},
        },
        "regimes_ext": {
            "Pre-GFC": {"模型C 利率平滑": {"rho_warning": "ρ=0.05 超出 [0,1) 合理范围"}},
        },
    }
    warnings = fdam_attention._collect_model_warnings(results)
    assert warnings == [
        "ρ=1.23 超出 [0,1) 合理范围",
        "ρ=0.05 超出 [0,1) 合理范围",
    ]


def test_card_renderer_surfaces_warnings_in_footer() -> None:
    payload = {
        "last_date": "2026-11-01",
        "warnings": ["ρ=1.23 超出 [0,1) 合理范围，利率平滑模型结果可能不可靠"],
        "pressure": {
            "inflation": {"label": "通胀压力", "value": 0.2, "parts": {}},
            "employment": {"label": "就业压力", "value": -0.1, "parts": {}},
        },
        "sensitivity": [],
        "macro": [],
        "policy": {"verdict": "维持不变", "direction_short": "维持不变"},
        "direction": "维持不变",
    }
    html = card_renderer.build_html(payload, "2026-12-24 12:00")
    assert "ρ=1.23 超出 [0,1) 合理范围" in html
    assert "模型提示" not in html  # 沿用卡片简洁文案，直接展示警告本身
