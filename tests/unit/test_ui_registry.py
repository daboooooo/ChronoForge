"""UI 白名单任务 argv 组装回归测试（ui/server/registry.py）。

背景：data_run 曾因缺少静态子命令实际执行 `hourly_update.sh`（无 run）落入
loop 模式而失败——本测试锁定全部任务的 argv 模板，防止静态参数再次遗漏。

registry.py 仅依赖标准库，按路径加载（scripts/ 与 ui/ 均非包，沿用
generate_report.py 的 loader 先例），不引入 fastapi 依赖，dev 环境即可运行。
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
REGISTRY_PATH = ROOT / "ui" / "server" / "registry.py"


def _load_registry():
    spec = importlib.util.spec_from_file_location("ui_registry_under_test", REGISTRY_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


reg = _load_registry()


def _argv(task_id: str, params: dict[str, str] | None = None, chain_key: str | None = None):
    spec = reg.SPEC_BY_ID[task_id]
    cleaned = reg.validate_params(spec, params or {})
    return reg.build_argv(spec, cleaned, chain_key=chain_key)


def test_all_specs_registered():
    expected = {
        "report_chain", "report_liquidity", "report_kline", "report_fdam",
        "report_fdam_card", "data_due", "data_backfill", "data_daily",
        "data_run", "viz_refresh", "dataset_stats",
    }
    assert set(reg.SPEC_BY_ID) == expected


@pytest.mark.parametrize(
    ("task_id", "params", "chain_key", "expected"),
    [
        # 报告生成：无静态参数，参数化转发
        ("report_liquidity", {"date": "2026-12-10"}, None, ["--date", "2026-12-10"]),
        ("report_liquidity", {}, None, []),
        (
            "report_kline", {"symbols": "BTCUSDT ETHUSDT", "limit": "5", "replay": "1"}, None,
            ["--symbol", "BTCUSDT", "--symbol", "ETHUSDT", "--limit", "5", "--replay"],
        ),
        ("report_fdam", {}, None, []),
        ("report_fdam_card", {}, None, []),
        # 链路步骤路由：liquidity 只取 date，kline 只取 symbols/limit/source/replay
        (
            "report_chain", {"date": "2026-12-10", "limit": "5"}, "liquidity",
            ["--date", "2026-12-10"],
        ),
        ("report_chain", {"date": "2026-12-10", "limit": "5"}, "kline", ["--limit", "5"]),
        # 数据刷新：静态参数必须显式携带（回归核心）
        (
            "data_due", {}, None,
            ["--due-only", "--window-seconds", "21600"],
        ),
        ("data_backfill", {"entities": "BTCUSDT", "sources": "ccxt"}, None,
         ["--entities", "BTCUSDT", "--sources", "ccxt"]),
        ("data_backfill", {}, None, []),
        ("data_daily", {}, None, ["daily"]),
        ("data_run", {}, None, ["run"]),
        ("viz_refresh", {}, None, []),
        # 维护：--out 缺失则不留档（只打印终端）
        ("dataset_stats", {}, None, ["--out", "var/run/dataset_stats_ui.txt"]),
    ],
)
def test_argv_templates(task_id, params, chain_key, expected):
    assert _argv(task_id, params, chain_key) == expected


@pytest.mark.parametrize("task_id", ["data_due", "data_daily", "data_run", "dataset_stats"])
def test_static_args_survive_param_passing(task_id):
    """带用户参数时静态参数仍必须存在（防 build_argv 重构回退）。"""
    spec = reg.SPEC_BY_ID[task_id]
    cleaned = reg.validate_params(spec, {})
    argv = reg.build_argv(spec, cleaned)
    assert argv[: len(spec.base_args)] == list(spec.base_args)
