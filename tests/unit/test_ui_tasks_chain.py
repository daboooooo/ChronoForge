"""ui/server/tasks.py 链路步骤产物新鲜度测试（server 为包，sys.path 注入 ui/）。

背景（2026-12-14 全链路报告缺陷）：UI 链路把步骤产物按「文件存在」而非「本轮
生成」推断，且步骤只记 exit code——流动性日报美东非交易日跳过（exit 0、不写
文件）时整链仍显示 success，产物列表口径失真，用户无法从任务中心看出哪步真的
产出了新报告。本组测试锁定：
- 步骤级记录本轮新鲜产物（mtime ≥ 步骤开始时刻，口径同
  generate_report.py::collect_fresh_artifacts）；
- 步骤无新产物时日志显式标注（liquidity exit 0 = 非交易日跳过）；
- 运行级 artifacts = 各步骤新鲜产物并集，陈旧文件不得混入；
- liquidity exit 3 中止链路的既有语义不回退。
"""

from __future__ import annotations

import asyncio
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ui"))

from server import registry  # noqa: E402
from server import tasks as tasks_mod  # noqa: E402

# 新鲜产物 mtime：运行开始后 5s（fake _exec 即时返回，步骤开始时刻 ≈ started_ts）
FRESH_DELTA_S = 5.0
STALE_DELTA_S = -3600.0


@pytest.fixture()
def task_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """隔离持久化路径与 ROOT（避免测试写真实 var/run/ui_tasks.json）。"""
    monkeypatch.setattr(tasks_mod, "RUN_DIR", tmp_path)
    monkeypatch.setattr(tasks_mod, "TASKS_FILE", tmp_path / "ui_tasks.json")
    monkeypatch.setattr(tasks_mod, "ROOT", tmp_path)
    return tmp_path


class FakeReportModule(ModuleType):
    """generate_report 替身：report_artifacts 返回按 key 预置的路径。"""

    def __init__(self, paths: dict[str, list[Path]]) -> None:
        super().__init__("ui_generate_report_fake")
        self.paths = paths

    def report_artifacts(self, report: str, answers: dict) -> list[Path]:
        return list(self.paths.get(report, []))


def _make_file(path: Path, mtime: float) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("x", encoding="utf-8")
    import os

    os.utime(path, (mtime, mtime))
    return path


def _new_chain_run() -> tasks_mod.TaskRun:
    spec = registry.SPEC_BY_ID["report_chain"]
    return tasks_mod.TaskRun(spec, {})


def _run_runner(
    monkeypatch: pytest.MonkeyPatch,
    run: tasks_mod.TaskRun,
    exit_codes: list[int],
    fake: FakeReportModule,
) -> None:
    """直接驱动 _runner（绕过写锁/子进程），_exec 返回预置退出码序列。"""
    codes = iter(exit_codes)

    async def fake_exec(self, run_, argv, kind, timeout_s):  # noqa: ANN001
        return next(codes)

    monkeypatch.setattr(tasks_mod.TaskManager, "_exec", fake_exec)
    monkeypatch.setattr(tasks_mod, "_load_generate_report", lambda: fake)
    manager = tasks_mod.TaskManager()
    manager._runs[run.id] = run
    asyncio.run(manager._runner(run))


def test_chain_records_fresh_artifacts_per_step(task_env, monkeypatch) -> None:
    """每个步骤记录本轮新生成产物；运行级 artifacts = 并集。"""
    run = _new_chain_run()
    reports = task_env / "reports"
    fresh = run.started_ts + FRESH_DELTA_S
    kline = _make_file(reports / "kline_analysis" / "run_a" / "report.html", fresh)
    fdam_html = _make_file(reports / "fdam" / "FDAM.html", fresh)
    card = _make_file(reports / "fdam" / "fdam_card_20261214.html", fresh)
    fake = FakeReportModule(
        {
            "liquidity": [],
            "kline": [kline],
            "fdam": [fdam_html],
            "fdam_card": [card],
        }
    )
    _run_runner(monkeypatch, run, [0, 0, 0, 0], fake)

    assert [s["key"] for s in run.steps] == ["liquidity", "kline", "fdam", "fdam_card"]
    assert run.steps[0]["artifacts"] == []
    assert run.steps[1]["artifacts"] == [str(kline.relative_to(tasks_mod.ROOT))]
    assert run.steps[3]["artifacts"] == [str(card.relative_to(tasks_mod.ROOT))]
    assert run.state == "success"
    assert run.artifacts == [
        str(kline.relative_to(tasks_mod.ROOT)),
        str(fdam_html.relative_to(tasks_mod.ROOT)),
        str(card.relative_to(tasks_mod.ROOT)),
    ]


def test_chain_liquidity_skip_surfaces_warning(task_env, monkeypatch) -> None:
    """liquidity exit 0 且无新文件（非交易日跳过）：步骤无产物 + 日志显式标注。"""
    run = _new_chain_run()
    reports = task_env / "reports"
    stale = _make_file(
        reports / "daily_liquidity" / "2026-12-10.html",
        run.started_ts + STALE_DELTA_S,
    )
    kline = _make_file(
        reports / "kline_analysis" / "run_a" / "report.html",
        run.started_ts + FRESH_DELTA_S,
    )
    fake = FakeReportModule(
        {
            # 脚本口径：跳过时返回当日（不存在）路径 + 目录内旧文件
            "liquidity": [stale, reports / "daily_liquidity" / "2026-12-13.html"],
            "kline": [kline],
            "fdam": [],
            "fdam_card": [],
        }
    )
    _run_runner(monkeypatch, run, [0, 0, 0, 0], fake)

    assert run.steps[0]["artifacts"] == []  # 陈旧/缺失文件不算本轮产物
    assert run.steps[0]["exit_code"] == 0
    assert run.state == "success"  # 跳过非失败（脚本口径 exit 0）
    assert "非交易日" in "\n".join(run.log_lines)
    assert str(stale.relative_to(tasks_mod.ROOT)) not in run.artifacts


def test_chain_stale_artifact_not_listed(task_env, monkeypatch) -> None:
    """步骤 exit 0 但产物是旧文件（mtime 早于步骤开始）：不得计入运行产物。"""
    run = _new_chain_run()
    stale_card = _make_file(
        task_env / "reports" / "fdam" / "fdam_card_20261213.html",
        run.started_ts + STALE_DELTA_S,
    )
    fake = FakeReportModule(
        {
            "liquidity": [],
            "kline": [],
            "fdam": [],
            "fdam_card": [stale_card],
        }
    )
    _run_runner(monkeypatch, run, [0, 0, 0, 0], fake)

    assert run.steps[3]["artifacts"] == []
    assert run.artifacts == []


def test_collect_artifacts_single_report_freshness(task_env, monkeypatch) -> None:
    """单报告任务：失败/跳过后旧产物不得被当成新报告列出。"""
    reports = task_env / "reports"
    stale = _make_file(
        reports / "kline_analysis" / "run_old" / "report.html",
        datetime.now(UTC).timestamp() + STALE_DELTA_S,
    )
    fake = FakeReportModule({"kline": [stale]})
    monkeypatch.setattr(tasks_mod, "_load_generate_report", lambda: fake)

    spec = registry.SPEC_BY_ID["report_kline"]
    manager = tasks_mod.TaskManager()

    # 第一次运行失败：目录里只有旧产物，不得列出
    run_fail = tasks_mod.TaskRun(spec, {})
    manager._runs[run_fail.id] = run_fail
    run_fail.set_state("failed")
    manager._collect_artifacts(run_fail)
    assert run_fail.artifacts == []

    # 第二次运行期间脚本写出新 run 目录：列出本轮新鲜产物
    run_ok = tasks_mod.TaskRun(spec, {})
    manager._runs[run_ok.id] = run_ok
    fresh = _make_file(
        reports / "kline_analysis" / "run_new" / "report.html",
        run_ok.started_ts + FRESH_DELTA_S,
    )
    fake.paths["kline"].append(fresh)
    manager._collect_artifacts(run_ok)
    assert run_ok.artifacts == [str(fresh.relative_to(tasks_mod.ROOT))]


def test_chain_aborts_on_liquidity_exit3(task_env, monkeypatch) -> None:
    """既有语义回归：liquidity exit 3 中止全链路，后续步骤不执行。"""
    fake = FakeReportModule({})
    run = _new_chain_run()
    _run_runner(monkeypatch, run, [3, 0, 0, 0], fake)

    assert [s["key"] for s in run.steps] == ["liquidity"]
    assert run.state == "failed"
    assert run.exit_code == 3
