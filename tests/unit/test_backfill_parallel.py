"""并行 backfill 单元测试（方案 A 阶段 4）。

覆盖 docs/review/2026-12-08-download-performance-analysis.md §5 阶段 4：
- _run_pool_and_collect：并行执行、提交顺序收集、Ctrl+C 中断语义
  （未启动 → CANCELLED 占位保持退出码 1；在途 → 等待完成取真实结果）
- run_backfill：workers>1 并行 wall-time 改善；workers=1 行为与历史版本
  等价（含 KeyboardInterrupt → CANCELLED + 停止后续 dataset）
"""

from __future__ import annotations

import argparse
import json
import time
import types
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from scripts.backfill_datasets import (
    _run_pool_and_collect,
    run_backfill,
)


def _ds(i: int) -> dict:
    return {
        "dataset_id": f"ds_{i}",
        "source_id": "src_a" if i % 2 == 0 else "src_b",
        "entity_id": f"e_{i}",
        "canonical_type": "NUMBER",
        "frequency": "1h",
        "params": {},
    }


def _ok_record(ds: dict, elapsed: float = 0.0) -> dict:
    return {
        "dataset_id": ds["dataset_id"], "source_id": ds["source_id"],
        "status": "SUCCESS", "windows_total": 1, "windows_ok": 1,
        "output_count": 1, "error_count": 0, "elapsed": elapsed,
        "detail": "", "runs": [],
    }


def _args(**overrides: object) -> argparse.Namespace:
    base: dict[str, object] = {
        "sources": None,
        "entities": None,
        "canonical_types": None,
        "intervals": ["1d"],
        "start": "2026-12-01",
        "end": datetime.now(UTC).replace(tzinfo=None).isoformat(timespec="seconds"),
        "window_seconds": 86400,
        "reset_circuit": False,
        "due_only": False,
        "dry_run": False,
        "verbose": False,
        "summary_json": None,
    }
    base.update(overrides)
    return argparse.Namespace(**base)


class TestRunPoolAndCollect:
    def test_parallel_execution_and_submission_order(self) -> None:
        """Given 6 dataset × 0.15s 任务 × 3 workers Then 并行加速且按提交序收集"""
        datasets = [_ds(i) for i in range(1, 7)]

        def run_one(idx: int, ds: dict) -> dict:
            time.sleep(0.15)
            return _ok_record(ds, elapsed=0.15)

        t0 = time.perf_counter()
        records = _run_pool_and_collect(datasets, run_one, max_workers=3)
        elapsed = time.perf_counter() - t0

        assert [r["dataset_id"] for r in records] == [
            d["dataset_id"] for d in datasets
        ]
        assert all(r["status"] == "SUCCESS" for r in records)
        # 串行需 ~0.9s；3 workers 理论 ~0.3s，放宽到 0.6s 容忍调度抖动
        assert elapsed < 0.6, f"并行未生效: elapsed={elapsed:.2f}s"

    def test_worker_exception_propagates(self) -> None:
        """run_one 契约为不抛异常（_run_one 内部已捕获）；若违反契约，
        收集器原样上抛不吞错。"""

        def run_one(idx: int, ds: dict) -> dict:
            if idx == 2:
                raise RuntimeError("boom")
            return _ok_record(ds)

        with pytest.raises(RuntimeError, match="boom"):
            _run_pool_and_collect([_ds(1), _ds(2)], run_one, max_workers=2)

    def test_interrupt_marks_pending_cancelled_keeps_completed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Given as_completed 收集首个结果后主线程收到 Ctrl+C Then 未启动
        dataset 记 CANCELLED（退出码 1 语义），在途/已完成 dataset 取真实结果。

        说明：真实 SIGINT 的投递时机依赖平台（主线程阻塞等待不保证立即
        唤醒），故经包装 as_completed 在首个结果收集后确定性抛出
        KeyboardInterrupt——与真实中断落在同一代码分支。
        """
        import scripts.backfill_datasets as bdf

        datasets = [_ds(i) for i in range(1, 7)]

        def run_one(idx: int, ds: dict) -> dict:
            time.sleep(0.3)
            return _ok_record(ds, elapsed=0.3)

        real_as_completed = bdf.as_completed

        def fake_as_completed(futures: dict) -> object:
            yielded = 0
            for fut in real_as_completed(futures):
                yield fut
                yielded += 1
                if yielded == 1:
                    # 首个结果已收集，此刻模拟 Ctrl+C（仍有排队中的 future）
                    raise KeyboardInterrupt

        monkeypatch.setattr(bdf, "as_completed", fake_as_completed)
        records = _run_pool_and_collect(datasets, run_one, max_workers=2)

        # 6 个 dataset 全部有归属：在途/已完成的取真实结果，排队中的记 CANCELLED
        assert len(records) == 6
        cancelled = [r for r in records if r["status"] == "CANCELLED"]
        succeeded = [r for r in records if r["status"] == "SUCCESS"]
        # 首个结果收集后立即中断：至少 ds_1 完成；排队中至少 1 个被取消
        assert len(succeeded) >= 3
        assert len(cancelled) >= 1
        assert len(succeeded) + len(cancelled) == 6
        for r in cancelled:
            assert "中断" in r["detail"]


@pytest.fixture()
def _patched_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: object,
) -> dict:
    """隔离 run_backfill 的外部依赖：Settings/open_meta/数据集发现。"""
    import scripts.backfill_datasets as bdf

    settings = types.SimpleNamespace(
        backfill_max_workers=1, version="test", data_dir=str(tmp_path)
    )
    monkeypatch.setattr(
        bdf.Settings, "load", classmethod(lambda cls: settings)
    )
    meta = MagicMock()
    monkeypatch.setattr(bdf, "open_meta", lambda *a, **kw: meta)
    datasets = [_ds(i) for i in range(1, 5)]
    monkeypatch.setattr(bdf, "load_backfill_datasets", lambda *a, **kw: datasets)
    return {
        "settings": settings,
        "meta": meta,
        "datasets": datasets,
        "module": bdf,
        "monkeypatch": monkeypatch,
    }


class TestRunBackfill:
    def test_serial_mode_interrupt_stops_remaining(
        self, _patched_env: dict, capsys: pytest.CaptureFixture
    ) -> None:
        """Given workers=1 且首个 dataset 中断 Then 仅处理 1 个且退出码 1。"""
        bdf = _patched_env["module"]
        calls: list[int] = []

        def fake_backfill_one(meta, settings, ds, start, end, window, progress=None):
            calls.append(int(ds["dataset_id"].split("_")[1]))
            raise KeyboardInterrupt

        _patched_env["monkeypatch"].setattr(bdf, "backfill_one", fake_backfill_one)
        rc = run_backfill(_args())

        assert rc == 1  # CANCELLED 计入 failed_records
        assert calls == [1]
        assert _patched_env["meta"].close.called

    def test_parallel_mode_wall_time_improves(
        self, _patched_env: dict, capsys: pytest.CaptureFixture
    ) -> None:
        """Given workers=2 × 4 dataset × 0.25s Then wall < 串行 1.0s。"""
        bdf = _patched_env["module"]
        _patched_env["settings"].backfill_max_workers = 2
        real_sleep = time.sleep

        def fake_backfill_one(meta, settings, ds, start, end, window, progress=None):
            real_sleep(0.25)
            return _ok_record(ds, elapsed=0.25)

        _patched_env["monkeypatch"].setattr(bdf, "backfill_one", fake_backfill_one)
        t0 = time.perf_counter()
        rc = run_backfill(_args())
        elapsed = time.perf_counter() - t0

        assert rc == 0  # 全 SUCCESS
        assert elapsed < 0.9, f"并行未生效: elapsed={elapsed:.2f}s"
        out = capsys.readouterr().out
        assert "并行 worker 数: 2" in out
        # 4 个 dataset 全部执行
        assert out.count("-> SUCCESS") == 4


class TestBackfillExitSemantics:
    """H-1：PARTIAL 计为成功带警告（rc=0），只有硬失败才 rc=1，并写批次摘要。"""

    def _summary(self, path: Path) -> dict:
        return json.loads(path.read_text(encoding="utf-8"))

    def test_partial_only_is_warning_exit_zero(
        self, _patched_env: dict, tmp_path: Path, capsys: pytest.CaptureFixture
    ) -> None:
        bdf = _patched_env["module"]
        summary_path = tmp_path / "last_batch_summary.json"

        def fake_backfill_one(meta, settings, ds, start, end, window, progress=None):
            rec = _ok_record(ds)
            if ds["dataset_id"] == "ds_2":
                rec["status"] = "PARTIAL"
                rec["error_summary"] = "source anomaly: 1 row dropped"
            return rec

        _patched_env["monkeypatch"].setattr(bdf, "backfill_one", fake_backfill_one)
        rc = run_backfill(_args(summary_json=str(summary_path)))

        assert rc == 0
        out = capsys.readouterr().out
        assert "警告明细" in out
        summary = self._summary(summary_path)
        assert summary["status"] == "ok_with_warnings"
        assert summary["exit_code"] == 0
        assert summary["counts"]["warnings"] == 1
        assert summary["counts"]["failed"] == 0
        assert [w["dataset_id"] for w in summary["warnings"]] == ["ds_2"]
        assert summary["failures"] == []
        assert summary["sources"] == ["src_a", "src_b"]

    def test_hard_failure_exit_one_with_error_summary(
        self, _patched_env: dict, tmp_path: Path, capsys: pytest.CaptureFixture
    ) -> None:
        bdf = _patched_env["module"]
        summary_path = tmp_path / "last_batch_summary.json"

        def fake_backfill_one(meta, settings, ds, start, end, window, progress=None):
            rec = _ok_record(ds)
            if ds["dataset_id"] == "ds_3":
                rec["status"] = "FAILED"
                rec["error_summary"] = (
                    "ProviderError: sosovalue: provider error on /etfs/ARKB/history: "
                    "message=ETF ticker not found: ARKB"
                )
            return rec

        _patched_env["monkeypatch"].setattr(bdf, "backfill_one", fake_backfill_one)
        rc = run_backfill(_args(summary_json=str(summary_path)))

        assert rc == 1
        out = capsys.readouterr().out
        assert "ds_3" in out
        assert "ETF ticker not found: ARKB" in out
        summary = self._summary(summary_path)
        assert summary["status"] == "failed"
        assert summary["exit_code"] == 1
        assert summary["counts"]["failed"] == 1
        assert summary["failures"][0]["dataset_id"] == "ds_3"
        assert "ETF ticker not found: ARKB" in summary["failures"][0]["error_summary"]


def test_partial_record_keeps_partial_success_error_summary(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """PARTIAL 记录必须保留 PARTIAL_SUCCESS 窗口的 error_summary 作为警告原因。"""
    import scripts.backfill_datasets as bdf

    class FakeRunner:
        def __init__(self, ctx_factory):  # noqa: ARG002
            pass

        def run_windowed(self, job, window_seconds=None, progress=None):  # noqa: ARG002
            return [
                types.SimpleNamespace(
                    run_id="r1",
                    status="PARTIAL_SUCCESS",
                    output_count=10,
                    error_count=1,
                    error_summary="normalize source anomaly: reasons={'invalid_bar': 1}",
                )
            ]

    class FakeConnector:
        def close(self) -> None:
            pass

    monkeypatch.setattr(bdf, "PipelineRunner", FakeRunner)
    monkeypatch.setattr(bdf, "classify_results", lambda results: "PARTIAL")  # noqa: ARG005
    monkeypatch.setattr(bdf, "build_connector", lambda *a, **kw: FakeConnector())
    settings = types.SimpleNamespace(data_dir=str(tmp_path))
    record = bdf.backfill_one(
        MagicMock(), settings, _ds(1), datetime(2026, 1, 1), datetime(2026, 1, 2),
        86400,
    )
    assert record["status"] == "PARTIAL"
    assert "invalid_bar" in record["error_summary"]
