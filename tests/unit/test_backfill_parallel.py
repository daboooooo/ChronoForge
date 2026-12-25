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
import sys
import time
import types
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# scripts/ 不是已安装包（pyproject 仅打包 src/chronoforge），引导项目根入 path
# （同 test_due_selection.py——子集运行时不依赖其他测试文件的注入顺序）
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from scripts.backfill_datasets import (  # noqa: E402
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
        "no_ccxt_health_check": True,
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

    def test_health_gate_integrated_in_run_backfill(
        self, _patched_env: dict, monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path, capsys: pytest.CaptureFixture,
    ) -> None:
        """D13 L5 集成：run_backfill 内预检不可达 exchange → 该 exchange
        的 ccxt dataset 不发请求（记 CANCELLED 占位并入批次摘要）。"""
        import scripts.backfill_datasets as bdf

        from chronoforge.connectors.base import HealthStatus

        ccxt_datasets = [
            {
                "dataset_id": "CCXT:BTCUSDT:SPOT:OHLCV:1d",
                "source_id": "ccxt", "entity_id": "BTCUSDT",
                "canonical_type": "OHLCV", "frequency": "1d",
                "params": {"symbol": "BTC/USDT", "interval": "1d",
                           "exchange": "binance", "market_type": "spot"},
            },
            {
                "dataset_id": "CCXT:ETHUSDT:SPOT:OHLCV:1d",
                "source_id": "ccxt", "entity_id": "ETHUSDT",
                "canonical_type": "OHLCV", "frequency": "1d",
                "params": {"symbol": "ETH/USDT", "interval": "1d",
                           "exchange": "okx", "market_type": "spot"},
            },
        ]
        monkeypatch.setattr(bdf, "load_backfill_datasets", lambda *a, **kw: ccxt_datasets)

        class FakeConnector:
            def __init__(self, settings=None, exchange: str = ""):
                self.exchange = exchange

            def health(self):
                if self.exchange == "okx":
                    return HealthStatus(ok=False, latency_ms=30000)
                return HealthStatus(ok=True, latency_ms=120)

            def close(self) -> None:
                pass

        monkeypatch.setattr(
            "chronoforge.connectors.ccxt_bridge.CcxtBridgeConnector", FakeConnector
        )
        executed: list[str] = []

        def fake_backfill_one(meta, settings, ds, start, end, window, progress=None):
            executed.append(ds["dataset_id"])
            return _ok_record(ds)

        monkeypatch.setattr(bdf, "backfill_one", fake_backfill_one)
        summary_path = tmp_path / "last_batch_summary.json"
        rc = run_backfill(_args(
            no_ccxt_health_check=False, summary_json=str(summary_path)
        ))

        # CANCELLED 占位计入 failed_records → rc=1（与中断同语义：
        # 存在未完成的 dataset 即非全绿，下轮 loop 重试）
        assert rc == 1
        assert executed == ["CCXT:BTCUSDT:SPOT:OHLCV:1d"]
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        assert summary["counts"]["total"] == 2
        assert summary["counts"]["ok"] == 1
        assert summary["counts"]["failed"] == 1
        assert summary["failures"][0]["dataset_id"] == "CCXT:ETHUSDT:SPOT:OHLCV:1d"
        assert "health" in summary["failures"][0]["error_summary"]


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


class TestCcxtHealthGate:
    """D13 L5：ccxt 源级 health 预检（不可达 exchange 整源跳过）。"""

    @staticmethod
    def _ccxt_ds(symbol: str, exchange: str) -> dict:
        return {
            "dataset_id": f"CCXT:{symbol}:{exchange.upper()}:SPOT:OHLCV:1d",
            "source_id": "ccxt",
            "entity_id": symbol,
            "canonical_type": "OHLCV",
            "frequency": "1d",
            "params": {
                "symbol": f"{symbol}", "interval": "1d",
                "exchange": exchange, "market_type": "spot",
            },
        }

    def test_healthy_exchange_all_pass(
        self, _patched_env: dict, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Given 全部 exchange health OK Then 无跳过（0 占位）。"""
        import scripts.backfill_datasets as bdf

        from chronoforge.connectors.base import HealthStatus

        class FakeConnector:
            def __init__(self, settings=None, exchange: str = ""):
                self.exchange = exchange

            def health(self):
                return HealthStatus(ok=True, latency_ms=5)

            def close(self) -> None:
                pass

        monkeypatch.setattr(
            "chronoforge.connectors.ccxt_bridge.CcxtBridgeConnector", FakeConnector
        )
        datasets = [
            self._ccxt_ds("BTCUSDT", "binance"),
            self._ccxt_ds("ETHUSDT", "okx"),
        ]
        failed, passed = bdf._ccxt_health_gate(
            datasets, _patched_env["settings"], _args(no_ccxt_health_check=False)
        )
        assert failed == []
        assert len(passed) == 2

    def test_dead_exchange_skips_its_datasets(
        self, _patched_env: dict, monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture,
    ) -> None:
        """Given okx 不可达 Then okx 的 dataset 记 CANCELLED 占位、
        binance 的照常通过。"""
        import scripts.backfill_datasets as bdf

        from chronoforge.connectors.base import HealthStatus

        class FakeConnector:
            def __init__(self, settings=None, exchange: str = ""):
                self.exchange = exchange

            def health(self):
                if self.exchange == "okx":
                    return HealthStatus(ok=False, latency_ms=30000, detail="NetworkError: timeout")
                return HealthStatus(ok=True, latency_ms=5)

            def close(self) -> None:
                pass

        monkeypatch.setattr(
            "chronoforge.connectors.ccxt_bridge.CcxtBridgeConnector", FakeConnector
        )
        datasets = [
            self._ccxt_ds("BTCUSDT", "binance"),
            self._ccxt_ds("ETHUSDT", "okx"),
            self._ccxt_ds("SOLUSDT", "okx"),
        ]
        failed, passed = bdf._ccxt_health_gate(
            datasets, _patched_env["settings"], _args(no_ccxt_health_check=False)
        )
        assert len(failed) == 2
        assert {r["dataset_id"] for r in failed} == {
            datasets[1]["dataset_id"], datasets[2]["dataset_id"],
        }
        assert all(r["status"] == "CANCELLED" for r in failed)
        assert len(passed) == 1
        assert passed[0]["dataset_id"] == datasets[0]["dataset_id"]
        out = capsys.readouterr().out
        assert "okx" in out

    def test_no_ccxt_datasets_noop(self, _patched_env: dict) -> None:
        """无 ccxt 源 → 不做任何探活直接返回。"""
        import scripts.backfill_datasets as bdf

        failed, passed = bdf._ccxt_health_gate(
            [_ds(1), _ds(2)], _patched_env["settings"], _args(no_ccxt_health_check=False)
        )
        assert failed == []
        assert len(passed) == 2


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
