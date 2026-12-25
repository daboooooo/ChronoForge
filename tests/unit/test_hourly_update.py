"""hourly_update.sh 批次语义集成测试（H-1 / H-2）。

在临时目录拷贝脚本并注入假 backfill/report/tga 脚本（UV_BIN 指向
python3 包装器），不触碰真实 data/meta/var 产物。
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "hourly_update.sh"


def _write(path: Path, content: str, executable: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    if executable:
        path.chmod(0o755)


def _setup_sandbox(tmp_path: Path) -> dict[str, Path]:
    project = tmp_path / "proj"
    scripts = project / "scripts"
    scripts.mkdir(parents=True)
    shutil.copyfile(SCRIPT, scripts / "hourly_update.sh")

    uv = tmp_path / "fake-uv"
    _write(
        uv,
        "#!/bin/sh\n"
        "[ \"$1\" = \"run\" ] && shift\n"
        "[ \"$1\" = \"python\" ] && shift\n"
        "exec python3 \"$@\"\n",
        executable=True,
    )

    _write(
        scripts / "backfill_datasets.py",
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "out = Path(args[args.index('--summary-json') + 1])\n"
        "status = os.environ['FAKE_STATUS']\n"
        "rc = int(os.environ['FAKE_RC'])\n"
        "failed = status == 'failed'\n"
        "summary = {\n"
        "  'schema_version': '1.0',\n"
        "  'status': status,\n"
        "  'exit_code': rc,\n"
        "  'sources': ['fred_daily', 'treasury_fiscal'],\n"
        "  'counts': {\n"
        "    'total': 2, 'ok': 1, 'covered': 0,\n"
        "    'warnings': 0 if failed else 1,\n"
        "    'failed': 1 if failed else 0, 'skipped': 0,\n"
        "  },\n"
        "  'warnings': [] if failed else [{'dataset_id': 'ds_partial', 'status': 'PARTIAL'}],\n"
        "  'failures': ([{ 'dataset_id': 'sosovalue_etf_us_btc_ARKB_net_inflow',\n"
        "                 'status': 'FAILED',\n"
        "                 'error_summary': 'ProviderError: ... ETF ticker not found: ARKB'}]\n"
        "               if failed else []),\n"
        "}\n"
        "out.parent.mkdir(parents=True, exist_ok=True)\n"
        "out.write_text(json.dumps(summary), encoding='utf-8')\n"
        "print('fake backfill', status, flush=True)\n"
        "raise SystemExit(rc)\n",
    )

    marker = tmp_path / "report_called"
    _write(
        scripts / "daily_liquidity_report.py",
        "import os, pathlib\n"
        f"pathlib.Path({str(marker)!r}).write_text('called', encoding='utf-8')\n"
        "raise SystemExit(int(os.environ.get('FAKE_REPORT_RC', '0')))\n",
    )

    tga_marker = tmp_path / "tga_called"
    _write(
        scripts / "tga_reconstruct.py",
        "import os, pathlib\n"
        f"pathlib.Path({str(tga_marker)!r}).write_text('called', encoding='utf-8')\n"
        "raise SystemExit(int(os.environ.get('FAKE_TGA_RC', '0')))\n",
    )

    plot_marker = tmp_path / "plot_called"
    _write(
        scripts / "plot_fake.py",
        "import os, pathlib\n"
        f"pathlib.Path({str(plot_marker)!r}).write_text('called', encoding='utf-8')\n"
        "raise SystemExit(int(os.environ.get('FAKE_PLOT_RC', '0')))\n",
    )

    forecast_marker = tmp_path / "forecast_called"
    _write(
        scripts / "tga_forecast.py",
        "import os, pathlib\n"
        f"pathlib.Path({str(forecast_marker)!r}).write_text('called', encoding='utf-8')\n"
        "raise SystemExit(int(os.environ.get('FAKE_FORECAST_RC', '0')))\n",
    )

    # 报告链桩（L3 收敛后 shell 只调本入口）：按真实链的 rc 契约转发
    # 到上述假脚本——batch 段跑 tga+plot（图表失败仅警告），report 段
    # 跑 daily_liquidity_report；--skip-report/--only-report 分段语义。
    _write(
        scripts / "run_report_chain.py",
        "import subprocess, sys\n"
        "from pathlib import Path\n"
        "scripts = Path(__file__).resolve().parent\n"
        "argv = sys.argv[1:]\n"
        "def _run(name):\n"
        "    return subprocess.call([sys.executable, str(scripts / name)])\n"
        "rc = 0\n"
        "if '--only-report' not in argv:\n"
        "    rc = _run('tga_reconstruct.py')\n"
        "    _run('plot_fake.py')\n"
        "if '--skip-report' not in argv:\n"
        "    rc = _run('daily_liquidity_report.py')\n"
        "raise SystemExit(rc)\n",
    )

    return {
        "project": project,
        "uv": uv,
        "report_marker": marker,
        "tga_marker": tga_marker,
        "plot_marker": plot_marker,
        "forecast_marker": forecast_marker,
    }


def _run_command(
    sandbox: dict[str, Path], command: str, **env: str
) -> subprocess.CompletedProcess[str]:
    full_env = os.environ.copy()
    full_env.update(
        {
            "UV_BIN": str(sandbox["uv"]),
            "WINDOW_SECONDS": "21600",
            "BATCH_TIMEOUT_SECONDS": "30",
            "LOCK_WAIT_SECONDS": "5",
        }
    )
    full_env.update(env)
    return subprocess.run(
        ["bash", str(sandbox["project"] / "scripts" / "hourly_update.sh"), command],
        cwd=sandbox["project"],
        env=full_env,
        capture_output=True,
        text=True,
        errors="replace",
        timeout=60,
    )


def _batch_status(sandbox: dict[str, Path]) -> dict:
    path = sandbox["project"] / "var" / "run" / "daily_update.json"
    return json.loads(path.read_text(encoding="utf-8"))


def test_run_partial_only_is_ok_with_warnings_and_runs_everything(tmp_path: Path) -> None:
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(sandbox, "run", FAKE_RC="0", FAKE_STATUS="ok_with_warnings")

    assert proc.returncode == 0, proc.stdout + proc.stderr
    status = _batch_status(sandbox)
    assert status["status"] == "ok_with_warnings"
    assert status["exit_code"] == 0
    assert status["warnings"][0]["dataset_id"] == "ds_partial"
    assert status["failures"] == []
    assert status["report"]["exit_code"] == 0
    assert status["sources"] == "fred_daily,treasury_fiscal"
    assert sandbox["report_marker"].exists()
    assert sandbox["tga_marker"].exists()
    assert sandbox["forecast_marker"].exists()
    run_log = sandbox["project"] / "var" / "log" / "run_batch.log"
    assert run_log.exists()
    assert "fake backfill ok_with_warnings" in run_log.read_text(encoding="utf-8")


def test_run_hard_failure_writes_failed_summary_and_skips_report(tmp_path: Path) -> None:
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(sandbox, "run", FAKE_RC="1", FAKE_STATUS="failed")

    assert proc.returncode == 1
    status = _batch_status(sandbox)
    assert status["status"] == "failed"
    assert status["exit_code"] == 1
    failure = status["failures"][0]
    assert failure["dataset_id"] == "sosovalue_etf_us_btc_ARKB_net_inflow"
    assert "ETF ticker not found: ARKB" in failure["error_summary"]
    assert not sandbox["report_marker"].exists()
    assert not sandbox["tga_marker"].exists()
    assert status["report"]["status"] == "not_run"


def test_daily_partial_only_runs_report_and_records_report_result(tmp_path: Path) -> None:
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(
        sandbox, "daily", FAKE_RC="0", FAKE_STATUS="ok_with_warnings", FAKE_REPORT_RC="2"
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    status = _batch_status(sandbox)
    assert status["batch"] == "daily"
    assert status["status"] == "ok_with_warnings"
    assert status["report"]["exit_code"] == 2
    assert sandbox["report_marker"].exists()
    assert sandbox["tga_marker"].exists()


def test_daily_hard_failure_marks_failed_and_still_records_report(tmp_path: Path) -> None:
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(sandbox, "daily", FAKE_RC="1", FAKE_STATUS="failed")

    assert proc.returncode == 1
    status = _batch_status(sandbox)
    assert status["batch"] == "daily"
    assert status["status"] == "failed"
    assert status["failures"][0]["dataset_id"] == "sosovalue_etf_us_btc_ARKB_net_inflow"
    assert not sandbox["tga_marker"].exists()
    assert sandbox["report_marker"].exists()
    assert status["report"]["exit_code"] == 0


def test_run_plot_failure_does_not_fail_batch_or_block_report(tmp_path: Path) -> None:
    """辅助图表失败只记警告；数据成功时仍应为 ok/ok_with_warnings 并生成日报。"""
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(
        sandbox, "run", FAKE_RC="0", FAKE_STATUS="ok_with_warnings", FAKE_PLOT_RC="1"
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    status = _batch_status(sandbox)
    assert status["status"] == "ok_with_warnings"
    assert status["exit_code"] == 0
    assert sandbox["tga_marker"].exists()
    assert sandbox["plot_marker"].exists()
    assert sandbox["report_marker"].exists()
    assert status["report"]["exit_code"] == 0


def test_run_tga_forecast_failure_does_not_fail_batch(tmp_path: Path) -> None:
    """TGA 基准预测失败只记日志，不影响数据批次与日报。"""
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(
        sandbox, "run", FAKE_RC="0", FAKE_STATUS="ok", FAKE_FORECAST_RC="1"
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    status = _batch_status(sandbox)
    assert status["status"] == "ok"
    assert status["exit_code"] == 0
    assert sandbox["forecast_marker"].exists()
    assert sandbox["report_marker"].exists()


def test_run_tga_acceptance_rc1_is_warning_not_failure(tmp_path: Path) -> None:
    """TGA 验收门禁 rc=1（历史异常项）不应把数据批次判失败。"""
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(
        sandbox, "run", FAKE_RC="0", FAKE_STATUS="ok", FAKE_TGA_RC="1"
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    status = _batch_status(sandbox)
    assert status["status"] == "ok"
    assert status["exit_code"] == 0
    assert sandbox["report_marker"].exists()


def test_daily_tga_acceptance_rc1_does_not_downgrade_batch(tmp_path: Path) -> None:
    sandbox = _setup_sandbox(tmp_path)
    proc = _run_command(
        sandbox, "daily", FAKE_RC="0", FAKE_STATUS="ok", FAKE_TGA_RC="1"
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    status = _batch_status(sandbox)
    assert status["status"] == "ok"
    assert status["exit_code"] == 0
