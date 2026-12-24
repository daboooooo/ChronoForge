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
        "import pathlib\n"
        f"pathlib.Path({str(tga_marker)!r}).write_text('called', encoding='utf-8')\n"
        "raise SystemExit(0)\n",
    )

    return {
        "project": project,
        "uv": uv,
        "report_marker": marker,
        "tga_marker": tga_marker,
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
    assert sandbox["report_marker"].exists()
    assert sandbox["tga_marker"].exists()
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
