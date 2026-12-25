#!/usr/bin/env python3
"""报告链单一入口（13-performance-100x §L3）：TGA 重建 → plots → 日报。

此前 hourly_update.sh 把三个步骤 spawn 为独立 Python 进程（TGA 重建、
plot_*.py ×2、daily_liquidity_report.py），每进程各自付一次解释器/依赖
导入、Settings 加载、meta migrate 与 DuckDB 视图绑定开销。本入口在**单
进程**内依次执行三步并共享同一 DuckDB 连接与 QueryService（entity 分区
清单缓存，L2）——只做同进程合并，TGA 增量算法与报告逻辑零改动。

步骤与 rc 语义（对齐 hourly_update.sh 原收敛前行为）：
- TGA 重建：run_reconstruct(report=False)，rc=1 验收未全过属警告、
  rc>=2 失败；失败不阻断后续步骤。
- plots：plot_btc_etf_flow / plot_rates_2y_effr 各自 run()，单图失败
  仅记警告不阻断。
- 日报：run_report()；rc 0/2/3（generated/skipped/degraded/failed）；
  output_dir 缺省（None）时经 record_manual_report_result 记录 manual
  结果（对齐 daily_liquidity_report.py CLI 语义）。

退出码：报告 rc 优先；报告未跑（--skip-report）时取 TGA rc。
shell 侧：rc==1 → TGA 派生失败（do_daily 降级 partial）。

daily 路径的 TGA 预测（tga_forecast.py）与批次状态文件夹在 plots 与
日报之间，故 shell 分两段调用：`--skip-report`（TGA+plots 段）与
`--only-report`（日报段），两段同享同一入口的进程内合并语义。

用法:
    python scripts/run_report_chain.py --skip-report --batch-log ...
    python scripts/run_report_chain.py --only-report --report-log ...
"""

from __future__ import annotations

# MAX_ROWS 覆盖须在 Settings.load / 任何 chronoforge 导入前生效
# （与 tga_reconstruct.py 同模式：settings.py 导入即绑定 env 值）。
import os
import sys
from pathlib import Path

os.environ.setdefault("CHRONOFORGE_QUERY_MAX_ROWS", "2000000")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import argparse  # noqa: E402
import contextlib  # noqa: E402
import importlib.util  # noqa: E402
import time  # noqa: E402
from datetime import date, datetime, timedelta  # noqa: E402
from typing import Any  # noqa: E402

from chronoforge.config.settings import Settings  # noqa: E402
from chronoforge.report.pipeline import run_report  # noqa: E402
from chronoforge.wiring import open_meta, open_query_service  # noqa: E402


@contextlib.contextmanager
def _redirect_fd(path: Path | None):
    """步骤输出重定向到文件（fd 级，捕获 print/structlog/原生输出）。

    path 为 None 或与当前 fd 同一文件时直通。
    """
    if path is None:
        yield
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(path, "ab", buffering=0)
    try:
        saved = os.dup(1), os.dup(2)
        os.dup2(fh.fileno(), 1)
        os.dup2(fh.fileno(), 2)
        # print/structlog 的流对象也指向重定向 fd
        sys.stdout = open(1, "w", buffering=1)
        sys.stderr = open(2, "w", buffering=1)
        try:
            yield
        finally:
            sys.stdout.flush()
            sys.stderr.flush()
            for fd, s in ((1, sys.stdout), (2, sys.stderr)):
                s.close()
            sys.stdout = sys.__stdout__
            sys.stderr = sys.__stderr__
            os.dup2(saved[0], 1)
            os.dup2(saved[1], 2)
            os.close(saved[0])
            os.close(saved[1])
    finally:
        fh.close()


def _load_script_module(name: str):
    """按路径导入 scripts/ 下的模块（同 tga_reconstruct 的加载模式）。"""
    spec = importlib.util.spec_from_file_location(
        name, str(PROJECT_ROOT / "scripts" / f"{name}.py")
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _run_tga(settings: Settings, meta: Any, service: Any) -> int:
    """TGA Model 0 增量重建（--no-report 语义）；返回 rc（0/1 警告）。"""
    run_reconstruct = _load_script_module("tga_reconstruct").run_reconstruct

    start = (datetime.now() - timedelta(days=90)).date()
    rc, _summary = run_reconstruct(
        settings,
        start,
        None,
        report=False,
        meta=meta,
        service=service,
    )
    if rc == 1:
        print("[chain] TGA 验收未全过（警告，不阻断）")
    elif rc >= 2:
        print(f"[chain] TGA 重建失败（rc={rc}，不阻断后续步骤）")
    return rc


def _run_plots(settings: Settings, meta: Any, service: Any, con: Any) -> None:
    """两张日报图（各自 run()；单图失败仅警告）。"""
    for name in ("plot_btc_etf_flow", "plot_rates_2y_effr"):
        t0 = time.monotonic()
        try:
            module = _load_script_module(name)
            module.run(
                settings=settings, meta=meta, service=service, con=con
            )
            print(
                f"[chain] plot {name} 完成（{time.monotonic() - t0:.1f}s）"
            )
        except BaseException as exc:  # SystemExit 亦不阻断报告步骤
            print(f"[chain] plot {name} 失败：{exc}")


def _run_report_step(
    report_day: date | None,
    output_dir: Path | None,
    settings: Settings,
    meta: Any,
    service: Any,
    con: Any,
) -> int:
    """日报步骤；output_dir 缺省时记录 manual 结果（CLI 同语义）。"""
    record_manual_report_result = _load_script_module(
        "daily_liquidity_report"
    ).record_manual_report_result

    result = run_report(
        report_day, output_dir, service=service, con=con, meta=meta
    )
    # rc 映射对齐 daily_liquidity_report.py CLI：generated/skipped→0，
    # degraded→2（异常→3 由调用方 except 分支处理）
    exit_code = (
        0 if result.status in ("generated", "skipped") else 2
    )
    if output_dir is None:
        try:
            record_manual_report_result(result.report_date, exit_code)
        except Exception as exc:  # 记录失败不改变报告 rc
            print(f"[chain] manual 报告结果记录失败：{exc}")
    print(
        f"[chain] 日报 rc={exit_code}（{result.status}"
        + (f", {result.html_path}" if result.html_path else "")
        + "）"
    )
    return exit_code


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=str, default=None,
                        help="报告日 YYYY-MM-DD（缺省美东当日）")
    parser.add_argument("--output-dir", type=str, default=None,
                        help="日报输出目录（缺省 → CLI 同语义 + 记录 manual 结果）")
    parser.add_argument("--batch-log", type=str, default=None,
                        help="TGA/plots 步骤输出追加重定向文件")
    parser.add_argument("--report-log", type=str, default=None,
                        help="日报步骤输出追加重定向文件")
    parser.add_argument("--skip-report", action="store_true",
                        help="只跑 TGA + plots（daily/round 批次段）")
    parser.add_argument("--only-report", action="store_true",
                        help="只跑日报步骤（daily 的 forecast/状态夹在中间）")
    args = parser.parse_args()

    # chronoforge 导入已在模块头完成（Settings 尚未 load，env 已就位）
    settings = Settings.load()
    meta = open_meta(settings)
    service, con = open_query_service(settings, meta)

    tga_rc = 0
    try:
        if not args.only_report:
            with _redirect_fd(
                Path(args.batch_log) if args.batch_log else None
            ):
                print(f"[chain] 报告链启动 {datetime.now().isoformat(timespec='seconds')}")
                try:
                    tga_rc = _run_tga(settings, meta, service)
                except Exception as exc:
                    tga_rc = 2
                    print(f"[chain] TGA 重建异常：{exc}")
                _run_plots(settings, meta, service, con)
            print(f"[chain] TGA rc={tga_rc}，进入日报步骤")

        if args.skip_report:
            return max(tga_rc, 0)

        with _redirect_fd(
            Path(args.report_log) if args.report_log else None
        ):
            report_day = (
                date.fromisoformat(args.date) if args.date else None
            )
            out_dir = Path(args.output_dir) if args.output_dir else None
            try:
                report_rc = _run_report_step(
                    report_day, out_dir, settings, meta, service, con
                )
            except Exception as exc:
                report_rc = 3
                print(f"[chain] 日报步骤异常：{exc}")
        return report_rc if report_rc >= tga_rc else tga_rc
    finally:
        con.close()
        meta.close()


if __name__ == "__main__":
    raise SystemExit(main())
