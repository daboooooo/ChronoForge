#!/usr/bin/env python3
"""批量回填注册表中已注册 dataset 的历史数据（backfill-only）。

从注册表自动发现符合过滤条件的已注册 dataset（全部 canonical 类型：
OHLCV/FLOW/NUMBER 等），逐个执行 pipeline backfill，并对执行结果进行
分类统计与报告。注册职责由 register_symbols.py / register_sosovalue_etfs.py
承担。

用法:
    # 回填注册表中全部已注册 dataset（自动发现所有类型，建议先 --dry-run 预览）
    python scripts/backfill_datasets.py

    # 指定回填时间范围
    python scripts/backfill_datasets.py --start 2022-01-01 --end 2026-09-22

    # 只回填指定数据源 / 实体（entity_id）
    python scripts/backfill_datasets.py --sources binance_spot ccxt
    python scripts/backfill_datasets.py --entities BTCUSDT ETHUSDT

    # 只回填指定 canonical 类型（默认全部）
    python scripts/backfill_datasets.py --canonical-types OHLCV
    python scripts/backfill_datasets.py --canonical-types FLOW NUMBER

    # 只回填指定 K 线周期（仅作用于 params 含 interval 的 K 线类 dataset）
    python scripts/backfill_datasets.py --intervals 1d

    # 回填前重置熔断器（连续失败触发 dataset 熔断 CANCELLED 后恢复用）
    python scripts/backfill_datasets.py --reset-circuit

    # 到期增量：仅更新到达更新周期的 dataset（hourly_update.sh 每轮轮询使用）
    python scripts/backfill_datasets.py --due-only

    # 预览不执行
    python scripts/backfill_datasets.py --dry-run

输出:
    默认单行实时进度（\\r 原地刷新：dataset 进度 / 窗口进度 / 百分比 /
    已用 / 预估剩余）；pipeline JSON 日志默认 WARNING+ 走 stderr，
    --verbose 恢复 INFO 全量日志。Ctrl+C 中断安全（当前窗口记
    CANCELLED，已完成数据已落盘，重跑自动续传）。

到期增量（--due-only）:
    - 更新周期取 dataset_registry.frequency（1h/4h/1d/1W/1M/1Q/1Y 简写，
      统一由 quality.continuity.parse_frequency_seconds 解析）；
    - 更新时间取 checkpoints.last_success_time（仅 SUCCESS/PARTIAL 更新）；
    - 日频及以上 dataset 的下次到期时刻统一对齐到每日更新批次
      config.update_schedule.DAILY_UPDATE_TIME_UTC（北京时间 15:40 =
      07:40 UTC），不再按数据源/数据集分散；批次之后紧跟报告触发，
      避免"定时时刻与实际发布时刻错配"；
    - 小时级（1h/4h 等）按以 UTC 00:00 为原点的周期网格对齐（1h 每小时
      整点、4h 每 4 小时：00/04/08/12/16/20 时），与整点调度同拍；
    - 到期 = 从未成功（补历史）或 frequency 未知/tick（每轮到期，fail-open）
      或 now ≥ 下次到期时刻；失败/熔断 dataset 因 last_success 不推进
      而保持到期，熔断冷却期内仍由 runner 快速 CANCELLED，不打源。
    - 报告同时列出【已更新】与【未更新（未到期，含下次到期时刻）】两段，
      而非只提示哪些更新了。

依赖:
    - 多数数据源连接器为公开接口；SoSoValue 需 .env 中配置
      SOSOVALUE_API_KEY（仅可回看最近 30 天，更早窗口自动钳制为空产出）
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from chronoforge.config.settings import Settings
from chronoforge.config.update_schedule import DAILY_UPDATE_TIME_UTC
from chronoforge.logging import setup_logging
from chronoforge.pipeline.runner import PipelineRunner, RunContext
from chronoforge.pipeline.windows import AcquisitionJob
from chronoforge.quality.continuity import parse_frequency_seconds
from chronoforge.registry.service import list_datasets
from chronoforge.wiring import build_connector, open_meta

DEFAULT_START = datetime(2021, 1, 1)
DEFAULT_INTERVALS = ["1h", "4h", "1d"]

_OK_STATUSES = ("SUCCESS", "PARTIAL_SUCCESS")
# PARTIAL = 成功带警告（部分窗口失败但已保留数据，不阻断后续步骤）
_WARN_STATUSES = ("PARTIAL",)
# 硬失败：阻止 TGA/图表/日报等后续步骤并以非 0 退出
_FAIL_STATUSES = ("FAILED", "CANCELLED", "ERROR")
_DAY_SECONDS = 86400


def _default_end() -> datetime:
    """默认回填终点：当前 UTC 时间（裸 datetime，与 pipeline 时间戳语义一致）。"""
    return datetime.now(UTC).replace(tzinfo=None)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="批量回填注册表中已注册 dataset 的历史数据（自动发现全部类型）"
    )
    parser.add_argument(
        "--sources", type=str, nargs="+", default=None,
        help="只处理指定数据源（如 binance_spot ccxt sosovalue；默认全部）",
    )
    parser.add_argument(
        "--entities", type=str, nargs="+", default=None,
        help="只处理指定实体（entity_id，如 BTCUSDT / etf_us_btc_IBIT_net_inflow；默认全部）",
    )
    parser.add_argument(
        "--canonical-types", type=str, nargs="+", default=None,
        help="只处理指定 canonical 类型（如 OHLCV FLOW NUMBER；默认全部已注册类型）",
    )
    parser.add_argument(
        "--intervals", type=str, nargs="+", default=DEFAULT_INTERVALS,
        help=(
            "只处理指定 K 线周期（仅作用于 params 含 interval 的 dataset，"
            f"默认 {'/'.join(DEFAULT_INTERVALS)}）"
        ),
    )
    parser.add_argument(
        "--start", type=str,
        help=f"回填起始时间（ISO 格式，默认 {DEFAULT_START.strftime('%Y-%m-%d')}）",
    )
    parser.add_argument(
        "--end", type=str,
        help="回填结束时间（ISO 格式，默认当前 UTC 时间）",
    )
    parser.add_argument(
        "--window-seconds", type=int, default=86400,
        help="分窗口大小（秒，默认 86400 = 24h）",
    )
    parser.add_argument(
        "--reset-circuit", action="store_true",
        help="回填前重置每个 dataset 的熔断器（恢复 CANCELLED 状态）",
    )
    parser.add_argument(
        "--due-only", action="store_true",
        help=(
            "到期增量：仅更新到达更新周期的 dataset（周期取 frequency，"
            "更新时间取 checkpoints.last_success_time，日频及以上对齐"
            "每日统一批次时刻 config.update_schedule；从未成功/周期未知"
            "的 dataset 仍到期）"
        ),
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="仅列出将回填的 dataset，不执行",
    )
    parser.add_argument(
        "--verbose", action="store_true",
        help="启用 INFO 级 pipeline 日志并输出每个窗口的 run 详情（默认 WARNING）",
    )
    parser.add_argument(
        "--summary-json", type=str, default=None,
        help="批次摘要 JSON 输出路径（计数 + 警告 + 失败明细；无论成败均写入）",
    )
    parser.add_argument(
        "--no-ccxt-health-check", action="store_true",
        help=(
            "跳过 ccxt 源级 health 预检（默认对本轮涉及的每个 ccxt exchange "
            "各做一次 load_markets 探活；不可达则该 exchange 的全部 dataset "
            "本轮整源跳过，避免逐 dataset 各烧一遍超时+退避——"
            "D13 L5，12-08 §4 配套快赢）"
        ),
    )
    return parser.parse_args()


def _ccxt_health_gate(
    datasets: list[dict[str, Any]],
    settings: Any,
    args: argparse.Namespace,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """ccxt 源级 health 预检（D13 L5，12-08 §4 配套快赢）。

    对本轮涉及的每个 ccxt exchange 各做一次 load_markets 探活；不可达的
    exchange 其全部 dataset 本轮整源跳过（记 health 失败占位），避免逐
    dataset 各烧一遍 30s 超时 + 指数退避。跳过 = 本轮不更新，下轮 loop
    重试 + 既有 dataset 熔断语义不变。--no-ccxt-health-check 关闭。

    探活失败即跳过（无重试）：fetch 路径本身有 retry_max 退避，预检再
    重试只会把同一份超时成本翻倍；单 exchange 一次 load_markets 最坏
    ~30s（timeout 契约），远小于 200 dataset 各自超时的总量。

    Returns:
        (health 失败占位记录, 通过的 datasets)。
    """
    if args.no_ccxt_health_check:
        return [], datasets
    exchanges = sorted({
        str(ds["params"].get("exchange") or "binance")
        for ds in datasets if ds["source_id"] == "ccxt"
    })
    if not exchanges:
        return [], datasets

    from chronoforge.connectors.ccxt_bridge import CcxtBridgeConnector

    dead: set[str] = set()
    for ex in exchanges:
        connector = CcxtBridgeConnector(settings=settings, exchange=ex)
        try:
            status = connector.health()
        finally:
            connector.close()
        if not status.ok:
            dead.add(ex)
            print(
                f"  [health] ccxt/{ex} 不可达（{status.detail or 'unknown'}），"
                "整源跳过本轮"
            )
    if not dead:
        print(f"  [health] ccxt 预检通过: {', '.join(exchanges)}")
        return [], datasets

    failed_records: list[dict[str, Any]] = []
    passed: list[dict[str, Any]] = []
    for ds in datasets:
        if (
            ds["source_id"] == "ccxt"
            and str(ds["params"].get("exchange") or "binance") in dead
        ):
            ex = str(ds["params"].get("exchange") or "binance")
            failed_records.append({
                "dataset_id": ds["dataset_id"], "source_id": ds["source_id"],
                "status": "CANCELLED", "windows_total": 0, "windows_ok": 0,
                "output_count": 0, "error_count": 0, "elapsed": 0.0,
                "detail": f"ccxt/{ex} health 预检失败，整源跳过本轮",
                "error_summary": f"ccxt/{ex} health 预检失败，整源跳过本轮",
                "runs": [],
            })
        else:
            passed.append(ds)
    print(
        f"  [health] 不可达 exchange: {', '.join(sorted(dead))}"
        f" → 整源跳过 {len(failed_records)} 个 dataset"
    )
    return failed_records, passed


def _fmt_duration(seconds: float) -> str:
    """秒 → 紧凑时长（如 1h20m05s / 3m12s / 45s）。"""
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h{m:02d}m{s:02d}s"
    if m:
        return f"{m}m{s:02d}s"
    return f"{s}s"


def _progress_printer(
    idx: int,
    total: int,
    dataset_id: str,
    *,
    multi: bool = False,
    lock: threading.Lock | None = None,
) -> tuple[Callable[[int, int, Any], None], dict[str, Any]]:
    """构造单 dataset 的进度回调（run_windowed 每窗口回调一次）。

    multi=False（串行默认）：\\r 单行原地刷新，行为与历史版本一致；
    multi=True（并行）：整行输出（带换行），经 lock 串行化避免多
    dataset 进度交错破坏行完整性。

    返回 (回调, state)；state["printed"] 标记是否实际打印过（全 COVERED
    的 dataset 不会触发回调，调用方据此决定是否补换行）。
    """
    state: dict[str, Any] = {"t0": time.perf_counter(), "out": 0, "err": 0, "printed": False}
    print_lock = lock or threading.Lock()

    def _cb(done: int, est: int, row: Any) -> None:
        state["out"] += int(row.output_count)
        state["err"] += int(row.error_count)
        state["printed"] = True
        elapsed = time.perf_counter() - state["t0"]
        pct = 100 if est > 0 and done >= est else (done * 100 // est if est > 0 else 0)
        eta = (
            f" 剩余~{_fmt_duration(elapsed / done * (est - done))}"
            if est > done > 0
            else ""
        )
        line = (
            f"[{idx}/{total}] {dataset_id}"
            f" 窗口 {done}/{est} {pct}%"
            f" 已用 {_fmt_duration(elapsed)}{eta}"
            f" 输出 {state['out']} 错 {state['err']}"
        )
        with print_lock:
            if multi:
                print(line, flush=True)
            else:
                print(f"\r{line}  ", end="", flush=True)

    return _cb, state


def load_backfill_datasets(meta: Any, args: argparse.Namespace) -> list[dict[str, Any]]:
    """从注册表自动发现符合过滤条件的已注册 dataset（全部 canonical 类型）。"""
    results: list[dict[str, Any]] = []
    for row in list_datasets(meta, enabled_only=True):
        if args.canonical_types and row.get("canonical_type") not in args.canonical_types:
            continue
        if args.sources and row.get("source_id") not in args.sources:
            continue
        if args.entities and row.get("entity_id") not in args.entities:
            continue
        params_raw = row.get("params_json") or "{}"
        try:
            params = json.loads(params_raw)
        except json.JSONDecodeError:
            continue
        if not isinstance(params, dict):
            continue
        # interval 过滤仅作用于 K 线类 dataset（params 含 interval）；
        # FLOW/NUMBER 等非 K 线 dataset 不受 --intervals 影响
        if "interval" in params and params.get("interval") not in args.intervals:
            continue
        results.append(
            {
                "dataset_id": str(row["dataset_id"]),
                "source_id": str(row["source_id"]),
                "entity_id": str(row.get("entity_id") or ""),
                "canonical_type": str(row.get("canonical_type") or ""),
                "frequency": row.get("frequency"),
                "params": params,
            }
        )
    return results


def _parse_utc(value: str | None) -> datetime | None:
    """解析 SQLite datetime('now') / ISO（含 Z）时间为 UTC naive；坏值 None。"""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def load_last_success_times(meta: Any) -> dict[str, str | None]:
    """批量读取各 dataset 最近成功时间（checkpoints.last_success_time）。

    一个 dataset_id 理论上可能因 lineage 断裂存在多行 checkpoint，
    MAX 取最新值，与 STALE/到期判定语义一致。
    """
    rows = meta.connection.execute(
        "SELECT dataset_id, MAX(last_success_time) "
        "FROM checkpoints GROUP BY dataset_id"
    ).fetchall()
    return {str(r[0]): (r[1] if r[1] else None) for r in rows}


def _next_due_at(last: datetime, cadence: int) -> datetime:
    """计算下次到期时刻（UTC）。

    - cadence < 1 天（1m/1h/4h 等）：对齐到以 UTC 00:00 为原点的周期网格，
      取严格晚于 last 的下一个网格点——1h 每小时整点、4h 每 4 小时
      （00/04/08/12/16/20 时）。若按"last + cadence"滚动，成功时刻会被
      上一轮的秒级耗时带偏，与整点调度错位后变成隔轮才触发；
    - cadence ≥ 1 天（1d/1W/1M/1Q/1Y）：对齐到每日统一更新批次时刻
      （config.update_schedule.DAILY_UPDATE_TIME_UTC = 07:40 UTC = 北京
      15:40）。日频取"严格晚于 last 的下一个批次时刻"，故在批次时刻前
      抓取的轮次当天仍会再抓一次，不会漏掉当日新数据；更长周期同一天若
      批次时刻仍在 last 之后（批次时刻调整、或当天早于批次时刻已跑过
      一次），也先对齐到当天批次时刻，避免整周期漏取。
    """
    if cadence < _DAY_SECONDS:
        # 网格原点 = epoch 0 = UTC 00:00（本函数内 last 为 UTC naive）
        secs_of_day = last.hour * 3600 + last.minute * 60 + last.second
        base = (secs_of_day // cadence + 1) * cadence
        day_start = last.replace(hour=0, minute=0, second=0, microsecond=0)
        return day_start + timedelta(seconds=base)
    pub = datetime.min.time().replace(
        hour=DAILY_UPDATE_TIME_UTC[0], minute=DAILY_UPDATE_TIME_UTC[1]
    )
    days = cadence // _DAY_SECONDS
    if days <= 1:
        candidate = datetime.combine(last.date(), pub)
        if candidate <= last:
            candidate = datetime.combine(last.date() + timedelta(days=1), pub)
        return candidate
    same_day = datetime.combine(last.date(), pub)
    if same_day > last:
        return same_day
    return datetime.combine(last.date() + timedelta(days=days), pub)


def select_due_datasets(
    datasets: list[dict[str, Any]],
    last_success: dict[str, str | None],
    *,
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """按更新周期（+ 每日统一批次时刻）与最近成功时间划分到期/未到期 dataset。

    到期条件（fail-open：宁多勿漏，避免 dataset 被长期饿死）：
      - 从未成功（无 last_success_time 或不可解析）→ 到期（补历史）；
      - frequency 无法解析（空值/未知/tick 事件型）→ 每轮到期；
      - now ≥ 下次到期时刻（见 _next_due_at，日频及以上对齐每日批次时刻）。
    失败/熔断 dataset 的 last_success_time 不推进，故天然保持到期；
    熔断冷却期内由 runner 快速 CANCELLED，不打源。

    Returns:
        (due, skipped)；skipped 元素含 dataset_id / frequency / next_due_at。
    """
    now = now or datetime.now(UTC).replace(tzinfo=None)
    due: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for ds in datasets:
        cadence = parse_frequency_seconds(ds.get("frequency"))
        last = _parse_utc(last_success.get(ds["dataset_id"]))
        if cadence is None or last is None:
            due.append(ds)
            continue
        next_due = _next_due_at(last, cadence)
        if now >= next_due:
            due.append(ds)
        else:
            skipped.append(
                {
                    "dataset_id": ds["dataset_id"],
                    "frequency": ds.get("frequency"),
                    "next_due_at": next_due,
                }
            )
    return due, skipped


def print_skipped(skipped: list[dict[str, Any]]) -> None:
    """输出未更新（未到期跳过）明细，与已更新列表对照。"""
    if not skipped:
        return
    ordered = sorted(skipped, key=lambda s: (s["next_due_at"], s["dataset_id"]))
    print(f"\n未更新（未到期）{len(ordered)} 个:")
    for s in ordered:
        print(
            f"  [未更新] {s['dataset_id']} ({s['frequency']})"
            f" 下次到期 {s['next_due_at'].strftime('%Y-%m-%d %H:%M:%S')}"
        )


def classify_results(results: list[Any]) -> str:
    """将一个 dataset 的窗口结果分类为总体状态。

    CANCELLED 优先级最高（dataset 熔断，需 --reset-circuit 恢复）；
    results 为空表示 checkpoint 已覆盖全部范围，属正常。
    """
    if not results:
        return "COVERED"
    statuses = {r.status for r in results}
    if "CANCELLED" in statuses:
        return "CANCELLED"
    if "FAILED" in statuses:
        return "FAILED"
    if "PARTIAL_SUCCESS" in statuses:
        return "PARTIAL"
    return "SUCCESS"


def backfill_one(
    meta: Any,
    settings: Any,
    ds: dict[str, Any],
    start: datetime,
    end: datetime,
    window_seconds: int,
    progress: Callable[[int, int, Any], None] | None = None,
) -> dict[str, Any]:
    """回填单个 dataset，返回结果记录。"""
    t0 = time.perf_counter()
    record: dict[str, Any] = {
        "dataset_id": ds["dataset_id"],
        "source_id": ds["source_id"],
        "status": "ERROR",
        "windows_total": 0,
        "windows_ok": 0,
        "output_count": 0,
        "error_count": 0,
        "elapsed": 0.0,
        "detail": "",
        "error_summary": "",
        "skipped_fresh": False,
        "runs": [],
    }
    connector = build_connector(ds["source_id"], settings, ds["params"])
    raw_store = None
    canonical_store = None

    def ctx_factory(job: AcquisitionJob) -> RunContext:
        nonlocal raw_store, canonical_store
        if raw_store is None:
            from chronoforge.storage.canonical import CanonicalStoreImpl
            from chronoforge.storage.raw import RawStore

            raw_store = RawStore(str(settings.data_dir))
            canonical_store = CanonicalStoreImpl(str(settings.data_dir))
        return RunContext(
            run_id="",
            ingest_batch_id="",
            source_id=ds["source_id"],
            dataset_id=job.dataset_id,
            connector=connector,
            raw_store=raw_store,
            canonical_store=canonical_store,
            meta=meta,
            settings=settings,
        )

    try:
        runner = PipelineRunner(ctx_factory)
        job = AcquisitionJob(
            dataset_id=ds["dataset_id"],
            start=start,
            end=end,
            mode="backfill",
            priority=0,
            params=ds["params"],
        )
        results = runner.run_windowed(job, window_seconds=window_seconds, progress=progress)
        record["status"] = classify_results(results)
        record["windows_total"] = len(results)
        record["windows_ok"] = sum(
            1 for r in results if r.status in _OK_STATUSES
        )
        record["output_count"] = sum(r.output_count for r in results)
        record["error_count"] = sum(r.error_count for r in results)
        # D13 L6：freshness skip 留痕——全部窗口 SUCCESS 且 0 输入/0 请求/
        # 仅 skipped_fresh 警告（状态仍为 SUCCESS，summary 单独计数）
        record["skipped_fresh"] = bool(results) and all(
            r.status == "SUCCESS"
            and r.input_count == 0
            and r.output_count == 0
            and r.request_count == 0
            and r.warning_count >= 1
            for r in results
        )
        record["runs"] = [
            (str(r.run_id), str(r.status), int(r.output_count), int(r.error_count))
            for r in results
        ]
        error_parts = list(dict.fromkeys(
            str(r.error_summary) for r in results
            if r.status != "SUCCESS" and getattr(r, "error_summary", None)
        ))
        record["error_summary"] = "; ".join(error_parts)[:2000]
    except Exception as e:
        record["status"] = "ERROR"
        record["detail"] = str(e)
        record["error_summary"] = str(e)
        raise
    finally:
        connector.close()
        if raw_store is not None:
            raw_store.close()
        record["elapsed"] = time.perf_counter() - t0
    return record


def print_report(
    records: list[dict[str, Any]],
    args: argparse.Namespace,
    skipped: list[dict[str, Any]] | None = None,
) -> int:
    """输出分组统计报告（已更新 + 未更新两段），返回退出码。

    skipped 为本轮未更新的 dataset（--due-only 下未到期者），在报告中
    同样逐条列出，避免只提示"哪些更新了"。
    """
    skipped = skipped or []
    print(f"\n{'=' * 70}\n回填报告\n{'=' * 70}")

    by_source: dict[str, list[dict[str, Any]]] = {}
    for r in records:
        by_source.setdefault(r["source_id"], []).append(r)

    status_counter: dict[str, int] = {}
    total_windows = windows_ok = total_output = total_errors = 0
    total_elapsed = 0.0
    warning_records: list[dict[str, Any]] = []
    failed_records: list[dict[str, Any]] = []

    if records:
        print("── 已更新 ──")
    for source_id in sorted(by_source):
        group = by_source[source_id]
        print(f"\n[{source_id}] {len(group)} 个 dataset")
        for r in sorted(group, key=lambda x: x["dataset_id"]):
            status = str(r.get("status", ""))
            status_counter[status] = status_counter.get(status, 0) + 1
            total_windows += int(r.get("windows_total", 0))
            windows_ok += int(r.get("windows_ok", 0))
            total_output += int(r.get("output_count", 0))
            total_errors += int(r.get("error_count", 0))
            total_elapsed += float(r.get("elapsed", 0.0))
            if status in _WARN_STATUSES:
                mark = "  ~"
            elif status in _OK_STATUSES or status == "COVERED":
                mark = ""
            else:
                mark = "  <--"
            print(
                f"  [已更新] {status:<9} {r['dataset_id']:<34}"
                f" 窗口 {r.get('windows_ok', 0)}/{r.get('windows_total', 0)}"
                f" 输出 {r.get('output_count', 0):<4} 错误 {r.get('error_count', 0):<3}"
                f" {float(r.get('elapsed', 0.0)):>7.1f}s{mark}"
            )
            if args.verbose:
                for run_id, run_status, out, err in r.get("runs", []):
                    print(f"      run={run_id} {run_status} output={out} errors={err}")
            if status not in _OK_STATUSES and status != "COVERED":
                if status in _WARN_STATUSES:
                    warning_records.append(r)
                else:
                    failed_records.append(r)
                detail = _record_error_text(r)
                if detail:
                    print(f"      detail: {detail}")

    print(f"\n{'-' * 70}")
    print("汇总:")
    fresh_count = sum(1 for r in records if r.get("skipped_fresh"))
    print(f"  dataset: 已更新 {len(records)} 个 | " + " | ".join(
        f"{k} {v}" for k, v in sorted(status_counter.items())
    ))
    print(f"          未更新（未到期）{len(skipped)} 个"
          f" | freshness skip {fresh_count} 个")
    print(
        f"  窗口: {windows_ok}/{total_windows} 成功"
        f" | 输出 chunk {total_output} | 错误 {total_errors}"
        f" | 总耗时 {total_elapsed:.1f}s"
    )
    if warning_records:
        print(f"\n警告明细 ({len(warning_records)}):")
        for r in warning_records:
            detail = _record_error_text(r)
            suffix = f" {detail}" if detail else ""
            print(f"  {r['dataset_id']}: {r.get('status')}{suffix}")
    if failed_records:
        print(f"\n失败明细 ({len(failed_records)}):")
        for r in failed_records:
            hint = (
                "（dataset 熔断，可 --reset-circuit 恢复后重试）"
                if r.get("status") == "CANCELLED"
                else ""
            )
            detail = _record_error_text(r)
            print(f"  {r['dataset_id']}: {r.get('status')} {hint}{detail}")
    print_skipped(skipped)
    return 1 if failed_records else 0


def _record_error_text(record: dict[str, Any]) -> str:
    """dataset 记录的可读错误摘要（优先 error_summary，其次 detail）。"""
    return str(record.get("error_summary") or record.get("detail") or "")


def _warning_entries(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in records:
        if r.get("status") not in _WARN_STATUSES:
            continue
        out.append({
            "dataset_id": r.get("dataset_id"),
            "source_id": r.get("source_id"),
            "status": r.get("status"),
            "windows_ok": int(r.get("windows_ok", 0)),
            "windows_total": int(r.get("windows_total", 0)),
            "output_count": int(r.get("output_count", 0)),
            "error_count": int(r.get("error_count", 0)),
            "error_summary": _record_error_text(r),
        })
    return out


def _failure_entries(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in records:
        if r.get("status") not in _FAIL_STATUSES:
            continue
        out.append({
            "dataset_id": r.get("dataset_id"),
            "source_id": r.get("source_id"),
            "status": r.get("status"),
            "error_summary": _record_error_text(r),
            "detail": str(r.get("detail") or ""),
        })
    return out


def build_batch_summary(
    records: list[dict[str, Any]],
    skipped: list[dict[str, Any]],
    exit_code: int,
    error: str | None = None,
) -> dict[str, Any]:
    """构造批次摘要（计数 + 警告 + 失败明细；无论成败都产出）。"""
    counts = {
        "total": len(records),
        "ok": 0,
        "covered": 0,
        "warnings": 0,
        "failed": 0,
        "skipped": len(skipped),
        "skipped_fresh": 0,
    }
    for r in records:
        status = r.get("status")
        if status == "SUCCESS":
            if r.get("skipped_fresh"):
                counts["skipped_fresh"] += 1
            else:
                counts["ok"] += 1
        elif status == "COVERED":
            counts["covered"] += 1
        elif status in _WARN_STATUSES:
            counts["warnings"] += 1
        elif status in _FAIL_STATUSES:
            counts["failed"] += 1
    warnings = _warning_entries(records)
    failures = _failure_entries(records)
    if exit_code:
        batch_status = "failed"
    elif warnings:
        batch_status = "ok_with_warnings"
    else:
        batch_status = "ok"
    sources = sorted({
        str(r.get("source_id")) for r in records if r.get("source_id")
    })
    summary: dict[str, Any] = {
        "schema_version": "1.0",
        "status": batch_status,
        "exit_code": int(exit_code),
        "finished_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sources": sources,
        "counts": counts,
        "warnings": warnings,
        "failures": failures,
    }
    if error:
        summary["error"] = error
    return summary


def write_batch_summary(path: str | Path, summary: dict[str, Any]) -> None:
    """原子写批次摘要 JSON（先写临时文件再替换）。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.name}.tmp.{os.getpid()}")
    try:
        tmp.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, target)
    finally:
        tmp.unlink(missing_ok=True)


def _write_summary_from_args(
    args: argparse.Namespace,
    records: list[dict[str, Any]],
    skipped: list[dict[str, Any]],
    exit_code: int,
    error: str | None = None,
) -> None:
    summary_path = getattr(args, "summary_json", None)
    if summary_path:
        write_batch_summary(
            summary_path,
            build_batch_summary(records, skipped, exit_code, error),
        )


def _cancelled_record(ds: dict[str, Any], detail: str) -> dict[str, Any]:
    """构造 CANCELLED 占位记录（并行中断路径：未启动的 dataset）。"""
    return {
        "dataset_id": ds["dataset_id"], "source_id": ds["source_id"],
        "status": "CANCELLED", "windows_total": 0, "windows_ok": 0,
        "output_count": 0, "error_count": 0, "elapsed": 0.0,
        "detail": detail, "error_summary": detail, "runs": [],
    }


def _run_pool_and_collect(
    datasets: list[dict[str, Any]],
    run_one: Callable[[int, dict[str, Any]], dict[str, Any]],
    max_workers: int,
) -> list[dict[str, Any]]:
    """并行执行 dataset 回填并按提交顺序收集记录（方案 A 阶段 4）。

    正确性前提（方案 A 阶段 1–3）：MetaStore 线程本地连接、canonical
    进程级写锁、source 级共享限流器——同源聚合请求速率受令牌桶硬性约束。

    Ctrl+C 语义（与串行版对齐）：
    - 未启动的 future 全部 cancel，记 CANCELLED 占位（退出码仍为 1）；
    - 在途 dataset 等待其跑完当前 run（run_windowed 每窗口落盘 +
      checkpoint 续传，已完成窗口不丢），取真实结果；
    - run_one 自身的 KeyboardInterrupt（串行路径 Ctrl+C 落点）由其内部
      处理为 CANCELLED 记录，不经此路径。
    """
    total = len(datasets)
    results: list[dict[str, Any] | None] = [None] * total
    interrupted = False
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        fut_by_idx: dict[Future, int] = {
            executor.submit(run_one, idx, ds): idx
            for idx, ds in enumerate(datasets, 1)
        }
        try:
            for fut in as_completed(fut_by_idx):
                results[fut_by_idx[fut] - 1] = fut.result()
        except KeyboardInterrupt:
            interrupted = True
            print(
                "\n已中断（Ctrl+C）：取消未启动 dataset，等待在途 dataset 完成...",
                file=sys.stderr,
            )
            for fut in fut_by_idx:
                fut.cancel()
    # executor __exit__（wait=True）已保证在途任务结束，这里补收真实结果
    if interrupted:
        for fut, idx in fut_by_idx.items():
            if results[idx - 1] is None:
                if fut.cancelled():
                    results[idx - 1] = _cancelled_record(
                        datasets[idx - 1], "未启动（用户中断，重跑可续传）"
                    )
                elif fut.done():
                    results[idx - 1] = fut.result()
    return [r for r in results if r is not None]


def run_backfill(args: argparse.Namespace) -> int:
    """执行回填主流程，返回退出码。"""
    setup_logging("INFO" if args.verbose else "WARNING")
    start_str = args.start or DEFAULT_START.strftime("%Y-%m-%d")
    end_str = args.end or _default_end().isoformat(timespec="seconds")
    start = datetime.fromisoformat(start_str)
    end = datetime.fromisoformat(end_str)
    if start >= end:
        print("错误: --start 必须早于 --end", file=sys.stderr)
        return 1

    settings = Settings.load()
    meta = open_meta(settings)
    datasets: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    try:
        datasets = load_backfill_datasets(meta, args)
        if args.due_only:
            success_map = load_last_success_times(meta)
            datasets, skipped = select_due_datasets(datasets, success_map)
    finally:
        meta.close()

    matched = len(datasets) + len(skipped)
    due_summary = (
        f" | 到期更新 {len(datasets)} | 未到期跳过 {len(skipped)}"
        if args.due_only else ""
    )
    print(f"匹配到 {matched} 个已注册 dataset{due_summary}")
    print(f"数据源: {sorted({d['source_id'] for d in datasets}) or '-'}")
    print(
        f"类型: {sorted({d['canonical_type'] for d in datasets}) or '-'}"
        f" | 时间范围: {start.strftime('%Y-%m-%d')} ~ {end.strftime('%Y-%m-%d')}"
    )
    print(f"窗口: {args.window_seconds}s | 熔断重置: {'是' if args.reset_circuit else '否'}")

    if args.dry_run:
        for ds in datasets:
            print(f"  [DRY RUN] 将回填: {ds['dataset_id']} ({ds['canonical_type']})")
        print_skipped(skipped)
        return 0
    # D13 L5：ccxt 源级 health 预检（不可达 exchange 整源跳过；失败占位
    # 并入 records——报告/摘要计为 CANCELLED）。dry-run 之后、早退判定
    # 之前：预检只读注册表参数，不依赖 meta。
    health_skipped, datasets = _ccxt_health_gate(datasets, settings, args)
    if matched == 0:
        print("错误: 没有匹配的 dataset，请先用注册脚本注册", file=sys.stderr)
        _write_summary_from_args(args, health_skipped, skipped, 1,
                                 error="没有匹配的 dataset")
        return 1
    if not datasets:
        print(f"本轮无待回填 dataset（health 跳过 {len(health_skipped)}"
              f" | 未到期 {len(skipped)}）")
        print_skipped(skipped)
        _write_summary_from_args(args, health_skipped, skipped, 0)
        return 0

    meta = open_meta(settings, repair=True)
    records: list[dict[str, Any]] = [*health_skipped]
    try:
        if args.reset_circuit:
            for ds in datasets:
                meta.reset_circuit(ds["source_id"], ds["dataset_id"])
            print(f"已重置 {len(datasets)} 个 dataset 的熔断器")

        total = len(datasets)
        workers = max(1, min(int(settings.backfill_max_workers), total))
        if workers > 1:
            print(f"并行 worker 数: {workers}")
        print_lock = threading.Lock()
        stop_event = threading.Event()

        def _run_one(idx: int, ds: dict[str, Any]) -> dict[str, Any]:
            """单 dataset 回填 + 结果记录（串行/并行共用）。

            KeyboardInterrupt 记 CANCELLED 并置 stop_event（串行模式
            据此终止循环，与历史行为一致）；已完成窗口数据均落盘，
            checkpoint 支持重跑续传。
            """
            with print_lock:
                print(
                    f"\n[{idx}/{total}] 回填: {ds['dataset_id']}"
                    f" ({start.strftime('%Y-%m-%d')} ~ {end.strftime('%Y-%m-%d')})"
                )
            progress_cb, pstate = _progress_printer(
                idx, total, ds["dataset_id"], multi=workers > 1, lock=print_lock
            )
            interrupted = False
            try:
                record = backfill_one(
                    meta, settings, ds, start, end, args.window_seconds,
                    progress=progress_cb,
                )
            except KeyboardInterrupt:
                interrupted = True
                stop_event.set()
                record = {
                    "dataset_id": ds["dataset_id"], "source_id": ds["source_id"],
                    "status": "CANCELLED", "windows_total": 0, "windows_ok": 0,
                    "output_count": 0, "error_count": 0, "elapsed": 0.0,
                    "detail": "用户中断（已完成窗口已落盘，重跑可续传）",
                    "error_summary": "用户中断（已完成窗口已落盘，重跑可续传）", "runs": [],
                }
                with print_lock:
                    print("\n  已中断（Ctrl+C）", file=sys.stderr)
            except Exception as e:
                record = {
                    "dataset_id": ds["dataset_id"], "source_id": ds["source_id"],
                    "status": "ERROR", "windows_total": 0, "windows_ok": 0,
                    "output_count": 0, "error_count": 0, "elapsed": 0.0,
                    "detail": str(e), "error_summary": str(e), "runs": [],
                }
                with print_lock:
                    print(f"  回填失败: {e}", file=sys.stderr)
            finally:
                if pstate["printed"]:
                    with print_lock:
                        print()  # 结束进度行
            if not interrupted:
                with print_lock:
                    print(
                        f"  -> {record['status']}"
                        f" 窗口 {record['windows_ok']}/{record['windows_total']}"
                        f" 输出 {record['output_count']} 耗时 {record['elapsed']:.1f}s"
                    )
            return record

        if workers == 1:
            # 串行路径：与历史版本行为逐行等价
            for idx, ds in enumerate(datasets, 1):
                records.append(_run_one(idx, ds))
                if stop_event.is_set():
                    break
        else:
            records.extend(_run_pool_and_collect(datasets, _run_one, workers))
    finally:
        meta.close()

    rc = print_report(records, args, skipped)
    _write_summary_from_args(args, records, skipped, rc)
    return rc


def main() -> None:
    raise SystemExit(run_backfill(parse_args()))


if __name__ == "__main__":
    main()
