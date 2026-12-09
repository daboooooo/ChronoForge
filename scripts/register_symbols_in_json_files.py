#!/usr/bin/env python3
"""将 scripts/symbols 目录中的符号清单批量注册到 ChronoForge registry。

清单发现（扫描目录内 *.json，按文件名推断数据源与注册规则）:
    - z_manual_yahoo_symbols.json.json                      → source=yahoo : OHLCV 1d（ticker 原样）
    - z_manual_fred_symbols.json.json                       → source=fred  : NUMBER（FRED 序列）
    - {exchange}_xstocks.json                 → source=ccxt  : 代币化股票（如 okx_xstocks.json）
    - {exchange}_{spot|futures}_symbols.json  → source=ccxt  : 交易对清单
      （如 binance_spot_symbols.json，由 fetch_top_symbols_from_ccxt_exchange.py 生成）

行为:
    - 注册前先 get_dataset 检测是否已注册，已存在则跳过（幂等，可重复执行）
    - 执行后按文件输出汇总统计（新增/已存在/失败），任一失败退出码 1
    - FRED 的 fred_series_{ID} 窗口语义由 windows.get_config 的 fred_ 前缀
      回退解析（全窗口 diff，同 fred_series）

用法:
    python scripts/register_symbols.py                     # 注册全部清单
    python scripts/register_symbols.py --dry-run           # 仅打印计划，不写入
    python scripts/register_symbols.py --only yahoo fred   # 只处理指定清单/数据源
    python scripts/register_symbols.py --verbose           # 逐条输出详情
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from chronoforge.config.settings import Settings
from chronoforge.pipeline.windows import get_config
from chronoforge.registry.service import (
    add_dataset,
    bootstrap_defaults,
    get_dataset,
)
from chronoforge.wiring import open_meta

SYMBOLS_DIR_DEFAULT = Path(__file__).resolve().parent / "symbols"

# FRED 文件 freq 字段 → registry frequency 值
_FREQ_MAP = {
    "daily": "1d",
    "weekly": "1W",
    "monthly": "1M",
    "quarterly": "1Q",
    "annual": "1Y",
}


def build_yahoo_spec(key: str, entry: dict[str, Any]) -> dict[str, Any]:
    """z_manual_yahoo_symbols.json.json 条目 → yahoo OHLCV 1d 数据集。"""
    ticker = entry["ticker"]
    return {
        "dataset_id": f"YAHOO:{ticker}:OHLCV:1d",
        "source_id": "yahoo",
        "canonical_type": "OHLCV",
        "entity_id": ticker,
        "params": {"symbol": ticker, "interval": "1d"},
        "frequency": "1d",
        "desc": entry.get("desc", key),
    }


def build_fred_spec(key: str, entry: dict[str, Any]) -> dict[str, Any]:
    """z_manual_fred_symbols.json.json 条目 → fred NUMBER 数据集（fred_series_{ID}）。"""
    series_id = entry["id"]
    return {
        "dataset_id": f"fred_series_{series_id}",
        "source_id": "fred",
        "canonical_type": "NUMBER",
        "entity_id": series_id,
        "params": {"series_id": series_id},
        "frequency": _FREQ_MAP.get(entry.get("freq", "daily"), "1d"),
        "desc": entry.get("desc", key),
    }


def make_ccxt_ohlcv_spec(
    exchange_id: str,
    market_type: str = "spot",
    intervals: Sequence[str] = ("1d",),
) -> Callable[[str, dict[str, Any]], list[dict[str, Any]]]:
    """生成 ccxt 交易对/代币化股票清单的 spec 构造函数。

    ticker 为 ccxt unified symbol（BTC/USDT、BTC/USDT:USDT）；dataset_id 用
    紧凑大写并在**市场类型段**区分现货/合约（CCXT:BTCUSDT:SPOT:OHLCV:1d /
    CCXT:BTCUSDT:USDT:FUTURES:OHLCV:1d），params 保留原生 symbol 与
    market_type 供连接器/重放使用。

    intervals：为每个 K 线周期各生成一个 dataset（如 ("1d", "4h") →
    CCXT:BTCUSDT:SPOT:OHLCV:1d 与 CCXT:BTCUSDT:SPOT:OHLCV:4h），
    frequency 取 interval 本身（1h/4h/1d 均为 due-only 网格周期）。
    返回 list——yahoo/fred builder 仍返回单 dict，register_all 统一兼容。
    """
    market = "SPOT" if market_type == "spot" else "FUTURES"

    def build(key: str, entry: dict[str, Any]) -> list[dict[str, Any]]:
        ticker = entry["ticker"]
        compact = ticker.replace("/", "").upper()
        return [
            {
                "dataset_id": f"CCXT:{compact}:{market}:OHLCV:{interval}",
                "source_id": "ccxt",
                "canonical_type": "OHLCV",
                "entity_id": compact,
                "params": {
                    "symbol": ticker,
                    "interval": interval,
                    "exchange": exchange_id,
                    "market_type": market_type,
                },
                "frequency": interval,
                "desc": f"{entry.get('desc', key)} · {market_type} · {interval}",
            }
            for interval in intervals
        ]
    return build


# 无需解析文件名即可确定的静态清单
_STATIC_FILES: dict[str, tuple[str, Callable[[str, dict[str, Any]], dict[str, Any]]]] = {
    "z_manual_yahoo_symbols.json": ("yahoo", build_yahoo_spec),
    "z_manual_fred_symbols.json": ("fred", build_fred_spec),
}

# {exchange}_stocks.json / {exchange}_{spot|futures}_symbols.json 模式
_EXCHANGE_PATTERN = re.compile(
    r"^(?P<exchange>[a-z0-9]+?)_(?:stocks|(?P<market>spot|futures)_symbols)\.json$"
)


def discover_manifests(
    symbols_dir: Path,
    ccxt_intervals: Sequence[str] = ("1d",),
) -> dict[str, tuple[str, Callable[[str, dict[str, Any]], Any]]]:
    """扫描目录自主发现清单文件，返回 {文件名: (source_id, spec 构造函数)}。

    代币化股票（*_stocks.json）按现货注册；{exchange}_{spot|futures}_symbols
    按文件名市场类型注册（futures → FUTURES，避免与现货同符号混淆）。
    ccxt 清单按 ccxt_intervals 为每个 K 线周期各生成一个 dataset。
    未识别的 *.json 打印警告后跳过（避免静默遗漏）。
    """
    manifests: dict[str, tuple[str, Callable[[str, dict[str, Any]], Any]]] = {}
    for path in sorted(symbols_dir.glob("*.json")):
        name = path.name
        if name in _STATIC_FILES:
            manifests[name] = _STATIC_FILES[name]
            continue
        m = _EXCHANGE_PATTERN.match(name)
        if m:
            market_type = m.group("market") or "spot"
            manifests[name] = (
                "ccxt",
                make_ccxt_ohlcv_spec(m.group("exchange"), market_type, ccxt_intervals),
            )
        else:
            print(f"警告: 未识别的清单文件，跳过 {name}", file=sys.stderr)
    return manifests


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="批量注册 scripts/symbols 清单到 ChronoForge registry"
    )
    parser.add_argument(
        "--symbols-dir", type=Path, default=SYMBOLS_DIR_DEFAULT,
        help=f"符号清单目录（默认 {SYMBOLS_DIR_DEFAULT}）",
    )
    parser.add_argument(
        "--only", type=str, nargs="+", default=None,
        metavar="FILE",
        help=("只处理指定清单文件（如 --only z_manual_yahoo_symbols.json.json "
              "z_manual_fred_symbols.json.json）"),
    )
    parser.add_argument(
        "--intervals", type=str, nargs="+", default=["1d"],
        metavar="INTERVAL",
        help=("ccxt OHLCV 注册的 K 线周期列表（默认 1d；如 --intervals 1d 4h "
              "为每个 symbol 各周期注册一个 dataset，仅作用于 ccxt 清单）"),
    )
    parser.add_argument(
        "--symbols", type=str, nargs="+", default=None,
        metavar="TICKER",
        help=("只注册清单中 ticker 精确匹配的 symbol（如 --symbols BTC/USDT "
              "ETH/USDT；试点/子集注册用，不影响 yahoo/fred 清单的 id 字段）"),
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="仅打印计划，不写入注册表",
    )
    parser.add_argument(
        "--verbose", action="store_true", help="逐条输出注册详情",
    )
    return parser.parse_args()


def register_all(
    symbols_dir: Path,
    only: list[str] | None,
    dry_run: bool,
    verbose: bool,
    intervals: list[str] | None = None,
    symbols: list[str] | None = None,
) -> int:
    """注册全部清单，返回退出码（0 成功 / 1 有失败）。"""
    # dry-run 也打开 registry（只读）：否则无法报告「已存在/冲突」，
    # 迁移后核对新 ID 是否与清单一致时会全被当成新增。
    settings = Settings.load()
    meta = open_meta(settings)
    if not dry_run:
        n = bootstrap_defaults(meta)
        if verbose:
            print(f"bootstrap_defaults: {n} 个数据源（幂等）")

    # 汇总统计：file -> {total, added, existed, failed, failures: [(id, err)]}
    stats: dict[str, dict[str, Any]] = {}
    manifests = discover_manifests(
        symbols_dir, ccxt_intervals=tuple(intervals or ["1d"])
    )
    planned_files = [
        name for name in manifests
        if only is None or name in only or manifests[name][0] in only
    ]

    for file_name in planned_files:
        path = symbols_dir / file_name
        source_id, builder = manifests[file_name]
        if not path.exists():
            print(f"警告: 清单不存在，跳过 {path}", file=sys.stderr)
            continue
        entries: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))

        stat = stats[file_name] = {
            "source_id": source_id, "total": 0,
            "added": 0, "existed": 0, "conflicts": 0, "failed": 0, "failures": [],
        }
        print(f"\n{'=' * 60}\n{file_name} (source={source_id}): {len(entries)} 个符号\n{'=' * 60}")

        for key, entry in entries.items():
            # --symbols 精确 ticker 过滤（试点/子集注册；不影响 id 字段清单）
            if symbols is not None and entry.get("ticker") not in symbols:
                continue
            built = builder(key, entry)
            # builder 返回单 dict（yahoo/fred）或多 spec list（ccxt 多 interval）
            for spec in built if isinstance(built, list) else [built]:
                ds_id = spec["dataset_id"]
                stat["total"] += 1

                try:
                    # 校验 dataset_id 可被窗口配置解析（否则 backfill 阶段才炸）
                    get_config(ds_id)

                    existing = get_dataset(meta, ds_id) if meta is not None else None
                    if existing is not None:
                        existing_params: dict[str, Any] = {}
                        try:
                            existing_params = json.loads(
                                str(existing.get("params_json") or "{}")
                            )
                        except json.JSONDecodeError:
                            existing_params = {}
                        same_identity = (
                            str(existing_params.get("exchange") or "")
                            == str(spec["params"].get("exchange") or "")
                            and str(existing_params.get("market_type") or "spot")
                            == str(spec["params"].get("market_type") or "spot")
                        )
                        if same_identity:
                            stat["existed"] += 1
                            if verbose:
                                print(f"  [SKIP] {ds_id}（已注册）")
                        else:
                            stat["conflicts"] += 1
                            print(
                                f"  [CONFLICT] {ds_id}: 已注册 "
                                f"exchange={existing_params.get('exchange')!r} "
                                f"market_type={existing_params.get('market_type') or 'spot'!r}，"
                                f"清单为 exchange={spec['params'].get('exchange')!r} "
                                f"market_type={spec['params'].get('market_type')!r}；"
                                "保持已注册行不变",
                                file=sys.stderr,
                            )
                        continue

                    if dry_run:
                        stat["added"] += 1
                        print(f"  [DRY RUN] 将注册: {ds_id} ({spec['desc']})")
                        continue

                    add_dataset(
                        meta,
                        dataset_id=ds_id,
                        source_id=spec["source_id"],
                        canonical_type=spec["canonical_type"],
                        entity_id=spec["entity_id"],
                        params=spec["params"],
                        frequency=spec["frequency"],
                        continuity_model="ALWAYS_OPEN",
                        revision_supported=False,
                    )
                    stat["added"] += 1
                    if verbose:
                        print(f"  [OK] {ds_id} ({spec['desc']})")
                except Exception as e:
                    stat["failed"] += 1
                    stat["failures"].append((ds_id, str(e)))
                    print(f"  [FAIL] {ds_id}: {e}", file=sys.stderr)

    # 汇总统计
    print(f"\n{'=' * 60}\n汇总统计\n{'=' * 60}")
    grand = {"total": 0, "added": 0, "existed": 0, "conflicts": 0, "failed": 0}
    for file_name, s in stats.items():
        print(
            f"  {file_name:<22} (source={s['source_id']:<6})"
            f" 共 {s['total']:>3} 条 | 新增 {s['added']:<3}"
            f" 已存在 {s['existed']:<3} 冲突 {s['conflicts']:<3}"
            f" 失败 {s['failed']:<3}"
        )
        for k in grand:
            grand[k] += s[k]
    print(f"  {'-' * 66}")
    print(
        f"  {'总计':<24}          共 {grand['total']:>3} 条"
        f" | 新增 {grand['added']:<3} 已存在 {grand['existed']:<3}"
        f" 冲突 {grand['conflicts']:<3} 失败 {grand['failed']:<3}"
    )

    for s in stats.values():
        for ds_id, err in s["failures"]:
            print(f"  失败明细: {ds_id}: {err}", file=sys.stderr)

    if meta is not None:
        meta.close()
    return 1 if grand["failed"] > 0 else 0


def main() -> None:
    args = parse_args()
    raise SystemExit(
        register_all(
            args.symbols_dir, args.only, args.dry_run, args.verbose,
            intervals=args.intervals, symbols=args.symbols,
        )
    )


if __name__ == "__main__":
    main()
