#!/usr/bin/env python
"""本地 canonical OHLCV 数据的 K 线技术指标与形态分析报告。

数据口径：
- 只读取本地 ChronoForge canonical OHLCV 分区（``data/canonical/OHLCV``），
  以及只读打开 ``meta/chronoforge.db`` 的 dataset_registry；不访问外部数据源，
  不修改源数据。
- 仅分析 OHLCV 数据集。单值序列（NUMBER/FLOW 等）没有高低价，蜡烛/包络类
  形态与 ATR 语义不成立，脚本会记录为 skipped。

分析链路（全部复用 ``kline_analysis``）：
    canonical parquet -> BarArray -> ATR/EMA/Vegas -> ZigZag 结构 -> 形态 -> 信号

输出（默认 ``reports/kline_analysis``）：
- ``<run_id>/manifest.json``            本次运行的元信息、数据集摘要、异常清单
- ``<run_id>/datasets/<key>.json``      单数据集完整快照（指标、结构、形态、信号、
                                        最近 N 根指标序列）
- ``<run_id>/report.md``                人读 Markdown 报告
- ``<run_id>/report.html``              自包含技术风格 HTML 报告（内联 CSS/SVG）
- ``analysis.db``                       跨运行 SQLite（复用 PatternStore schema：
                                        patterns / signals / runs，可 SQL 查询）

用法：
    .venv/bin/python scripts/kline_analysis_report.py --limit 5
    .venv/bin/python scripts/kline_analysis_report.py --source ccxt --limit 30
    .venv/bin/python scripts/kline_analysis_report.py \\
        --symbol BTCUSDT --symbol ETHUSDT --start 2021-01-01
    .venv/bin/python scripts/kline_analysis_report.py --dataset-id \\
        'CCXT:BTCUSDT:SPOT:OHLCV:1d' --no-sqlite

退出码：0 全部为 ok/skipped；1 部分数据集分析失败；2 没有任何成功分析。
"""

from __future__ import annotations

import argparse
import hashlib
import html as html_lib
import json
import math
import os
import re
import sqlite3
import statistics
import sys
import traceback
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import numpy as np

from chronoforge.models.identity import decode_entity_dir, encode_entity_dir
from kline_analysis.analyzer.cli import create_default_pipeline
from kline_analysis.analyzer.replay import ReplayEngine, ReplayPattern
from kline_analysis.analyzer.storage import PatternStore
from kline_analysis.marketdata.bar_array import BarArray
from kline_analysis.marketdata.loader import load_to_bar_array
from kline_analysis.marketdata.market_profile import MarketProfile
from kline_analysis.marketdata.models import Market, Timeframe

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

SCHEMA_VERSION = "1.0"
ROOT = Path(__file__).resolve().parents[1]
DEFAULT_META_DB = ROOT / "meta" / "chronoforge.db"
DEFAULT_DATA_DIR = ROOT / "data"
DEFAULT_OUTPUT_DIR = ROOT / "reports" / "kline_analysis"
LIQUIDITY_REPORT_DIR = ROOT / "reports" / "daily_liquidity"
DEFAULT_MIN_BARS = 200
DEFAULT_SERIES_BARS = 1000
DEFAULT_TOP_N = 20
DEFAULT_TOP_SIGNALS = 30
DEFAULT_TOP_PATTERNS = 30
DEFAULT_MAX_JSON_ITEMS = 300
DEFAULT_ORDERS = (5, 9, 13)

PATTERN_LABELS: dict[str, str] = {
    "head_shoulder_top": "头肩顶",
    "head_shoulder_bottom": "头肩底",
    "double_top": "双顶",
    "double_bottom": "双底",
    "dow_2b_top": "道氏 2B 顶",
    "dow_2b_bottom": "道氏 2B 底",
    "dow_123_top": "道氏 123 顶",
    "dow_123_bottom": "道氏 123 底",
    "just_broke_peak_envelope": "刚突破峰包络",
    "just_broke_valley_envelope": "刚突破谷包络",
    "big_broke_peak_envelope": "大幅突破峰包络",
    "big_broke_valley_envelope": "大幅突破谷包络",
    "near_peak_envelope": "接近峰包络",
    "near_valley_envelope": "接近谷包络",
    "rising_channel": "上升通道",
    "rising_flag": "上升旗形",
    "falling_channel": "下降通道",
    "falling_flag": "下降旗形",
    "rising_wedge": "上升楔形",
    "falling_wedge": "下降楔形",
    "triangle": "三角形",
    "broadening_top": "顶部扩散",
    "rising_broadening": "上升扩散",
    "falling_broadening": "下降扩散",
    "vegas_a": "Vegas A 突破",
    "vegas_b": "Vegas B 回踩",
    "vegas_c": "Vegas C 穿越",
}

DIRECTION_LABELS = {"long": "看多", "short": "看空", "neutral": "中性"}
SOURCE_LABELS = {
    "pattern_breakout": "形态突破",
    "pattern_reversal": "形态反转",
    "vegas_a_breakout": "Vegas 突破",
    "vegas_b_pullback": "Vegas 回踩",
    "vegas_c_crossover": "Vegas 穿越",
    "indicator": "指标",
    "volume": "量能",
}
VEGAS_STATE_LABELS = {
    "above_upper": "上轨之上",
    "inside_upper_mid": "上轨-中轨",
    "inside_mid_lower": "中轨-下轨",
    "below_lower": "下轨之下",
    "crossing": "均线交叉",
}
TREND_CODES = {"多头": "up", "空头": "down", "震荡": "flat", "数据不足": "flat"}

_TIMEFRAME_DELTA: dict[Timeframe, timedelta] = {
    Timeframe.M5: timedelta(minutes=5),
    Timeframe.M15: timedelta(minutes=15),
    Timeframe.H1: timedelta(hours=1),
    Timeframe.H4: timedelta(hours=4),
    Timeframe.D1: timedelta(days=1),
    Timeframe.W1: timedelta(days=7),
    Timeframe.MN: timedelta(days=31),
}

# ---------------------------------------------------------------------------
# 数据模型
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DatasetRecord:
    """dataset_registry 中一行 OHLCV 数据集的只读投影。"""

    dataset_id: str
    source_id: str
    entity_id: str
    frequency: str
    params: dict[str, Any]
    available_from: str | None = None
    available_to: str | None = None

    @property
    def symbol(self) -> str:
        """报告与 SQLite 中使用的标的符号。"""
        return self.entity_id or str(self.params.get("symbol") or self.dataset_id)


@dataclass
class DatasetOutcome:
    """单个数据集的分析结果或跳过/异常记录。"""

    record: DatasetRecord
    status: str  # ok / skipped / error
    reason: str = ""
    payload: dict[str, Any] | None = None
    traceback_text: str = ""
    # 持久化用的对象（写入 SQLite 后即可释放）
    patterns_obj: list[Any] = field(default_factory=list)
    signals_obj: list[Any] = field(default_factory=list)
    first_seen: dict[tuple, int] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------


def _now_utc() -> datetime:
    return datetime.now(UTC)


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat()


def _epoch_iso(ts: float | int | None) -> str | None:
    """UNIX 秒 -> ISO UTC；0/None/非有限值返回 None。"""
    if ts is None:
        return None
    try:
        value = float(ts)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return datetime.fromtimestamp(value, tz=UTC).isoformat()


def _safe_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(out):
        return None
    return out


def _jsonable(obj: Any) -> Any:
    """递归转换为 JSON 安全类型（NaN/Inf -> None，numpy 标量 -> Python）。"""
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, dict):
        return {str(k): _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, np.ndarray):
        return [_jsonable(v) for v in obj.tolist()]
    if isinstance(obj, (np.bool_, bool)):
        return bool(obj)
    if isinstance(obj, (np.integer, int)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        return _safe_float(obj)
    if isinstance(obj, datetime):
        return _iso(obj)
    if hasattr(obj, "item") and callable(obj.item):
        try:
            return _jsonable(obj.item())
        except Exception:
            pass
    return obj


def _fmt_num(value: float | None, digits: int = 2) -> str:
    if value is None:
        return "—"
    return f"{value:,.{digits}f}"


def _fmt_price(value: float | None) -> str:
    if value is None:
        return "—"
    if abs(value) >= 1000:
        return f"{value:,.2f}"
    if abs(value) >= 1:
        return f"{value:,.4f}"
    return f"{value:,.6f}"


def _fmt_pct(value: float | None, digits: int = 2) -> str:
    if value is None:
        return "—"
    if round(value, digits) == 0:
        return f"{0.0:.{digits}f}%"
    return f"{value:+.{digits}f}%"


def _fmt_int(value: int | None) -> str:
    if value is None:
        return "—"
    return f"{value:,}"


def _md(text: Any) -> str:
    """Markdown 表格单元格转义。"""
    return str(text).replace("|", "\\|").replace("\n", " ")


def _esc(text: Any) -> str:
    return html_lib.escape(str(text), quote=True)


def _pattern_label(pattern_type: str) -> str:
    return PATTERN_LABELS.get(pattern_type, pattern_type)


def _direction_label(direction: str) -> str:
    return DIRECTION_LABELS.get(str(direction).lower(), str(direction))


def _source_label(source: str) -> str:
    return SOURCE_LABELS.get(str(source).lower(), str(source))


def _vegas_label(state: str) -> str:
    return VEGAS_STATE_LABELS.get(str(state).lower(), str(state))


def _config_hash(config: Any) -> str:
    try:
        from dataclasses import asdict

        raw = repr(asdict(config)).encode("utf-8")
    except Exception:
        raw = repr(config).encode("utf-8")
    return hashlib.sha1(raw).hexdigest()[:12]


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _write_json_atomic(path: Path, payload: Any) -> None:
    _write_text_atomic(path, json.dumps(payload, ensure_ascii=False, indent=2))


def _safe_key(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", text).strip("_") or "dataset"


# ---------------------------------------------------------------------------
# 注册表与本地数据接入
# ---------------------------------------------------------------------------


def load_registry(meta_db: Path) -> list[DatasetRecord]:
    """只读打开 meta SQLite，返回启用的 OHLCV 数据集。"""
    if not meta_db.exists():
        raise FileNotFoundError(f"meta database not found: {meta_db}")
    uri = f"file:{meta_db.as_posix()}?mode=ro"
    con = sqlite3.connect(uri, uri=True)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute(
            """
            SELECT dataset_id, source_id, entity_id, params_json, frequency,
                   available_from, available_to
            FROM dataset_registry
            WHERE canonical_type = 'OHLCV' AND enabled = 1
            ORDER BY source_id, dataset_id
            """
        ).fetchall()
    finally:
        con.close()

    records: list[DatasetRecord] = []
    for row in rows:
        try:
            params = json.loads(row["params_json"] or "{}")
        except json.JSONDecodeError:
            params = {}
        records.append(
            DatasetRecord(
                dataset_id=str(row["dataset_id"]),
                source_id=str(row["source_id"]),
                entity_id=str(row["entity_id"]),
                frequency=str(row["frequency"]),
                params=params if isinstance(params, dict) else {},
                available_from=row["available_from"],
                available_to=row["available_to"],
            )
        )
    return records


def _derive_entity(record: DatasetRecord) -> str | None:
    """按 source 约定推导 canonical 分区 entity 名。"""
    if record.source_id == "ccxt":
        exchange = str(record.params.get("exchange", "binance")).upper()
        symbol = str(record.params.get("symbol") or record.entity_id)
        symbol = symbol.replace("/", "").upper()
        market_type = str(record.params.get("market_type", "spot")).upper()
        return f"CCXT-{exchange}:{symbol}:{market_type}"
    if record.source_id == "yahoo":
        return f"YAHOO:{record.entity_id}:SPOT"
    return None


class EntityIndex:
    """canonical/OHLCV 下 entity=* 目录的索引与解析。"""

    def __init__(self, data_dir: Path) -> None:
        root = data_dir / "canonical" / "OHLCV"
        self.root = root
        self.entities = (
            sorted(
                decode_entity_dir(p.name[len("entity=") :])
                for p in root.glob("entity=*")
                if p.is_dir()
            )
            if root.exists()
            else []
        )
        self._upper = {e.upper(): e for e in self.entities}

    def resolve(self, record: DatasetRecord) -> tuple[str | None, str]:
        """返回 (entity, 失败原因)。"""
        derived = _derive_entity(record)
        if derived:
            exact = self._upper.get(derived.upper())
            if exact:
                return exact, ""
            # 兼容大小写/符号差异
            matches = [e for e in self.entities if e.upper() == derived.upper()]
            if matches:
                return matches[0], ""

        key = record.entity_id.upper()
        matches = [e for e in self.entities if key and key in e.upper()]
        if record.source_id == "ccxt":
            matches = [e for e in matches if e.upper().startswith("CCXT-")]
        elif record.source_id == "yahoo":
            matches = [e for e in matches if e.upper().startswith("YAHOO:")]

        if len(matches) == 1:
            return matches[0], ""
        if not matches:
            return None, "canonical entity 目录不存在"
        return None, f"canonical entity 目录不唯一: {matches[:5]}"

    def glob(self, entity: str) -> str:
        return str(self.root / f"entity={encode_entity_dir(entity)}" / "**" / "*.parquet")


class LocalOHLCVSource:
    """基于本地 canonical parquet 的 DataSource 实现。"""

    def __init__(
        self,
        con: duckdb.DuckDBPyConnection,
        parquet_glob: str,
        symbol: str,
        timeframe: Timeframe,
        profile: MarketProfile,
    ) -> None:
        self._con = con
        self._glob = parquet_glob
        self._symbol = symbol
        self._timeframe = timeframe
        self.profile = profile
        self.dropped_unclosed_bar = False
        self.dropped_bar_timestamp: datetime | None = None

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> BarArray:
        df = self._con.execute(
            """
            SELECT event_time AS timestamp, open, high, low, close, volume,
                   ingest_timestamp
            FROM read_parquet(?, hive_partitioning=1)
            WHERE interval = ? AND event_time >= ? AND event_time < ?
            ORDER BY event_time
            """,
            [self._glob, timeframe.value, _naive_utc(start), _naive_utc(end)],
        ).fetchdf()
        if df.empty:
            return BarArray.from_bars([])
        # 同一 event_time 的重复入库记录保留最新 ingest_timestamp。
        df = df.sort_values(
            ["timestamp", "ingest_timestamp"], na_position="first"
        ).drop_duplicates(subset=["timestamp"], keep="last")
        df = df.drop(columns=["ingest_timestamp"])
        bars = load_to_bar_array(df, symbol=symbol, timeframe=timeframe)
        # 收盘价确认哲学：末根 K 线若尚未到收盘时刻，不进入分析链路。
        if len(bars) > 0:
            last = bars[-1]
            if self._is_unclosed(last.timestamp, timeframe):
                self.dropped_unclosed_bar = True
                self.dropped_bar_timestamp = last.timestamp
                bars = BarArray.from_bars(bars.raw_bars[:-1])
        return bars

    def _is_unclosed(self, bar_time: datetime, timeframe: Timeframe) -> bool:
        """按市场收盘时间判断日线是否已收盘；其它周期用固定时长近似。"""
        now = _now_utc()
        if timeframe == Timeframe.D1:
            # 24h 市场日线以 UTC 自然日切分，日期推进即视为已收盘。
            if self.profile.market in (Market.CRYPTO, Market.FX, Market.FUTURES):
                return now.date() <= bar_time.date()
            local_tz = ZoneInfo(self.profile.timezone)
            close_at = datetime.combine(
                bar_time.date(),
                self.profile.session_close_time,
                tzinfo=local_tz,
            ).astimezone(UTC)
            return now < close_at
        delta = _TIMEFRAME_DELTA.get(timeframe)
        return delta is not None and bar_time + delta > now

    def list_symbols(self, market: Market) -> list[str]:
        return [self._symbol]

    def fetch_corporate_actions(self, symbol: str, start: datetime, end: datetime) -> list[Any]:
        return []


def _naive_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(UTC).replace(tzinfo=None)


# ---------------------------------------------------------------------------
# 分析
# ---------------------------------------------------------------------------


def _last_finite(values: Any) -> float | None:
    try:
        arr = np.asarray(values, dtype=float)
    except (TypeError, ValueError):
        return None
    for value in arr[::-1]:
        out = _safe_float(value)
        if out is not None:
            return out
    return None


def _series_for_report(result: Any, limit: int) -> dict[str, list[Any]]:
    """截取最近 N 根 K 线及对齐指标，NaN -> None。"""
    bars = result.bars
    n = len(bars)
    if n == 0:
        return {
            key: []
            for key in (
                "timestamps",
                "close",
                "ema_144",
                "ema_169",
                "vegas_upper",
                "vegas_middle",
                "vegas_lower",
                "vegas_2x_upper",
                "vegas_2x_lower",
                "vegas_4x_upper",
                "vegas_4x_lower",
                "atr_14",
                "volume",
            )
        }
    length = min(max(limit, 2), n)
    indices = list(range(n - length, n))

    ind = result.indicators
    closes = bars.to_struct_arrays()[3]
    volumes = bars.to_struct_arrays()[4]
    ema_144 = ind.ema_144 if ind is not None else np.full(n, np.nan)
    ema_169 = ind.ema_169 if ind is not None else np.full(n, np.nan)
    atr_14 = ind.atr_14_raw if ind is not None else np.full(n, np.nan)
    vegas = ind.vegas if ind is not None else None
    multi = ind.vegas_multi if ind is not None else None
    v2 = multi.variants.get("2x") if multi else None
    v4 = multi.variants.get("4x") if multi else None

    return {
        "timestamps": [_iso(bars[i].timestamp) for i in indices],
        "close": [_safe_float(closes[i]) for i in indices],
        "ema_144": [_safe_float(ema_144[i]) for i in indices],
        "ema_169": [_safe_float(ema_169[i]) for i in indices],
        "vegas_upper": [_safe_float(vegas.upper[i]) if vegas else None for i in indices],
        "vegas_middle": [_safe_float(vegas.middle[i]) if vegas else None for i in indices],
        "vegas_lower": [_safe_float(vegas.lower[i]) if vegas else None for i in indices],
        "vegas_2x_upper": [_safe_float(v2.upper[i]) if v2 else None for i in indices],
        "vegas_2x_lower": [_safe_float(v2.lower[i]) if v2 else None for i in indices],
        "vegas_4x_upper": [_safe_float(v4.upper[i]) if v4 else None for i in indices],
        "vegas_4x_lower": [_safe_float(v4.lower[i]) if v4 else None for i in indices],
        "atr_14": [_safe_float(atr_14[i]) for i in indices],
        "volume": [_safe_float(volumes[i]) for i in indices],
    }


def _indicators_snapshot(result: Any) -> dict[str, Any]:
    ind = result.indicators
    if ind is None:
        return {}

    vegas = ind.vegas
    n = len(result.bars)
    ema_144 = _last_finite(ind.ema_144)
    ema_169 = _last_finite(ind.ema_169)
    state = None
    # EMA warmup 期 Vegas 状态恒为 CROSSING，不能当成真实均线交叉展示。
    if vegas is not None and vegas.state and ema_144 is not None and ema_169 is not None:
        state_idx = min(n - 1, len(vegas.state) - 1)
        state = vegas.state[state_idx].value

    multi: dict[str, Any] = {}
    if ind.vegas_multi is not None:
        for name, channel in ind.vegas_multi.variants.items():
            channel_upper = _last_finite(channel.upper)
            channel_state = None
            if channel.state and channel_upper is not None:
                channel_state = channel.state[min(n - 1, len(channel.state) - 1)].value
            multi[name] = {
                "upper": _last_finite(channel.upper),
                "middle": _last_finite(channel.middle),
                "lower": _last_finite(channel.lower),
                "width_pct": (
                    _last_finite(channel.width) * 100
                    if _last_finite(channel.width) is not None
                    else None
                ),
                "state": channel_state,
                "state_label": _vegas_label(channel_state) if channel_state else None,
            }

    return {
        "atr_14_raw": _last_finite(ind.atr_14_raw),
        "atr_14": _last_finite(ind.atr_14),
        "ema_144": _last_finite(ind.ema_144),
        "ema_169": _last_finite(ind.ema_169),
        "vegas": {
            "upper": _last_finite(vegas.upper) if vegas else None,
            "middle": _last_finite(vegas.middle) if vegas else None,
            "lower": _last_finite(vegas.lower) if vegas else None,
            "width_pct": (
                _last_finite(vegas.width) * 100
                if vegas and _last_finite(vegas.width) is not None
                else None
            ),
            "diff": _last_finite(vegas.diff) if vegas else None,
            "state": state,
            "state_label": _vegas_label(state) if state else None,
        },
        "vegas_multi": multi,
    }


def _structure_snapshot(result: Any) -> dict[str, Any]:
    # 需求变更 2026-12-12：reversal_points/segments 全保留（原 [-6:]/[-3:] 截断，
    # 浏览器 segment 只画最后两个极点）；与 envelopes 同口径，UI 按显示窗口过滤。
    points = result.reversal_points
    segments = result.segments
    envelopes = list(result.envelopes)  # 需求变更：全保留，UI 按显示窗口过滤

    return {
        "last_pole_type": points[-1].pole_type.value if points else None,
        "last_segment_direction": segments[-1].direction if segments else None,
        "reversal_points": [
            {
                "index": p.index,
                "time": _epoch_iso(p.timestamp),
                "pole": _safe_float(p.pole),
                "body": _safe_float(p.body),
                "pole_type": p.pole_type.value,
                "status": p.status.value,
            }
            for p in points
        ],
        "segments": [
            {
                "start_index": s.start_point.index,
                "end_index": s.end_point.index,
                "start_time": _epoch_iso(s.start_point.timestamp),
                "end_time": _epoch_iso(s.end_point.timestamp),
                "direction": s.direction,
                "k": _safe_float(s.k),
                "b": _safe_float(s.b),
                "volatility": _safe_float(s.volatility),
                "index_span": s.index_span,
                "average_volume": _safe_float(s.average_volume),
            }
            for s in segments
        ],
        "envelopes": [
            {
                "start_index": e.start_point.index,
                "end_index": e.end_point.index,
                "start_time": _epoch_iso(e.start_point.timestamp),
                "end_time": _epoch_iso(e.end_point.timestamp),
                "k": _safe_float(e.k),
                "b": _safe_float(e.b),
                "weight": e.weight,
                "movable_distance": _safe_float(e.movable_distance),
                "breakout_index": e.breakout_pivot.index if e.breakout_pivot else None,
                "breakout_time": (
                    _epoch_iso(e.breakout_pivot.timestamp) if e.breakout_pivot else None
                ),
            }
            for e in envelopes
        ],
    }


def _pattern_key(pattern: Any) -> tuple:
    return (
        pattern.type,
        pattern.start_index,
        pattern.end_index,
        int(pattern.order or 0),
    )


def _fallback_first_seen(pattern: Any, n_bars: int) -> int:
    """无回放时的保守首次可见 index：末反转点确认延迟。"""
    delay = max(1, int(pattern.order or 1) - 1)
    return min(pattern.end_index + delay, max(n_bars - 1, 0))


def _pattern_entry_price(pattern: Any) -> float | None:
    """形态入场/突破参考价。

    只接受形态自身给出的颈线/突破位；``pattern.b`` 是直线截距，
    可能为负或量纲不匹配，不能当作价格展示。
    """
    extra = pattern.extra_data or {}
    for key in ("neckline_rate", "breakout_level"):
        value = _safe_float(extra.get(key))
        if value is not None and value > 0:
            return value
    return None


def _pattern_to_dict(
    pattern: Any,
    first_seen_index: int,
    bars: Any,
) -> dict[str, Any]:
    n = len(bars)
    first_seen_time = None
    if 0 <= first_seen_index < n:
        first_seen_time = _iso(bars[first_seen_index].timestamp)
    delay = max(1, int(pattern.order or 1) - 1)
    confirmation_pending = pattern.end_index + delay > max(n - 1, 0)
    return {
        "type": pattern.type,
        "type_label": _pattern_label(pattern.type),
        "direction": pattern.direction.value,
        "direction_label": _direction_label(pattern.direction.value),
        "score": _safe_float(pattern.total_score),
        "order": int(pattern.order or 0),
        "start_index": pattern.start_index,
        "end_index": pattern.end_index,
        "start_time": _epoch_iso(pattern.start_timestamp),
        "end_time": _epoch_iso(pattern.end_timestamp),
        "segments_count": pattern.segments_count,
        "volatility": _safe_float(pattern.volatility),
        "entry_price": _pattern_entry_price(pattern),
        "breakout_level": _safe_float((pattern.extra_data or {}).get("breakout_level")),
        "first_seen_index": first_seen_index,
        "first_seen_time": first_seen_time,
        "confirmation_pending": confirmation_pending,
        "has_tentative_points": bool(pattern.has_tentative_points),
        "sub_scores": _jsonable(pattern.sub_scores),
        "extra_data": _jsonable(pattern.extra_data),
    }


def _positive_price(value: Any) -> float | None:
    out = _safe_float(value)
    return out if out is not None and out > 0 else None


def _signal_to_dict(signal: Any) -> dict[str, Any]:
    return {
        "signal_id": signal.signal_id,
        "index": signal.index,
        "time": _epoch_iso(signal.timestamp),
        "direction": signal.direction.value,
        "direction_label": _direction_label(signal.direction.value),
        "source": signal.source.value,
        "source_label": _source_label(signal.source.value),
        "score": _safe_float(signal.score),
        "pattern_type": signal.pattern_type,
        "pattern_label": _pattern_label(signal.pattern_type) if signal.pattern_type else "",
        "entry_price": _positive_price(signal.entry_price),
        "stop_loss_hint": _positive_price(signal.stop_loss_hint),
        "target_hint": _positive_price(signal.target_hint),
        "first_seen_index": signal.first_seen_index,
        "first_seen_time": _epoch_iso(signal.first_seen_timestamp),
        "decision_time": _epoch_iso(signal.decision_timestamp),
        "data_available_until": _epoch_iso(signal.data_available_until),
    }


def _trend_of(
    close: float | None,
    ema_144: float | None,
    ema_169: float | None,
    vegas_middle: float | None,
) -> tuple[str, str]:
    if close is None or ema_144 is None or ema_169 is None:
        return "数据不足", "flat"
    if ema_144 > ema_169 and (vegas_middle is None or close >= vegas_middle):
        return "多头", "up"
    if ema_144 < ema_169 and (vegas_middle is None or close <= vegas_middle):
        return "空头", "down"
    return "震荡", "flat"


def _build_payload(
    record: DatasetRecord,
    entity: str,
    result: Any,
    args: argparse.Namespace,
    run_id: str,
    generated_at: datetime,
    first_seen_map: dict[tuple, int],
    first_seen_source: str,
) -> tuple[dict[str, Any], list[Any], list[Any], dict[tuple, int]]:
    bars = result.bars
    n = len(bars)
    closes = bars.to_struct_arrays()[3]

    patterns = list(result.patterns)
    signals = list(result.signals)
    if args.min_pattern_score > 0:
        patterns = [p for p in patterns if (p.total_score or 0) >= args.min_pattern_score]
    if args.min_signal_score > 0:
        signals = [s for s in signals if (s.score or 0) >= args.min_signal_score]

    patterns.sort(key=lambda p: (-(p.total_score or 0), p.end_index))
    signals.sort(key=lambda s: (-(s.score or 0), s.index))

    resolved_first_seen: dict[tuple, int] = {}
    pattern_dicts: list[dict[str, Any]] = []
    for pattern in patterns:
        key = _pattern_key(pattern)
        first_seen = first_seen_map.get(key)
        if first_seen is None:
            first_seen = _fallback_first_seen(pattern, n)
        resolved_first_seen[key] = first_seen
        pattern_dicts.append(_pattern_to_dict(pattern, first_seen, bars))

    signal_dicts = [_signal_to_dict(s) for s in signals]

    indicators = _indicators_snapshot(result)
    structure = _structure_snapshot(result)

    close = _last_finite(closes)
    atr = indicators.get("atr_14_raw")
    atr_pct = (atr / close * 100) if atr is not None and close else None
    ema_144 = indicators.get("ema_144")
    ema_169 = indicators.get("ema_169")
    ema_spread_pct = (
        (ema_144 - ema_169) / ema_169 * 100
        if ema_144 is not None and ema_169 not in (None, 0)
        else None
    )
    vegas = indicators.get("vegas") or {}
    trend, trend_code = _trend_of(close, ema_144, ema_169, vegas.get("middle"))

    change_1d = None
    if n >= 2 and closes[-2] and math.isfinite(float(closes[-2])):
        change_1d = (float(closes[-1]) / float(closes[-2]) - 1) * 100
    change_20d = None
    if n >= 21 and closes[-21] and math.isfinite(float(closes[-21])):
        change_20d = (float(closes[-1]) / float(closes[-21]) - 1) * 100

    last_time = bars[-1].timestamp
    stale_days = max(0, (_now_utc() - last_time).days)
    stale = stale_days > 7

    warnings: list[str] = []
    if stale:
        warnings.append("stale_data")
    if n < 300:
        warnings.append("short_history_lt_300")
    if not patterns:
        warnings.append("no_patterns")
    if not signals:
        warnings.append("no_signals")
    if (indicators.get("vegas") or {}).get("upper") is None:
        warnings.append("vegas_1x_unavailable")
    if "4x" in (indicators.get("vegas_multi") or {}):
        v4 = indicators["vegas_multi"]["4x"]
        if v4.get("upper") is None:
            warnings.append("vegas_4x_unavailable")

    pattern_counts = {"long": 0, "short": 0, "neutral": 0}
    for p in patterns:
        pattern_counts[p.direction.value] = pattern_counts.get(p.direction.value, 0) + 1
    signal_counts = {"long": 0, "short": 0, "neutral": 0}
    for s in signals:
        signal_counts[s.direction.value] = signal_counts.get(s.direction.value, 0) + 1

    top_pattern = pattern_dicts[0] if pattern_dicts else None
    top_confirmed_pattern = next(
        (p for p in pattern_dicts if not p.get("confirmation_pending")), None
    )
    top_signal = signal_dicts[0] if signal_dicts else None
    directional_signals = [
        sig for sig in signal_dicts if sig.get("direction") in ("long", "short")
    ]
    top_directional_signal = directional_signals[0] if directional_signals else None
    latest_signal = (
        max(signal_dicts, key=lambda s: (s.get("index") or 0, s.get("score") or 0))
        if signal_dicts
        else None
    )
    pending_pattern_count = sum(
        1 for pattern in pattern_dicts if pattern.get("confirmation_pending")
    )

    top_signal_score = max((s.score or 0) for s in signals) if signals else 0.0
    confirmed_pattern_scores = [
        (p.get("score") or 0) * 100
        for p in pattern_dicts
        if not p.get("confirmation_pending")
    ]
    top_confirmed_pattern_score = (
        max(confirmed_pattern_scores) if confirmed_pattern_scores else 0.0
    )
    # 强度：方向性信号优先（可执行），形态作为结构确认；待确认形态不计入。
    directional_score = (top_directional_signal or {}).get("score") or 0.0
    signal_strength = directional_score or top_signal_score
    rank_score = 0.6 * signal_strength + 0.4 * top_confirmed_pattern_score

    summary = {
        "bar_count": n,
        "first_bar": _iso(bars[0].timestamp),
        "last_bar": _iso(last_time),
        "last_close": close,
        "change_1d_pct": change_1d,
        "change_20d_pct": change_20d,
        "trend": trend,
        "trend_code": trend_code,
        "ema_spread_pct": ema_spread_pct,
        "atr_pct": atr_pct,
        "vegas_state": vegas.get("state"),
        "vegas_state_label": vegas.get("state_label"),
        "pattern_count": len(patterns),
        "pending_pattern_count": pending_pattern_count,
        "signal_count": len(signals),
        "pattern_direction_counts": pattern_counts,
        "signal_direction_counts": signal_counts,
        "top_pattern": top_pattern,
        "top_confirmed_pattern": top_confirmed_pattern,
        "top_signal": top_signal,
        "top_directional_signal": top_directional_signal,
        "latest_signal": latest_signal,
        "rank_score": round(rank_score, 4),
        "stale": stale,
        "stale_days": stale_days,
        "warnings": warnings,
    }

    patterns_capped = pattern_dicts[: args.max_json_items]
    signals_capped = signal_dicts[: args.max_json_items]

    payload = {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "generated_at": _iso(generated_at),
        "pattern_fwd_events": _pattern_fwd_events(pattern_dicts, closes),
        "dataset": {
            "dataset_id": record.dataset_id,
            "source_id": record.source_id,
            "entity_id": record.entity_id,
            "symbol": record.symbol,
            "canonical_entity": entity,
            "timeframe": record.frequency,
            "available_from": record.available_from,
            "available_to": record.available_to,
        },
        "parameters": {
            "orders": list(DEFAULT_ORDERS),
            "min_pattern_score": args.min_pattern_score,
            "min_signal_score": args.min_signal_score,
            "min_bars": args.min_bars,
            "replay": bool(args.replay),
            "first_seen_source": first_seen_source,
            "pipeline_market_profile": "CRYPTO（create_default_pipeline 默认）",
        },
        "summary": summary,
        "indicators": indicators,
        "structure": structure,
        "patterns": patterns_capped,
        "signals": signals_capped,
        "patterns_truncated": len(patterns) > len(patterns_capped),
        "signals_truncated": len(signals) > len(signals_capped),
        "series": _series_for_report(result, args.series_bars),
    }
    return payload, patterns, signals, resolved_first_seen


def analyze_dataset(
    record: DatasetRecord,
    entity: str,
    con: duckdb.DuckDBPyConnection,
    entity_index: EntityIndex,
    args: argparse.Namespace,
    run_id: str,
    generated_at: datetime,
) -> DatasetOutcome:
    try:
        timeframe = Timeframe(record.frequency)
    except ValueError:
        return DatasetOutcome(
            record=record,
            status="skipped",
            reason=f"不支持的周期: {record.frequency}",
        )

    market = Market.US if record.source_id == "yahoo" else Market.CRYPTO
    profile = MarketProfile.for_market(market)
    source = LocalOHLCVSource(
        con,
        entity_index.glob(entity),
        record.symbol,
        timeframe,
        profile,
    )
    pipeline = create_default_pipeline(source, is_realtime=False)
    result = pipeline.run(record.symbol, timeframe, args.start, args.end)

    if len(result.bars) == 0:
        return DatasetOutcome(record=record, status="skipped", reason="区间内无 K 线")
    if len(result.bars) < args.min_bars:
        return DatasetOutcome(
            record=record,
            status="skipped",
            reason=f"K 线不足 {args.min_bars} 根（实际 {len(result.bars)}）",
        )
    if result.indicators is None:
        return DatasetOutcome(record=record, status="skipped", reason="指标结果为空")

    first_seen_map: dict[tuple, int] = {}
    first_seen_source = "confirmation_delay"
    if args.replay:
        engine = ReplayEngine(
            scanner=pipeline.scanner,
            dispatcher=pipeline.dispatcher,
            indicators=result.indicators,
            config=pipeline.config,
            market_profile=pipeline.market_profile,
        )
        replay_results = engine.run(result.bars, orders=DEFAULT_ORDERS)
        for rp in replay_results:
            first_seen_map[_pattern_key(rp.pattern)] = rp.first_seen_index
        first_seen_source = "replay"

    payload, patterns, signals, resolved_first_seen = _build_payload(
        record=record,
        entity=entity,
        result=result,
        args=args,
        run_id=run_id,
        generated_at=generated_at,
        first_seen_map=first_seen_map,
        first_seen_source=first_seen_source,
    )
    payload["parameters"]["bar_close_profile"] = source.profile.market.value
    payload["parameters"]["dropped_unclosed_bar"] = source.dropped_unclosed_bar
    if source.dropped_unclosed_bar:
        payload["parameters"]["dropped_bar_timestamp"] = _iso(
            source.dropped_bar_timestamp
        )
        payload["summary"]["warnings"].append("dropped_unclosed_bar")
    return DatasetOutcome(
        record=record,
        status="ok",
        payload=payload,
        patterns_obj=patterns,
        signals_obj=signals,
        first_seen=resolved_first_seen,
    )


# ---------------------------------------------------------------------------
# SQLite 持久化
# ---------------------------------------------------------------------------


def persist_outcome(
    store: PatternStore,
    outcome: DatasetOutcome,
    config_hash: str,
) -> tuple[int, int]:
    """将形态/信号写入 PatternStore；返回实际新增行数。"""
    if outcome.payload is None:
        return 0, 0
    n_bars = outcome.payload["summary"]["bar_count"]
    rps: list[ReplayPattern] = []
    for pattern in outcome.patterns_obj:
        first_seen = outcome.first_seen.get(_pattern_key(pattern))
        if first_seen is None:
            first_seen = _fallback_first_seen(pattern, n_bars)
        rps.append(ReplayPattern(pattern=pattern, first_seen_index=first_seen))

    pattern_rows = store.store_replay_results(
        symbol=outcome.record.symbol,
        timeframe=outcome.record.frequency,
        results=rps,
    )
    signal_rows = store.store_signals(
        symbol=outcome.record.symbol,
        timeframe=outcome.record.frequency,
        signals=outcome.signals_obj,
    )
    store.store_run(
        symbol=outcome.record.symbol,
        timeframe=outcome.record.frequency,
        bar_count=n_bars,
        config_hash=config_hash,
        pattern_count=len(outcome.patterns_obj),
        signal_count=len(outcome.signals_obj),
    )
    return pattern_rows, signal_rows


# ---------------------------------------------------------------------------
# Markdown 报告
# ---------------------------------------------------------------------------


def _md_table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    lines = ["| " + " | ".join(_md(h) for h in headers) + " |"]
    lines.append("| " + " | ".join("---" for _ in headers) + " |")
    for row in rows:
        lines.append("| " + " | ".join(_md(c) for c in row) + " |")
    return "\n".join(lines)


def render_markdown(
    run_id: str,
    generated_at: datetime,
    outcomes: Sequence[DatasetOutcome],
    args: argparse.Namespace,
    totals: dict[str, Any],
    regime_ctx: dict[str, Any] | None = None,
) -> str:
    ok = [o for o in outcomes if o.status == "ok" and o.payload]
    skipped = [o for o in outcomes if o.status == "skipped"]
    errors = [o for o in outcomes if o.status == "error"]
    ok.sort(key=lambda o: o.payload["summary"]["rank_score"], reverse=True)  # type: ignore[index]

    top_signals: list[tuple[DatasetOutcome, dict[str, Any]]] = []
    top_patterns: list[tuple[DatasetOutcome, dict[str, Any]]] = []
    for outcome in ok:
        payload = outcome.payload
        assert payload is not None
        for sig in payload["signals"][:3]:
            top_signals.append((outcome, sig))
        for pat in payload["patterns"][:3]:
            top_patterns.append((outcome, pat))
    top_signals.sort(key=lambda x: -(x[1].get("score") or 0))
    top_patterns.sort(key=lambda x: -(x[1].get("score") or 0))
    first_seen_text = (
        "ReplayEngine 回放" if args.replay else "末反转点确认延迟（保守估计）"
    )

    data_cutoff_label = totals["last_bar"] or "—"
    lines: list[str] = [
        f"# K线技术指标与形态分析报告 · 数据截至 {data_cutoff_label}",
        "",
        f"> 生成时间：{_iso(generated_at)}  ",
        "> 数据源：本地 ChronoForge canonical OHLCV（只读）  ",
        "> 分析口径：kline_analysis v3（ATR/EMA/Vegas → ZigZag → 形态 → 信号）；"
        "形态分数 0-1，信号分数 0-100  ",
        "> 价格口径：canonical 原始 OHLCV，未做复权/公司行为调整；股票拆分可能形成价格跳变  ",
        "> K 线口径：只使用已收盘 K 线，末根未收盘 K 线自动剔除  ",
        "> 末段形态：右窗口不足 order 根 K 线的标记为「待确认」  ",
        f"> 首次可见口径：{first_seen_text}  ",
        "> 强度口径：0.6×方向性信号最高分 + 0.4×已确认形态最高分（待确认形态不计入）  ",
        "> 同类历史口径：同形态+同方向跨标的池化；触发点=首次可见；"
        "触发后表现=固定窗口（5/10/20/60 根）方向性收益  ",
        "",
        "## 概览",
        "",
        _md_table(
            ["指标", "数值"],
            [
                [
                    "数据集（选中/成功/跳过/异常）",
                    f"{totals['selected']} / {len(ok)} / {len(skipped)} / {len(errors)}",
                ],
                ["K 线总数", _fmt_int(totals["bars"])],
                [
                    "形态总数",
                    f"{_fmt_int(totals['patterns'])}（待确认 {totals['pending_patterns']}）",
                ],
                ["信号总数", _fmt_int(totals["signals"])],
                [
                    "信号方向",
                    f"多 {totals['long_signals']} / 空 {totals['short_signals']} / "
                    f"中性 {totals['neutral_signals']}",
                ],
                ["数据截止", totals["last_bar"] or "—"],
            ],
        ),
        "",
    ]

    lines.extend(_regime_banner_lines(regime_ctx))
    lines.append("")

    # 将信号分为历史信号和当前信号
    last_bar_iso = totals.get("last_bar")
    current_signals: list[tuple[DatasetOutcome, dict[str, Any]]] = []
    historical_signals: list[tuple[DatasetOutcome, dict[str, Any]]] = []

    for outcome, sig in top_signals:
        if _is_current_signal(sig, last_bar_iso):
            current_signals.append((outcome, sig))
        else:
            historical_signals.append((outcome, sig))

    regime = (regime_ctx or {}).get("regime")
    pattern_history = aggregate_pattern_history([o.payload for o in ok])
    # 形态层面的最新触发：确认期内的形态并入当前信号表（伪信号行）
    current_rows = current_signals + _pending_pattern_pseudo_signals(ok)

    if current_rows:
        lines.extend(
            [
                f"## 当前信号（需关注执行，Top {len(current_rows)}）",
                "",
                (
                    "> 当前信号包括：确认期内的形态（`confirmation_pending=True`）"
                    "以及突破后未到期（`first_seen_time + 合理持有期 > 当前时间`）的信号。  "
                    "> 同类历史口径：同形态+同方向跨标的池化，触发点=首次可见，"
                    "统计触发后 5/10/20/60 根的方向性胜率·均值收益；"
                    "仅计入已收盘且走完对应窗口的形态事件，样本 <5 视为不足。"
                ),
                "",
                _md_table(
                    [
                        "#", "标的", "方向", "评分", "来源", "形态",
                        "入场", "止损", "目标", "触发时间", "首次可见", "状态",
                        "同类样本", "同类历史表现（胜率·均值）",
                    ],
                    [
                        [
                            i,
                            o.payload["dataset"]["symbol"],  # type: ignore[index]
                            sig.get("direction_label"),
                            _fmt_num(sig.get("score"), 1),
                            sig.get("source_label"),
                            sig.get("pattern_label") or "—",
                            _fmt_price(sig.get("entry_price")),
                            _fmt_price(sig.get("stop_loss_hint")),
                            _fmt_price(sig.get("target_hint")),
                            (sig.get("time") or "")[:10],
                            (sig.get("first_seen_time") or "")[:10],
                            (
                                "🔴 确认中" if sig.get("confirmation_pending") else "⚠️ 有效期内"
                            ) + (
                                f" · {regime_signal_note(sig.get('direction'), regime)}"
                                if regime_signal_note(sig.get("direction"), regime) else ""
                            ),
                            *_history_cells(pattern_history.get(
                                (sig.get("pattern_type"), sig.get("direction"))
                            )),
                        ]
                        for i, (o, sig) in enumerate(current_rows, 1)
                    ],
                ),
                "",
            ]
        )

    if historical_signals:
        lines.extend(
            [
                f"## 历史信号（用于效果评估，Top {len(historical_signals)}）",
                "",
                "> 历史信号已到期，可用于统计胜率和平均持有周期。",
                "",
                _md_table(
                    [
                        "#", "标的", "方向", "评分", "来源", "形态",
                        "入场", "止损", "目标", "触发时间", "首次可见",
                    ],
                    [
                        [
                            i,
                            o.payload["dataset"]["symbol"],  # type: ignore[index]
                            sig.get("direction_label"),
                            _fmt_num(sig.get("score"), 1),
                            sig.get("source_label"),
                            sig.get("pattern_label") or "—",
                            _fmt_price(sig.get("entry_price")),
                            _fmt_price(sig.get("stop_loss_hint")),
                            _fmt_price(sig.get("target_hint")),
                            (sig.get("time") or "")[:10],
                            (sig.get("first_seen_time") or "")[:10],
                        ]
                        for i, (o, sig) in enumerate(historical_signals, 1)
                    ],
                ),
                "",
            ]
        )

    if top_patterns:
        lines.extend(
            [
                f"## 形态榜（每标的取前 3，全局 Top {args.top_patterns}）",
                "",
                _md_table(
                    ["#", "标的", "形态", "方向", "评分", "Order", "区间", "入场/突破位"],
                    [
                        [
                            i,
                            o.payload["dataset"]["symbol"],  # type: ignore[index]
                            (
                                f"{pat.get('type_label')}（待确认）"
                                if pat.get("confirmation_pending")
                                else pat.get("type_label")
                            ),
                            pat.get("direction_label"),
                            _fmt_num(pat.get("score"), 3),
                            pat.get("order"),
                            (
                                f"{(pat.get('start_time') or '')[:10]} → "
                                f"{(pat.get('end_time') or '')[:10]}"
                            ),
                            _fmt_price(pat.get("breakout_level") or pat.get("entry_price")),
                        ]
                        for i, (o, pat) in enumerate(top_patterns[: args.top_patterns], 1)
                    ],
                ),
                "",
            ]
        )

    lines.extend(
        [
            "## 数据集矩阵",
            "",
            _md_table(
                [
                    "标的",
                    "来源",
                    "收盘",
                    "1D%",
                    "20D%",
                    "趋势",
                    "EMA差%",
                    "ATR%",
                    "Vegas",
                    "形态 L/S/N",
                    "信号 L/S/N",
                    "最强信号",
                    "最新信号",
                    "最新K线",
                    "标记",
                ],
                [
                    [
                        o.payload["dataset"]["symbol"],  # type: ignore[index]
                        o.payload["dataset"]["source_id"],  # type: ignore[index]
                        _fmt_price(o.payload["summary"]["last_close"]),  # type: ignore[index]
                        _fmt_pct(o.payload["summary"]["change_1d_pct"]),  # type: ignore[index]
                        _fmt_pct(o.payload["summary"]["change_20d_pct"]),  # type: ignore[index]
                        o.payload["summary"]["trend"],  # type: ignore[index]
                        _fmt_pct(o.payload["summary"]["ema_spread_pct"]),  # type: ignore[index]
                        _fmt_num(o.payload["summary"]["atr_pct"]),  # type: ignore[index]
                        o.payload["summary"]["vegas_state_label"] or "—",  # type: ignore[index]
                        "{}/{}/{}".format(
                            o.payload["summary"]["pattern_direction_counts"]["long"],  # type: ignore[index]
                            o.payload["summary"]["pattern_direction_counts"]["short"],  # type: ignore[index]
                            o.payload["summary"]["pattern_direction_counts"]["neutral"],  # type: ignore[index]
                        ),
                        "{}/{}/{}".format(
                            o.payload["summary"]["signal_direction_counts"]["long"],  # type: ignore[index]
                            o.payload["summary"]["signal_direction_counts"]["short"],  # type: ignore[index]
                            o.payload["summary"]["signal_direction_counts"]["neutral"],  # type: ignore[index]
                        ),
                        (
                            f"{o.payload['summary']['top_directional_signal']['direction_label']} "
                            f"{_fmt_num(
                                o.payload['summary']['top_directional_signal']['score'], 1
                            )}"
                            if o.payload["summary"]["top_directional_signal"]  # type: ignore[index]
                            else "—"
                        ),
                        (
                            f"{o.payload['summary']['latest_signal']['direction_label']} "
                            f"{(o.payload['summary']['latest_signal']['time'] or '')[:10]}"
                            if o.payload["summary"]["latest_signal"]  # type: ignore[index]
                            else "—"
                        ),
                        (o.payload["summary"]["last_bar"] or "")[:10],  # type: ignore[index]
                        ", ".join(o.payload["summary"]["warnings"]) or "—",  # type: ignore[index]
                    ]
                    for o in ok
                ],
            ),
            "",
            f"## 重点标的明细（Top {args.top_n}）",
            "",
        ]
    )

    for outcome in ok[: args.top_n]:
        payload = outcome.payload
        assert payload is not None
        ds = payload["dataset"]
        summary = payload["summary"]
        indicators = payload["indicators"]
        vegas = indicators.get("vegas") or {}
        structure = payload["structure"]
        lines.extend(
            [
                f"### {ds['symbol']} · {ds['dataset_id']}",
                "",
                f"- 收盘：{_fmt_price(summary['last_close'])}"
                f"（1D {_fmt_pct(summary['change_1d_pct'])}，"
                f"20D {_fmt_pct(summary['change_20d_pct'])}）；"
                f"趋势：{summary['trend']}；Vegas：{summary['vegas_state_label'] or '—'}",
                f"- ATR(14)：{_fmt_price(indicators.get('atr_14_raw'))}"
                f"（{_fmt_num(summary['atr_pct'])}%）；"
                f"EMA144/169：{_fmt_price(indicators.get('ema_144'))} / "
                f"{_fmt_price(indicators.get('ema_169'))}；"
                f"EMA 差：{_fmt_pct(summary['ema_spread_pct'])}",
                f"- Vegas 通道：上 {_fmt_price(vegas.get('upper'))} / "
                f"中 {_fmt_price(vegas.get('middle'))} / "
                f"下 {_fmt_price(vegas.get('lower'))}，"
                f"宽度 {_fmt_num(vegas.get('width_pct'))}%",
                f"- 结构：最后极点 {structure.get('last_pole_type') or '—'}，"
                f"最后段 {structure.get('last_segment_direction') or '—'}；"
                f"反转点 {len(structure.get('reversal_points') or [])}，"
                f"段 {len(structure.get('segments') or [])}，"
                f"包络 {len(structure.get('envelopes') or [])}",
                f"- 最新 K 线：{summary['last_bar']}；K 线数：{summary['bar_count']}；"
                f"形态 {summary['pattern_count']}"
                f"（待确认 {summary['pending_pattern_count']}），"
                f"信号 {summary['signal_count']}",
                "",
            ]
        )
        if payload["patterns"]:
            lines.extend(
                [
                    "**最近形态（已确认优先）**",
                    "",
                    _md_table(
                        ["形态", "方向", "评分", "Order", "区间", "首次可见", "突破位"],
                        [
                            [
                                (
                                    f"{pat.get('type_label')}（待确认）"
                                    if pat.get("confirmation_pending")
                                    else pat.get("type_label")
                                ),
                                pat.get("direction_label"),
                                _fmt_num(pat.get("score"), 3),
                                pat.get("order"),
                                (
                                    f"{(pat.get('start_time') or '')[:10]} → "
                                    f"{(pat.get('end_time') or '')[:10]}"
                                ),
                                (pat.get("first_seen_time") or "")[:10] or "—",
                                _fmt_price(pat.get("breakout_level")),
                            ]
                            for pat in _recent_patterns(payload["patterns"])
                        ],
                    ),
                    "",
                ]
            )
        if payload["signals"]:
            lines.extend(
                [
                    "**最近信号（按时间）**",
                    "",
                    _md_table(
                        ["方向", "评分", "来源", "形态", "入场", "止损", "目标",
                         "触发时间", "首次可见"],
                        [
                            [
                                sig.get("direction_label"),
                                _fmt_num(sig.get("score"), 1),
                                sig.get("source_label"),
                                sig.get("pattern_label") or "—",
                                _fmt_price(sig.get("entry_price")),
                                _fmt_price(sig.get("stop_loss_hint")),
                                _fmt_price(sig.get("target_hint")),
                                (sig.get("time") or "")[:10],
                                (sig.get("first_seen_time") or "")[:10],
                            ]
                            for sig in sorted(
                                payload["signals"],
                                key=lambda s: -(s.get("index") or 0),
                            )[:5]
                        ],
                    ),
                    "",
                ]
            )

    if skipped or errors:
        lines.extend(
            [
                "## 跳过与异常",
                "",
                "> 跳过多为历史长度不足；EMA169 / Vegas 1x 需至少 169 根，"
                "但报告默认门槛为 `--min-bars` 200（低于门槛整组跳过）。",
                "",
            ]
        )
        rows: list[list[Any]] = []
        issue_limit = 30
        skipped_show = skipped[:issue_limit]
        remaining = max(issue_limit - len(skipped_show), 0)
        errors_show = errors[:remaining]
        for outcome in skipped_show:
            rows.append(
                [
                    outcome.record.dataset_id,
                    outcome.record.symbol,
                    "skipped",
                    outcome.reason,
                ]
            )
        for outcome in errors_show:
            reason = outcome.reason
            if not reason and outcome.traceback_text:
                reason = outcome.traceback_text.splitlines()[-1]
            rows.append(
                [
                    outcome.record.dataset_id,
                    outcome.record.symbol,
                    "error",
                    reason,
                ]
            )
        lines.append(_md_table(["数据集", "标的", "状态", "原因"], rows))
        if len(skipped) + len(errors) > len(rows):
            lines.append(
                f"\n> 仅展示前 {issue_limit} 项；共跳过 {len(skipped)}、异常 {len(errors)}"
                "（完整明细见 manifest.json）。"
            )
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"


# ---------------------------------------------------------------------------
# HTML 报告
# ---------------------------------------------------------------------------

_HTML_STYLE = """
:root{
  --bg:#0b0e14;--panel:#0f141d;--panel2:#111824;--line:#1f2733;--line2:#273345;
  --text:#c9d4e3;--bright:#eaf2ff;--muted:#7b8ca4;--blue:#3d9bff;--orange:#f7931a;
  --green:#3ddc97;--red:#ff5c5c;--purple:#a78bfa;--cyan:#22d3ee;--yellow:#f5c542;
  --mono:ui-monospace,SFMono-Regular,"SF Mono",Menlo,Consolas,monospace;
}
*{box-sizing:border-box}
html,body{margin:0;padding:0;background:var(--bg);color:var(--text);
  font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",
    "Segoe UI",sans-serif;
  font-size:13px;-webkit-font-smoothing:antialiased}
body::before{content:"";position:fixed;inset:0;pointer-events:none;z-index:-1;
  background:radial-gradient(900px 420px at 12% -10%,rgba(61,155,255,.10),transparent 60%),
             radial-gradient(760px 380px at 88% -8%,rgba(34,211,238,.06),transparent 60%)}
.wrap{max-width:1440px;margin:0 auto;padding:22px 22px 56px}
.brand{font-family:var(--mono);font-size:10px;letter-spacing:.18em;text-transform:uppercase;
  color:var(--muted);display:flex;align-items:center;gap:9px}
.dot{width:6px;height:6px;border-radius:50%;background:var(--green);
  box-shadow:0 0 10px var(--green)}
h1{font-size:23px;margin:8px 0 4px;color:var(--bright);font-weight:600;letter-spacing:.01em}
.sub{color:var(--muted);font-size:12px}
.cutoff{margin-top:10px;padding:9px 12px;border:1px solid var(--line2);
  border-left:3px solid var(--blue);background:var(--panel);border-radius:4px;
  color:#a9bad1;font-size:12px;line-height:1.7}
.kpis{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:10px;margin:16px 0 18px}
.kpi{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:12px 14px}
.kpi .label{font-size:10px;color:var(--muted);letter-spacing:.08em;text-transform:uppercase}
.kpi .value{font-family:var(--mono);font-size:20px;color:var(--bright);
  margin-top:6px;font-weight:600}
.kpi .sub{font-size:11px;color:var(--muted);margin-top:3px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:12px;
  padding:16px 18px;margin:14px 0}
.panel h2{font-size:14px;margin:0 0 12px;color:var(--bright);font-weight:600;
  display:flex;align-items:center;gap:8px}
.panel h2 .hint{font-size:10px;color:var(--muted);font-weight:400}
.panel h3{font-size:13px;margin:14px 0 8px;color:var(--bright);font-weight:600}
.table-wrap{overflow-x:auto;border:1px solid var(--line2);border-radius:8px}
table{border-collapse:collapse;width:100%;min-width:720px}
th,td{padding:8px 10px;text-align:left;border-bottom:1px solid var(--line);
  white-space:nowrap;vertical-align:top}
th{position:sticky;top:0;background:var(--panel2);color:var(--muted);font-size:10px;
  letter-spacing:.06em;text-transform:uppercase;font-weight:600;cursor:pointer;user-select:none}
th:hover{color:var(--bright)}
tbody tr:hover{background:rgba(61,155,255,.05)}
tbody tr:last-child td{border-bottom:none}
.num{font-family:var(--mono);text-align:right}
.muted{color:var(--muted)}
.badge{display:inline-block;padding:2px 7px;border-radius:4px;font-size:10px;font-weight:600;
  border:1px solid transparent;white-space:nowrap}
.badge.long,.up{color:var(--green)}.badge.short,.down{color:var(--red)}.badge.neutral,.flat{color:var(--muted)}
.badge.long{border-color:rgba(61,220,151,.35);background:rgba(61,220,151,.08)}
.badge.short{border-color:rgba(255,92,92,.35);background:rgba(255,92,92,.08)}
.badge.neutral{border-color:var(--line2);background:rgba(123,140,164,.08)}
.badge.warn{color:var(--yellow);border-color:rgba(245,197,66,.35);background:rgba(245,197,66,.08)}
.badge.ok{color:var(--green);border-color:rgba(61,220,151,.35);background:rgba(61,220,151,.08)}
.toolbar{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px;flex-wrap:wrap}
.toolbar input{background:var(--panel2);border:1px solid var(--line2);color:var(--text);
  border-radius:6px;padding:7px 10px;font-size:12px;min-width:240px;outline:none}
.toolbar input:focus{border-color:var(--blue)}
.toolbar .meta{font-size:11px;color:var(--muted)}
.cards{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}
.card{background:var(--panel2);border:1px solid var(--line);border-radius:10px;padding:14px}
.card-head{display:flex;justify-content:space-between;align-items:flex-start;gap:12px;margin-bottom:10px}
.card-head .symbol{font-size:16px;color:var(--bright);font-weight:600;font-family:var(--mono)}
.card-head .dataset{font-size:10px;color:var(--muted);margin-top:3px}
.card-head .price{text-align:right;font-family:var(--mono)}
.card-head .price .last{font-size:18px;color:var(--bright);font-weight:600}
.card-head .price .chg{font-size:11px;margin-top:2px}
.spark{display:block;width:100%;height:72px;margin:6px 0 10px;
  background:rgba(0,0,0,.15);border-radius:6px}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:10px}
.chip{font-size:10px;color:var(--muted);border:1px solid var(--line2);
  border-radius:20px;padding:3px 9px;font-family:var(--mono)}
.chip b{color:var(--text);font-weight:600}
.card .grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.card table{min-width:0;font-size:11px}
.card th,.card td{padding:5px 6px}
.card th{font-size:9px}
.empty{color:var(--muted);font-size:12px;padding:10px 0}
.footer{margin-top:22px;color:var(--muted);font-size:10px;font-family:var(--mono);text-align:center}
@media(max-width:1100px){.kpis{grid-template-columns:repeat(3,minmax(0,1fr))}.cards{grid-template-columns:1fr}}
@media(max-width:700px){
  .kpis{grid-template-columns:repeat(2,minmax(0,1fr))}
  .card .grid{grid-template-columns:1fr}
}
"""

_HTML_SCRIPT = """
(function(){
  const table=document.getElementById('dataset-table');
  if(!table) return;
  const tbody=table.tBodies[0];
  const rows=Array.from(tbody.rows);
  const input=document.getElementById('dataset-filter');
  if(input){
    input.addEventListener('input',function(){
      const q=this.value.trim().toLowerCase();
      rows.forEach(function(r){
        r.style.display=(r.dataset.text||'').indexOf(q)>=0?'':'none';
      });
    });
  }
  table.querySelectorAll('th[data-key]').forEach(function(th){
    let asc=false;
    th.addEventListener('click',function(){
      asc=!asc;
      const key=th.getAttribute('data-key');
      rows.sort(function(a,b){
        const av=a.dataset['v'+key]||'', bv=b.dataset['v'+key]||'';
        const an=parseFloat(av), bn=parseFloat(bv);
        let cmp;
        if(!isNaN(an)&&!isNaN(bn)) cmp=an-bn; else cmp=String(av).localeCompare(String(bv));
        return asc?cmp:-cmp;
      });
      rows.forEach(function(r){tbody.appendChild(r);});
    });
  });
})();
"""


def _spark_svg(series: dict[str, list[Any]], width: int = 320, height: int = 72) -> str:
    closes = series.get("close") or []
    if len(closes) < 2:
        return ""

    upper = series.get("vegas_upper") or []
    lower = series.get("vegas_lower") or []
    ema_144 = series.get("ema_144") or []
    ema_169 = series.get("ema_169") or []

    candidates = [
        v
        for arr in (closes, upper, lower, ema_144, ema_169)
        for v in arr
        if v is not None
    ]
    if len(candidates) < 2:
        return ""
    lo, hi = min(candidates), max(candidates)
    pad = (hi - lo) * 0.06 or max(abs(hi) * 0.02, 1e-9)
    lo -= pad
    hi += pad
    span = hi - lo or 1.0
    n = len(closes)

    def xy(i: int, value: float) -> tuple[float, float]:
        x = (i / (n - 1)) * width if n > 1 else 0.0
        y = height - ((value - lo) / span) * height
        return x, y

    def path(values: Sequence[Any]) -> str:
        parts: list[str] = []
        drawing = False
        for i, value in enumerate(values):
            if value is None or not math.isfinite(float(value)):
                drawing = False
                continue
            x, y = xy(i, float(value))
            parts.append(f"{'L' if drawing else 'M'}{x:.2f},{y:.2f}")
            drawing = True
        return " ".join(parts)

    band = ""
    if len(upper) == n and len(lower) == n:
        up_points = []
        low_points = []
        for i in range(n):
            if (
                upper[i] is not None
                and lower[i] is not None
                and math.isfinite(float(upper[i]))
                and math.isfinite(float(lower[i]))
            ):
                ux, uy = xy(i, float(upper[i]))
                lx, ly = xy(i, float(lower[i]))
                up_points.append(f"{ux:.2f},{uy:.2f}")
                low_points.append(f"{lx:.2f},{ly:.2f}")
        if len(up_points) >= 2:
            band = (
                f'<polygon points="{" ".join(up_points + list(reversed(low_points)))}" '
                'fill="rgba(61,155,255,.10)" stroke="none"/>'
            )

    close_path = path(closes)
    ema144_path = path(ema_144)
    ema169_path = path(ema_169)
    return (
        f'<svg class="spark" viewBox="0 0 {width} {height}" preserveAspectRatio="none" '
        f'role="img" aria-label="price sparkline">'
        f"{band}"
        f'<path d="{close_path}" fill="none" stroke="#eaf2ff" stroke-width="1.4" '
        f'stroke-linejoin="round" stroke-linecap="round"/>'
        f'<path d="{ema144_path}" fill="none" stroke="#f7931a" stroke-width="1.0" '
        f'stroke-linejoin="round" opacity=".9"/>'
        f'<path d="{ema169_path}" fill="none" stroke="#3d9bff" stroke-width="1.0" '
        f'stroke-linejoin="round" opacity=".9"/>'
        "</svg>"
    )


def _dir_badge(direction: str, label: str | None = None) -> str:
    d = str(direction).lower()
    cls = d if d in ("long", "short", "neutral") else "neutral"
    text = label or _direction_label(d)
    return f'<span class="badge {cls}">{_esc(text)}</span>'


def _trend_span(trend: str) -> str:
    cls = TREND_CODES.get(trend, "flat")
    return f'<span class="{cls}">{_esc(trend)}</span>'


def _latest_signal_html(signal: dict[str, Any] | None) -> str:
    if not signal:
        return "—"
    date = (signal.get("time") or "")[:10]
    return (
        f"{_dir_badge(signal.get('direction'), signal.get('direction_label'))}"
        f' <span class="muted">{_esc(date)}</span>'
    )


def _pct_span(value: float | None, digits: int = 2) -> str:
    if value is None:
        return "—"
    cls = "up" if value > 0 else "down" if value < 0 else "flat"
    return f'<span class="{cls}">{_fmt_pct(value, digits)}</span>'


def _pending_badge(flag: Any) -> str:
    return ' <span class="badge warn">待确认</span>' if flag else ""


def _is_current_signal(
    sig: dict[str, Any],
    last_bar_iso: str | None,
) -> bool:
    """判断信号是否为当前信号（需要关注执行）。

    当前信号定义（满足任一即视为当前）：
    1. 确认期内：来自 confirmation_pending=True 的形态
    2. 突破后未到期：first_seen_time + 合理持有期 > 当前时间

    Args:
        sig: 信号字典（来自 payload["signals"]）。
        last_bar_iso: 最新 K 线的 ISO 时间（用于判断是否到期）。

    Returns:
        True 表示当前信号，需要关注。
    """
    # 1. 确认期内的信号（直接标记）
    if sig.get("confirmation_pending"):
        return True

    # 2. 突破后未到期判断
    first_seen_str = sig.get("first_seen_time") or sig.get("time")
    if not first_seen_str:
        return False

    try:
        first_seen_dt = datetime.fromisoformat(first_seen_str[:19])
        if first_seen_dt.tzinfo is None:
            first_seen_dt = first_seen_dt.replace(tzinfo=UTC)
    except (ValueError, TypeError):
        return False

    # 合理持有期：根据时间框架动态估算，默认 10 根 K 线
    # 日线级别 = 10 天，小时级别 = 10 小时，以此类推
    hold_days = 10
    cutoff = first_seen_dt + timedelta(days=hold_days)

    if last_bar_iso:
        try:
            last_bar_dt = datetime.fromisoformat(last_bar_iso[:19])
            if last_bar_dt.tzinfo is None:
                last_bar_dt = last_bar_dt.replace(tzinfo=UTC)
            return cutoff > last_bar_dt
        except (ValueError, TypeError):
            pass

    # 无法获取截止时间，保守视为当前信号
    return True


# ── 同类形态历史表现统计 ─────────────────────────────────────────────
# 触发后前向收益窗口（根 K 线）；样本低于阈值视为统计意义不足。
FWD_HORIZONS: tuple[int, ...] = (5, 10, 20, 60)
MIN_HISTORY_SAMPLES = 5


def _pattern_fwd_events(
    pattern_dicts: Sequence[dict[str, Any]],
    closes: Sequence[Any],
) -> list[dict[str, Any]]:
    """从形态列表提取历史触发事件的前向收益（用于跨标的池化统计）。

    事件 = 一条已确认形态（待确认形态右窗口不足，不能作为历史样本）；
    触发点 = 首次可见 index（与可执行口径一致）；方向性收益 = 多头取
    未来涨幅、空头取未来跌幅。某窗口尚未走完时该 horizon 记 None。
    """
    n = len(closes)
    events: list[dict[str, Any]] = []
    for p in pattern_dicts:
        if p.get("confirmation_pending"):
            continue
        fs = p.get("first_seen_index")
        direction = p.get("direction")
        if not isinstance(fs, int) or fs < 0 or direction not in ("long", "short"):
            continue
        base = _safe_float(closes[fs]) if fs < n else None
        if base is None or base <= 0:
            continue
        event: dict[str, Any] = {"type": p.get("type"), "direction": direction}
        for h in FWD_HORIZONS:
            ret = None
            if fs + h < n:
                px = _safe_float(closes[fs + h])
                if px is not None:
                    ret = px / base - 1
                    if direction == "short":
                        ret = -ret
            event[f"r{h}"] = ret
        events.append(event)
    return events


def aggregate_pattern_history(
    payloads: Sequence[dict[str, Any]],
) -> dict[tuple[str | None, str], dict[int, dict[str, float | int | None]]]:
    """跨标的池化聚合：(形态类型, 方向) → 各 horizon 的样本/胜率/均值/中位数。"""
    pool: dict[tuple[str | None, str], dict[str, list[float]]] = {}
    for payload in payloads:
        for ev in payload.get("pattern_fwd_events") or []:
            key = (ev.get("type"), ev.get("direction"))
            bucket = pool.setdefault(
                key, {f"r{h}": [] for h in FWD_HORIZONS})
            for h in FWD_HORIZONS:
                r = ev.get(f"r{h}")
                if r is not None:
                    bucket[f"r{h}"].append(r)
    stats: dict[tuple[str | None, str], dict[int, dict[str, float | int | None]]] = {}
    for key, bucket in pool.items():
        stats[key] = {
            h: {
                "n": len(bucket[f"r{h}"]),
                "win_rate": (
                    sum(1 for v in bucket[f"r{h}"] if v > 0) / len(bucket[f"r{h}"])
                    if bucket[f"r{h}"] else None
                ),
                "mean": (
                    sum(bucket[f"r{h}"]) / len(bucket[f"r{h}"])
                    if bucket[f"r{h}"] else None
                ),
                "median": (
                    statistics.median(bucket[f"r{h}"]) if bucket[f"r{h}"] else None
                ),
            }
            for h in FWD_HORIZONS
        }
    return stats


def _history_cells(hist: dict[int, dict[str, Any]] | None) -> tuple[str, str]:
    """返回当前信号表的（同类样本, 同类历史表现）两个单元格文本。"""
    if not hist:
        return "—", "—"
    n20 = hist[20]["n"]
    if n20 < MIN_HISTORY_SAMPLES:
        return str(n20), f"样本不足（n={n20}）"
    parts: list[str] = []
    for h in FWD_HORIZONS:
        s = hist[h]
        win = (
            f"{s['win_rate'] * 100:.0f}%"
            if s["win_rate"] is not None else "—"
        )
        mean = (
            f"{s['mean'] * 100:+.1f}%"
            if s["mean"] is not None else "—"
        )
        parts.append(f"{h}根 {win}·{mean}")
    return str(n20), "；".join(parts)


def _pending_pattern_pseudo_signals(
    ok: Sequence[DatasetOutcome],
) -> list[tuple[DatasetOutcome, dict[str, Any]]]:
    """确认期内的形态 → 当前信号表行（形态层面的最新触发）。

    每标的取 end_index 最新的 3 条待确认形态，转为与信号行同构的伪信号，
    便于共用同一张表的列渲染与同类历史统计查询。
    """
    rows: list[tuple[DatasetOutcome, dict[str, Any]]] = []
    for outcome in ok:
        payload = outcome.payload
        assert payload is not None
        pending = sorted(
            (p for p in payload["patterns"] if p.get("confirmation_pending")),
            key=lambda p: -(p.get("end_index") or 0),
        )
        for p in pending[:3]:
            rows.append((outcome, {
                "direction": p.get("direction"),
                "direction_label": p.get("direction_label"),
                "score": p.get("score"),
                "source_label": "形态·待确认",
                "pattern_type": p.get("type"),
                "pattern_label": p.get("type_label"),
                "entry_price": _pattern_level(p),
                "stop_loss_hint": None,
                "target_hint": None,
                "time": p.get("end_time"),
                "first_seen_time": p.get("first_seen_time"),
                "confirmation_pending": True,
            }))
    return rows


def _pattern_level(pattern: dict[str, Any]) -> float | None:
    value = pattern.get("breakout_level") or pattern.get("entry_price")
    return _safe_float(value)


def _recent_patterns(patterns: Sequence[dict[str, Any]], limit: int = 5) -> list[dict[str, Any]]:
    """最近形态：已确认优先，其次待确认；组内按结束 index 降序。"""
    confirmed = sorted(
        (p for p in patterns if not p.get("confirmation_pending")),
        key=lambda p: -(p.get("end_index") or 0),
    )
    pending = sorted(
        (p for p in patterns if p.get("confirmation_pending")),
        key=lambda p: -(p.get("end_index") or 0),
    )
    return (confirmed + pending)[:limit]


def render_html(
    run_id: str,
    generated_at: datetime,
    outcomes: Sequence[DatasetOutcome],
    args: argparse.Namespace,
    totals: dict[str, Any],
    regime_ctx: dict[str, Any] | None = None,
) -> str:
    ok = [o for o in outcomes if o.status == "ok" and o.payload]
    skipped = [o for o in outcomes if o.status == "skipped"]
    errors = [o for o in outcomes if o.status == "error"]
    ok.sort(key=lambda o: o.payload["summary"]["rank_score"], reverse=True)  # type: ignore[index]

    # 信号榜 / 形态榜：每标的取前 3，避免单一标的刷榜。
    signal_candidates: list[tuple[DatasetOutcome, dict[str, Any]]] = []
    pattern_candidates: list[tuple[DatasetOutcome, dict[str, Any]]] = []
    for outcome in ok:
        payload = outcome.payload
        assert payload is not None
        for sig in payload["signals"][:3]:
            signal_candidates.append((outcome, sig))
        for pat in payload["patterns"][:3]:
            pattern_candidates.append((outcome, pat))
    signal_candidates.sort(key=lambda x: -(x[1].get("score") or 0))
    pattern_candidates.sort(key=lambda x: -(x[1].get("score") or 0))

    kpis = [
        ("数据集", f"{len(ok)}/{totals['selected']}", f"跳过 {len(skipped)} · 异常 {len(errors)}"),
        ("K 线总数", _fmt_int(totals["bars"]), "本地 canonical OHLCV"),
        ("形态", _fmt_int(totals["patterns"]),
         f"ZigZag 结构形态 · 待确认 {_fmt_int(totals['pending_patterns'])}"),
        ("信号", _fmt_int(totals["signals"]),
         f"多 {totals['long_signals']} · 空 {totals['short_signals']}"),
        ("数据截止", (totals["last_bar"] or "—")[:10], "最新一根已收盘 K 线"),
        ("首次可见", "回放" if args.replay else "保守估计",
         "ReplayEngine" if args.replay else "末反转点确认延迟"),
    ]
    kpi_html = "".join(
        f'<div class="kpi"><div class="label">{_esc(label)}</div>'
        f'<div class="value">{_esc(value)}</div><div class="sub">{_esc(sub)}</div></div>'
        for label, value, sub in kpis
    )

    # 将信号分为历史信号和当前信号
    last_bar_iso = totals.get("last_bar")
    current_signal_rows: list[str] = []
    historical_signal_rows: list[str] = []
    current_signal_count = 0
    historical_signal_count = 0

    regime = (regime_ctx or {}).get("regime")
    pattern_history = aggregate_pattern_history([o.payload for o in ok])
    for idx, (outcome, sig) in enumerate(signal_candidates[: args.top_signals], 1):
        ds = outcome.payload["dataset"]  # type: ignore[index]
        is_current = _is_current_signal(sig, last_bar_iso)
        note = regime_signal_note(sig.get("direction"), regime) if is_current else ""
        status_cell = ""
        hist_sample, hist_perf = _history_cells(pattern_history.get(
            (sig.get("pattern_type"), sig.get("direction"))
        ))
        hist_cells = (
            f'<td class="num">{_esc(hist_sample)}</td>'
            f'<td class="muted">{_esc(hist_perf)}</td>'
        )
        if is_current:
            status_txt = "🔴 确认中" if sig.get("confirmation_pending") else "⚠️ 有效期内"
            status_full = status_txt + (f" · {note}" if note else "")
            status_cell = f'<td class="muted">{_esc(status_full)}</td>'
        row = (
            "<tr>"
            f'<td class="num">{idx}</td>'
            f"<td><b>{_esc(ds['symbol'])}</b>"
            f"<div class=\"muted\">{_esc(ds['source_id'])}</div></td>"
            f"<td>{_dir_badge(sig.get('direction'), sig.get('direction_label'))}</td>"
            f'<td class="num">{_fmt_num(sig.get("score"), 1)}</td>'
            f"<td>{_esc(sig.get('source_label') or '—')}</td>"
            f"<td>{_esc(sig.get('pattern_label') or '—')}</td>"
            f'<td class="num">{_fmt_price(sig.get("entry_price"))}</td>'
            f'<td class="num">{_fmt_price(sig.get("stop_loss_hint"))}</td>'
            f'<td class="num">{_fmt_price(sig.get("target_hint"))}</td>'
            f'<td class="muted">{(sig.get("time") or "")[:10]}</td>'
            f'<td class="muted">{(sig.get("first_seen_time") or "")[:10]}</td>'
            + status_cell
            + hist_cells
            + "</tr>"
        )
        if is_current:
            current_signal_rows.append(row)
            current_signal_count += 1
        else:
            historical_signal_rows.append(row)
            historical_signal_count += 1

    # 形态层面的最新触发：确认期内的形态并入当前信号表
    for idx, (outcome, sig) in enumerate(
        _pending_pattern_pseudo_signals(ok), current_signal_count + 1
    ):
        ds = outcome.payload["dataset"]  # type: ignore[index]
        note = regime_signal_note(sig.get("direction"), regime)
        hist_sample, hist_perf = _history_cells(pattern_history.get(
            (sig.get("pattern_type"), sig.get("direction"))
        ))
        current_signal_rows.append(
            "<tr>"
            f'<td class="num">{idx}</td>'
            f"<td><b>{_esc(ds['symbol'])}</b>"
            f"<div class=\"muted\">{_esc(ds['source_id'])}</div></td>"
            f"<td>{_dir_badge(sig.get('direction'), sig.get('direction_label'))}</td>"
            f'<td class="num">{_fmt_num(sig.get("score"), 1)}</td>'
            f"<td>{_esc(sig.get('source_label') or '—')}</td>"
            f"<td>{_esc(sig.get('pattern_label') or '—')}</td>"
            f'<td class="num">{_fmt_price(sig.get("entry_price"))}</td>'
            f'<td class="num">{_fmt_price(sig.get("stop_loss_hint"))}</td>'
            f'<td class="num">{_fmt_price(sig.get("target_hint"))}</td>'
            f'<td class="muted">{(sig.get("time") or "")[:10]}</td>'
            f'<td class="muted">{(sig.get("first_seen_time") or "")[:10]}</td>'
            f'<td class="muted">{_esc("🔴 确认中" + (f" · {note}" if note else ""))}</td>'
            f'<td class="num">{_esc(hist_sample)}</td>'
            f'<td class="muted">{_esc(hist_perf)}</td>'
            "</tr>"
        )
        current_signal_count += 1

    # 构建当前信号表（带状态列与同类历史统计列）
    if current_signal_rows:
        current_signal_table = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>#</th><th>标的</th><th>方向</th><th>评分</th><th>来源</th><th>形态</th>"
            "<th>入场</th><th>止损</th><th>目标</th><th>触发时间</th><th>首次可见</th>"
            "<th>状态</th><th>同类样本</th><th>同类历史表现（胜率·均值）</th>"
            "</thead><tbody>"
            + ''.join(current_signal_rows)
            + '</tbody></table></div>'
        )
    else:
        current_signal_table = ''

    # 构建历史信号表
    if historical_signal_rows:
        historical_signal_table = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>#</th><th>标的</th><th>方向</th><th>评分</th><th>来源</th><th>形态</th>"
            "<th>入场</th><th>止损</th><th>目标</th><th>触发时间</th><th>首次可见</th>"
            "</thead><tbody>"
            + ''.join(historical_signal_rows)
            + '</tbody></table></div>'
        )
    else:
        historical_signal_table = ''

    # 形态榜
    pattern_rows = []
    for i, (outcome, pat) in enumerate(pattern_candidates[: args.top_patterns], 1):
        ds = outcome.payload["dataset"]  # type: ignore[index]
        pattern_rows.append(
            "<tr>"
            f'<td class="num">{i}</td>'
            f"<td><b>{_esc(ds['symbol'])}</b>"
            f"<div class=\"muted\">{_esc(ds['source_id'])}</div></td>"
            f"<td>{_esc(pat.get('type_label') or '—')}"
            f"{_pending_badge(pat.get('confirmation_pending'))}</td>"
            f"<td>{_dir_badge(pat.get('direction'), pat.get('direction_label'))}</td>"
            f'<td class="num">{_fmt_num(pat.get("score"), 3)}</td>'
            f'<td class="num">{pat.get("order")}</td>'
            f'<td class="muted">{(pat.get("start_time") or "")[:10]} → '
            f'{(pat.get("end_time") or "")[:10]}</td>'
            f'<td class="num">{_fmt_price(_pattern_level(pat))}</td>'
            "</tr>"
        )
    pattern_table = (
        '<div class="table-wrap"><table><thead><tr>'
        "<th>#</th><th>标的</th><th>形态</th><th>方向</th><th>评分</th><th>Order</th>"
        "<th>区间</th><th>入场/突破位</th>"
        f"</tr></thead><tbody>{''.join(pattern_rows)}</tbody></table></div>"
        if pattern_rows
        else '<div class="empty">当前参数下没有形态。</div>'
    )

    # 数据集矩阵
    matrix_rows = []
    for outcome in ok:
        payload = outcome.payload
        assert payload is not None
        ds = payload["dataset"]
        s = payload["summary"]
        text = f"{ds['symbol']} {ds['dataset_id']} {ds['source_id']} {s['trend']}".lower()
        matrix_rows.append(
            f'<tr data-text="{_esc(text)}" '
            f'data-v0="{_esc(ds["symbol"])}" data-v1="{_esc(ds["source_id"])}" '
            f'data-v2="{s["last_close"] or ""}" data-v3="{s["change_1d_pct"] or ""}" '
            f'data-v4="{s["change_20d_pct"] or ""}" data-v5="{_esc(s["trend"])}" '
            f'data-v6="{s["ema_spread_pct"] or ""}" data-v7="{s["atr_pct"] or ""}" '
            f'data-v8="{_esc(s["vegas_state_label"] or "")}" '
            f'data-v9="{s["pattern_count"]}" data-v10="{s["signal_count"]}" '
            f'data-v11="{(s.get("latest_signal") or {}).get("index", "")}" '
            f'data-v12="{s["rank_score"]}" data-v13="{_esc(s["last_bar"] or "")}">'
            f'<td><b>{_esc(ds["symbol"])}</b><div class="muted">{_esc(ds["dataset_id"])}</div></td>'
            f'<td class="muted">{_esc(ds["source_id"])}</td>'
            f'<td class="num">{_fmt_price(s["last_close"])}</td>'
            f'<td class="num">{_pct_span(s["change_1d_pct"])}</td>'
            f'<td class="num">{_pct_span(s["change_20d_pct"])}</td>'
            f"<td>{_trend_span(s['trend'])}</td>"
            f'<td class="num">{_fmt_pct(s["ema_spread_pct"])}</td>'
            f'<td class="num">{_fmt_num(s["atr_pct"])}</td>'
            f'<td>{_esc(s["vegas_state_label"] or "—")}</td>'
            f'<td class="num">{s["pattern_direction_counts"]["long"]}/'
            f'{s["pattern_direction_counts"]["short"]}/'
            f'{s["pattern_direction_counts"]["neutral"]}</td>'
            f'<td class="num">{s["signal_direction_counts"]["long"]}/'
            f'{s["signal_direction_counts"]["short"]}/'
            f'{s["signal_direction_counts"]["neutral"]}</td>'
            f'<td>{_latest_signal_html(s.get("latest_signal"))}</td>'
            f'<td class="num">{_fmt_num(s["rank_score"], 1)}</td>'
            f'<td class="muted">{(s["last_bar"] or "")[:10]}</td>'
            f"<td>{', '.join(_esc(w) for w in s['warnings']) or '—'}</td>"
            "</tr>"
        )
    matrix_table = (
        '<div class="toolbar">'
        '<input id="dataset-filter" type="search" placeholder="过滤标的 / 数据集 / 来源…"/>'
        f'<span class="meta">{len(ok)} 个数据集 · 点击表头排序</span>'
        "</div>"
        '<div class="table-wrap"><table id="dataset-table"><thead><tr>'
        '<th data-key="0">标的</th><th data-key="1">来源</th><th data-key="2">收盘</th>'
        '<th data-key="3">1D%</th><th data-key="4">20D%</th><th data-key="5">趋势</th>'
        '<th data-key="6">EMA差%</th><th data-key="7">ATR%</th><th data-key="8">Vegas</th>'
        '<th data-key="9">形态 L/S/N</th><th data-key="10">信号 L/S/N</th>'
        '<th data-key="11">最新信号</th><th data-key="12">强度</th>'
        '<th data-key="13">最新K线</th><th>标记</th>'
        f"</tr></thead><tbody>{''.join(matrix_rows)}</tbody></table></div>"
        if matrix_rows
        else '<div class="empty">没有可展示的数据集。</div>'
    )

    # 重点标的卡片
    cards = []
    for outcome in ok[: args.top_n]:
        payload = outcome.payload
        assert payload is not None
        ds = payload["dataset"]
        s = payload["summary"]
        structure = payload["structure"]

        recent_patterns = _recent_patterns(payload["patterns"])
        card_pattern_rows = "".join(
            "<tr>"
            f"<td>{_esc(pat.get('type_label'))}"
            f"{_pending_badge(pat.get('confirmation_pending'))}</td>"
            f"<td>{_dir_badge(pat.get('direction'), pat.get('direction_label'))}</td>"
            f'<td class="num">{_fmt_num(pat.get("score"), 3)}</td>'
            f'<td class="num">{pat.get("order")}</td>'
            f'<td class="muted">{(pat.get("end_time") or "")[:10]}</td>'
            "</tr>"
            for pat in recent_patterns
        )
        card_pattern_table = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>形态</th><th>方向</th><th>评分</th><th>Order</th><th>结束</th>"
            f"</tr></thead><tbody>{card_pattern_rows}</tbody></table></div>"
            if card_pattern_rows
            else '<div class="empty">无形态</div>'
        )
        recent_signals = sorted(
            payload["signals"], key=lambda sig: -(sig.get("index") or 0)
        )[:5]
        card_signal_rows = "".join(
            "<tr>"
            f"<td>{_dir_badge(sig.get('direction'), sig.get('direction_label'))}</td>"
            f'<td class="num">{_fmt_num(sig.get("score"), 1)}</td>'
            f"<td>{_esc(sig.get('source_label'))}</td>"
            f'<td class="num">{_fmt_price(sig.get("entry_price"))}</td>'
            f'<td class="muted">{(sig.get("time") or "")[:10]}</td>'
            f'<td class="muted">{(sig.get("first_seen_time") or "")[:10]}</td>'
            "</tr>"
            for sig in recent_signals
        )
        card_signal_table = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>方向</th><th>评分</th><th>来源</th><th>入场</th>"
            "<th>时间</th><th>首次</th>"
            f"</tr></thead><tbody>{card_signal_rows}</tbody></table></div>"
            if card_signal_rows
            else '<div class="empty">无信号</div>'
        )
        warnings = ", ".join(s["warnings"]) or "—"
        warning_chip = (
            f'<span class="chip">标记 <b>{_esc(warnings)}</b></span>'
            if s["warnings"]
            else ""
        )
        cards.append(
            '<div class="card">'
            '<div class="card-head">'
            "<div>"
            f'<div class="symbol">{_esc(ds["symbol"])}</div>'
            f'<div class="dataset">{_esc(ds["dataset_id"])}</div>'
            "</div>"
            '<div class="price">'
            f'<div class="last">{_fmt_price(s["last_close"])}</div>'
            f'<div class="chg">{_pct_span(s["change_1d_pct"])} / 20D '
            f'{_pct_span(s["change_20d_pct"])}</div>'
            "</div>"
            "</div>"
            f"{_spark_svg(payload['series'])}"
            '<div class="chips">'
            f'<span class="chip">趋势 <b>{_esc(s["trend"])}</b></span>'
            f'<span class="chip">Vegas <b>{_esc(s["vegas_state_label"] or "—")}</b></span>'
            f'<span class="chip">EMA差 <b>{_fmt_pct(s["ema_spread_pct"])}</b></span>'
            f'<span class="chip">ATR <b>{_fmt_num(s["atr_pct"])}%</b></span>'
            f'<span class="chip">形态 <b>{s["pattern_count"]}</b></span>'
            f'<span class="chip">待确认 <b>{s["pending_pattern_count"]}</b></span>'
            f'<span class="chip">信号 <b>{s["signal_count"]}</b></span>'
            f'<span class="chip">极点 <b>{_esc(structure.get("last_pole_type") or "—")}</b></span>'
            f"{warning_chip}"
            "</div>"
            '<div class="grid">'
            f"<div><h3>最近形态（已确认优先，Top 5）</h3>{card_pattern_table}</div>"
            f"<div><h3>最近信号（Top 5）</h3>{card_signal_table}</div>"
            "</div>"
            "</div>"
        )
    cards_html = (
        f'<div class="cards">{"".join(cards)}</div>'
        if cards
        else '<div class="empty">没有可展示的重点标的。</div>'
    )

    # 跳过/异常
    issue_rows = []
    issue_limit = 30
    skipped_show = skipped[:issue_limit]
    remaining = max(issue_limit - len(skipped_show), 0)
    errors_show = errors[:remaining]
    for outcome in skipped_show:
        issue_rows.append(
            "<tr>"
            f"<td>{_esc(outcome.record.dataset_id)}</td><td>{_esc(outcome.record.symbol)}</td>"
            '<td><span class="badge warn">skipped</span></td>'
            f"<td>{_esc(outcome.reason)}</td></tr>"
        )
    for outcome in errors_show:
        reason = outcome.reason or (
            outcome.traceback_text.splitlines()[-1] if outcome.traceback_text else "unknown"
        )
        issue_rows.append(
            "<tr>"
            f"<td>{_esc(outcome.record.dataset_id)}</td><td>{_esc(outcome.record.symbol)}</td>"
            '<td><span class="badge short">error</span></td>'
            f"<td>{_esc(reason)}</td></tr>"
        )
    issue_note = ""
    if len(skipped) + len(errors) > len(issue_rows):
        issue_note = (
            f"<p>仅展示前 {issue_limit} 项；共跳过 {len(skipped)}、"
            f"异常 {len(errors)}（完整明细见 manifest.json）。</p>"
        )
    issues_html = (
        '<div class="table-wrap"><table><thead><tr>'
        "<th>数据集</th><th>标的</th><th>状态</th><th>原因</th>"
        f"</tr></thead><tbody>{''.join(issue_rows)}</tbody></table></div>{issue_note}"
        if issue_rows
        else '<div class="empty">无跳过或异常。</div>'
    )

    first_seen_text = (
        "ReplayEngine 回放" if args.replay else "末反转点确认延迟（保守估计）"
    )

    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>K线技术指标与形态分析报告 · 数据截至 {_esc(totals["last_bar"] or "—")}</title>
<style>{_HTML_STYLE}</style>
</head>
<body>
<div class="wrap">
  <div class="brand"><span class="dot"></span> CHRONOFORGE · KLINE ANALYSIS</div>
  <h1>K线技术指标与形态分析报告</h1>
  <div class="sub">{_esc(run_id)} · {_esc(_iso(generated_at) or "")}</div>
  <div class="cutoff">
    数据源：本地 ChronoForge canonical OHLCV（只读）。
    分析链路：ATR / EMA / Vegas → ZigZag 结构 → 形态 → 信号。
    形态分数 0-1，信号分数 0-100。价格口径：canonical 原始 OHLCV，未做复权/公司行为调整。
    只使用已收盘 K 线，末根未收盘 K 线自动剔除。
    末段右窗口不足的形态标记为「待确认」。首次可见口径：{_esc(first_seen_text)}。
    本报告不构成交易建议。
  </div>
  <section class="kpis">{kpi_html}</section>

  {_regime_banner_html(regime_ctx)}

  <section class="panel">
    <h2>当前信号 <span class="hint">需关注执行（确认期内 / 有效期内）·
    同类历史=同形态+方向跨标的池化，触发后 5/10/20/60 根胜率·均值</span></h2>
    {current_signal_table}
    <h2>历史信号 <span class="hint">用于效果评估（已到期）</span></h2>
    {historical_signal_table}
  </section>

  <section class="panel">
    <h2>形态榜 <span class="hint">按 total_score 排序</span></h2>
    {pattern_table}
  </section>

  <section class="panel">
    <h2>数据集矩阵
      <span class="hint">趋势 = EMA144/169 排列 + 价格相对 Vegas 中轨；
        强度 = 0.6×方向性信号最高分 + 0.4×已确认形态最高分</span>
    </h2>
    {matrix_table}
  </section>

  <section class="panel">
    <h2>重点标的明细 <span class="hint">按信号/形态强度排序，Top {args.top_n}</span></h2>
    {cards_html}
  </section>

  <section class="panel">
    <h2>跳过与异常</h2>
    <div class="sub" style="margin-bottom:10px">
      跳过多为历史长度不足；EMA169 / Vegas 1x 需要至少 169 根 K 线，
      可用 <code>--min-bars</code> 降低门槛。
    </div>
    {issues_html}
  </section>

  <div class="footer">ChronoForge · kline_analysis · schema {SCHEMA_VERSION} ·
    {_esc(_iso(generated_at) or "")}</div>
</div>
<script>{_HTML_SCRIPT}</script>
</body>
</html>
"""


# ---------------------------------------------------------------------------
# 流动性 Regime 联动
# ---------------------------------------------------------------------------


def load_regime_context(generated_at: datetime) -> dict[str, Any] | None:
    """读取最近一份（报告日 ≤ 本次生成日）每日流动性简报的 regime 块。

    找不到简报或 JSON 损坏时返回 None，报告照常生成、联动区显示不可用；
    不得因为联动缺失而阻断 K 线报告。
    """
    if not LIQUIDITY_REPORT_DIR.exists():
        return None
    day = generated_at.date()
    candidates: list[tuple[date, Path]] = []
    for path in LIQUIDITY_REPORT_DIR.glob("*.json"):
        try:
            report_day = date.fromisoformat(path.stem)
        except ValueError:
            continue
        if report_day <= day:
            candidates.append((report_day, path))
    if not candidates:
        return None
    latest_day, latest_path = max(candidates, key=lambda item: item[0])
    try:
        data = json.loads(latest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    regime = data.get("regime") or {}
    return {
        "report_date": latest_day.isoformat(),
        "regime": regime if regime.get("available") else None,
    }


def regime_signal_note(direction: str | None, regime: dict[str, Any] | None) -> str:
    """按映射规则表 v3 的联动规则，给单条信号生成提示（只标注，不删除）。"""
    if not regime or direction not in ("long", "short"):
        return ""
    if direction == "long":
        if regime.get("stress"):
            return "⛔ 压力警报：禁止做多"
        if regime.get("regime") == "contract":
            return "⚠️ 收缩 regime：降杠杆"
        if regime.get("regime") == "neutral":
            return "◧ 半仓档位：只做强信号"
    elif direction == "short" and regime.get("regime") == "expand":
        return "⚠️ 与扩张 regime 冲突"
    return ""


def _regime_directions_summary(regime: dict[str, Any]) -> str:
    dirs = regime.get("directions") or []
    if not dirs:
        return "无（中性 regime 或压力警报下不输出）"
    return "；".join(
        f"{d['label']} {d['direction_label']}"
        f"（回测 20 日前瞻 win {_fmt_num(d['evidence'].get('win_rate_pct'), 1)}%，"
        f"n={d['evidence'].get('n')}）"
        for d in dirs
    )


def _regime_banner_lines(regime_ctx: dict[str, Any] | None) -> list[str]:
    """联动区内容（Markdown 行）。"""
    if regime_ctx is None:
        return [
            "## 流动性 Regime 联动",
            "",
            "- 未找到可用的每日流动性简报（先运行 scripts/daily_liquidity_report.py），"
            "本节跳过，信号表不带 regime 标注。",
        ]
    rg = regime_ctx.get("regime")
    if not rg:
        return [
            f"## 流动性 Regime 联动（来自 {regime_ctx['report_date']} 简报）",
            "",
            "- 简报存在但 regime 不可用（数据不足），信号表不带 regime 标注。",
        ]
    stress_txt = " · ⛔ 压力警报生效（做多清空）" if rg.get("stress") else ""
    return [
        f"## 流动性 Regime 联动（来自 {regime_ctx['report_date']} 简报）",
        "",
        f"- Regime：**{rg.get('regime_label')}**（总分 {rg.get('score'):+d}）"
        f" · 仓位档位：**{rg.get('position_tier_label')}**{stress_txt}",
        f"- 生效方向建议：{_regime_directions_summary(rg)}",
        "- 联动规则：压力警报→做多信号⛔；收缩→做多信号⚠️降杠杆；中性→做多信号标注半仓；"
        "空头信号与扩张 regime 冲突时仅标注不删除",
    ]


def _regime_banner_html(regime_ctx: dict[str, Any] | None) -> str:
    if regime_ctx is None:
        return (
            '<section class="panel"><h2>流动性 Regime 联动</h2><div class="sub">'
            "未找到可用的每日流动性简报（先运行 scripts/daily_liquidity_report.py），"
            "信号表不带 regime 标注。</div></section>"
        )
    rg = regime_ctx.get("regime")
    if not rg:
        return (
            f'<section class="panel"><h2>流动性 Regime 联动 '
            f'<span class="hint">来自 {regime_ctx["report_date"]} 简报</span></h2>'
            '<div class="sub">简报存在但 regime 不可用（数据不足），'
            "信号表不带 regime 标注。</div></section>"
        )
    stress_badge = (
        '<span class="badge" style="color:#ff5c5c">⛔ 压力警报生效（做多清空）</span>'
        if rg.get("stress") else ""
    )
    return (
        '<section class="panel"><h2>流动性 Regime 联动 '
        f'<span class="hint">来自 {regime_ctx["report_date"]} 简报</span></h2>'
        '<div style="font-size:14px;margin-bottom:6px">'
        f"<b>Regime：{_esc(rg.get('regime_label'))}</b>"
        f"（总分 {rg.get('score'):+d}）"
        f" · 仓位档位：<b>{_esc(rg.get('position_tier_label'))}</b> {stress_badge}</div>"
        f"<div>生效方向建议：{_esc(_regime_directions_summary(rg))}</div>"
        '<div class="sub" style="margin-top:6px">联动规则：压力警报→做多信号⛔；'
        "收缩→做多信号⚠️降杠杆；中性→做多信号标注半仓；空头信号与扩张 regime 冲突时"
        "仅标注不删除</div></section>"
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_dt(value: str | None, default: datetime | None = None) -> datetime:
    if value is None:
        if default is not None:
            return default
        raise ValueError("datetime is required")
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    raise ValueError(f"无法解析日期: {value}（期望 YYYY-MM-DD 或 YYYY-MM-DDTHH:MM:SS）")


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="本地 canonical OHLCV 数据的 K 线技术指标与形态分析报告",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--dataset-id", action="append", default=None,
                        help="指定 dataset_id（可重复）")
    parser.add_argument("--source", default=None, help="按 source_id 过滤（如 ccxt / yahoo）")
    parser.add_argument("--symbol", action="append", default=None,
                        help="按标的过滤（可重复，如 BTCUSDT）")
    parser.add_argument("--limit", type=int, default=None, help="最多分析多少个数据集（调试用）")
    parser.add_argument("--start", default=None, help="起始时间（UTC，默认 1970-01-01）")
    parser.add_argument("--end", default=None, help="结束时间（UTC，默认当前时间 + 1 天）")
    parser.add_argument("--meta-db", type=Path, default=DEFAULT_META_DB,
                        help="dataset_registry SQLite 路径（只读）")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR,
                        help="canonical 数据根目录")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR,
                        help="报告输出根目录")
    parser.add_argument("--run-id", default=None, help="运行 ID（默认 UTC 时间戳）")
    parser.add_argument("--min-bars", type=int, default=DEFAULT_MIN_BARS,
                        help="最少 K 线数，不足则跳过")
    parser.add_argument("--min-pattern-score", type=float, default=0.0,
                        help="形态 total_score 下限（0-1）")
    parser.add_argument("--min-signal-score", type=float, default=0.0,
                        help="信号 score 下限（0-100）")
    parser.add_argument("--series-bars", type=int, default=DEFAULT_SERIES_BARS,
                        help="JSON/HTML 中保留的最近 K 线数")
    parser.add_argument("--top-n", type=int, default=DEFAULT_TOP_N,
                        help="HTML/Markdown 重点标的数量")
    parser.add_argument("--top-signals", type=int, default=DEFAULT_TOP_SIGNALS,
                        help="信号榜条数")
    parser.add_argument("--top-patterns", type=int, default=DEFAULT_TOP_PATTERNS,
                        help="形态榜条数")
    parser.add_argument("--max-json-items", type=int, default=DEFAULT_MAX_JSON_ITEMS,
                        help="单个数据集 JSON 中形态/信号的最大条数")
    parser.add_argument("--replay", action="store_true",
                        help="用 ReplayEngine 计算精确 first_seen_index（较慢）")
    parser.add_argument("--no-sqlite", action="store_true",
                        help="不写 analysis.db（只产出 JSON/MD/HTML）")
    parser.add_argument("--sqlite-path", type=Path, default=None,
                        help="SQLite 路径（默认 <output-dir>/analysis.db）")
    parser.add_argument("--quiet", action="store_true", help="不输出逐数据集进度")
    return parser.parse_args(argv)


def _select_datasets(
    records: Sequence[DatasetRecord], args: argparse.Namespace
) -> list[DatasetRecord]:
    selected = list(records)
    if args.dataset_id:
        wanted = {d for d in args.dataset_id}
        selected = [r for r in selected if r.dataset_id in wanted]
    if args.source:
        source = args.source.lower()
        selected = [r for r in selected if r.source_id.lower() == source]
    if args.symbol:
        wanted_symbols = {s.upper() for s in args.symbol}
        selected = [r for r in selected if r.symbol.upper() in wanted_symbols
                    or r.entity_id.upper() in wanted_symbols]
    selected.sort(key=lambda r: (r.source_id, r.dataset_id))
    if args.limit is not None:
        selected = selected[: max(args.limit, 0)]
    return selected


def _totals(outcomes: Sequence[DatasetOutcome]) -> dict[str, Any]:
    ok = [o for o in outcomes if o.status == "ok" and o.payload]
    bars = sum(o.payload["summary"]["bar_count"] for o in ok)  # type: ignore[index]
    patterns = sum(o.payload["summary"]["pattern_count"] for o in ok)  # type: ignore[index]
    pending_patterns = sum(
        o.payload["summary"].get("pending_pattern_count", 0) for o in ok  # type: ignore[index]
    )
    signals = sum(o.payload["summary"]["signal_count"] for o in ok)  # type: ignore[index]
    long_signals = sum(
        o.payload["summary"]["signal_direction_counts"]["long"]  # type: ignore[index]
        for o in ok
    )
    short_signals = sum(
        o.payload["summary"]["signal_direction_counts"]["short"]  # type: ignore[index]
        for o in ok
    )
    neutral_signals = sum(
        o.payload["summary"]["signal_direction_counts"]["neutral"]  # type: ignore[index]
        for o in ok
    )
    last_bars = [o.payload["summary"]["last_bar"] for o in ok if o.payload]  # type: ignore[index]
    return {
        "selected": len(outcomes),
        "ok": len(ok),
        "skipped": sum(1 for o in outcomes if o.status == "skipped"),
        "errors": sum(1 for o in outcomes if o.status == "error"),
        "bars": bars,
        "patterns": patterns,
        "pending_patterns": pending_patterns,
        "signals": signals,
        "long_signals": long_signals,
        "short_signals": short_signals,
        "neutral_signals": neutral_signals,
        "last_bar": max(last_bars) if last_bars else None,
    }


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    generated_at = _now_utc()
    run_id = args.run_id or generated_at.strftime("%Y%m%dT%H%M%SZ")
    run_id = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("._-") or "run"
    args.start = _parse_dt(args.start, datetime(1970, 1, 1, tzinfo=UTC))
    args.end = _parse_dt(args.end, generated_at + timedelta(days=1))

    try:
        records = load_registry(args.meta_db)
    except Exception as exc:
        print(f"读取 dataset_registry 失败: {exc}", file=sys.stderr)
        return 2

    selected = _select_datasets(records, args)
    if not selected:
        print(
            "没有匹配的数据集。可用 --limit/--source/--symbol/--dataset-id 调整筛选。",
            file=sys.stderr,
        )
        return 2

    output_root = args.output_dir.expanduser().resolve()
    run_dir = output_root / run_id
    dataset_dir = run_dir / "datasets"
    run_dir.mkdir(parents=True, exist_ok=True)
    dataset_dir.mkdir(parents=True, exist_ok=True)

    entity_index = EntityIndex(args.data_dir.expanduser().resolve())
    con = duckdb.connect()
    store: PatternStore | None = None
    sqlite_path = args.sqlite_path or (output_root / "analysis.db")
    if not args.no_sqlite:
        try:
            store = PatternStore(sqlite_path)
        except Exception as exc:
            print(f"SQLite 打不开，将跳过持久化: {exc}", file=sys.stderr)
            store = None

    outcomes: list[DatasetOutcome] = []
    from kline_analysis.patterns.context import PatternConfig

    config_hash = _config_hash(PatternConfig.historical())
    total = len(selected)
    for index, record in enumerate(selected, 1):
        if not args.quiet:
            print(f"[{index}/{total}] {record.dataset_id}", file=sys.stderr)
        entity, reason = entity_index.resolve(record)
        if not entity:
            outcomes.append(
                DatasetOutcome(record=record, status="skipped", reason=reason)
            )
            continue
        try:
            outcome = analyze_dataset(
                record=record,
                entity=entity,
                con=con,
                entity_index=entity_index,
                args=args,
                run_id=run_id,
                generated_at=generated_at,
            )
        except Exception as exc:
            outcomes.append(
                DatasetOutcome(
                    record=record,
                    status="error",
                    reason=f"{type(exc).__name__}: {exc}",
                    traceback_text=traceback.format_exc(),
                )
            )
            continue

        if outcome.status == "ok" and outcome.payload is not None:
            if store is not None:
                try:
                    persist_outcome(store, outcome, config_hash)
                except Exception as exc:
                    outcome.payload["summary"]["warnings"].append(
                        f"sqlite_persist_failed: {type(exc).__name__}: {exc}"
                    )
            key = _safe_key(record.dataset_id)
            payload_path = dataset_dir / f"{key}.json"
            _write_json_atomic(payload_path, outcome.payload)
            outcome.payload["detail_path"] = str(payload_path.relative_to(run_dir))
            outcomes.append(outcome)
            # 释放大对象，控制内存
            outcome.patterns_obj = []
            outcome.signals_obj = []
            outcome.first_seen = {}
        else:
            outcomes.append(outcome)

    con.close()
    if store is not None:
        store.close()

    totals = _totals(outcomes)
    regime_ctx = load_regime_context(generated_at)
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "generated_at": _iso(generated_at),
        "source": {
            "meta_db": str(args.meta_db),
            "data_dir": str(args.data_dir),
            "canonical_type": "OHLCV",
            "read_only": True,
        },
        "parameters": {
            "start": _iso(args.start),
            "end": _iso(args.end),
            "min_bars": args.min_bars,
            "min_pattern_score": args.min_pattern_score,
            "min_signal_score": args.min_signal_score,
            "replay": bool(args.replay),
            "drop_unclosed_bars": True,
            "orders": list(DEFAULT_ORDERS),
            "series_bars": args.series_bars,
            "sqlite": None if args.no_sqlite or store is None else str(sqlite_path),
        },
        "totals": totals,
        "regime_linkage": regime_ctx,
        "datasets": [
            {
                "dataset_id": o.record.dataset_id,
                "symbol": o.record.symbol,
                "source_id": o.record.source_id,
                "status": o.status,
                "reason": o.reason,
                "detail_path": o.payload.get("detail_path") if o.payload else None,
                "summary": o.payload.get("summary") if o.payload else None,
            }
            for o in outcomes
        ],
        "skipped": [
            {"dataset_id": o.record.dataset_id, "symbol": o.record.symbol, "reason": o.reason}
            for o in outcomes
            if o.status == "skipped"
        ],
        "errors": [
            {
                "dataset_id": o.record.dataset_id,
                "symbol": o.record.symbol,
                "reason": o.reason,
                "traceback": o.traceback_text[-4000:],
            }
            for o in outcomes
            if o.status == "error"
        ],
    }
    _write_json_atomic(run_dir / "manifest.json", manifest)
    _write_text_atomic(
        run_dir / "report.md",
        render_markdown(run_id, generated_at, outcomes, args, totals, regime_ctx),
    )
    _write_text_atomic(
        run_dir / "report.html",
        render_html(run_id, generated_at, outcomes, args, totals, regime_ctx),
    )

    print(
        f"报告已生成: {run_dir}\n"
        f"  数据集: {totals['ok']}/{totals['selected']} "
        f"(skipped={totals['skipped']}, errors={totals['errors']})\n"
        f"  K线: {totals['bars']}  形态: {totals['patterns']}  信号: {totals['signals']}\n"
        f"  HTML: {run_dir / 'report.html'}\n"
        f"  MD:   {run_dir / 'report.md'}\n"
        f"  JSON: {run_dir / 'manifest.json'}"
    )
    if store is not None:
        print(f"  SQLite: {sqlite_path}")

    if totals["ok"] == 0:
        return 2
    return 1 if totals["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
