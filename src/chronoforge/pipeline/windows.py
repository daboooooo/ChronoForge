"""窗口拆分 + Chunk 计算（D05 §2/§5.2，ACQUISITION-002）。

包含：
- AcquisitionJob：获取任务（审计 F-01）
- Chunk：单次窗口请求（含 FetchRequest）
- plan_chunks：表驱动窗口计算
- resolve_window_span / windowed_base：分窗口 run 辅助（READY-001 方案 B，
  SR-04 内存治理：单 run 只回填一个时间窗，外层循环推进 checkpoint）

窗口参数由 dataset_registry 中的 continuity_model 和 frequency 决定，
按 D05 §5.2 语义表驱动，禁止硬编码。
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

from chronoforge.connectors.base import FetchRequest
from chronoforge.models.market import interval_seconds

if TYPE_CHECKING:
    pass


# OHLCV/klines 类型词元（dataset_id 语义回退用，get_config 引用）
_TYPE_TOKEN_RE = re.compile(r"(?:^|[-_:])(ohlcv|klines)(?:[-_:]|$)", re.IGNORECASE)

# klines 类 bar 数 overlap 哨兵（D12 §5）："Nx_interval" = 回看 N 根
# timeframe bar，经 params.interval 换算秒数；interval 缺失/非法回退固定
# 3600s（保持 D12 前 klines 语义）。
_OVERLAP_BARS_RE = re.compile(r"^(\d+)x_interval$")
_OVERLAP_3_BARS = "3x_interval"
_DEFAULT_OVERLAP_SECONDS = 3600

# ---------------------------------------------------------------------------
# AcquisitionJob（D05 §2，审计 F-01）
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AcquisitionJob:
    """获取任务（D05 §2，审计 F-01）。

    Args:
        dataset_id: 数据集唯一标识（如 "binance_spot_klines_1m"）
        start: 起始时间（None → incremental 从 checkpoint 续传）
        end: 结束时间（None → now()）
        mode: 获取模式（incremental / backfill）
        priority: 优先级（run_many 排序用）
        params: 源侧查询参数（如 {"symbol": "BTCUSDT", "interval": "1m"}，
                来自 dataset_registry.params_json，审计 M-3：贯通至
                FetchRequest.params——connectors 依赖 symbol/data_type/
                interval 等参数构造请求）
    """

    dataset_id: str
    start: datetime | None = None
    end: datetime | None = None
    mode: Literal["incremental", "backfill"] = "incremental"
    priority: int = 0
    params: Mapping[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Chunk（D05 §5.2）
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Chunk:
    """单次窗口请求（D05 §5.2）。

    Args:
        chunk_id: 窗口唯一标识（uuid hex[:8]）
        dataset_id: 数据集标识
        start: 窗口起始（UTC naive）
        end: 窗口结束（UTC naive）
        request: 构造后由 FetchStage 调用 connector.fetch()
    """

    chunk_id: str
    dataset_id: str
    start: datetime
    end: datetime
    request: FetchRequest


# ---------------------------------------------------------------------------
# ChunkResult（窗口请求返回结果）
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ChunkResult:
    """单次窗口请求结果（供 cursor.py 使用）。

    Args:
        chunk: 对应的 Chunk
        success: 是否成功（含 PARTIAL_SUCCESS）
        record_count: 返回记录数（0 = 正常空结果）
    """

    chunk: Chunk
    success: bool
    record_count: int = 0


# ---------------------------------------------------------------------------
# 表驱动窗口配置（D05 §5.2 语义表）
# ---------------------------------------------------------------------------

# overlap 值：
#   int = 固定秒数（如 funding=28800s=8h）
#   "Nx_interval" = bar 数语义（D12 §5：klines 类回看 N 根 timeframe bar，
#                   经 params.interval 换算；interval 缺失回退 3600s）
#   "full_window" = 全窗口 diff（如 fred）
#
# 端点语义：全部数据集含端点（D05 §5.2），由 plan_chunks 实现固定，
# 不再暴露为配置项（审计 M-4：删除从不读取的 "boundary" 死配置）
#
# chunk_size_seconds：
#   int = 单次窗口最大跨度（秒）
#   "full_window" = 不拆分（如 fred/sec）

WINDOW_CONFIG: dict[str, dict[str, int | str]] = {
    # binance klines（D12 §5：overlap=3×interval bar，回看 3 根本 timeframe）
    "binance_spot_klines": {
        "overlap_seconds": _OVERLAP_3_BARS,
        "chunk_size_seconds": 86400,  # 24h
    },
    "binance_futures_klines": {
        "overlap_seconds": _OVERLAP_3_BARS,
        "chunk_size_seconds": 86400,
    },
    # funding（仅 futures，spot 无 funding 端点；8h cycle → overlap=28800s）
    "binance_futures_funding": {
        "overlap_seconds": 28800,
        "chunk_size_seconds": 86400,
    },
    # aggTrades：按时间窗口拆分
    "binance_spot_aggtrades": {
        "overlap_seconds": 60,
        "chunk_size_seconds": 3600,
    },
    # OI / deribit 快照：全量按 nk upsert，无需窗口
    # （审计 M-2：OI 仅 futures/deribit，spot 无 openInterest 端点）
    "binance_futures_open_interest": {
        "overlap_seconds": 0,
        "chunk_size_seconds": 86400,
    },
    "deribit_open_interest": {
        "overlap_seconds": 0,
        "chunk_size_seconds": 86400,
    },
    # ccxt 通用桥（type=ohlcv/trades/ticker，审计 M-2：ccxt 数据集注册）
    "ccxt_ohlcv": {
        "overlap_seconds": _OVERLAP_3_BARS,
        "chunk_size_seconds": 86400,
    },
    "ccxt_trades": {
        "overlap_seconds": 60,
        "chunk_size_seconds": 3600,
    },
    "ccxt_ticker": {
        "overlap_seconds": 0,
        "chunk_size_seconds": 86400,
    },
    # FRED：全窗口 diff
    "fred_series": {
        "overlap_seconds": "full_window",
        "chunk_size_seconds": "full_window",
    },
    # NY Fed（SOMA / SRF）：单请求全窗口，但保留 1 天回看。
    # SRF 操作日晚间才定稿，且连接器按 release_time 跳过未公布行；
    # 若 cursor 已越过操作日 00:00（次日凌晨的补跑），无回看会整段漏掉
    # 前一日定稿值。1 天回看与 release_time 截断互补而不是互相抵消。
    "nyfed_series": {
        "overlap_seconds": 86400,
        "chunk_size_seconds": "full_window",
    },
    # SEC：filing-recent 增量
    "sec_submissions": {
        "overlap_seconds": 86400,
        "chunk_size_seconds": "full_window",
    },
    # Yahoo：同 klines 语义
    "yahoo_chart": {
        "overlap_seconds": _OVERLAP_3_BARS,
        "chunk_size_seconds": 86400,
    },
    # BTC/USDT spot OHLCV（用户自定义数据集）
    "btcusdt-ohlcv-1h": {
        "overlap_seconds": _OVERLAP_3_BARS,
        "chunk_size_seconds": 86400,
    },
    "btcusdt-ohlcv-4h": {
        "overlap_seconds": _OVERLAP_3_BARS,
        "chunk_size_seconds": 86400,
    },
    "btcusd-yahoo-1h": {
        "overlap_seconds": _OVERLAP_3_BARS,
        "chunk_size_seconds": 86400,
    },
}


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------

# interval 感知 chunk 放大（chunk ≈ 目标根数 × 单根 K 线秒数）：
# 分钟级 K 线单日根数已超单请求上限，保持表值按日切合理；1h/4h/1d 若仍按
# 1 天切会把单请求利用率压到极低（OKX 单请求上限 100 根 → 1d 每请求仅 1 根），
# 按档位放大后由 ccxt 内部分页自然适配各交易所上限（OKX 100 根 /
# Binance 1000 根），HTTP 请求数降低 1~2 个数量级，空区间浪费同步收敛。
# 目标根数默认 200，可经 Settings.ohlcv_chunk_bars（env
# CHRONOFORGE_OHLCV_CHUNK_BARS）调整。
_DEFAULT_CHUNK_BARS = 200
_INTERVAL_BAR_SECONDS: dict[str, int] = {
    "1h": 3600,
    "4h": 4 * 3600,
    "1d": 86400,
}


def _parse_cursor(cursor: str) -> datetime:
    """将 cursor 字符串解析为 datetime（ISO 格式）。

    Args:
        cursor: ISO datetime 字符串

    Returns:
        datetime（UTC naive）

    Raises:
        ValueError: cursor 格式无效
    """
    try:
        return datetime.fromisoformat(cursor).replace(tzinfo=None)
    except (ValueError, TypeError) as exc:
        raise ValueError(f"invalid cursor format: {cursor!r}") from exc


def _format_cursor(dt: datetime) -> str:
    """将 datetime 格式化为 cursor 字符串（ISO 格式）。"""
    return dt.isoformat()


def get_config(dataset_id: str) -> dict[str, int | str]:
    """获取数据集窗口配置。

    显式表优先；表外 dataset_id 按 ID 中的类型词元做语义回退
    （ohlcv/klines → klines 语义；fred_ 前缀 → 全窗口 diff 语义），
    与逐条显式注册的先例（btcusdt-ohlcv-1h 等）语义完全一致；
    无词元可解析仍 ValueError。

    Args:
        dataset_id: 数据集标识

    Returns:
        窗口配置字典

    Raises:
        ValueError: 表外且无法按语义解析的数据集
    """
    if dataset_id in WINDOW_CONFIG:
        return WINDOW_CONFIG[dataset_id]
    if dataset_id.startswith("fred_"):
        # FRED 序列数据集（fred_series_{ID}）：全窗口 diff（同 fred_series）
        return WINDOW_CONFIG["fred_series"]
    if dataset_id.startswith("sosovalue_"):
        # SoSoValue ETF 数据集（sosovalue_etf_*）：全窗口 diff
        # （同 fred_series；API 仅回看最近 1 个月，全窗口重拉 +
        # natural key upsert 幂等收敛 T+1 结算修正）
        return WINDOW_CONFIG["fred_series"]
    if dataset_id.startswith("nyfed_"):
        # NY Fed Markets API（SOMA / SRF）：日期区间单请求全窗口 + 1 天回看
        return WINDOW_CONFIG["nyfed_series"]
    if dataset_id.startswith("alternative_"):
        # Alternative.me F&G（alternative_fng_btc）：全窗口 diff
        # （limit=0 单请求全历史 + T+1 冻结行回退 1 天重采）
        return WINDOW_CONFIG["fred_series"]
    if dataset_id.startswith("coinmetrics_"):
        # Coin Metrics asset-metrics（coinmetrics_*）：全窗口 diff
        # （start_time+end_time 单请求覆盖全窗口 + T+1 结算回退 1 天）
        return WINDOW_CONFIG["fred_series"]
    if dataset_id.startswith("coinmarketcap_"):
        # CoinMarketCap 全市场快照（coinmarketcap_*）：全窗口 diff
        # （连接器内部按 5 年分片拉全窗口 + T+1 结算回退 1 天）
        return WINDOW_CONFIG["fred_series"]
    if dataset_id.startswith("treasury_fiscal_dts_"):
        # DTS 日表：按 30 天窗口、回看 5 天捕获修订/补发
        return {"overlap_seconds": 5 * 86400, "chunk_size_seconds": 30 * 86400}
    if dataset_id.startswith("treasury_fiscal_auction_"):
        # 拍卖结果/公告：按 30 天窗口、回看 5 天捕获结果 null→数值修订
        return {"overlap_seconds": 5 * 86400, "chunk_size_seconds": 30 * 86400}
    if dataset_id.startswith("treasury_refunding_"):
        # 季度公告：每次 run 抓最新文档（connector 自身全量幂等），全窗口 diff
        return WINDOW_CONFIG["fred_series"]
    if _TYPE_TOKEN_RE.search(dataset_id):
        # klines 语义：overlap=3×interval bar，chunk=24h
        # （同 binance_*_klines / ccxt_ohlcv）
        return {"overlap_seconds": _OVERLAP_3_BARS, "chunk_size_seconds": 86400}
    raise ValueError(
        f"unknown dataset_id: {dataset_id!r}. "
        f"Registered: {sorted(WINDOW_CONFIG.keys())}"
    )


def _is_full_window(config: dict[str, int | str]) -> bool:
    """判断是否全窗口 diff 模式（fred/sec）。"""
    return config.get("chunk_size_seconds") == "full_window"


def _overlap_bar_count(overlap: int | str) -> int | None:
    """解析 "Nx_interval" 哨兵的 bar 数；非 bar 数语义返回 None。"""
    if isinstance(overlap, str):
        match = _OVERLAP_BARS_RE.match(overlap)
        if match is not None:
            return int(match.group(1))
    return None


def overlap_bars(dataset_id: str) -> int | None:
    """数据集的 bar 数 overlap 根数（D12 §5）。

    klines 类配置返回根数（如 3）；固定秒数 / 全窗口类返回 None。
    FetchStage 的 freshness 判定与 MPQMonitor 同构接入用。
    """
    return _overlap_bar_count(get_config(dataset_id)["overlap_seconds"])


def _resolve_overlap_seconds(
    config: dict[str, int | str],
    params: Mapping[str, Any],
) -> int | str:
    """把 overlap 配置解析为秒数（bar 数语义经 params.interval 换算）。

    "Nx_interval" 哨兵 → N × interval_seconds(params.interval)；
    interval 缺失或非法 → 回退 3600s（保持 D12 前 klines 固定语义）。
    其余值（int / "full_window"）原样返回。
    """
    overlap = config["overlap_seconds"]
    bars = _overlap_bar_count(overlap)
    if bars is None:
        return overlap
    raw = params.get("interval")
    bar_seconds: int | None = None
    if raw is not None:
        try:
            bar_seconds = interval_seconds(str(raw))
        except ValueError:
            bar_seconds = None
    if bar_seconds is None:
        return _DEFAULT_OVERLAP_SECONDS
    return bars * bar_seconds


# ---------------------------------------------------------------------------
# D12 freshness 判定（docs/design/12-incremental-update.md §2）
# ---------------------------------------------------------------------------


def fetch_start(last_open_time: datetime, interval_s: int) -> datetime:
    """D12 §2 抓取窗口起点：C − 3T = O − 2T（C = O + T 推算）。

    回看 3 根本 timeframe bar 与最新 bar 一起重下，按 natural key
    upsert 覆盖（捕获刚收盘 bar 定稿值与源侧修正）。

    Args:
        last_open_time: 本地最后一根 bar 的 open_time（O）
        interval_s: 单根 bar 秒数（T）

    Returns:
        抓取起点（UTC naive）
    """
    return last_open_time - timedelta(seconds=2 * interval_s)


def needs_update(
    last_open_time: datetime | None,
    interval_s: int,
    now: datetime,
    *,
    slack_s: int = 0,
) -> bool:
    """D12 §2 freshness 判定：C + T + slack > now → 无需更新（skip）。

    bar 按 open_time + T 收盘；本地最后一根已收盘（normalize 跳过未收盘
    bar 为前提，D12 §4.3），其收盘时刻 C = O + T ≤ now，下一根新 bar 在
    C + T 收盘——C + T > now 即到判定时刻为止没有新 bar 收盘，跳过不漏
    数据（毫秒级跨界只会推迟一轮，不丢）。

    slack_s（D13 L6）：event_time 被截断到比真实 open 更早的时刻时的补偿。
    yahoo 1d 归一为交易日 00:00（normalize_daily_event_time 把开市 14:30
    UTC 截掉），且 normalize 的未收盘判据是 open+T（次日 14:30 才入库）→
    库内最新 bar 恒落后一个批次日，C+2T 比日批时刻（07:40 UTC）恒差一个
    截断量 → 无 slack 则 skip 结构性失效。slack=T 时判据等价于「最新
    已入库会话 ≥ 前日」（落后两日以上仍 fetch 补抓），日批节奏下命中。

    Args:
        last_open_time: 本地最后一根 bar 的 open_time（O）；None = 无本地
            数据 → 恒需更新（全量 backfill 路径）
        interval_s: 单根 bar 秒数（T）
        now: 判定时刻（UTC naive）
        slack_s: 时间截断补偿（默认 0 = D12 原语义）

    Returns:
        True → 需要抓取；False → skip
    """
    if last_open_time is None:
        return True
    close = last_open_time + timedelta(seconds=interval_s)
    # C + T + slack > now → skip；== → fetch（边界取 ≥）
    return close + timedelta(seconds=interval_s + slack_s) <= now


# ---------------------------------------------------------------------------
# D13 L6：发布滞后类 freshness skip（docs/design/13-performance-100x.md §4 L6）
# ---------------------------------------------------------------------------
#
# 判定与 D12 同构（§8.3 备选项）：「最新可能发布 ≤ 本地覆盖」→ skip。
# 两条路径：
#
# ① 源级 lag 窗口（release_lag_skip，nyfed/sosovalue/treasury_*）：
#      latest_possible = now − lag_days
#      skip ⟺ coverage ≥ latest_possible 且
#             cursor ≤ latest_possible + _RELEASE_LAG_CURSOR_GRACE
#    - coverage = 本地 max(发布时刻列)；cursor = 上次成功抓取窗口右界
#      ≈ 上轮抓取墙钟 W。
#    - 安全语义（缺一即 fetch，错误模式是「多等一轮」不是丢数据）：
#      coverage 条件——lag 窗口内有发布且已入库（未入库则 coverage 落后）；
#      cursor 条件——上轮抓取不晚于窗口起点（+宽限），窗口内的发布才可能
#      整段被 coverage 自证（skipped run 不推进 cursor，无此条件 skip 链
#      可无限续命造成有界丢失）。
#    - 宽限的必要性（run2 实测教训，2026-12-25）：每日单一批次节奏下
#      cursor ≈ 上轮批次内该源的抓取时刻（批次起点 + 数分钟~25min），
#      次轮 latest_possible = 次轮时刻 − 1d ≈ 上轮批次起点——cursor 恒
#      比窗口起点晚一个批次内耗时，无宽限则源级 skip 在生产日批节奏下
#      永不触发。宽限 1h ≫ 批次内耗时上界（BATCH_TIMEOUT 15min + 余量）：
#      代价仅是 (窗口起点, cursor] 窄条内上轮抓取后才发布的发布按 lag
#      窗口内发布对待、下轮补抓，延迟仍以 lag 为界。
#
# ② 序列级 release 日程（next_release_skip，fred）：
#      next_release = 序列归属 release 的最近发布日（构建侧见
#      scripts/build_fred_release_calendar.py，日程日期与序列 vintage 同轴）
#      skip ⟺ next_release > now（尚无新发布）
#             或 coverage ≥ next_release（新发布已入库）
#    - 日程缺失（缓存未建/序列无归属/停更序列）→ fail-open fetch。
#    - 无 cursor（首次 backfill）/ 无本地覆盖 → fail-open fetch。
#
# coverage 查询复用 latest_open_time(time_field=...)（NUMBER/FLOW 用
# revision_time，treasury 五类用 release_time，见 _RELEASE_COVERAGE_FIELDS）。


# cursor 条件的宽限（见上方 ① 注释）：容忍 cursor 落在窗口起点之后
# _RELEASE_LAG_CURSOR_GRACE 以内（每日批次自身耗时造成的常态错位）。
_RELEASE_LAG_CURSOR_GRACE = timedelta(hours=1)

# 源 → 发布滞后天数（lag 窗口）。1 天：滞后类连接器发布时刻语义均为
# 「发布日当天或次日凌晨」（fred vintage 日 T23:59:59 / nyfed 操作日
# 22:00 UTC / sosovalue 观测次日 T00:00 / DTS 次日 21:00 UTC），lag=1d
# 的 latest_possible 覆盖「昨日此刻以来」的全部发布。fred 不在此表——
# 它走序列级 release 日程（next_release_skip，日程缺失时回落本表）。
_RELEASE_LAG_DAYS: Mapping[str, int] = {
    "fred": 1,
    "nyfed": 1,
    "sosovalue": 1,
    "treasury_fiscal": 1,
    "treasury_refunding": 1,
}

# canonical 类型 → 发布时刻覆盖列。NUMBER/FLOW 用 revision_time（fred
# revision=release=vintage 日；nyfed/sosovalue revision=release）；treasury
# 五类无 revision_time（ANNOUNCEMENT 除外但 release 同值）用 release_time。
_RELEASE_COVERAGE_FIELDS: Mapping[str, str] = {
    "NUMBER": "revision_time",
    "FLOW": "revision_time",
    "TREASURY_ACCOUNT_BALANCE": "release_time",
    "TREASURY_CASH_FLOW": "release_time",
    "TREASURY_DEBT_TRANSACTION": "release_time",
    "TREASURY_AUCTION": "release_time",
    "TREASURY_ANNOUNCEMENT": "release_time",
}


def release_lag_days(source_id: str) -> int | None:
    """源是否接入发布滞后 skip；未接入返回 None（照常 fetch）。"""
    return _RELEASE_LAG_DAYS.get(source_id)


def release_coverage_field(canonical_type: str) -> str | None:
    """canonical 类型的发布时刻覆盖列；不适用返回 None。"""
    return _RELEASE_COVERAGE_FIELDS.get(canonical_type)


def release_lag_skip(
    coverage: datetime | None,
    cursor: datetime | None,
    lag_days: int,
    now: datetime,
) -> bool:
    """D13 L6 判定：最新可能发布 ≤ 本地覆盖 且 上轮抓取不晚于窗口起点。

    Args:
        coverage: 本地 max(发布时刻列)；None = 无本地覆盖 → fetch
        cursor: 上次成功抓取窗口右界；None = 首次 backfill → fetch
        lag_days: 源发布滞后天数（release_lag_days）
        now: 判定时刻（UTC naive）

    Returns:
        True → skip（cursor 不动，留痕 skipped_fresh）；False → fetch
    """
    if coverage is None or cursor is None:
        return False
    latest_possible = now - timedelta(days=lag_days)
    # 两个条件（缺一即 fetch）：
    # - coverage ≥ latest_possible：lag 窗口内有发布且已入库（窗口内的
    #   发布若未入库，coverage 必落后于窗口内某个发布时刻 → 拦下 fetch）；
    # - cursor ≤ latest_possible + 宽限：上轮抓取不晚于窗口起点（+1h 宽限，
    #   容忍每日批次自身耗时——见 _RELEASE_LAG_CURSOR_GRACE 注释）。上轮
    #   抓取若晚于窗口起点太多，窗口内的发布可能整段落在上轮抓取之前未
    #   被抓过，coverage 无法自证（skipped run 不推进 cursor，skip 链可
    #   无限续命）→ 强制 fetch 重放。
    return (
        coverage >= latest_possible
        and cursor <= latest_possible + _RELEASE_LAG_CURSOR_GRACE
    )


def next_release_skip(
    next_release: datetime | None,
    coverage: datetime | None,
    cursor: datetime | None,
    now: datetime,
) -> bool:
    """D13 L6 日程版判定（fred：序列 → release 日程，构建侧见
    scripts/build_fred_release_calendar.py）。

    - next_release 为 None（序列无归属 release / 日程缺）→ False（fail-open）；
    - next_release > now → True：上一轮抓取（cursor ≤ now）之后尚无新发布；
    - next_release ≤ now：发布已出——coverage ≥ next_release（已含该发布）
      → True（skip）；coverage 落后 → False（fetch）。
    coverage/cursor 为 None 时同 D12 语义 fail-open（无本地数据/首次回填）。
    """
    if next_release is None or coverage is None or cursor is None:
        return False
    if next_release > now:
        return True
    return coverage >= next_release


def _effective_chunk_size(
    config: dict[str, int | str],
    params: Mapping[str, Any],
    chunk_bars: int = _DEFAULT_CHUNK_BARS,
) -> int | str:
    """按 params.interval 应用 chunk 放大档位（interval 感知）。

    命中 _INTERVAL_BAR_SECONDS 的 interval 覆盖表值为
    chunk_bars × 单根秒数（chunk_bars 默认 200，来自
    Settings.ohlcv_chunk_bars）；full_window、分钟级 / 缺省 interval
    保持表值不变。
    """
    table_value = config["chunk_size_seconds"]
    if table_value == "full_window":
        return table_value
    bar_seconds = _INTERVAL_BAR_SECONDS.get(str(params.get("interval", "")))
    return chunk_bars * bar_seconds if bar_seconds is not None else table_value


# ---------------------------------------------------------------------------
# plan_chunks（D05 §5.2 核心算法）
# ---------------------------------------------------------------------------


def plan_chunks(
    job: AcquisitionJob,
    cursor: str | None,
    now: datetime,
    *,
    chunk_bars: int = _DEFAULT_CHUNK_BARS,
) -> list[Chunk]:
    """计算窗口序列（D05 §5.2 语义表驱动）。

    返回按时间排序的 Chunk 列表，每个 Chunk 含对应的 FetchRequest。

    窗口计算逻辑：
    - incremental：start = cursor - overlap（首次=start），end = job.end or now
    - backfill：start = job.start - overlap，end = job.end or now
    - 全窗口 diff 类（fred/sec）：不拆分，单次完整窗口请求
    - 普通窗口：按 chunk_size 滚动拆分

    Args:
        job: 获取任务
        cursor: 上次 checkpoint（ISO datetime 字符串），None = 首次/回填
        now: 当前时间（UTC naive）
        chunk_bars: OHLCV 长周期 interval 的单 chunk 目标 K 线根数
            （默认 200，调用方传 Settings.ohlcv_chunk_bars）

    Returns:
        Chunk 列表（空 = 无数据需获取）

    Raises:
        ValueError: dataset_id 不在配置表中 / cursor 格式无效
    """
    config = get_config(job.dataset_id)
    # D12 §5：bar 数 overlap（"Nx_interval"）经 params.interval 换算秒数
    overlap_seconds = _resolve_overlap_seconds(config, job.params)
    chunk_size_seconds = _effective_chunk_size(config, job.params, chunk_bars)

    # 1. 确定窗口范围
    if job.mode == "incremental":
        if cursor is not None:
            cursor_dt = _parse_cursor(cursor)
            if isinstance(overlap_seconds, int) and overlap_seconds > 0:
                # overlap 生效：窗口回退
                start = cursor_dt - timedelta(seconds=overlap_seconds)
            else:
                # 无 overlap（快照类）或全窗口（fred/sec）
                start = cursor_dt
        elif job.start is not None:
            if isinstance(overlap_seconds, int) and overlap_seconds > 0:
                start = job.start - timedelta(seconds=overlap_seconds)
            else:
                start = job.start
        else:
            # incremental 且无 cursor 无 start → 无数据
            return []
    else:
        # backfill
        if job.start is None:
            return []
        if isinstance(overlap_seconds, int) and overlap_seconds > 0:
            start = job.start - timedelta(seconds=overlap_seconds)
        else:
            start = job.start

    end = job.end or now

    # 窗口范围为空
    if start >= end:
        return []

    # 2. 全窗口 diff 类（fred/sec）：不拆分
    if _is_full_window(config):
        request = FetchRequest(
            dataset_id=job.dataset_id,
            params=dict(job.params),  # 审计 M-3：源侧参数贯通
            start=start,
            end=end,
            cursor=cursor,
        )
        return [Chunk(
            chunk_id=uuid.uuid4().hex[:8],
            dataset_id=job.dataset_id,
            start=start,
            end=end,
            request=request,
        )]

    # 3. 普通窗口：按 chunk_size 拆分
    chunks: list[Chunk] = []
    chunk_start = start
    # After _is_full_window check, chunk_size_seconds is guaranteed int
    assert isinstance(chunk_size_seconds, int)

    while chunk_start < end:
        chunk_end = min(chunk_start + timedelta(seconds=chunk_size_seconds), end)

        request = FetchRequest(
            dataset_id=job.dataset_id,
            params=dict(job.params),  # 审计 M-3：源侧参数贯通
            start=chunk_start,
            end=chunk_end,
            cursor=cursor if len(chunks) == 0 else _format_cursor(chunk_start),
        )

        chunks.append(Chunk(
            chunk_id=uuid.uuid4().hex[:8],
            dataset_id=job.dataset_id,
            start=chunk_start,
            end=chunk_end,
            request=request,
        ))

        chunk_start = chunk_end

    return chunks


# ---------------------------------------------------------------------------
# property test helper：区间拼接律验证
# ---------------------------------------------------------------------------


def verify_interval_concatenation(
    job: AcquisitionJob,
    split_point: datetime,
    cursor: str | None,
    now: datetime,
) -> bool:
    """验证区间拼接律：acquire(A,B) + acquire(B,C) ≡ acquire(A,C)。

    D09 TC-PROP-002 性质测试用。

    Args:
        job: 获取任务（需设置 start/end 覆盖完整范围）
        split_point: 中间分割点
        cursor: 上次 checkpoint
        now: 当前时间

    Returns:
        True 如果拼接律成立
    """
    # acquire(A,C)：完整窗口
    full_chunks = plan_chunks(job, cursor, now)

    # acquire(A,B)：到 split_point
    job_ab = AcquisitionJob(
        dataset_id=job.dataset_id,
        start=job.start,
        end=split_point,
        mode=job.mode,
        priority=job.priority,
        params=job.params,
    )
    chunks_ab = plan_chunks(job_ab, cursor, now)

    # acquire(B,C)：从 split_point 开始
    # cursor 设为 split_point 的 ISO 字符串
    cursor_b = _format_cursor(split_point)
    job_bc = AcquisitionJob(
        dataset_id=job.dataset_id,
        start=None,  # incremental：从 cursor 续传
        end=job.end or now,
        mode="incremental",
        priority=job.priority,
        params=job.params,
    )
    chunks_bc = plan_chunks(job_bc, cursor_b, now)

    # 合并后的 start/end 应等于完整窗口的 start/end
    if not full_chunks:
        return not chunks_ab and not chunks_bc

    if not chunks_ab or not chunks_bc:
        # 全窗口 diff 模式：单 chunk 不拆分
        return len(full_chunks) == 1 and len(chunks_ab) == 1 and len(chunks_bc) == 1

    # 拼接后的时间范围应连续
    combined_start = chunks_ab[0].start
    combined_end = chunks_bc[-1].end

    return (
        combined_start == full_chunks[0].start
        and combined_end == full_chunks[-1].end
    )


# ---------------------------------------------------------------------------
# 分窗口 run 辅助（READY-001 方案 B：SR-04 内存治理）
# ---------------------------------------------------------------------------


def resolve_window_span(
    dataset_id: str,
    window_seconds: int,
    params: Mapping[str, Any] | None = None,
    *,
    chunk_bars: int = _DEFAULT_CHUNK_BARS,
) -> int | None:
    """将窗口跨度对齐到 chunk_size 整数倍；全窗口 diff 类返回 None。

    对齐后窗口边界与 chunk 边界重合：分窗口 plan 出的 chunk 序列与
    全跨度 plan_chunks 完全一致（不重不漏），窗口缝不产生跨窗 chunk。
    窗口跨度不可低于单 chunk（chunk 是原子拉取单位）。chunk_size 经
    params.interval 放大档位生效（与 plan_chunks 同源，chunk_bars 同参）。

    Args:
        dataset_id: 数据集标识
        window_seconds: 期望窗口跨度上限（秒，>0）
        params: 源侧查询参数（interval 感知档位，与 plan_chunks 同源）
        chunk_bars: OHLCV 长周期 interval 的单 chunk 目标 K 线根数
            （默认 200，调用方传 Settings.ohlcv_chunk_bars）

    Returns:
        对齐后的窗口跨度（秒）；chunk_size 为 "full_window"（fred/sec）
        时返回 None（不拆分，语义依赖全窗口 diff）

    Raises:
        ValueError: dataset_id 不在配置表中
    """
    config = get_config(dataset_id)
    chunk = _effective_chunk_size(config, params or {}, chunk_bars)
    if chunk == "full_window":
        return None
    assert isinstance(chunk, int)
    k = max(1, -(-int(window_seconds) // chunk))  # ceil div
    return k * chunk


def windowed_base(job: AcquisitionJob, cursor: str | None) -> datetime | None:
    """分窗口执行的起始基准（READY-001 方案 B）。

    - cursor 存在：backfill 取 max(cursor, job.start)——checkpoint 已覆盖
      的窗口在重入时幂等跳过（断点续传）；incremental 取 cursor
      （无下限，与 plan_chunks 增量语义一致）
    - cursor 为 None：job.start（两者皆 None → None，无事可做）

    Args:
        job: 获取任务
        cursor: 当前 checkpoint（ISO datetime 字符串）

    Returns:
        起始基准（UTC naive）；无可回填起点时 None
    """
    if cursor is not None:
        base = _parse_cursor(cursor)
        if job.mode == "backfill" and job.start is not None and base < job.start:
            base = job.start
        return base
    return job.start
