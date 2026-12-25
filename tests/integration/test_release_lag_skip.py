"""D13 L6 发布滞后类 freshness skip 集成测试（docs/design/13-performance-100x.md §4 L6）。

复用 test_pipeline 的 FakeConnector harness（真实 Raw/Canonical/Meta 存储），
覆盖：
- RL-I01 fred 日程版：last_release 在未来/已覆盖 → skip（0 请求、cursor 不动、
  留痕 reason=release_lag）
- RL-I02 fred 日程版：发布已出但覆盖落后 → fetch
- RL-I03 fred 日程缺失（缓存文件不存在）→ fail-open fetch
- RL-I04 源级 lag 版（nyfed FLOW）：窗口内发布已覆盖 + cursor ≤ 窗口起点 → skip
- RL-I05 源级 lag 版：覆盖落后（窗口内有新发布未入库）→ fetch
- RL-I06 源级 lag 版：无 checkpoint（首次 backfill）→ fetch
- RL-I07 源级 lag 版：无本地覆盖（coverage None）→ fetch
- RL-I08 yahoo 1d 批次路径：mode=backfill + checkpoint 非空 → D12 skip 放行
- RL-I09 yahoo 1d 批次路径：无 checkpoint（首回填）→ 不判定
- RL-I10 ccxt 1d 批次路径（D13 L5）：分区键经 parse_ccxt 推导 → skip 放行
- RL-I11 ccxt 1d 批次路径：本地覆盖落后（缺口两日）→ fetch
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from structlog.testing import capture_logs
from test_pipeline import (
    SOURCE_ID,
    FakeConnector,
    _harness,
    _run_log_row,
)

from chronoforge.models.enums import CanonicalType
from chronoforge.pipeline import runner as pipeline_runner
from chronoforge.pipeline.windows import AcquisitionJob

FRED_ENTITY = "series_number"
NUMBER_DS = "fred_series_number"
NYFED_DS = "nyfed_srf_usage"
YAHOO_DS = "YAHOO:TEST:OHLCV:1d"
# canonical OHLCV 分区键 = natural_key[0] = market_id（parse_yahoo 推导），
# 与 registry entity_id（裸 symbol TEST）不同——run2 生产实测教训
YAHOO_MARKET = "YAHOO:TEST:SPOT"
# ccxt 同构（D13 L5）：registry entity_id 是裸 symbol BTCUSDT，分区键经
# parse_ccxt 推导为 CCXT-BINANCE:BTCUSDT:SPOT
CCXT_DS = "CCXT:BTCUSDT:SPOT:OHLCV:1d"
CCXT_MARKET = "CCXT-BINANCE:BTCUSDT:SPOT"


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _write_calendar(h, monkeypatch, series: dict[str, dict]) -> None:
    """写 FRED 发布日程缓存并把 runner 的缓存路径指向 tmp（生产锚定
    项目根 var/run/，测试重定向到 tmp_stores 目录）。"""
    path = h.data_dir / "run" / "fred_release_calendar.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"generated_at": _now().isoformat(), "series": series}),
        encoding="utf-8",
    )
    monkeypatch.setattr(pipeline_runner, "_FRED_RELEASE_CALENDAR_FILE", path)


def _seed_number(
    h,
    entity_id: str,
    revision_time: datetime,
    release_time: datetime,
    *,
    canonical_type: CanonicalType = CanonicalType.NUMBER,
) -> None:
    """canonical 分区灌一行（revision_time = 发布时刻覆盖列）。

    vintage_date 按冻结 schema 为 string 列；时间字段传 ISO 串（写入层
    fromisoformat 兼容）。canonical_type 决定写入目录（NUMBER / FLOW）。
    """
    h.canonical.upsert(
        [
            {
                "source_id": entity_id,
                "observation_time": revision_time - timedelta(days=30),
                "release_time": release_time,
                "revision_time": revision_time,
                "value": 1.0,
                "units": "usd",
                "seasonal_adjustment": "not_an_applicability",
                "vintage_date": revision_time.date().isoformat(),
            }
        ],
        canonical_type,
        entity_id,
    )


def _seed_ohlcv_1d(h, market_id: str, event_time: datetime) -> None:
    """canonical OHLCV 分区灌一根 1d bar（event_time = 归一化日线时间）。

    分区键 = natural_key[0] = market_id（与 CanonicalStage 写盘一致）。
    """
    h.canonical.upsert(
        [
            {
                "market_id": market_id,
                "event_time": event_time,
                "interval": "1d",
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 10.0,
            }
        ],
        CanonicalType.OHLCV,
        market_id,
    )


class NumberConnector(FakeConnector):
    """release-lag 测试连接器：source_id 可配、fetch 空产出（0 batch）。

    fetch 有调用（request_count+1）但不产 batch → pipeline SUCCESS、
    fetch_calls 非空即「走了抓取路径」。
    """

    source_id = SOURCE_ID

    def __init__(self, source_id: str = SOURCE_ID) -> None:
        self.source_id = source_id
        self.request_count = 0
        self.retry_count = 0
        self.fetch_calls: list = []

    def fetch(self, request):
        self.fetch_calls.append(request)
        self.request_count += 1
        return iter([])

    def normalize(self, batch):
        return []

    def validate(self, record):
        return None


def _harness_number(
    tmp_stores,
    monkeypatch,
    name: str,
    source_id: str,
    dataset_id: str,
    *,
    canonical_type: str = "NUMBER",
):
    """NUMBER/FLOW dataset 的 harness（registry 行 + 空产出连接器）。

    _harness 内部按 conns 键（=dataset_id）注册 OHLCV 行，随后 UPDATE 为
    目标 source/canonical/entity（注册表行在 connector 注入后仍可改）。
    entity_id = dataset_id 去 source 前缀（前缀式如 fred_series_number →
    series_number 的小写形式；冒号式取第 2 段）。
    """
    conn = NumberConnector(source_id)
    h = _harness(tmp_stores, monkeypatch, name, connectors={dataset_id: conn})
    if ":" in dataset_id:
        entity_id = dataset_id.split(":")[1]
    elif dataset_id.startswith("fred_"):
        entity_id = dataset_id.removeprefix("fred_")
    elif dataset_id.startswith("nyfed_"):
        entity_id = dataset_id.removeprefix("nyfed_")
    else:
        entity_id = dataset_id.split("_", 1)[1]
    conn2 = h.meta.connection
    conn2.execute(
        "INSERT OR IGNORE INTO source_registry "
        "(source_id, display_name, access_type, base_url, rate_limit_json, license) "
        "VALUES (?, ?, 'PUBLIC', 'https://api.test', '{}', 'MIT')",
        (source_id, source_id),
    )
    conn2.execute(
        "UPDATE dataset_registry SET source_id = ?, canonical_type = ?, "
        "entity_id = ?, params_json = '{}' WHERE dataset_id = ?",
        (source_id, canonical_type, entity_id, dataset_id),
    )
    conn2.commit()
    return h, conn


def _job_window(dataset_id: str, now: datetime) -> AcquisitionJob:
    """窗口显式覆盖 now-72h→now 的批次任务（_make_job 默认 2024 窗会被
    FetchStage 的 now = job.end 用作判定时刻）。"""
    return AcquisitionJob(
        dataset_id=dataset_id,
        start=now - timedelta(hours=72),
        end=now,
        mode="backfill",
        priority=0,
        params={},
    )


def _yahoo_job(event_time: datetime, *, end: datetime | None = None) -> AcquisitionJob:
    """yahoo 1d 批次任务（窗口覆盖 event_time，与 backfill 批次同构）。"""
    return AcquisitionJob(
        dataset_id=YAHOO_DS,
        start=event_time,
        end=end if end is not None else event_time + timedelta(days=2),
        mode="backfill",
        priority=0,
        params={"symbol": "TEST", "interval": "1d"},
    )


def _ccxt_job(event_time: datetime, *, end: datetime | None = None) -> AcquisitionJob:
    """ccxt 1d 批次任务（D13 L5，与 backfill 全量轮同构）。"""
    return AcquisitionJob(
        dataset_id=CCXT_DS,
        start=event_time,
        end=end if end is not None else event_time + timedelta(days=2),
        mode="backfill",
        priority=0,
        params={
            "symbol": "BTC/USDT",
            "interval": "1d",
            "exchange": "binance",
            "market_type": "spot",
        },
    )


def _seed_ccxt_registry(h, dataset_id: str) -> None:
    """ccxt registry 行（entity_id = 裸 symbol，与注册脚本口径一致）。"""
    conn = h.meta.connection
    conn.execute(
        "INSERT OR IGNORE INTO source_registry "
        "(source_id, display_name, access_type, base_url, rate_limit_json, license) "
        "VALUES ('ccxt', 'CCXT', 'PUBLIC', 'https://api.test', '{}', 'MIT')",
    )
    conn.execute(
        "INSERT OR REPLACE INTO dataset_registry "
        "(dataset_id, source_id, canonical_type, entity_id, params_json, frequency, "
        "continuity_model, status, created_at, revision_supported) "
        "VALUES (?, 'ccxt', 'OHLCV', 'BTCUSDT', ?, '1d', 'EVENT_BASED', 'UNKNOWN', "
        "'2024-01-01', 0)",
        (
            dataset_id,
            json.dumps({
                "symbol": "BTC/USDT", "interval": "1d",
                "exchange": "binance", "market_type": "spot",
            }),
        ),
    )
    conn.commit()
    # _harness 的 ctx_factory 用 connector.source_id 作 checkpoint 键；
    # 注入 ccxt（FakeConnector.source_id 可覆写实例属性）
    h.connectors[dataset_id].source_id = "ccxt"


# ---------------------------------------------------------------------------
# RL-I01/02/03：fred 日程版
# ---------------------------------------------------------------------------


def test_rl_i01_fred_calendar_future_release_skips(tmp_stores, monkeypatch) -> None:
    """last_release 在未来（上一轮抓取后尚无新发布）→ skip。"""
    h, conn = _harness_number(tmp_stores, monkeypatch, "rl_i01", "fred", NUMBER_DS)
    now = _now()
    _write_calendar(
        h,
        monkeypatch,
        {
            FRED_ENTITY: {
                "release_id": 1,
                "last_release": (now + timedelta(days=6)).date().isoformat(),
                "jaccard": 0.9,
            }
        },
    )
    _seed_number(h, FRED_ENTITY, now - timedelta(days=20), now - timedelta(days=20))
    cursor = (now - timedelta(hours=14)).isoformat()
    h.meta.save_checkpoint("fred", NUMBER_DS, cursor)

    job = _job_window(NUMBER_DS, now)
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert conn.request_count == 0
    assert h.meta.get_checkpoint("fred", NUMBER_DS) == cursor
    logged = _run_log_row(h.meta, row.run_id)
    assert logged["warning_count"] == 1
    with capture_logs() as logs:
        h.runner.run(job)
    assert any(
        e.get("event") == "pipeline.skipped_fresh" and e.get("reason") == "release_lag"
        for e in logs
    )


def test_rl_i02_fred_calendar_uncovered_release_fetches(tmp_stores, monkeypatch) -> None:
    """发布已出（last_release 过去）但覆盖落后 → fetch。"""
    h, conn = _harness_number(tmp_stores, monkeypatch, "rl_i02", "fred", NUMBER_DS)
    now = _now()
    _write_calendar(
        h,
        monkeypatch,
        {
            FRED_ENTITY: {
                "release_id": 1,
                "last_release": (now - timedelta(hours=8)).date().isoformat(),
                "jaccard": 0.9,
            }
        },
    )
    # coverage = now-2d（上一轮发布在 last_release 之前：新发布未入库）、
    # cursor = now-14h（上轮抓取早于该发布）→ 必须 fetch
    _seed_number(h, FRED_ENTITY, now - timedelta(days=2), now - timedelta(days=2))
    h.meta.save_checkpoint("fred", NUMBER_DS, (now - timedelta(hours=14)).isoformat())

    job = _job_window(NUMBER_DS, now)
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert conn.fetch_calls, "覆盖落后应产生请求"


def test_rl_i03_fred_calendar_missing_fails_open(tmp_stores, monkeypatch) -> None:
    """日程缓存文件不存在 → fail-open fetch。"""
    h, conn = _harness_number(tmp_stores, monkeypatch, "rl_i03", "fred", NUMBER_DS)
    now = _now()
    _seed_number(h, FRED_ENTITY, now - timedelta(hours=6), now - timedelta(hours=6))
    h.meta.save_checkpoint("fred", NUMBER_DS, (now - timedelta(hours=14)).isoformat())
    # 不写日程文件

    job = _job_window(NUMBER_DS, now)
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert conn.fetch_calls


# ---------------------------------------------------------------------------
# RL-I04~07：源级 lag 版（nyfed）
# ---------------------------------------------------------------------------


def test_rl_i04_source_lag_window_covered_skips(tmp_stores, monkeypatch) -> None:
    """窗口内发布已覆盖 + cursor ≤ 窗口起点 → skip。

    job 窗口显式给 now-72h→now（_make_job 默认 2024 窗会被 FetchStage 的
    now = job.end 用作判定时刻，与真实 2026 覆盖值错位）。
    """
    h, conn = _harness_number(
        tmp_stores, monkeypatch, "rl_i04", "nyfed", NYFED_DS, canonical_type="FLOW"
    )
    now = _now()
    # coverage = 6h 前（lag 窗口内）；cursor = 窗口起点（恰在起点，≤ 成立）
    _seed_number(
        h,
        "srf_usage",
        now - timedelta(hours=6),
        now - timedelta(hours=6),
        canonical_type=CanonicalType.FLOW,
    )
    cursor = (now - timedelta(days=1)).isoformat()
    h.meta.save_checkpoint("nyfed", NYFED_DS, cursor)

    job = _job_window(NYFED_DS, now)
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert conn.request_count == 0
    assert h.meta.get_checkpoint("nyfed", NYFED_DS) == cursor


def test_rl_i05_source_lag_stale_coverage_fetches(tmp_stores, monkeypatch) -> None:
    """窗口内有新发布未入库（coverage 落后）→ fetch。"""
    h, conn = _harness_number(
        tmp_stores, monkeypatch, "rl_i05", "nyfed", NYFED_DS, canonical_type="FLOW"
    )
    now = _now()
    _seed_number(
        h,
        "srf_usage",
        now - timedelta(days=3),
        now - timedelta(days=3),
        canonical_type=CanonicalType.FLOW,
    )
    h.meta.save_checkpoint("nyfed", NYFED_DS, (now - timedelta(days=1)).isoformat())

    job = _job_window(NYFED_DS, now)
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert conn.fetch_calls


def test_rl_i06_source_lag_no_checkpoint_fetches(tmp_stores, monkeypatch) -> None:
    """无 checkpoint（首次 backfill）→ 不判定。"""
    h, conn = _harness_number(
        tmp_stores, monkeypatch, "rl_i06", "nyfed", NYFED_DS, canonical_type="FLOW"
    )
    now = _now()
    _seed_number(
        h,
        "srf_usage",
        now - timedelta(hours=6),
        now - timedelta(hours=6),
        canonical_type=CanonicalType.FLOW,
    )
    # 不 save_checkpoint

    job = _job_window(NYFED_DS, now)
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert conn.fetch_calls


def test_rl_i07_source_lag_no_local_coverage_fetches(tmp_stores, monkeypatch) -> None:
    """有 checkpoint 但无本地覆盖（coverage None）→ fail-open fetch。"""
    h, conn = _harness_number(
        tmp_stores, monkeypatch, "rl_i07", "nyfed", NYFED_DS, canonical_type="FLOW"
    )
    now = _now()
    h.meta.save_checkpoint("nyfed", NYFED_DS, (now - timedelta(days=1)).isoformat())
    # 不灌 canonical 行

    job = _job_window(NYFED_DS, now)
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert conn.fetch_calls


# ---------------------------------------------------------------------------
# RL-I08/09：yahoo 1d 批次路径（D12 放行）
# ---------------------------------------------------------------------------


def test_rl_i08_yahoo_1d_batch_path_skips(tmp_stores, monkeypatch) -> None:
    """mode=backfill + checkpoint 非空 + 新鲜 O → D12 skip 放行。"""
    h = _harness(
        tmp_stores, monkeypatch, "rl_i08", connectors={YAHOO_DS: FakeConnector()}
    )
    conn = h.meta.connection
    conn.execute(
        "INSERT OR IGNORE INTO source_registry "
        "(source_id, display_name, access_type, base_url, rate_limit_json, license) "
        "VALUES ('yahoo', 'Yahoo', 'PUBLIC', 'https://api.test', '{}', 'MIT')",
    )
    conn.execute(
        "INSERT OR REPLACE INTO dataset_registry "
        "(dataset_id, source_id, canonical_type, entity_id, params_json, frequency, "
        "continuity_model, status, created_at, revision_supported) "
        "VALUES (?, 'yahoo', 'OHLCV', 'TEST', ?, '1d', 'EVENT_BASED', 'UNKNOWN', "
        "'2024-01-01', 0)",
        (YAHOO_DS, json.dumps({"symbol": "TEST", "interval": "1d"})),
    )
    conn.commit()
    # _harness 的 ctx_factory 用 connector.source_id（=binance）作 checkpoint
    # 键；与 conns 键一致注入 yahoo（FakeConnector.source_id 可覆写实例属性）
    h.connectors[YAHOO_DS].source_id = "yahoo"

    now = _now()
    # O = 12h 前（1d bar，今日 00:00）：C + T = O + 2d > now+1h → 尚无新
    # bar 收盘（now+1h 处 C+T 与 now 差 ~23h，落在 (C, C+T] 内）
    o = (now - timedelta(hours=12)).replace(hour=0, minute=0, second=0, microsecond=0)
    _seed_ohlcv_1d(h, YAHOO_MARKET, o)
    cursor = (o + timedelta(days=1)).isoformat()
    h.meta.save_checkpoint("yahoo", YAHOO_DS, cursor)

    # 判定时刻 now = job.end（FetchStage 语义）→ 窗口给到 now+1h 使
    # C + T = O + 2d > job.end 成立
    job = _yahoo_job(o, end=now + timedelta(hours=1))
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert h.connectors[YAHOO_DS].request_count == 0
    assert h.meta.get_checkpoint("yahoo", YAHOO_DS) == cursor
    logged = _run_log_row(h.meta, row.run_id)
    assert logged["warning_count"] == 1


def test_rl_i09_yahoo_1d_first_backfill_fetches(tmp_stores, monkeypatch) -> None:
    """无 checkpoint（首回填）→ 不判定，走既有路径。"""
    h = _harness(
        tmp_stores, monkeypatch, "rl_i09", connectors={YAHOO_DS: FakeConnector()}
    )
    conn = h.meta.connection
    conn.execute(
        "INSERT OR IGNORE INTO source_registry "
        "(source_id, display_name, access_type, base_url, rate_limit_json, license) "
        "VALUES ('yahoo', 'Yahoo', 'PUBLIC', 'https://api.test', '{}', 'MIT')",
    )
    conn.execute(
        "INSERT OR REPLACE INTO dataset_registry "
        "(dataset_id, source_id, canonical_type, entity_id, params_json, frequency, "
        "continuity_model, status, created_at, revision_supported) "
        "VALUES (?, 'yahoo', 'OHLCV', 'TEST', ?, '1d', 'EVENT_BASED', 'UNKNOWN', "
        "'2024-01-01', 0)",
        (YAHOO_DS, json.dumps({"symbol": "TEST", "interval": "1d"})),
    )
    conn.commit()

    now = _now()
    o = (now - timedelta(hours=30)).replace(hour=0, minute=0, second=0, microsecond=0)
    _seed_ohlcv_1d(h, YAHOO_MARKET, o)
    # 不 save_checkpoint

    # 判定时刻 now = job.end（FetchStage 语义）→ 窗口给到 now+12h 使
    # C + T = O + 2d > job.end 成立
    job = _yahoo_job(o, end=now + timedelta(hours=12))
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert h.connectors[YAHOO_DS].fetch_calls


# ---------------------------------------------------------------------------
# RL-I10/11：ccxt 1d 批次路径（D13 L5 分区键推导）
# ---------------------------------------------------------------------------


def test_rl_i10_ccxt_1d_batch_path_skips(tmp_stores, monkeypatch) -> None:
    """D13 L5：registry entity_id 裸 symbol → 分区键经 parse_ccxt 推导为
    CCXT-BINANCE:BTCUSDT:SPOT，本地覆盖新鲜 → skip（0 请求、cursor 不动）。

    此前错位形态（修复前的生产实况）：拿裸 symbol 查分区恒空 → 恒 fetch。
    """
    h = _harness(
        tmp_stores, monkeypatch, "rl_i10", connectors={CCXT_DS: FakeConnector()}
    )
    _seed_ccxt_registry(h, CCXT_DS)

    now = _now()
    # O = 12h 前（1d bar，今日 00:00）：slack=T 下 C+3T = O+3d > job.end
    o = (now - timedelta(hours=12)).replace(hour=0, minute=0, second=0, microsecond=0)
    _seed_ohlcv_1d(h, CCXT_MARKET, o)
    cursor = (o + timedelta(days=1)).isoformat()
    h.meta.save_checkpoint("ccxt", CCXT_DS, cursor)

    job = _ccxt_job(o, end=now + timedelta(hours=1))
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert h.connectors[CCXT_DS].request_count == 0
    assert h.meta.get_checkpoint("ccxt", CCXT_DS) == cursor
    logged = _run_log_row(h.meta, row.run_id)
    assert logged["warning_count"] == 1


def test_rl_i11_ccxt_1d_stale_coverage_fetches(tmp_stores, monkeypatch) -> None:
    """分区键推导命中但覆盖落后（缺口两日，C+3T ≤ now）→ 照常 fetch。"""
    h = _harness(
        tmp_stores, monkeypatch, "rl_i11", connectors={CCXT_DS: FakeConnector()}
    )
    _seed_ccxt_registry(h, CCXT_DS)

    now = _now()
    o = (now - timedelta(days=3)).replace(hour=0, minute=0, second=0, microsecond=0)
    _seed_ohlcv_1d(h, CCXT_MARKET, o)
    h.meta.save_checkpoint("ccxt", CCXT_DS, (o + timedelta(days=1)).isoformat())

    job = _ccxt_job(o, end=now + timedelta(hours=12))
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    assert h.connectors[CCXT_DS].fetch_calls
