"""D12 增量更新与 freshness 判定集成测试（docs/design/12-incremental-update.md §7.2）。

复用 test_pipeline 的 FakeConnector harness（真实 Raw/Canonical/Meta 存储），
覆盖 IU-I01~I07：
- IU-I01 新鲜跳过：C + T > now → 0 次源侧请求、cursor 不动、skipped_fresh 留痕
- IU-I02 过期抓取：窗口 start == C − 3T（1h / 1d 两档）
- IU-I03 修正覆盖：窗口内 bar 以源侧新值 upsert 覆盖，窗外行不变
- IU-I04 刚收盘 bar 定稿：上轮未收盘被跳过的 bar 本轮重下入库
- IU-I05 幂等重入：连续两轮 0 差异
- IU-I06 多 symbol 混合：A 新鲜跳过、B 过期抓取
- IU-I07 首次（O 为 None）：走既有 backfill 路径
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from structlog.testing import capture_logs
from test_pipeline import (
    DS_ID,
    MARKET_ID,
    SOURCE_ID,
    FakeConnector,
    _canonical_rows,
    _canonical_values,
    _harness,
    _make_job,
    _register_dataset,
    _run_log_row,
)

from chronoforge.models.enums import CanonicalType
from chronoforge.pipeline.windows import AcquisitionJob

INTERVAL_1H = {"symbol": "BTCUSDT", "interval": "1h"}


def _now() -> datetime:
    """UTC naive now（与 FetchStage 判定同源语义）。"""
    return datetime.now(UTC).replace(tzinfo=None)


def _hour_floor(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def _set_entity(meta, dataset_id: str, entity_id: str) -> None:
    """dataset_registry.entity_id 指向 canonical 分区（= natural key 首列）。"""
    conn = meta.connection
    conn.execute(
        "UPDATE dataset_registry SET entity_id = ? WHERE dataset_id = ?",
        (entity_id, dataset_id),
    )
    conn.commit()


def _seed(h, rows: list[tuple[datetime, str, float]], market_id: str = MARKET_ID) -> None:
    """直接向 canonical 分区灌入 OHLCV 行（模拟上一轮已入库数据）。"""
    h.canonical.upsert(
        [
            {
                "market_id": market_id,
                "event_time": event_time,
                "interval": interval,
                "open": close,
                "high": close + 1.0,
                "low": close - 0.5,
                "close": close,
                "volume": 10.0,
            }
            for event_time, interval, close in rows
        ],
        CanonicalType.OHLCV,
        market_id,
    )


def _connector_close(ts: datetime) -> float:
    """FakeConnector._hour_row 的 close 值（price_offset=0）。"""
    return 50000.0 + ts.day * 100.0 + ts.hour + 50.0


def _inc_job(dataset_id: str = DS_ID, **kwargs) -> AcquisitionJob:
    return AcquisitionJob(
        dataset_id=dataset_id, mode="incremental", params=dict(INTERVAL_1H), **kwargs
    )


# ---------------------------------------------------------------------------
# IU-I01：本地数据新鲜 → 0 次请求
# ---------------------------------------------------------------------------


def test_iu_i01_fresh_symbol_skips_fetch(tmp_stores, monkeypatch) -> None:
    h = _harness(tmp_stores, monkeypatch, "iu_i01", connector=FakeConnector())
    _set_entity(h.meta, DS_ID, MARKET_ID)

    # O 在 1 根 bar 内：C + T = O + 2h > now → 尚无新 bar 收盘
    o = _now().replace(second=0, microsecond=0) - timedelta(minutes=30)
    assert o + timedelta(hours=2) > _now()
    _seed(h, [(o, "1h", 1.0)])
    cursor = (o + timedelta(hours=1)).isoformat()
    h.meta.save_checkpoint(SOURCE_ID, DS_ID, cursor)

    with capture_logs() as logs:
        row = h.runner.run(_inc_job())

    assert row.status == "SUCCESS"
    assert h.connectors[DS_ID].request_count == 0  # 0 次源侧请求
    assert h.meta.get_checkpoint(SOURCE_ID, DS_ID) == cursor  # cursor 不动
    logged = _run_log_row(h.meta, row.run_id)
    assert logged["warning_count"] == 1  # skipped_fresh 留痕
    assert any(e.get("event") == "pipeline.skipped_fresh" for e in logs)


# ---------------------------------------------------------------------------
# IU-I02：过期 → 窗口 start == C − 3T
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "interval,t_seconds",
    [("1h", 3600), ("1d", 86400)],
)
def test_iu_i02_stale_symbol_fetches_from_c_minus_3t(
    tmp_stores, monkeypatch, interval: str, t_seconds: int
) -> None:
    h = _harness(tmp_stores, monkeypatch, f"iu_i02_{interval}", connector=FakeConnector())
    _set_entity(h.meta, DS_ID, MARKET_ID)

    o = _now() - timedelta(seconds=5 * t_seconds)  # C + T = O + 2T < now → 过期
    c = o + timedelta(seconds=t_seconds)
    _seed(h, [(o, interval, 1.0)])
    h.meta.save_checkpoint(SOURCE_ID, DS_ID, c.isoformat())

    job = AcquisitionJob(
        dataset_id=DS_ID, mode="incremental", params={"symbol": "BTCUSDT", "interval": interval}
    )
    row = h.runner.run(job)

    assert row.status == "SUCCESS"
    calls = h.connectors[DS_ID].fetch_calls
    assert calls, "过期 symbol 应产生请求"
    assert calls[0].start == c - timedelta(seconds=3 * t_seconds)  # == C − 3T


# ---------------------------------------------------------------------------
# IU-I03：修正覆盖
# ---------------------------------------------------------------------------


def test_iu_i03_recent_bars_overwritten_by_source(tmp_stores, monkeypatch) -> None:
    h = _harness(tmp_stores, monkeypatch, "iu_i03", connector=FakeConnector())
    _set_entity(h.meta, DS_ID, MARKET_ID)

    o = _hour_floor(_now()) - timedelta(hours=5)  # 过期：O + 2h ≤ now
    c = o + timedelta(hours=1)
    _seed(
        h,
        [
            (o - timedelta(hours=5), "1h", 444.0),  # 窗口外（start = C − 3T = o − 2h 之前）
            (o - timedelta(hours=2), "1h", 111.0),  # 窗口内 → 被修正
            (o - timedelta(hours=1), "1h", 222.0),  # 窗口内 → 被修正
            (o, "1h", 333.0),  # 窗口内 → 被修正
        ],
    )
    h.meta.save_checkpoint(SOURCE_ID, DS_ID, c.isoformat())

    row = h.runner.run(_inc_job())
    assert row.status == "SUCCESS"

    rows = {r["event_time"]: r for r in _canonical_rows(h.data_dir)}
    for bar in (o - timedelta(hours=2), o - timedelta(hours=1), o):
        assert rows[bar]["close"] == _connector_close(bar)  # 源侧新值覆盖
    assert rows[o - timedelta(hours=5)]["close"] == 444.0  # 窗外不变


# ---------------------------------------------------------------------------
# IU-I04：刚收盘 bar 定稿（上轮未收盘被跳过，本轮重下入库）
# ---------------------------------------------------------------------------


def test_iu_i04_just_closed_bar_stored(tmp_stores, monkeypatch) -> None:
    h = _harness(tmp_stores, monkeypatch, "iu_i04", connector=FakeConnector())
    _set_entity(h.meta, DS_ID, MARKET_ID)

    floor = _hour_floor(_now())
    # 本地最后一根 O = floor − 2h（已收盘入库）；bar floor − 1h 上轮抓取时
    # 尚未收盘被 normalize 跳过（本地缺失）；本轮 C + T = O + 2h = floor ≤ now
    # → fetch，窗口 [C − 3T] 覆盖 floor − 1h → 以收盘值入库
    o = floor - timedelta(hours=2)
    assert o + timedelta(hours=2) <= _now()
    _seed(h, [(o, "1h", 333.0)])
    h.meta.save_checkpoint(SOURCE_ID, DS_ID, (o + timedelta(hours=1)).isoformat())

    row = h.runner.run(_inc_job())
    assert row.status == "SUCCESS"

    rows = {r["event_time"]: r for r in _canonical_rows(h.data_dir)}
    just_closed = floor - timedelta(hours=1)
    assert just_closed in rows  # 上轮缺失的 bar 本轮入库
    assert rows[just_closed]["close"] == _connector_close(just_closed)
    assert rows[o]["close"] == _connector_close(o)  # 定稿修正同窗覆盖


# ---------------------------------------------------------------------------
# IU-I05：幂等重入
# ---------------------------------------------------------------------------


def test_iu_i05_rerun_is_idempotent(tmp_stores, monkeypatch) -> None:
    h = _harness(tmp_stores, monkeypatch, "iu_i05", connector=FakeConnector())
    _set_entity(h.meta, DS_ID, MARKET_ID)

    o = _hour_floor(_now()) - timedelta(hours=5)
    _seed(h, [(o, "1h", 333.0), (o - timedelta(hours=1), "1h", 222.0)])
    h.meta.save_checkpoint(SOURCE_ID, DS_ID, (o + timedelta(hours=1)).isoformat())

    assert h.runner.run(_inc_job()).status == "SUCCESS"
    before = _canonical_values(_canonical_rows(h.data_dir))

    # 第二轮：cursor 已推进到右界，窗口回看同批 bar → 值相同 → 0 差异
    row2 = h.runner.run(_inc_job())
    assert row2.status == "SUCCESS"
    assert _canonical_values(_canonical_rows(h.data_dir)) == before


# ---------------------------------------------------------------------------
# IU-I06：多 symbol 混合（A 新鲜 / B 过期）
# ---------------------------------------------------------------------------


def test_iu_i06_mixed_symbols_only_stale_fetches(tmp_stores, monkeypatch) -> None:
    ds_b = "ethusdt_ohlcv"  # 词元回退 ohlcv → bar 数 overlap 语义
    h = _harness(
        tmp_stores,
        monkeypatch,
        "iu_i06",
        connectors={
            DS_ID: FakeConnector(),
            ds_b: FakeConnector(market_id="BINANCE:ETHUSDT:SPOT"),
        },
    )
    _register_dataset(h.meta, ds_b)
    _set_entity(h.meta, DS_ID, MARKET_ID)
    _set_entity(h.meta, ds_b, "BINANCE:ETHUSDT:SPOT")

    # A（BTCUSDT）新鲜：checkpoint + 1h 内的 O → C + T > now → D12 skip
    o_a = _now().replace(second=0, microsecond=0) - timedelta(minutes=30)
    _seed(h, [(o_a, "1h", 1.0)])
    h.meta.save_checkpoint(SOURCE_ID, DS_ID, (o_a + timedelta(hours=1)).isoformat())
    # B（ETHUSDT）无本地数据 + 有 cursor → 过期抓取
    job_b = _inc_job(ds_b, start=_now() - timedelta(days=1))
    job_a = _inc_job()

    row_a = h.runner.run(job_a)
    row_b = h.runner.run(job_b)

    assert row_a.status == "SUCCESS"
    assert row_b.status == "SUCCESS"
    assert h.connectors[DS_ID].request_count == 0  # A：新鲜跳过
    logged_a = _run_log_row(h.meta, row_a.run_id)
    assert logged_a["warning_count"] == 1
    assert h.connectors[ds_b].request_count > 0  # B：产生请求


# ---------------------------------------------------------------------------
# IU-I07：首次（O 为 None）→ 既有 backfill 路径
# ---------------------------------------------------------------------------


def test_iu_i07_first_run_backfill_path(tmp_stores, monkeypatch) -> None:
    h = _harness(tmp_stores, monkeypatch, "iu_i07", connector=FakeConnector())
    _set_entity(h.meta, DS_ID, MARKET_ID)  # 分区尚不存在 → O = None

    row = h.runner.run(_make_job())  # backfill：不走 freshness 判定

    assert row.status == "SUCCESS"
    calls = h.connectors[DS_ID].fetch_calls
    assert calls
    # backfill 窗口 start = JOB_START − 3×1m overlap（既有路径不受 D12 影响）
    from test_pipeline import JOB_START

    assert calls[0].start == JOB_START - timedelta(seconds=180)
