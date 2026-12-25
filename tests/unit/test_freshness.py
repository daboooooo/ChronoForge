"""D12 增量更新与 freshness 判定单元测试（docs/design/12-incremental-update.md §7.1）。

覆盖：
- IU-T01/T02：interval_seconds 全档位与非法输入
- IU-T03：needs_update 边界（C + T > now → skip；== now → fetch）
- IU-T04：fetch_start = C − 3T = O − 2T
- IU-T05：close 推算自洽性（非 epoch 对齐 O 不做网格取整）
- bar 数 overlap 哨兵解析（plan_chunks / overlap_bars / get_config 回退）
- latest_open_time 存储查询（CanonicalStoreImpl 落盘 → max(event_time)）
"""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from chronoforge.models.enums import CanonicalType
from chronoforge.models.market import interval_seconds
from chronoforge.pipeline.windows import (
    AcquisitionJob,
    fetch_start,
    needs_update,
    next_release_skip,
    overlap_bars,
    plan_chunks,
    release_coverage_field,
    release_lag_days,
    release_lag_skip,
)
from chronoforge.storage.canonical import CanonicalStoreImpl, latest_open_time

T = timedelta(hours=1)


# ---------------------------------------------------------------------------
# IU-T01 / IU-T02：interval_seconds
# ---------------------------------------------------------------------------


class TestIntervalSeconds:
    def test_all_units(self) -> None:
        """IU-T01：全档位换算。"""
        assert interval_seconds("1m") == 60
        assert interval_seconds("5m") == 300
        assert interval_seconds("15m") == 900
        assert interval_seconds("1h") == 3600
        assert interval_seconds("4h") == 14400
        assert interval_seconds("1d") == 86400
        assert interval_seconds("1w") == 604800

    @pytest.mark.parametrize("bad", ["", "abc", "1x", "h", "1", "1M", "1 s"])
    def test_invalid_raises(self, bad: str) -> None:
        """IU-T02：非法输入 → ValueError。"""
        with pytest.raises(ValueError):
            interval_seconds(bad)


# ---------------------------------------------------------------------------
# IU-T03 / IU-T04 / IU-T05：needs_update / fetch_start
# ---------------------------------------------------------------------------


class TestNeedsUpdate:
    def test_close_plus_t_gt_now_skips(self) -> None:
        """IU-T03：C + T > now → False（skip）。"""
        o = datetime(2026, 12, 24, 10, 0)
        # C + T = 12:00 > now=11:59:59
        assert needs_update(o, 3600, datetime(2026, 12, 24, 11, 59, 59)) is False

    def test_close_plus_t_eq_now_fetches(self) -> None:
        """IU-T03：C + T == now → True（边界取 ≥）。"""
        o = datetime(2026, 12, 24, 10, 0)
        assert needs_update(o, 3600, datetime(2026, 12, 24, 12, 0)) is True

    def test_close_plus_t_lt_now_fetches(self) -> None:
        """IU-T03：C + T < now → True。"""
        o = datetime(2026, 12, 24, 10, 0)
        assert needs_update(o, 3600, datetime(2026, 12, 24, 13, 0)) is True

    def test_none_last_open_always_fetches(self) -> None:
        """O 为 None（无本地数据）→ 恒 True（全量 backfill 路径）。"""
        assert needs_update(None, 3600, datetime(2026, 12, 24, 10, 30)) is True

    def test_slack_yahoo_1d_midnight_truncation(self) -> None:
        """D13 L6 slack：yahoo 1d event_time 截断到交易日 00:00。

        日批 07:40 UTC、库内最新会话 = 前日（落后一个批次日）：
        C = d−2 00:00，C+2T = d 00:00 ≤ now（无 slack 恒 fetch）；
        slack=T 时 C+3T = d+1 00:00 > now → skip。
        落后两日以上（缺口）仍 fetch 补抓。
        """
        t = 86400
        now = datetime(2026, 12, 25, 7, 40)
        # 最新已入库会话 = 前日（12-23，落后一个批次日）→ slack 后 skip
        assert needs_update(datetime(2026, 12, 23), t, now, slack_s=t) is False
        # 无 slack（原语义）→ fetch（run2 生产实测形态）
        assert needs_update(datetime(2026, 12, 23), t, now) is True
        # 缺口两日（12-22）→ C+3T = 12-25 00:00 ≤ now → 仍 fetch
        assert needs_update(datetime(2026, 12, 22), t, now, slack_s=t) is True


class TestFetchStart:
    @pytest.mark.parametrize(
        "interval_s",
        [60, 3600, 86400],  # 1m / 1h / 1d
    )
    def test_equals_c_minus_3t(self, interval_s: int) -> None:
        """IU-T04：fetch_start(O) == C − 3T == O − 2T。"""
        o = datetime(2026, 12, 24, 10, 0)
        c = o + timedelta(seconds=interval_s)
        assert fetch_start(o, interval_s) == c - timedelta(seconds=3 * interval_s)
        assert fetch_start(o, interval_s) == o - timedelta(seconds=2 * interval_s)

    def test_non_epoch_aligned_no_rounding(self) -> None:
        """IU-T05：非 epoch 对齐 O（21:37，4h）→ C = O + 4h，不做网格取整。"""
        o = datetime(2026, 12, 24, 21, 37)
        t = 4 * 3600
        c = o + timedelta(seconds=t)
        assert c == datetime(2026, 12, 25, 1, 37)
        # skip 判定用推算 C（非取整到 4h 网格）：now = C + T 恰好收盘边界
        assert needs_update(o, t, c + timedelta(seconds=t)) is True
        assert needs_update(o, t, c + timedelta(seconds=t) - timedelta(seconds=1)) is False


# ---------------------------------------------------------------------------
# bar 数 overlap 哨兵（D12 §5）
# ---------------------------------------------------------------------------


class TestBarOverlap:
    def test_overlap_bars_semantic(self) -> None:
        """klines 类 → 3 根；固定秒数 / 全窗口 → None；词元回退 → 3。"""
        assert overlap_bars("binance_spot_klines") == 3
        assert overlap_bars("ccxt_ohlcv") == 3
        assert overlap_bars("yahoo_chart") == 3
        assert overlap_bars("binance_futures_funding") is None
        assert overlap_bars("fred_series") is None
        # get_config 词元回退（ohlcv/klines 词元）同样命中 bar 数语义
        assert overlap_bars("okx_btc_ohlcv_15m") == 3

    @pytest.mark.parametrize(
        "interval,expected_seconds",
        [
            ("1m", 180),
            ("15m", 45 * 60),
            ("4h", 12 * 3600),
            ("1d", 3 * 86400),
            ("1w", 3 * 604800),
        ],
    )
    def test_plan_chunks_overlap_is_3_bars(self, interval: str, expected_seconds: int) -> None:
        """incremental：start = cursor − 3×T（各 interval 档位）。"""
        job = AcquisitionJob(
            dataset_id="ccxt_ohlcv",
            mode="incremental",
            params={"interval": interval},
        )
        cursor_dt = datetime(2026, 1, 15, 10, 0)
        chunks = plan_chunks(job, cursor_dt.isoformat(), datetime(2026, 1, 16))
        assert chunks[0].start == cursor_dt - timedelta(seconds=expected_seconds)

    def test_missing_interval_falls_back_3600(self) -> None:
        """interval 缺失 → 回退固定 3600s（D12 前 klines 语义）。"""
        job = AcquisitionJob(dataset_id="ccxt_ohlcv", mode="incremental")
        chunks = plan_chunks(job, "2026-01-15T10:00:00", datetime(2026, 1, 15, 12, 0))
        assert chunks[0].start == datetime(2026, 1, 15, 9, 0)

    def test_invalid_interval_falls_back_3600(self) -> None:
        """interval 非法 → 回退固定 3600s（不炸窗口计算）。"""
        job = AcquisitionJob(
            dataset_id="ccxt_ohlcv",
            mode="incremental",
            params={"interval": "abc"},
        )
        chunks = plan_chunks(job, "2026-01-15T10:00:00", datetime(2026, 1, 15, 12, 0))
        assert chunks[0].start == datetime(2026, 1, 15, 9, 0)


# ---------------------------------------------------------------------------
# latest_open_time 存储查询
# ---------------------------------------------------------------------------

_MARKET_ID = "BINANCE:BTCUSDT:SPOT"


def _ohlcv_row(event_time: datetime, interval: str, close: float = 1.0) -> dict[str, object]:
    return {
        "market_id": _MARKET_ID,
        "event_time": event_time,
        "interval": interval,
        "open": close,
        "high": close + 1.0,
        "low": close - 0.5,
        "close": close,
        "volume": 10.0,
    }


class TestLatestOpenTime:
    def test_empty_dir_returns_none(self, tmp_path) -> None:
        assert latest_open_time(str(tmp_path), CanonicalType.OHLCV, _MARKET_ID) is None

    def test_max_event_time_with_interval_filter(self, tmp_path) -> None:
        """同 entity 多 interval：过滤后各取自身粒度的 max(open_time)。"""
        store = CanonicalStoreImpl(str(tmp_path))
        base = datetime(2026, 12, 24, 0, 0)
        store.upsert(
            [
                _ohlcv_row(base, "1h", close=2.0),
                _ohlcv_row(base - timedelta(hours=1), "1h", close=1.0),
                _ohlcv_row(base - timedelta(days=5), "1d", close=3.0),
            ],
            CanonicalType.OHLCV,
            _MARKET_ID,
        )
        assert (
            latest_open_time(str(tmp_path), CanonicalType.OHLCV, _MARKET_ID, interval="1h") == base
        )
        assert latest_open_time(
            str(tmp_path), CanonicalType.OHLCV, _MARKET_ID, interval="1d"
        ) == base - timedelta(days=5)
        # 无过滤：全 interval 的 max
        assert latest_open_time(str(tmp_path), CanonicalType.OHLCV, _MARKET_ID) == base

    def test_interval_mismatch_returns_none(self, tmp_path) -> None:
        store = CanonicalStoreImpl(str(tmp_path))
        store.upsert(
            [_ohlcv_row(datetime(2026, 12, 24), "1h")],
            CanonicalType.OHLCV,
            _MARKET_ID,
        )
        assert (
            latest_open_time(str(tmp_path), CanonicalType.OHLCV, _MARKET_ID, interval="1d") is None
        )

    def test_encoded_entity_dir(self, tmp_path) -> None:
        """entity_id 含 ':' 时目录编码/解码往返（与 upsert 落盘路径一致）。"""
        store = CanonicalStoreImpl(str(tmp_path))
        ts = datetime(2026, 12, 24, 8, 0)
        store.upsert(
            [_ohlcv_row(ts, "1m")],
            CanonicalType.OHLCV,
            _MARKET_ID,
        )
        assert latest_open_time(str(tmp_path), CanonicalType.OHLCV, _MARKET_ID, interval="1m") == ts


# ---------------------------------------------------------------------------
# D13 L6：发布滞后类 freshness skip（release_lag_days / release_coverage_field /
# release_lag_skip）
# ---------------------------------------------------------------------------


class TestReleaseLag:
    def test_lag_days_mapping(self) -> None:
        """发布滞后五源接入；未接入源返回 None（照常 fetch）。"""
        assert release_lag_days("fred") == 1
        assert release_lag_days("nyfed") == 1
        assert release_lag_days("sosovalue") == 1
        assert release_lag_days("treasury_fiscal") == 1
        assert release_lag_days("treasury_refunding") == 1
        assert release_lag_days("yahoo") is None
        assert release_lag_days("binance") is None

    def test_coverage_field_mapping(self) -> None:
        """NUMBER/FLOW → revision_time；treasury 五类 → release_time；其余 None。"""
        assert release_coverage_field("NUMBER") == "revision_time"
        assert release_coverage_field("FLOW") == "revision_time"
        for ctype in (
            "TREASURY_ACCOUNT_BALANCE",
            "TREASURY_CASH_FLOW",
            "TREASURY_DEBT_TRANSACTION",
            "TREASURY_AUCTION",
            "TREASURY_ANNOUNCEMENT",
        ):
            assert release_coverage_field(ctype) == "release_time"
        assert release_coverage_field("OHLCV") is None
        assert release_coverage_field("MACRO_EVENT") is None

    def test_skip_both_fresh(self) -> None:
        """coverage ≥ now−lag 且 cursor ≤ now−lag → skip。"""
        now = datetime(2026, 12, 25, 12, 0)
        assert release_lag_skip(
            coverage=now - timedelta(hours=6),
            cursor=now - timedelta(days=1, hours=12),  # 窗口起点之前
            lag_days=1,
            now=now,
        )

    def test_coverage_stale_fetches(self) -> None:
        """lag 窗口内有发布未入库（coverage 落后）→ fetch。"""
        now = datetime(2026, 12, 25, 12, 0)
        assert not release_lag_skip(
            coverage=now - timedelta(days=3),  # 上一轮发布在 lag 窗口外
            cursor=now - timedelta(hours=20),
            lag_days=1,
            now=now,
        )

    def test_cursor_stale_fetches(self) -> None:
        """cursor 晚于窗口起点+宽限（上轮抓取深入 lag 窗口内）→ 强制 fetch。"""
        now = datetime(2026, 12, 25, 12, 0)
        assert not release_lag_skip(
            coverage=now - timedelta(hours=6),
            cursor=now - timedelta(hours=18),  # 窗口起点之后 6h > 宽限 1h
            lag_days=1,
            now=now,
        )

    def test_cursor_within_grace_skips(self) -> None:
        """cursor 落在窗口起点之后但 ≤ 宽限（每日批次耗时错位）→ 仍 skip。"""
        now = datetime(2026, 12, 25, 12, 0)
        # 边界：cursor 恰在 latest_possible + 1h
        assert release_lag_skip(
            coverage=now - timedelta(hours=6),
            cursor=now - timedelta(days=1),
            lag_days=1,
            now=now,
        )
        # 宽限之外（窗口起点后 90min）→ fetch
        assert not release_lag_skip(
            coverage=now - timedelta(hours=6),
            cursor=now - timedelta(days=1) + timedelta(minutes=90),
            lag_days=1,
            now=now,
        )

    def test_none_inputs_fetch(self) -> None:
        """无本地覆盖 / 无 cursor（首次 backfill）→ fail-open fetch。"""
        now = datetime(2026, 12, 25, 12, 0)
        fresh = now - timedelta(hours=6)
        recent = now - timedelta(days=1, hours=12)
        assert not release_lag_skip(None, recent, 1, now)
        assert not release_lag_skip(fresh, None, 1, now)


# ---------------------------------------------------------------------------
# D13 L6 日程版（fred：序列 → release 日程）
# ---------------------------------------------------------------------------


class TestNextReleaseSkip:
    def test_future_release_skips(self) -> None:
        """下一发布在未来（上一轮抓取后尚无新发布）→ skip。"""
        now = datetime(2026, 12, 25, 12, 0)
        assert next_release_skip(
            next_release=now + timedelta(days=6),
            coverage=now - timedelta(days=13),
            cursor=now - timedelta(hours=14),
            now=now,
        )

    def test_past_release_covered_skips(self) -> None:
        """发布已出且本地覆盖含它（coverage ≥ next_release）→ skip。"""
        now = datetime(2026, 12, 25, 12, 0)
        release = now - timedelta(hours=8)
        assert next_release_skip(
            next_release=release,
            coverage=now - timedelta(hours=6),
            cursor=now - timedelta(hours=14),
            now=now,
        )

    def test_past_release_uncovered_fetches(self) -> None:
        """发布已出但覆盖落后（新发布未入库）→ fetch。"""
        now = datetime(2026, 12, 25, 12, 0)
        release = now - timedelta(hours=8)
        assert not next_release_skip(
            next_release=release,
            coverage=now - timedelta(days=3),  # 上一轮发布在 release 之前
            cursor=now - timedelta(hours=14),
            now=now,
        )

    def test_none_inputs_fetch(self) -> None:
        """无日程 / 无覆盖 / 无 cursor → fail-open fetch。"""
        now = datetime(2026, 12, 25, 12, 0)
        release = now - timedelta(hours=8)
        coverage = now - timedelta(hours=6)
        cursor = now - timedelta(hours=14)
        assert not next_release_skip(None, coverage, cursor, now)
        assert not next_release_skip(release, None, cursor, now)
        assert not next_release_skip(release, coverage, None, now)
