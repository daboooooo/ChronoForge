"""DATA-SOURCE-004 集成测试 — CcxtBridgeConnector。

覆盖：
- TC-C-004：fixture→canonical 逐字段比对（OHLCV/trades）
- TC-C-013：capability detection（exchange.has[fetchOHLCV]=False → 不含 OHLCV）
- fetchOHLCV 2 页 fixture → cursor 推进正确
- 边界：空结果=正常（0 行）
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import ccxt
import pytest

from chronoforge.connectors.base import (
    CapabilityMatrix,
    FetchRequest,
    HealthStatus,
    RawBatch,
)
from chronoforge.connectors.ccxt_bridge import CcxtBridgeConnector, _map_ccxt_error
from chronoforge.exceptions import ProviderError, RateLimitError, TransportError
from chronoforge.models.enums import CanonicalType, QualityStatus
from chronoforge.models.market import OHLCV, TRADE

# Fixture paths
_FIXTURES = Path(__file__).parent.parent / "fixtures" / "ccxt_bridge"


# ── Helpers ────────────────────────────────────────────────────────────


def _load_fixture(name: str) -> Any:
    """Load a JSON fixture file."""
    path = _FIXTURES / name
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _mock_exchange(has_overrides: dict | None = None) -> MagicMock:
    """Create a mock ccxt Exchange with configurable has capabilities."""
    mock_exchange = MagicMock()
    mock_exchange.markets = {"BTCUSDT": {"type": "spot", "active": True}}

    base_has = {
        "fetchOHLCV": True,
        "fetchTrades": True,
        "fetchTicker": True,
        "fetchOrderBook": False,
        "watchOHLCV": False,
    }
    if has_overrides:
        base_has.update(has_overrides)
    mock_exchange.has = base_has

    mock_exchange.timeframes = {
        "1m": "1m",
        "5m": "5m",
        "15m": "15m",
        "1h": "1h",
        "4h": "4h",
        "1d": "1d",
        "1w": "1w",
    }
    mock_exchange.close = MagicMock()
    return mock_exchange


def _create_mock_connector(
    has_overrides: dict | None = None,
) -> tuple[CcxtBridgeConnector, MagicMock]:
    """Create a mock connector instance with configurable exchange.has."""
    mock_exchange = _mock_exchange(has_overrides)

    with patch.object(
        CcxtBridgeConnector, "_init_exchange", return_value=mock_exchange
    ):
        conn = CcxtBridgeConnector(exchange="binance")

    return conn, mock_exchange


# ── capabilities ───────────────────────────────────────────────────────


class TestCapabilities:
    """CcxtBridgeConnector.capabilities() 测试（D04 §4.4）。"""

    def test_capabilities_with_full_support(self) -> None:
        """Given exchange with all features When capabilities() Then all supported types."""
        conn, _ = _create_mock_connector()
        cap = conn.capabilities()

        assert isinstance(cap, CapabilityMatrix)
        assert CanonicalType.OHLCV in cap.canonical_types
        assert CanonicalType.TRADE in cap.canonical_types
        assert CanonicalType.TICKER in cap.canonical_types
        assert cap.supports_revision is False
        assert cap.supports_websocket is False
        conn.close()

    def test_capabilities_no_orderbook(self) -> None:
        """exchange.has[fetchOrderBook]=False → no ORDERBOOK in capabilities."""
        conn, _ = _create_mock_connector()
        cap = conn.capabilities()
        assert CanonicalType.ORDERBOOK not in cap.canonical_types
        conn.close()

    def test_capabilities_intervals_from_timeframes(self) -> None:
        """capabilities() should include intervals from exchange.timeframes."""
        conn, _ = _create_mock_connector()
        cap = conn.capabilities()

        # Check that intervals from the mock are present
        assert len(cap.intervals) > 0
        conn.close()

    def test_capabilities_websocket_detection(self) -> None:
        """exchange.has[watchOHLCV]=True → supports_websocket=True."""
        conn, _ = _create_mock_connector(has_overrides={"watchOHLCV": True})
        cap = conn.capabilities()
        assert cap.supports_websocket is True
        conn.close()


# ── TC-C-013: capability detection ────────────────────────────────────


class TestCapabilityDetection:
    """capability detection 测试（TC-C-013）。"""

    def test_no_ohlcv_when_fetchOHLCV_false(self) -> None:
        """Given exchange.has[fetchOHLCV]=False Then capabilities 不含 OHLCV。"""
        conn, _ = _create_mock_connector(has_overrides={"fetchOHLCV": False})
        cap = conn.capabilities()
        assert CanonicalType.OHLCV not in cap.canonical_types
        conn.close()

    def test_no_trades_when_fetchTrades_false(self) -> None:
        """Given exchange.has[fetchTrades]=False Then capabilities 不含 TRADE。"""
        conn, _ = _create_mock_connector(has_overrides={"fetchTrades": False})
        cap = conn.capabilities()
        assert CanonicalType.TRADE not in cap.canonical_types
        conn.close()

    def test_no_ticker_when_fetchTicker_false(self) -> None:
        """Given exchange.has[fetchTicker]=False Then capabilities 不含 TICKER。"""
        conn, _ = _create_mock_connector(has_overrides={"fetchTicker": False})
        cap = conn.capabilities()
        assert CanonicalType.TICKER not in cap.canonical_types
        conn.close()


# ── TC-C-004: OHLCV fixture→canonical ─────────────────────────────────


class TestNormalizeOHLCV:
    """OHLCV normalize 测试（TC-C-004）。"""

    def test_normalize_ohlcv_happy_path(self) -> None:
        """Given fetchOHLCV fixture When normalize Then OHLCV records correct."""
        payload = _load_fixture("fetch_ohlcv/happy.json")

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == 2
        assert all(isinstance(r, OHLCV) for r in records)

        # Field-by-field verification for first record
        first = records[0]
        assert first.source == "ccxt"
        assert first.schema_version == "1.0"
        assert first.quality_status == QualityStatus.VALID
        assert first.market_id == "CCXT-BINANCE:BTCUSDT:SPOT"

        # Verify event_time from timestamp: 1672444800000 ms → UTC
        expected_ts = datetime.fromtimestamp(
            1672444800000 / 1000, tz=UTC
        ).replace(tzinfo=None)
        assert first.event_time == expected_ts
        assert first.open == pytest.approx(16547.32, rel=1e-6)
        assert first.high == pytest.approx(16600.50, rel=1e-6)
        assert first.low == pytest.approx(16500.00, rel=1e-6)
        assert first.close == pytest.approx(16580.10, rel=1e-6)
        assert first.volume == pytest.approx(1234.56, rel=1e-6)

        # Verify second record
        second = records[1]
        assert second.open == pytest.approx(16580.10, rel=1e-6)
        conn.close()

    def test_normalize_ohlcv_empty(self) -> None:
        """Given empty OHLCV When normalize Then 0 records."""
        payload = _load_fixture("fetch_ohlcv/empty.json")

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == 0
        conn.close()

    def test_normalize_ohlcv_record_count_matches_fixture(self) -> None:
        """Given fetchOHLCV fixture When normalize Then record count matches fixture."""
        payload = _load_fixture("fetch_ohlcv/happy.json")
        expected_count = len(payload)

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == expected_count
        conn.close()

    def test_normalize_ohlcv_invalid_candle_skipped(self) -> None:
        """Given mixed valid/invalid candles When normalize Then only valid kept."""
        payload = [
            [1672444800000, "2023-01-01T00:00:00.000Z",
             100.0, 110.0, 90.0, 105.0, 100.0],
            [1672448400000, "2023-01-01T01:00:00.000Z",
             -1.0, 110.0, 90.0, 105.0, 100.0],  # negative open
            [1672452000000, "2023-01-01T02:00:00.000Z",
             100.0, 110.0, 90.0, 105.0, 100.0],
        ]

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == 2
        conn.close()

    def test_normalize_ohlcv_legacy_7_element_candle(self) -> None:
        """Given 7-element candles (ts + datetime string) When normalize Then parsed.

        ccxt 统一格式为 6 元素；部分交易所在 ts 后附带 datetime 字符串（7 元素），
        两种格式都必须正确解析（回归：6 元素曾被静默丢弃导致 canonical 为空）。
        """
        payload = [
            [1672444800000, "2023-01-01T00:00:00.000Z",
             100.0, 110.0, 90.0, 105.0, 100.0],
            [1672448400000, 100.0, 110.0, 90.0, 105.0, 100.0],  # 6-element
        ]

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == 2
        assert all(r.open == pytest.approx(100.0) for r in records)
        assert all(r.close == pytest.approx(105.0) for r in records)
        conn.close()

    def test_normalize_ohlcv_unknown_endpoint_raises(self) -> None:
        """Given unknown endpoint When normalize Then raises ValueError."""
        conn, _ = _create_mock_connector()

        with pytest.raises(ValueError) as exc_info:
            conn.normalize(
                RawBatch(
                    endpoint="fetchUnknown",
                    payload={},
                    raw_meta={},
                )
            )
        assert "unknown endpoint" in str(exc_info.value).lower()
        conn.close()


# ── TC-C-004: Trades fixture→canonical ────────────────────────────────


class TestNormalizeTrades:
    """TRADE normalize 测试（TC-C-004）。"""

    def test_normalize_trades_happy_path(self) -> None:
        """Given fetchTrades fixture When normalize Then TRADE records correct."""
        payload = _load_fixture("fetch_trades/happy.json")

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchTrades",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == 2
        assert all(isinstance(r, TRADE) for r in records)

        first = records[0]
        assert first.source == "ccxt"
        assert first.schema_version == "1.0"
        assert first.quality_status == QualityStatus.VALID
        assert first.market_id == "CCXT-BINANCE:BTCUSDT:SPOT"
        assert first.side.value == "BUY"
        assert first.price == pytest.approx(16580.50, rel=1e-6)
        assert first.quantity == pytest.approx(0.5, rel=1e-6)
        assert first.trade_id == "trade_001"

        second = records[1]
        assert second.side.value == "SELL"
        assert second.trade_id == "trade_002"

        conn.close()

    def test_normalize_trades_empty(self) -> None:
        """Given empty trades When normalize Then 0 records."""
        payload: list[dict[str, Any]] = []

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchTrades",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == 0
        conn.close()


# ── TC-C-013: capability detection edge cases ─────────────────────────


class TestCapabilityDetectionEdge:
    """capability detection 边界测试（TC-C-013）。"""

    def test_empty_intervals_when_no_ohlcv(self) -> None:
        """exchange.has[fetchOHLCV]=False → intervals 为空。"""
        conn, _ = _create_mock_connector(has_overrides={"fetchOHLCV": False})
        cap = conn.capabilities()
        assert len(cap.intervals) == 0
        conn.close()


# ── fetchOHLCV 2 页 cursor ────────────────────────────────────────────


class TestFetchOHLCVPagination:
    """fetchOHLCV 分页 cursor 测试。"""

    def test_fetch_ohlcv_cursor_advances(self) -> None:
        """Given fetchOHLCV 2 pages When fetch Then cursor advances correctly."""
        page1 = _load_fixture("fetch_ohlcv/two_pages.json")

        # Page 2: next hour's candles
        page2 = [
            [
                1672452000000,
                "2023-01-01T02:00:00.000Z",
                16600.00,
                16650.00,
                16580.00,
                16620.00,
                800.0,
            ],
        ]

        mock_exchange = _mock_exchange()
        call_count = [0]

        def _fetch_ohlcv(
            symbol: str,
            timeframe: str,
            since: int | None = None,
            limit: int | None = None,
        ) -> list:
            call_count[0] += 1
            if call_count[0] == 1:
                return page1
            return page2

        mock_exchange.fetchOHLCV = _fetch_ohlcv

        with patch.object(
            CcxtBridgeConnector, "_init_exchange",
            return_value=mock_exchange,
        ):
            conn = CcxtBridgeConnector(exchange="binance")

        start_ts = datetime.fromtimestamp(
            1672444800, tz=UTC
        ).replace(tzinfo=None)
        end_ts = datetime.fromtimestamp(
            1672452060, tz=UTC
        ).replace(tzinfo=None)

        req = FetchRequest(
            dataset_id="test",
            params={
                "symbol": "BTCUSDT",
                "type": "ohlcv",
                "interval": "1m",
            },
            start=start_ts,
            end=end_ts,
            cursor=None,
        )

        batches = list(conn.fetch(req))

        # Should have fetched 2 pages
        assert len(batches) == 2
        assert batches[0].endpoint == "fetchOHLCV"
        assert batches[1].endpoint == "fetchOHLCV"

        conn.close()

    def test_fetch_ohlcv_no_overlap(self) -> None:
        """Given fetchOHLCV 2 pages When normalize Then no duplicate timestamps."""
        page1 = _load_fixture("fetch_ohlcv/two_pages.json")
        page2 = [
            [
                1672452000000,
                "2023-01-01T02:00:00.000Z",
                16600.00,
                16650.00,
                16580.00,
                16620.00,
                800.0,
            ],
        ]

        mock_exchange = _mock_exchange()
        call_count = [0]

        def _fetch_ohlcv(
            symbol: str,
            timeframe: str,
            since: int | None = None,
            limit: int | None = None,
        ) -> list:
            call_count[0] += 1
            if call_count[0] == 1:
                return page1
            return page2

        mock_exchange.fetchOHLCV = _fetch_ohlcv

        with patch.object(
            CcxtBridgeConnector, "_init_exchange", return_value=mock_exchange
        ):
            conn = CcxtBridgeConnector(exchange="binance")

        start_ts = datetime.fromtimestamp(1672444800, tz=UTC).replace(tzinfo=None)
        end_ts = datetime.fromtimestamp(1672452060, tz=UTC).replace(tzinfo=None)

        req = FetchRequest(
            dataset_id="test",
            params={"symbol": "BTCUSDT", "type": "ohlcv", "interval": "1m"},
            start=start_ts,
            end=end_ts,
            cursor=None,
        )

        batches = list(conn.fetch(req))

        # Normalize both pages
        all_records = []
        for batch in batches:
            records = conn.normalize(batch)
            all_records.extend(records)

        # Collect timestamps
        timestamps = [r.event_time for r in all_records]
        # No duplicates
        assert len(timestamps) == len(set(timestamps))
        # 6 元素页 + 7 元素页混合 → 行数与关键字段均正确
        assert len(all_records) == 3
        assert all_records[0].close == pytest.approx(16580.10)
        assert all_records[-1].event_time == datetime.fromtimestamp(
            1672452000000 / 1000, tz=UTC
        ).replace(tzinfo=None)
        assert all_records[-1].close == pytest.approx(16620.00)
        assert all_records[-1].volume == pytest.approx(800.0)
        conn.close()


# ── GWT acceptance tests ──────────────────────────────────────────────


class TestGWT:
    """GWT (Given-When-Then) acceptance tests from task spec."""

    def test_gwt_ohlcv_record_count(self) -> None:
        """GWT: Given fetchOHLCV fixture When normalize Then OHLCV 记录数与 fixture 一致。"""
        payload = _load_fixture("fetch_ohlcv/happy.json")
        expected_count = len(payload)

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == expected_count
        conn.close()

    def test_gwt_empty_result_normal(self) -> None:
        """GWT: Given empty OHLCV When normalize Then 0 rows (正常，非错误)。"""
        payload = _load_fixture("fetch_ohlcv/empty.json")

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        assert len(records) == 0
        conn.close()

    def test_gwt_market_id_format(self) -> None:
        """GWT: Given fetchOHLCV When normalize Then market_id=CCXT-BINANCE:BTCUSDT:SPOT。"""
        payload = _load_fixture("fetch_ohlcv/happy.json")

        conn, _ = _create_mock_connector()

        records = conn.normalize(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
            )
        )

        for record in records:
            assert record.market_id == "CCXT-BINANCE:BTCUSDT:SPOT"

        conn.close()


# ── Health ─────────────────────────────────────────────────────────────


class TestHealth:
    """CcxtBridgeConnector.health() 测试。"""

    def test_health_ok(self) -> None:
        """Given healthy exchange When health() Then ok=True."""
        mock_exchange = _mock_exchange()
        mock_exchange.load_markets = MagicMock()

        with patch.object(
            CcxtBridgeConnector, "_init_exchange", return_value=mock_exchange
        ):
            conn = CcxtBridgeConnector(exchange="binance")

        status = conn.health()
        assert isinstance(status, HealthStatus)
        assert status.ok is True
        assert status.latency_ms >= 0
        conn.close()

    def test_health_not_ok(self) -> None:
        """Given unhealthy exchange When health() Then ok=False."""
        mock_exchange = _mock_exchange()
        mock_exchange.load_markets = MagicMock(side_effect=ccxt.NetworkError("connection failed"))

        with patch.object(
            CcxtBridgeConnector, "_init_exchange", return_value=mock_exchange
        ):
            conn = CcxtBridgeConnector(exchange="binance")

        status = conn.health()
        assert isinstance(status, HealthStatus)
        assert status.ok is False
        conn.close()


# ── D13 L5：限流合一与分键 ─────────────────────────────────────────────


class TestRateLimitUnification:
    """双限流合一（enableRateLimit=False）+ 共享桶按 exchange 分键。"""

    def test_enable_rate_limit_disabled(self) -> None:
        """构造连接器默认关闭 ccxt 内部 RateLimiter（限流由 chronoforge
        共享桶统一承担，避免双重限速白等）。"""
        captured: dict[str, Any] = {}

        def spy_init(settings, exchange_id, *, rate_limit=False):
            captured["rate_limit"] = rate_limit
            captured["exchange_id"] = exchange_id
            return _mock_exchange()

        with patch.object(
            CcxtBridgeConnector, "_init_exchange", staticmethod(spy_init)
        ):
            CcxtBridgeConnector(exchange="okx")

        assert captured == {"rate_limit": False, "exchange_id": "okx"}

    def test_init_exchange_passes_rate_limit_flag(self) -> None:
        """_init_exchange(rate_limit=True) 显式开启（独立使用连接器路径）。"""
        import ccxt as _ccxt

        klass = _ccxt.binance
        with patch.object(_ccxt, "binance", klass):
            ex = CcxtBridgeConnector._init_exchange(
                CcxtBridgeConnector._resolve_settings(None),
                "binance",
                rate_limit=True,
            )
        assert ex.enableRateLimit is True
        ex.close()

    def test_limiter_key_per_exchange(self) -> None:
        """limiter_key 按 exchange 分键（binance 20/s 与 okx 10/s 不互相
        抢令牌、不触发共享桶反复重建）。"""
        with patch.object(
            CcxtBridgeConnector, "_init_exchange", return_value=_mock_exchange()
        ):
            b = CcxtBridgeConnector(exchange="binance")
            o = CcxtBridgeConnector(exchange="okx")

        assert b.limiter_key == "ccxt:binance"
        assert o.limiter_key == "ccxt:okx"
        assert b._rate_limiter.rate == 20.0
        assert o._rate_limiter.rate == 10.0


# ── checkpoint_from ────────────────────────────────────────────────────


class TestCheckpoint:
    """checkpoint_from 测试。"""

    def test_checkpoint_from_ohlcv(self) -> None:
        """Given OHLCV RawBatch When checkpoint_from Then returns last timestamp."""
        payload = _load_fixture("fetch_ohlcv/happy.json")

        conn, _ = _create_mock_connector()

        checkpoint = conn.checkpoint_from(
            RawBatch(
                endpoint="fetchOHLCV",
                payload=payload,
                raw_meta={},
            )
        )

        assert checkpoint is not None
        assert checkpoint == str(payload[-1][0])
        conn.close()

    def test_checkpoint_from_trades(self) -> None:
        """Given TRADE RawBatch When checkpoint_from Then returns last trade_id."""
        payload = _load_fixture("fetch_trades/happy.json")

        conn, _ = _create_mock_connector()

        checkpoint = conn.checkpoint_from(
            RawBatch(
                endpoint="fetchTrades",
                payload=payload,
                raw_meta={},
            )
        )

        assert checkpoint is not None
        assert checkpoint == "trade_002"
        conn.close()

    def test_checkpoint_from_empty(self) -> None:
        """Given empty payload When checkpoint_from Then returns None."""
        conn, _ = _create_mock_connector()

        assert conn.checkpoint_from([]) is None
        assert conn.checkpoint_from(
            RawBatch(endpoint="fetchOHLCV", payload=[], raw_meta={})
        ) is None
        conn.close()


# ── validate ───────────────────────────────────────────────────────────


class TestValidate:
    """validate 测试。"""

    def test_validate_ohlcv_valid(self) -> None:
        """Given valid OHLCV When validate Then no findings."""
        conn, _ = _create_mock_connector()

        record = OHLCV(
            schema_version="1.0",
            source="ccxt",
            source_id="1",
            source_timestamp=datetime.now(UTC).replace(tzinfo=None),
            ingest_timestamp=datetime.now(UTC).replace(tzinfo=None),
            raw_record_id="ccxt:test::1",
            market_id="CCXT-BINANCE:BTCUSDT:SPOT",
            event_time=datetime.now(UTC).replace(tzinfo=None),
            interval="1h",
            open=100.0,
            close=110.0,
            high=120.0,
            low=90.0,
            volume=1000.0,
        )

        report = conn.validate([record])
        assert report.error_count == 0
        conn.close()

    def test_validate_ohlcv_invalid_high(self) -> None:
        """Given OHLCV with low > open When validate Then Q-RANGE-001."""
        conn, _ = _create_mock_connector()

        record = OHLCV(
            schema_version="1.0",
            source="ccxt",
            source_id="1",
            source_timestamp=datetime.now(UTC).replace(tzinfo=None),
            ingest_timestamp=datetime.now(UTC).replace(tzinfo=None),
            raw_record_id="ccxt:test::1",
            market_id="CCXT-BINANCE:BTCUSDT:SPOT",
            event_time=datetime.now(UTC).replace(tzinfo=None),
            interval="1h",
            open=100.0,
            close=110.0,
            high=120.0,
            low=90.0,
            volume=1000.0,
        )
        object.__setattr__(record, "low", 105.0)

        report = conn.validate([record])
        assert report.error_count >= 1
        assert any(f.rule_id == "Q-RANGE-001" for f in report.findings)
        conn.close()


# ── missing symbol ────────────────────────────────────────────────────


class TestMissingSymbol:
    """missing symbol 测试。"""

    def test_fetch_without_symbol_raises(self) -> None:
        """Given no symbol When fetch Then raises ValueError."""
        conn, _ = _create_mock_connector()

        req = FetchRequest(
            dataset_id="test",
            params={"type": "ohlcv"},
            start=None,
            end=None,
            cursor=None,
        )

        with pytest.raises(ValueError) as exc_info:
            list(conn.fetch(req))
        assert "symbol" in str(exc_info.value).lower()
        conn.close()

    def test_unknown_type_raises(self) -> None:
        """Given unknown type When fetch Then raises ValueError."""
        conn, _ = _create_mock_connector()

        req = FetchRequest(
            dataset_id="test",
            params={"symbol": "BTCUSDT", "type": "unknown"},
            start=None,
            end=None,
            cursor=None,
        )

        with pytest.raises(ValueError) as exc_info:
            list(conn.fetch(req))
        assert "unknown" in str(exc_info.value).lower()
        conn.close()


# ── ccxt 异常映射（审计 SR-12）────────────────────────────────────────


class TestCcxtErrorMapping:
    """_map_ccxt_error 三分支（架构 08 §1 错误分类）。

    ccxt ≥4 层级：RateLimitExceeded ⊂ NetworkError；
    ExchangeError 与 NetworkError 同级 → 判定顺序 RateLimit → Network → else。
    """

    def test_rate_limit_error(self) -> None:
        """ccxt.RateLimitExceeded → RateLimitError（可重试 + 退避）。"""
        mapped = _map_ccxt_error("fetchOHLCV", ccxt.RateLimitExceeded("slow down"))
        assert isinstance(mapped, RateLimitError)
        assert "fetchOHLCV" in str(mapped)

    def test_network_error_maps_to_transport(self) -> None:
        """非限流 NetworkError（RequestTimeout）→ TransportError（可重试）。"""
        mapped = _map_ccxt_error("fetchTrades", ccxt.RequestTimeout("timed out"))
        assert isinstance(mapped, TransportError)
        assert not isinstance(mapped, RateLimitError)

    def test_exchange_error_maps_to_provider(self) -> None:
        """ccxt.ExchangeError（BadSymbol）→ ProviderError（不重试）。"""
        mapped = _map_ccxt_error("fetchTicker", ccxt.BadSymbol("no such symbol"))
        assert isinstance(mapped, ProviderError)
        assert not isinstance(mapped, TransportError)


# ── H1: fetchTrades 分页与 order 语义 ──────────────────────────────────


def _trade(trade_id: str, ts_ms: int, price: float = 16500.0) -> dict[str, Any]:
    """最小 ccxt 统一 trade 形状。"""
    return {
        "id": trade_id,
        "timestamp": ts_ms,
        "price": price,
        "amount": 1.0,
        "side": "buy",
        "symbol": "BTC/USDT",
    }


def _trades_request(
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    cursor: str | None = None,
    order: str = "asc",
    limit: int = 2,
) -> FetchRequest:
    """构造 trades FetchRequest。"""
    return FetchRequest(
        dataset_id="test",
        params={
            "symbol": "BTC/USDT",
            "type": "trades",
            "limit": limit,
            "order": order,
        },
        start=start,
        end=end,
        cursor=cursor,
    )


def _ms(dt: datetime) -> int:
    """naive UTC datetime → epoch ms。"""
    return int(dt.replace(tzinfo=UTC).timestamp() * 1000)


class TestFetchTradesPagination:
    """H1：fromId-only 分页 + 客户端 end 截断 + order 透传。"""

    def test_fetch_trades_paginates_by_from_id(self) -> None:
        """多页 trades 按 fromId 连续翻页，无重复无漏采。"""
        base = 1672444800000
        conn, exchange = _create_mock_connector()
        exchange.fetchTrades.side_effect = [
            [_trade("101", base), _trade("102", base + 60_000)],
            [_trade("103", base + 120_000), _trade("104", base + 180_000)],
            [],
        ]
        request = _trades_request(
            start=datetime.fromtimestamp(base / 1000, tz=UTC).replace(tzinfo=None),
            end=datetime.fromtimestamp((base + 600_000) / 1000, tz=UTC).replace(tzinfo=None),
        )

        batches = list(conn.fetch(request))

        assert len(batches) == 2
        calls = exchange.fetchTrades.call_args_list
        assert calls[0].kwargs["since"] == base
        assert "fromId" not in calls[0].kwargs["params"]
        assert calls[0].kwargs["params"]["order"] == "asc"
        # 第二页：fromId-only，不再带 since（避免非法组合）
        assert calls[1].kwargs["since"] is None
        assert calls[1].kwargs["params"]["fromId"] == "103"
        assert calls[1].kwargs["params"]["order"] == "asc"

        records = [r for batch in batches for r in conn.normalize(batch)]
        assert len(records) == 4
        ids = [r.source_id for r in records]
        assert ids == ["101", "102", "103", "104"]
        assert len(set(ids)) == 4
        conn.close()

    def test_fetch_trades_iso_cursor_becomes_since(self) -> None:
        """ISO 字符串游标归一化为 since（毫秒），不得当作 order 传入。"""
        base = 1672444800000
        conn, exchange = _create_mock_connector()
        exchange.fetchTrades.return_value = [_trade("201", base)]
        request = _trades_request(cursor="2022-12-31T00:00:00Z")

        list(conn.fetch(request))

        call = exchange.fetchTrades.call_args
        assert call.kwargs["since"] == base
        assert call.kwargs["params"]["order"] == "asc"
        assert "fromId" not in call.kwargs["params"]
        conn.close()

    def test_fetch_trades_order_desc_paginates_backwards(self) -> None:
        """order=desc：从新到旧翻页，下一页 fromId = 本页首条 id - 1。"""
        base = 1672444800000
        conn, exchange = _create_mock_connector()
        exchange.fetchTrades.side_effect = [
            [_trade("106", base + 180_000), _trade("105", base + 120_000)],
            [_trade("104", base + 60_000), _trade("103", base)],
            [],
        ]
        request = _trades_request(order="desc")

        batches = list(conn.fetch(request))

        calls = exchange.fetchTrades.call_args_list
        assert calls[0].kwargs["params"]["order"] == "desc"
        assert calls[1].kwargs["params"]["fromId"] == "104"
        assert calls[1].kwargs["params"]["order"] == "desc"

        records = [r for batch in batches for r in conn.normalize(batch)]
        ids = [r.source_id for r in records]
        assert ids == ["106", "105", "104", "103"]
        assert len(set(ids)) == 4
        conn.close()

    def test_fetch_trades_truncates_at_end(self) -> None:
        """客户端按 end 截断：超出窗口的 trade 不得入库。"""
        base = 1672444800000
        end_ms = base + 60_000
        conn, exchange = _create_mock_connector()
        exchange.fetchTrades.return_value = [
            _trade("301", base),
            _trade("302", end_ms),
            _trade("303", end_ms + 60_000),
        ]
        request = _trades_request(
            end=datetime.fromtimestamp(end_ms / 1000, tz=UTC).replace(tzinfo=None),
            limit=3,
        )

        batches = list(conn.fetch(request))

        assert len(batches) == 1
        assert len(batches[0].payload) == 2
        assert len(exchange.fetchTrades.call_args_list) == 1
        conn.close()

    def test_fetch_trades_invalid_order_raises(self) -> None:
        """非法 order 必须给出可诊断错误，而不是静默降级。"""
        conn, _ = _create_mock_connector()
        with pytest.raises(ProviderError, match="order"):
            list(conn.fetch(_trades_request(order="sideways")))
        conn.close()

    def test_fetch_trades_invalid_cursor_raises(self) -> None:
        """既非数字 id 也非 ISO 时间的游标必须给出可诊断错误。"""
        conn, _ = _create_mock_connector()
        with pytest.raises(ProviderError, match="cursor"):
            list(conn.fetch(_trades_request(cursor="not-a-date")))
        conn.close()


class TestOHLCVRewind:
    """H2：ccxt OHLCV 起点回退与未收盘过滤。"""

    def test_fetch_ohlcv_rewinds_one_interval(self) -> None:
        """起点回退一个 interval，覆盖边界 bar。"""
        t0 = 1672444800000  # 2023-01-01T00:00:00Z
        conn, exchange = _create_mock_connector()
        exchange.fetchOHLCV.side_effect = [
            [
                [t0 - 3_600_000, 1.0, 1.0, 1.0, 1.0, 1.0],
                [t0, 1.0, 1.0, 1.0, 1.0, 1.0],
            ],
            [],
        ]
        request = FetchRequest(
            dataset_id="test",
            params={"symbol": "BTCUSDT", "type": "ohlcv", "interval": "1h"},
            start=datetime.fromtimestamp(t0 / 1000, tz=UTC).replace(tzinfo=None),
            end=datetime.fromtimestamp((t0 + 3_600_000) / 1000, tz=UTC).replace(
                tzinfo=None
            ),
            cursor=None,
        )

        batches = list(conn.fetch(request))

        first_call = exchange.fetchOHLCV.call_args_list[0]
        assert first_call.kwargs["since"] == t0 - 3_600_000
        # 边界 bar（open=t0-1h）未被漏采
        assert len(batches[0].payload) == 2
        conn.close()

    def test_normalize_skips_unclosed_candle(self) -> None:
        """未收盘 bar 跳过并留痕；已收盘 bar 正常入库且可重复 normalize。"""
        now = datetime.now(UTC).replace(tzinfo=None)
        current_hour = now.replace(minute=0, second=0, microsecond=0)
        closed = current_hour - timedelta(hours=2)
        payload = [
            [_ms(closed), 1.0, 1.0, 1.0, 1.0, 1.0],
            [_ms(current_hour), 1.0, 1.0, 1.0, 1.0, 1.0],
        ]
        conn, _ = _create_mock_connector()
        raw = RawBatch(
            endpoint="fetchOHLCV",
            payload=payload,
            raw_meta={"symbol": "BTCUSDT", "timeframe": "1h"},
        )

        records = conn.normalize(raw)

        assert len(records) == 1
        assert records[0].event_time == closed
        # 幂等：同一 raw 重复 normalize 产生相同自然键集合
        again = conn.normalize(raw)
        assert [r.raw_record_id for r in records] == [
            r.raw_record_id for r in again
        ]
        conn.close()


# ── 市场类型标注（SPOT / FUTURES）────────────────────────────────────────


class TestMarketTypeLabeling:
    """market_id 的市场后缀必须来自真实 market type，而非硬编码 SPOT。"""

    def _normalize(self, market_type: str | None):
        payload = _load_fixture("fetch_ohlcv/happy.json")
        raw_meta: dict[str, Any] = {
            "symbol": "BTC/USDT:USDT",
            "timeframe": "1h",
        }
        if market_type is not None:
            raw_meta["market_type"] = market_type
        conn, _ = _create_mock_connector()
        records = conn.normalize(
            RawBatch(endpoint="fetchOHLCV", payload=payload, raw_meta=raw_meta)
        )
        conn.close()
        return records

    def test_spot_symbol_uses_spot_suffix(self) -> None:
        records = self._normalize("spot")
        assert records
        assert all(r.market_id == "CCXT-BINANCE:BTCUSDT:USDT:SPOT" for r in records)

    def test_swap_symbol_uses_futures_suffix(self) -> None:
        records = self._normalize("swap")
        assert records
        assert all(r.market_id == "CCXT-BINANCE:BTCUSDT:USDT:FUTURES" for r in records)

    def test_missing_market_type_falls_back_to_spot(self) -> None:
        """旧 raw（无 market_type）重放时保持原命名，避免历史断档。"""
        records = self._normalize(None)
        assert records
        assert all(r.market_id.endswith(":SPOT") for r in records)

    def test_discover_uses_each_market_type(self) -> None:
        conn, mock_exchange = _create_mock_connector()
        mock_exchange.markets = {
            "BTC/USDT": {"type": "spot", "active": True},
            "BTC/USDT:USDT": {"type": "swap", "active": True},
        }
        by_symbol = {ref["instrument_id"]: ref["market_id"] for ref in conn.discover()}
        conn.close()
        assert by_symbol["BTC/USDT"] == "CCXT-BINANCE:BTC/USDT:SPOT"
        assert by_symbol["BTC/USDT:USDT"] == "CCXT-BINANCE:BTC/USDT:USDT:FUTURES"

    def test_resolve_market_type_prefers_exchange_markets(self) -> None:
        conn, mock_exchange = _create_mock_connector()
        mock_exchange.markets = {"BTC/USDT:USDT": {"type": "swap", "active": True}}
        assert conn._resolve_market_type(
            "BTC/USDT:USDT", {"market_type": "spot"}
        ) == "swap"
        conn.close()
