"""analyzer.storage 测试：SQLite PatternStore（Task 6 Schema + Task 7 读写）。

覆盖：
- Schema 初始化（三张表 + 索引 + 唯一键）
- 写入：store_pattern / store_signal / store_run / store_replay_results
- 查询：query_patterns / query_signals / query_runs 的组合过滤
- 去重：唯一键 INSERT OR IGNORE
- 上下文管理器与重复关闭安全性
"""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime

import pytest

from kline_analysis.analyzer.storage import PatternStore
from kline_analysis.patterns.models import Pattern, PatternDirection
from kline_analysis.signals.models import Signal, SignalDirection, SignalSource

# ---------------------------------------------------------------------------
# 测试用 Pattern / Signal 构造辅助
# ---------------------------------------------------------------------------


def _make_pattern(
    *,
    ptype: str = "head_shoulder_top",
    start_index: int = 100,
    end_index: int = 150,
    total_score: float = 0.75,
    direction: PatternDirection = PatternDirection.SHORT,
    order: int = 5,
    b: float = 50000.0,
    extra_data: dict | None = None,
    clear_extra: bool = False,
) -> Pattern:
    """构造测试用 Pattern（默认 BTC 价位、SHORT 头肩顶）。

    Args:
        extra_data: 合并到默认 extra_data 之上的额外字段。
        clear_extra: True 时清空默认 extra_data（用于测试回退逻辑）。
    """
    if clear_extra:
        ed: dict = dict(extra_data) if extra_data else {}
    else:
        ed = {"neckline_rate": 49500.0, "breakout_level": 49300.0}
        if extra_data:
            ed.update(extra_data)
    return Pattern(
        type=ptype,
        k=0.5,
        b=b,
        start_index=start_index,
        start_timestamp=float(start_index) * 3600.0,
        end_index=end_index,
        end_timestamp=float(end_index) * 3600.0,
        segments_count=3,
        volatility=0.12,
        sub_scores={"shape": 0.8, "volume": 0.7, "volatility": 0.6},
        total_score=total_score,
        extra_data=ed,
        direction=direction,
        order=order,
        has_tentative_points=False,
    )


def _make_signal(
    *,
    signal_id: str = "",
    index: int = 155,
    direction: SignalDirection = SignalDirection.SHORT,
    source: SignalSource = SignalSource.PATTERN_BREAKOUT,
    score: float = 72.0,
    pattern_type: str = "head_shoulder_top",
    entry_price: float = 49500.0,
) -> Signal:
    """构造测试用 Signal。"""
    return Signal(
        signal_id=signal_id,
        index=index,
        timestamp=float(index) * 3600.0,
        direction=direction,
        entry_price=entry_price,
        source=source,
        score=score,
        pattern_type=pattern_type,
        stop_loss_hint=51000.0,
        target_hint=46000.0,
    )


# ---------------------------------------------------------------------------
# Schema 初始化测试（Task 6）
# ---------------------------------------------------------------------------


class TestPatternStoreSchema:
    def test_store_creates_tables_on_init(self, tmp_path):
        """初始化时自动创建 patterns/signals/runs 表。"""
        db_path = tmp_path / "test.db"
        store = PatternStore(db_path)
        store.close()
        assert db_path.exists()

        conn = sqlite3.connect(db_path)
        tables = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        table_names = {t[0] for t in tables}
        assert "patterns" in table_names
        assert "signals" in table_names
        assert "runs" in table_names
        conn.close()

    def test_store_in_memory(self):
        """支持内存数据库（:memory:）便于测试。"""
        store = PatternStore(":memory:")
        store.close()

    def test_init_idempotent_reopen(self, tmp_path):
        """重新打开已有数据库不报错（IF NOT EXISTS 幂等）。"""
        db_path = tmp_path / "test.db"
        s1 = PatternStore(db_path)
        s1.store_pattern("BTCUSDT", "1d", 5, _make_pattern(), first_seen_index=155)
        s1.close()
        # 再次打开，schema 应已存在不报错，数据保留
        s2 = PatternStore(db_path)
        results = s2.query_patterns(symbol="BTCUSDT", timeframe="1d")
        assert len(results) == 1
        s2.close()

    def test_indexes_created(self, tmp_path):
        """索引应被创建（idx_patterns_query / idx_signals_query 等）。"""
        store = PatternStore(tmp_path / "test.db")
        indexes = store.connection.execute(
            "SELECT name FROM sqlite_master WHERE type='index'"
        ).fetchall()
        idx_names = {i[0] for i in indexes}
        assert "idx_patterns_query" in idx_names
        assert "idx_patterns_index_range" in idx_names
        assert "idx_patterns_first_seen" in idx_names
        assert "idx_signals_query" in idx_names
        assert "idx_signals_score" in idx_names
        store.close()

    def test_context_manager_closes_connection(self, tmp_path):
        """with 语法自动关闭连接。"""
        db_path = tmp_path / "test.db"
        with PatternStore(db_path) as store:
            store.store_pattern("BTCUSDT", "1d", 5, _make_pattern(), 155)
        # 上下文结束后连接应关闭，再次操作应报错（ProgrammingError 或 AttributeError）
        with pytest.raises((sqlite3.ProgrammingError, AttributeError)):
            store.query_patterns(symbol="BTCUSDT", timeframe="1d")

    def test_close_idempotent(self, tmp_path):
        """重复调用 close 安全（无异常）。"""
        store = PatternStore(tmp_path / "test.db")
        store.close()
        store.close()  # 不应抛异常


# ---------------------------------------------------------------------------
# 写入测试（Task 7）
# ---------------------------------------------------------------------------


class TestPatternStoreWrite:
    def test_store_pattern_basic(self, tmp_path):
        """store_pattern 写入后可查询。"""
        store = PatternStore(tmp_path / "test.db")
        store.store_pattern(
            symbol="BTCUSDT",
            timeframe="1d",
            order_level=5,
            pattern=_make_pattern(),
            first_seen_index=155,
        )
        results = store.query_patterns(symbol="BTCUSDT", timeframe="1d")
        assert len(results) == 1
        row = results[0]
        assert row["pattern_type"] == "head_shoulder_top"
        assert row["start_index"] == 100
        assert row["end_index"] == 150
        assert row["first_seen_index"] == 155
        assert row["total_score"] == pytest.approx(0.75)
        assert row["direction"] == "short"
        assert row["order_level"] == 5
        store.close()

    def test_store_pattern_extracts_entry_price(self, tmp_path):
        """entry_price 从 extra_data['neckline_rate'] 提取。"""
        store = PatternStore(tmp_path / "test.db")
        store.store_pattern("BTCUSDT", "1d", 5, _make_pattern(), 155)
        row = store.query_patterns(symbol="BTCUSDT", timeframe="1d")[0]
        assert row["entry_price"] == pytest.approx(49500.0)
        assert row["breakout_level"] == pytest.approx(49300.0)
        store.close()

    def test_store_pattern_fallback_to_b_when_no_neckline(self, tmp_path):
        """extra_data 无 neckline_rate/breakout_level 时 entry_price 回退到 pattern.b。"""
        store = PatternStore(tmp_path / "test.db")
        p = _make_pattern(clear_extra=True)  # 清空默认 extra_data
        store.store_pattern("BTCUSDT", "1d", 5, p, 155)
        row = store.query_patterns(symbol="BTCUSDT", timeframe="1d")[0]
        assert row["entry_price"] == pytest.approx(50000.0)
        assert row["breakout_level"] is None
        store.close()

    def test_store_pattern_serializes_sub_scores_and_extra_data(self, tmp_path):
        """sub_scores / extra_data 序列化为 JSON 文本。"""
        store = PatternStore(tmp_path / "test.db")
        store.store_pattern("BTCUSDT", "1d", 5, _make_pattern(), 155)
        row = store.query_patterns(symbol="BTCUSDT", timeframe="1d")[0]
        sub_scores = json.loads(row["sub_scores_json"])
        assert sub_scores == {"shape": 0.8, "volume": 0.7, "volatility": 0.6}
        extra_data = json.loads(row["extra_data_json"])
        assert "neckline_rate" in extra_data
        assert "breakout_level" in extra_data
        store.close()

    def test_store_pattern_dedup_same_unique_key(self, tmp_path):
        """同唯一键的重复插入被忽略（INSERT OR IGNORE）。"""
        store = PatternStore(tmp_path / "test.db")
        p = _make_pattern()
        store.store_pattern("BTCUSDT", "1d", 5, p, 155)
        store.store_pattern("BTCUSDT", "1d", 5, p, 155)  # 相同唯一键
        assert store.count_patterns("BTCUSDT", "1d") == 1
        store.close()

    def test_store_pattern_different_orders_not_dedup(self, tmp_path):
        """不同 order_level 的同形态各占一行（order 在唯一键中）。"""
        store = PatternStore(tmp_path / "test.db")
        p5 = _make_pattern(order=5)
        p9 = _make_pattern(order=9)
        store.store_pattern("BTCUSDT", "1d", 5, p5, 155)
        store.store_pattern("BTCUSDT", "1d", 9, p9, 159)
        assert store.count_patterns("BTCUSDT", "1d") == 2
        store.close()

    def test_store_signal_basic(self, tmp_path):
        """store_signal 写入后可查询。"""
        store = PatternStore(tmp_path / "test.db")
        sig = _make_signal()
        store.store_signal("BTCUSDT", "1d", sig)
        results = store.query_signals(symbol="BTCUSDT", timeframe="1d")
        assert len(results) == 1
        row = results[0]
        assert row["direction"] == "short"
        assert row["source"] == "pattern_breakout"
        assert row["score"] == pytest.approx(72.0)
        assert row["entry_price"] == pytest.approx(49500.0)
        store.close()

    def test_store_signal_dedup(self, tmp_path):
        """同 signal_id 重复插入被忽略。"""
        store = PatternStore(tmp_path / "test.db")
        sig = _make_signal(signal_id="abc123")
        store.store_signal("BTCUSDT", "1d", sig)
        store.store_signal("BTCUSDT", "1d", sig)
        assert store.count_signals("BTCUSDT", "1d") == 1
        store.close()

    def test_store_run_basic(self, tmp_path):
        """store_run 写入后可查询。"""
        store = PatternStore(tmp_path / "test.db")
        run_time = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)
        store.store_run(
            symbol="BTCUSDT",
            timeframe="1d",
            bar_count=3132,
            config_hash="abc123",
            pattern_count=42,
            signal_count=15,
            run_time=run_time,
        )
        runs = store.query_runs(symbol="BTCUSDT", timeframe="1d")
        assert len(runs) == 1
        assert runs[0]["bar_count"] == 3132
        assert runs[0]["pattern_count"] == 42
        assert runs[0]["config_hash"] == "abc123"
        store.close()


class TestStoreReplayResults:
    """store_replay_results 批量写入测试。"""

    def test_store_replay_results_writes_all_patterns(self, tmp_path):
        """批量写入 ReplayPattern 列表。"""
        from kline_analysis.analyzer.replay import ReplayPattern

        store = PatternStore(tmp_path / "test.db")
        results = [
            ReplayPattern(pattern=_make_pattern(end_index=150), first_seen_index=155),
            ReplayPattern(
                pattern=_make_pattern(end_index=200, total_score=0.85), first_seen_index=205
            ),
        ]
        n = store.store_replay_results(
            symbol="BTCUSDT",
            timeframe="1d",
            results=results,
            bar_count=500,
        )
        assert n == 2
        assert store.count_patterns("BTCUSDT", "1d") == 2
        # run 元数据应被写入
        runs = store.query_runs(symbol="BTCUSDT", timeframe="1d")
        assert len(runs) == 1
        assert runs[0]["pattern_count"] == 2
        assert runs[0]["bar_count"] == 500
        store.close()

    def test_store_replay_results_dedup_returns_actual_count(self, tmp_path):
        """P1-18: 重复形态时返回实际写入数（非 len(results)）。

        同一 (symbol, timeframe, order, type, start, end) 的形态唯一键冲突，
        INSERT OR IGNORE 跳过，返回值应反映真实写入条数。
        P1-4: runs.pattern_count 记录识别总数（len(results)），非写入数。
        """
        from kline_analysis.analyzer.replay import ReplayPattern

        store = PatternStore(tmp_path / "test.db")
        # 两条完全相同的形态（唯一键冲突）
        p = _make_pattern(end_index=150, total_score=0.75)
        results = [
            ReplayPattern(pattern=p, first_seen_index=155),
            ReplayPattern(pattern=p, first_seen_index=155),  # 重复
        ]
        n = store.store_replay_results(
            symbol="BTCUSDT",
            timeframe="1d",
            results=results,
            bar_count=300,
        )
        # 旧逻辑返回 len(results)=2（错误），新逻辑返回实际写入 1
        assert n == 1
        assert store.count_patterns("BTCUSDT", "1d") == 1
        # P1-4: pattern_count 应为识别总数（2），非写入数（1）
        runs = store.query_runs(symbol="BTCUSDT", timeframe="1d")
        assert runs[0]["pattern_count"] == 2
        store.close()

    def test_store_replay_results_atomic_rollback(self, tmp_path):
        """P1-17: 批量写入异常时回滚，保证原子性。

        构造一个会触发异常的 results 列表（第二条 pattern 为 None），
        验证第一条已写入的形态被回滚（count=0）。
        """
        from kline_analysis.analyzer.replay import ReplayPattern

        store = PatternStore(tmp_path / "test.db")
        valid = ReplayPattern(pattern=_make_pattern(end_index=150), first_seen_index=155)
        # 第二条故意用非法对象触发异常（None 缺少 .pattern 属性）
        bad = ReplayPattern(pattern=None, first_seen_index=160)  # type: ignore[arg-type]
        try:
            store.store_replay_results(
                symbol="BTCUSDT",
                timeframe="1d",
                results=[valid, bad],
            )
            assert False, "应抛出异常"
        except (AttributeError, TypeError):
            pass  # 预期异常
        # 事务回滚：第一条不应残留
        assert store.count_patterns("BTCUSDT", "1d") == 0
        store.close()


class TestStoreSignals:
    """store_signals 批量写入测试（事务原子性）。"""

    def test_store_signals_writes_all(self, tmp_path):
        """批量写入 Signal 列表，返回实际写入数。"""
        store = PatternStore(tmp_path / "test.db")
        sigs = [
            _make_signal(index=100, signal_id="sig1"),
            _make_signal(index=200, signal_id="sig2"),
        ]
        n = store.store_signals("BTCUSDT", "1d", sigs)
        assert n == 2
        assert store.count_signals("BTCUSDT", "1d") == 2
        store.close()

    def test_store_signals_dedup_returns_actual_count(self, tmp_path):
        """重复 signal_id 时 INSERT OR IGNORE 跳过，返回真实写入数。"""
        store = PatternStore(tmp_path / "test.db")
        sig = _make_signal(signal_id="dup1")
        n = store.store_signals("BTCUSDT", "1d", [sig, sig])
        assert n == 1
        assert store.count_signals("BTCUSDT", "1d") == 1
        store.close()

    def test_store_signals_atomic_rollback(self, tmp_path):
        """批量写入异常时回滚，保证原子性。"""
        store = PatternStore(tmp_path / "test.db")
        valid = _make_signal(index=100, signal_id="ok1")
        # 第二条故意用 None 触发异常
        try:
            store.store_signals("BTCUSDT", "1d", [valid, None])  # type: ignore[list-item]
            assert False, "应抛出异常"
        except (AttributeError, TypeError):
            pass
        # 事务回滚：第一条不应残留
        assert store.count_signals("BTCUSDT", "1d") == 0
        store.close()

    def test_store_signals_empty_list(self, tmp_path):
        """空列表返回 0，不触发写入。"""
        store = PatternStore(tmp_path / "test.db")
        n = store.store_signals("BTCUSDT", "1d", [])
        assert n == 0
        assert store.count_signals("BTCUSDT", "1d") == 0
        store.close()


# ---------------------------------------------------------------------------
# 查询测试（Task 7）
# ---------------------------------------------------------------------------


class TestPatternStoreQuery:
    @pytest.fixture
    def store_with_data(self, tmp_path):
        """预填多形态/信号的 store fixture。"""
        store = PatternStore(tmp_path / "test.db")
        # 不同类型、评分、index 范围的形态
        store.store_pattern(
            "BTCUSDT",
            "1d",
            5,
            _make_pattern(
                ptype="head_shoulder_top", start_index=100, end_index=150, total_score=0.75
            ),
            155,
        )
        store.store_pattern(
            "BTCUSDT",
            "1d",
            5,
            _make_pattern(ptype="double_top", start_index=200, end_index=250, total_score=0.85),
            255,
        )
        store.store_pattern(
            "BTCUSDT",
            "1d",
            5,
            _make_pattern(
                ptype="head_shoulder_top", start_index=300, end_index=350, total_score=0.60
            ),
            355,
        )
        store.store_pattern(
            "BTCUSDT",
            "1d",
            9,
            _make_pattern(
                ptype="double_top", start_index=400, end_index=450, total_score=0.90, order=9
            ),
            459,
        )
        # 不同 symbol 的形态（应不参与 BTCUSDT 查询）
        store.store_pattern(
            "ETHUSDT",
            "1d",
            5,
            _make_pattern(ptype="double_top", start_index=100, end_index=150, total_score=0.95),
            155,
        )
        return store

    def test_query_by_symbol_timeframe(self, store_with_data):
        """按 symbol+timeframe 查询返回全部 BTCUSDT 形态（4 个）。"""
        results = store_with_data.query_patterns(symbol="BTCUSDT", timeframe="1d")
        assert len(results) == 4
        # 默认按 total_score 降序
        scores = [r["total_score"] for r in results]
        assert scores == sorted(scores, reverse=True)

    def test_query_by_pattern_type(self, store_with_data):
        """按 pattern_type 过滤。"""
        results = store_with_data.query_patterns(
            symbol="BTCUSDT", timeframe="1d", pattern_type="double_top"
        )
        assert len(results) == 2
        for r in results:
            assert r["pattern_type"] == "double_top"

    def test_query_by_min_score(self, store_with_data):
        """按 min_score 过滤。"""
        results = store_with_data.query_patterns(symbol="BTCUSDT", timeframe="1d", min_score=0.80)
        assert len(results) == 2  # 0.85 + 0.90
        for r in results:
            assert r["total_score"] >= 0.80

    def test_query_by_index_range(self, store_with_data):
        """按 index 范围查询：start_index=100, end_index=180 应只命中第 1 个形态。"""
        results = store_with_data.query_patterns(
            symbol="BTCUSDT", timeframe="1d", start_index=100, end_index=180
        )
        assert len(results) == 1
        assert results[0]["start_index"] == 100
        assert results[0]["end_index"] == 150

    def test_query_by_order_level(self, store_with_data):
        """按 order_level 过滤。"""
        results = store_with_data.query_patterns(symbol="BTCUSDT", timeframe="1d", order_level=9)
        assert len(results) == 1
        assert results[0]["order_level"] == 9

    def test_query_with_limit(self, store_with_data):
        """limit 限制返回条数。"""
        results = store_with_data.query_patterns(symbol="BTCUSDT", timeframe="1d", limit=2)
        assert len(results) == 2

    def test_query_combined_filters(self, store_with_data):
        """组合过滤：pattern_type + min_score + order_level。"""
        results = store_with_data.query_patterns(
            symbol="BTCUSDT",
            timeframe="1d",
            pattern_type="double_top",
            min_score=0.88,
            order_level=9,
        )
        assert len(results) == 1
        assert results[0]["total_score"] == pytest.approx(0.90)

    def test_query_no_match_returns_empty(self, store_with_data):
        """无匹配返回空列表（不抛异常）。"""
        results = store_with_data.query_patterns(
            symbol="BTCUSDT", timeframe="1d", pattern_type="nonexistent"
        )
        assert results == []

    def test_query_excludes_other_symbols(self, store_with_data):
        """BTCUSDT 查询不包含 ETHUSDT 形态。"""
        results = store_with_data.query_patterns(symbol="BTCUSDT", timeframe="1d")
        for r in results:
            assert r["symbol"] == "BTCUSDT"

    def test_query_signals_by_direction(self, store_with_data):
        """信号按 direction 过滤。"""
        store_with_data.store_signal(
            "BTCUSDT", "1d", _make_signal(direction=SignalDirection.SHORT, score=70.0)
        )
        store_with_data.store_signal(
            "BTCUSDT",
            "1d",
            _make_signal(
                signal_id="long1",
                direction=SignalDirection.LONG,
                score=80.0,
                index=160,
                entry_price=50000.0,
            ),
        )
        longs = store_with_data.query_signals(symbol="BTCUSDT", timeframe="1d", direction="long")
        assert len(longs) == 1
        assert longs[0]["direction"] == "long"

    def test_query_signals_by_score_and_index(self, store_with_data):
        """信号按 min_score + index 范围过滤。"""
        store_with_data.store_signal("BTCUSDT", "1d", _make_signal(index=100, score=60.0))
        store_with_data.store_signal(
            "BTCUSDT",
            "1d",
            _make_signal(signal_id="s2", index=200, score=80.0, entry_price=50000.0),
        )
        results = store_with_data.query_signals(
            symbol="BTCUSDT", timeframe="1d", min_score=75.0, start_index=150
        )
        assert len(results) == 1
        assert results[0]["bar_index"] == 200


# ---------------------------------------------------------------------------
# 性能与一致性验收
# ---------------------------------------------------------------------------


class TestPatternStorePerformance:
    def test_query_under_10ms_with_1000_patterns(self, tmp_path):
        """1000 条形态下查询应在 10ms 内（验收标准 #2）。"""
        import time

        store = PatternStore(tmp_path / "test.db")
        # 批量插入 1000 条
        for i in range(1000):
            store.store_pattern(
                "BTCUSDT",
                "1d",
                5,
                _make_pattern(
                    ptype="double_top" if i % 2 == 0 else "head_shoulder_top",
                    start_index=i,
                    end_index=i + 50,
                    total_score=0.5 + (i % 50) * 0.01,
                ),
                first_seen_index=i + 55,
            )
        # 预热（首次查询可能含 lazy index 初始化）
        store.query_patterns(
            symbol="BTCUSDT", timeframe="1d", pattern_type="double_top", min_score=0.7
        )
        # 计时
        t0 = time.perf_counter()
        results = store.query_patterns(
            symbol="BTCUSDT", timeframe="1d", pattern_type="double_top", min_score=0.7
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000
        assert elapsed_ms < 10.0, f"查询耗时 {elapsed_ms:.2f}ms > 10ms"
        assert len(results) > 0
        store.close()


# ---------------------------------------------------------------------------
# A1+A2: Schema 补全字段 + 反序列化 round-trip 测试
# ---------------------------------------------------------------------------


class TestSchemaMigrationA1:
    """A1: 旧 DB 缺列时自动迁移补全。"""

    def test_old_db_migrates_new_columns(self, tmp_path):
        """旧 DB（缺 k/b/timestamps 等列）打开后自动 ALTER TABLE 补全。"""
        db_path = tmp_path / "old.db"
        # 模拟旧 schema：手动创建缺列的表
        conn = sqlite3.connect(db_path)
        conn.executescript("""
            CREATE TABLE patterns (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                order_level INTEGER NOT NULL,
                pattern_type TEXT NOT NULL,
                start_index INTEGER NOT NULL,
                end_index INTEGER NOT NULL,
                first_seen_index INTEGER NOT NULL,
                total_score REAL NOT NULL,
                direction TEXT NOT NULL,
                entry_price REAL,
                breakout_level REAL,
                sub_scores_json TEXT,
                extra_data_json TEXT,
                UNIQUE (symbol, timeframe, order_level, pattern_type, start_index, end_index)
            );
            CREATE TABLE signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                signal_id TEXT NOT NULL,
                bar_index INTEGER NOT NULL,
                timestamp REAL NOT NULL,
                direction TEXT NOT NULL,
                source TEXT NOT NULL,
                score REAL NOT NULL,
                pattern_type TEXT,
                entry_price REAL,
                stop_loss_hint REAL,
                target_hint REAL,
                UNIQUE (symbol, timeframe, signal_id)
            );
        """)
        conn.commit()
        conn.close()

        # 用 PatternStore 打开旧 DB，应自动迁移
        store = PatternStore(db_path)
        # 验证新列已添加
        pattern_cols = {
            r["name"] for r in store.connection.execute("PRAGMA table_info(patterns)").fetchall()
        }
        assert "k" in pattern_cols
        assert "b" in pattern_cols
        assert "start_timestamp" in pattern_cols
        assert "volatility" in pattern_cols
        assert "has_tentative_points" in pattern_cols

        signal_cols = {
            r["name"] for r in store.connection.execute("PRAGMA table_info(signals)").fetchall()
        }
        assert "first_seen_index" in signal_cols
        assert "first_seen_timestamp" in signal_cols
        assert "decision_timestamp" in signal_cols
        assert "data_available_until" in signal_cols

        # 迁移后应能正常写入新数据
        store.store_pattern("BTCUSDT", "1d", 5, _make_pattern(), 155)
        assert store.count_patterns("BTCUSDT", "1d") == 1
        store.close()

    def test_migration_idempotent(self, tmp_path):
        """多次打开同一 DB，迁移幂等（不重复 ALTER）。"""
        db_path = tmp_path / "test.db"
        s1 = PatternStore(db_path)
        s1.close()
        # 第二次打开不应报错（列已存在，ALTER 跳过）
        s2 = PatternStore(db_path)
        s2.store_pattern("BTCUSDT", "1d", 5, _make_pattern(), 155)
        s2.close()
        s3 = PatternStore(db_path)
        assert s3.count_patterns("BTCUSDT", "1d") == 1
        s3.close()


class TestRoundTripDeserializationA2:
    """A2: 写入后查询并反序列化，字段完整保持一致。"""

    def test_pattern_round_trip(self, tmp_path):
        """Pattern 写入 → 查询 → pattern_from_row 重建，字段一致。"""
        store = PatternStore(tmp_path / "test.db")
        original = _make_pattern(
            ptype="double_bottom",
            start_index=200,
            end_index=300,
            total_score=0.88,
            direction=PatternDirection.LONG,
            order=9,
            b=12345.6,
        )
        store.store_pattern("ETHUSDT", "4h", 9, original, first_seen_index=305)

        rows = store.query_patterns(symbol="ETHUSDT", timeframe="4h")
        assert len(rows) == 1
        restored = PatternStore.pattern_from_row(rows[0])

        assert restored.type == original.type
        assert restored.k == original.k
        assert restored.b == original.b
        assert restored.start_index == original.start_index
        assert restored.start_timestamp == original.start_timestamp
        assert restored.end_index == original.end_index
        assert restored.end_timestamp == original.end_timestamp
        assert restored.segments_count == original.segments_count
        assert restored.volatility == original.volatility
        assert restored.sub_scores == original.sub_scores
        assert restored.total_score == original.total_score
        assert restored.extra_data == original.extra_data
        assert restored.direction == original.direction
        assert restored.order == original.order
        assert restored.has_tentative_points == original.has_tentative_points
        store.close()

    def test_signal_round_trip_with_lookahead_fields(self, tmp_path):
        """Signal 写入（含 first_seen/decision/data_available）→ 查询 → 反序列化，字段一致。"""
        store = PatternStore(tmp_path / "test.db")
        original = Signal(
            signal_id="test_001",
            index=155,
            timestamp=558000.0,
            direction=SignalDirection.LONG,
            entry_price=49500.0,
            source=SignalSource.PATTERN_BREAKOUT,
            score=82.0,
            pattern_type="double_bottom",
            stop_loss_hint=48000.0,
            target_hint=52000.0,
            decision_timestamp=559000.0,
            data_available_until=560000.0,
            first_seen_index=158,
            first_seen_timestamp=559200.0,
        )
        store.store_signal("ETHUSDT", "4h", original)

        rows = store.query_signals(symbol="ETHUSDT", timeframe="4h")
        assert len(rows) == 1
        restored = PatternStore.signal_from_row(rows[0])

        assert restored.signal_id == original.signal_id
        assert restored.index == original.index
        assert restored.timestamp == original.timestamp
        assert restored.direction == original.direction
        assert restored.entry_price == original.entry_price
        assert restored.source == original.source
        assert restored.score == original.score
        assert restored.pattern_type == original.pattern_type
        assert restored.stop_loss_hint == original.stop_loss_hint
        assert restored.target_hint == original.target_hint
        assert restored.decision_timestamp == original.decision_timestamp
        assert restored.data_available_until == original.data_available_until
        assert restored.first_seen_index == original.first_seen_index
        assert restored.first_seen_timestamp == original.first_seen_timestamp
        store.close()
