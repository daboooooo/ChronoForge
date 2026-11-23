"""SQLite 持久化层：存储回放识别结果，支持按时间/类型/评分查询。

依据 docs/plans/2026-08-02-historical-pattern-precision.md Task 6/7（P1-SQLite）。

三层职责：
1. **Schema 管理**（Task 6）：``__init__`` 自动创建 ``patterns`` / ``signals`` /
   ``runs`` 三张表与索引；支持 ``:memory:`` 内存数据库便于测试。
2. **写入**（Task 7）：``store_pattern`` / ``store_signal`` / ``store_run`` 单条写入；
   ``store_replay_results`` 批量写入回放结果（形态 + run 元数据）。
3. **查询**（Task 7）：``query_patterns`` 支持
   ``symbol`` / ``timeframe`` / ``pattern_type`` / ``min_score`` /
   ``index_range`` / ``order_level`` / ``limit`` 组合过滤，按 ``total_score`` 降序。

设计要点：
- ``entry_price`` / ``breakout_level`` 从 ``Pattern.extra_data`` 提取为独立列，
  便于直接 SQL 查询；``extra_data`` 仍以 JSON 完整保存以保留扩展字段。
- ``sub_scores`` / ``extra_data`` 用 JSON 序列化（TEXT 列）。
- 单进程使用，SQLite 默认 deferred 事务模式（isolation_level=""）；
  写入操作显式 ``commit`` 以保证原子性，``store_replay_results`` 使用
  try/commit/except rollback 包裹批量写入。
- 查询返回 ``sqlite3.Row``（dict-like），由调用方按需转换。
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ..patterns.models import Pattern
    from ..signals.models import Signal
    from .replay import ReplayPattern


# ---------------------------------------------------------------------------
# Schema DDL（模块级常量，便于测试与迁移）
# ---------------------------------------------------------------------------

_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS patterns (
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
    -- A1: 补全 Pattern dataclass 完整字段，支持从 SQLite 重建 Pattern 对象
    k REAL NOT NULL DEFAULT 0.0,
    b REAL NOT NULL DEFAULT 0.0,
    start_timestamp REAL NOT NULL DEFAULT 0.0,
    end_timestamp REAL NOT NULL DEFAULT 0.0,
    segments_count INTEGER NOT NULL DEFAULT 0,
    volatility REAL NOT NULL DEFAULT 0.0,
    has_tentative_points INTEGER NOT NULL DEFAULT 0,
    -- 形态去重唯一键：同 symbol/timeframe/order/type/start/end 仅保留一条
    UNIQUE (symbol, timeframe, order_level, pattern_type, start_index, end_index)
);
CREATE INDEX IF NOT EXISTS idx_patterns_query
    ON patterns(symbol, timeframe, pattern_type, total_score DESC);
CREATE INDEX IF NOT EXISTS idx_patterns_index_range
    ON patterns(symbol, timeframe, start_index, end_index);
CREATE INDEX IF NOT EXISTS idx_patterns_first_seen
    ON patterns(symbol, timeframe, first_seen_index);

CREATE TABLE IF NOT EXISTS signals (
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
    -- A1: 补全 look-ahead 防护审计字段，支持从 SQLite 重建完整 Signal 对象
    first_seen_index INTEGER,
    first_seen_timestamp REAL,
    decision_timestamp REAL,
    data_available_until REAL,
    -- 信号去重唯一键：同 symbol/timeframe/signal_id 仅保留一条
    UNIQUE (symbol, timeframe, signal_id)
);
CREATE INDEX IF NOT EXISTS idx_signals_query
    ON signals(symbol, timeframe, bar_index);
CREATE INDEX IF NOT EXISTS idx_signals_score
    ON signals(symbol, timeframe, score DESC);

CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    bar_count INTEGER NOT NULL,
    run_time TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    pattern_count INTEGER NOT NULL,
    signal_count INTEGER NOT NULL,
    -- 同 symbol/timeframe/config_hash 的多次运行各占一行
    UNIQUE (symbol, timeframe, config_hash, run_time)
);
"""

# ---------------------------------------------------------------------------
# Schema 迁移（A1: 旧 DB 缺列时 ALTER TABLE ADD COLUMN 补全）
# SQLite 不支持 ADD COLUMN IF NOT EXISTS，用 PRAGMA table_info 检测后执行
# ---------------------------------------------------------------------------
_MIGRATIONS: list[tuple[str, str, str]] = [
    # (table, column_name, column_def)
    ("patterns", "k", "REAL NOT NULL DEFAULT 0.0"),
    ("patterns", "b", "REAL NOT NULL DEFAULT 0.0"),
    ("patterns", "start_timestamp", "REAL NOT NULL DEFAULT 0.0"),
    ("patterns", "end_timestamp", "REAL NOT NULL DEFAULT 0.0"),
    ("patterns", "segments_count", "INTEGER NOT NULL DEFAULT 0"),
    ("patterns", "volatility", "REAL NOT NULL DEFAULT 0.0"),
    ("patterns", "has_tentative_points", "INTEGER NOT NULL DEFAULT 0"),
    ("signals", "first_seen_index", "INTEGER"),
    ("signals", "first_seen_timestamp", "REAL"),
    ("signals", "decision_timestamp", "REAL"),
    ("signals", "data_available_until", "REAL"),
]


# ---------------------------------------------------------------------------
# PatternStore
# ---------------------------------------------------------------------------


class PatternStore:
    """SQLite 形态持久化层。

    Args:
        db_path: SQLite 数据库路径。``":memory:"`` 创建内存数据库（测试友好）。
            文件路径自动创建父目录。
    """

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    # ------------------------------------------------------------------
    # Schema 初始化（Task 6）
    # ------------------------------------------------------------------

    def _init_schema(self) -> None:
        """创建表与索引（IF NOT EXISTS 幂等）+ 执行迁移补全旧 DB 缺列。"""
        self._conn.executescript(_SCHEMA_DDL)
        self._apply_migrations()
        self._conn.commit()

    def _apply_migrations(self) -> None:
        """对旧 DB 执行 ALTER TABLE ADD COLUMN 补全缺失列。

        SQLite 不支持 ``ADD COLUMN IF NOT EXISTS``，用 ``PRAGMA table_info``
        检测已有列，仅对缺失列执行 ALTER。幂等：已有列不会重复添加。
        """
        for table, column, col_def in _MIGRATIONS:
            existing = {
                row["name"] for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if column not in existing:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {col_def}")

    @property
    def connection(self) -> sqlite3.Connection:
        """底层 SQLite 连接（高级用法/测试用例访问）。"""
        return self._conn

    def close(self) -> None:
        """关闭数据库连接。重复调用安全。"""
        if self._conn is not None:
            self._conn.close()
            self._conn = None  # type: ignore[assignment]

    def __enter__(self) -> PatternStore:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    # ------------------------------------------------------------------
    # 写入（Task 7）
    # ------------------------------------------------------------------

    def store_pattern(
        self,
        symbol: str,
        timeframe: str,
        order_level: int,
        pattern: Pattern,
        first_seen_index: int,
    ) -> None:
        """写入单条形态记录。

        Args:
            symbol: 标的符号（如 ``BTCUSDT``）。
            timeframe: K 线周期（如 ``1d``）。
            order_level: ZigZag 扫描窗口（5/9/13）。
            pattern: v3 ``Pattern`` 数据模型。
            first_seen_index: 形态首次可见的 K 线 index（由回放引擎给出）。

        Note:
            ``entry_price`` / ``breakout_level`` 从 ``pattern.extra_data`` 提取为
            独立列；``sub_scores`` / ``extra_data`` 以 JSON 文本保存。
            重复插入同唯一键时忽略（``INSERT OR IGNORE``）。
        """
        self._insert_pattern(symbol, timeframe, order_level, pattern, first_seen_index)
        self._conn.commit()

    def _insert_pattern(
        self,
        symbol: str,
        timeframe: str,
        order_level: int,
        pattern: Pattern,
        first_seen_index: int,
    ) -> int:
        """执行单条形态 INSERT OR IGNORE（不 commit），返回实际写入行数。

        供 ``store_pattern``（单条 + commit）与 ``store_replay_results``
        （批量 + 统一 commit）共用，避免事务边界混乱。

        A1: 写入 Pattern dataclass 全部字段，支持从 SQLite 重建完整 Pattern 对象。
        """
        entry_price = _extract_entry_price(pattern)
        breakout_level = pattern.extra_data.get("breakout_level")
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO patterns
                (symbol, timeframe, order_level, pattern_type,
                 start_index, end_index, first_seen_index, total_score,
                 direction, entry_price, breakout_level,
                 sub_scores_json, extra_data_json,
                 k, b, start_timestamp, end_timestamp,
                 segments_count, volatility, has_tentative_points)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                symbol,
                timeframe,
                order_level,
                pattern.type,
                pattern.start_index,
                pattern.end_index,
                first_seen_index,
                pattern.total_score,
                pattern.direction.value,
                entry_price,
                breakout_level,
                json.dumps(pattern.sub_scores, ensure_ascii=False, default=_json_default),
                json.dumps(pattern.extra_data, ensure_ascii=False, default=_json_default),
                pattern.k,
                pattern.b,
                pattern.start_timestamp,
                pattern.end_timestamp,
                pattern.segments_count,
                pattern.volatility,
                int(pattern.has_tentative_points),
            ),
        )
        return cur.rowcount

    def store_signal(
        self,
        symbol: str,
        timeframe: str,
        signal: Signal,
    ) -> None:
        """写入单条信号记录。

        Args:
            symbol: 标的符号。
            timeframe: K 线周期。
            signal: v3 ``Signal`` 数据模型。
        """
        self._insert_signal(symbol, timeframe, signal)
        self._conn.commit()

    def _insert_signal(
        self,
        symbol: str,
        timeframe: str,
        signal: Signal,
    ) -> int:
        """执行单条信号 INSERT OR IGNORE（不 commit），返回实际写入行数。

        供 ``store_signal``（单条 + commit）与 ``store_signals``
        （批量 + 统一 commit）共用，避免事务边界混乱。

        A1: 写入 look-ahead 防护审计字段，支持从 SQLite 重建完整 Signal 对象。
        """
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO signals
                (symbol, timeframe, signal_id, bar_index, timestamp,
                 direction, source, score, pattern_type,
                 entry_price, stop_loss_hint, target_hint,
                 first_seen_index, first_seen_timestamp,
                 decision_timestamp, data_available_until)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                symbol,
                timeframe,
                signal.signal_id,
                signal.index,
                signal.timestamp,
                signal.direction.value,
                signal.source.value,
                signal.score,
                signal.pattern_type or "",
                signal.entry_price,
                signal.stop_loss_hint,
                signal.target_hint,
                signal.first_seen_index,
                signal.first_seen_timestamp,
                signal.decision_timestamp,
                signal.data_available_until,
            ),
        )
        return cur.rowcount

    def store_signals(
        self,
        symbol: str,
        timeframe: str,
        signals: Sequence[Signal],
    ) -> int:
        """批量写入信号记录（原子事务）。

        与 ``store_replay_results`` 一致使用 try/commit/except rollback
        包裹批量写入，保证原子性。中途出错回滚全部写入，避免部分写入
        破坏数据一致性。

        Args:
            symbol: 标的符号。
            timeframe: K 线周期。
            signals: ``Signal`` 列表。

        Returns:
            实际写入的信号条数（``INSERT OR IGNORE`` 去重后）。
        """
        inserted = 0
        try:
            for sig in signals:
                inserted += self._insert_signal(symbol, timeframe, sig)
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        return inserted

    def store_run(
        self,
        symbol: str,
        timeframe: str,
        bar_count: int,
        config_hash: str,
        pattern_count: int,
        signal_count: int,
        run_time: datetime | None = None,
    ) -> None:
        """写入单条运行元数据记录。

        Args:
            symbol: 标的符号。
            timeframe: K 线周期。
            bar_count: 本次分析 K 线数。
            config_hash: 配置哈希（用于区分不同参数运行）。
            pattern_count: 本次识别形态数。
            signal_count: 本次生成信号数。
            run_time: 运行时间（默认当前 UTC）。
        """
        ts = (run_time or datetime.now(UTC)).isoformat()
        self._conn.execute(
            """
            INSERT OR IGNORE INTO runs
                (symbol, timeframe, bar_count, run_time, config_hash,
                 pattern_count, signal_count)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (symbol, timeframe, bar_count, ts, config_hash, pattern_count, signal_count),
        )
        self._conn.commit()

    def store_replay_results(
        self,
        symbol: str,
        timeframe: str,
        results: Sequence[ReplayPattern],
        bar_count: int | None = None,
        config_hash: str = "",
    ) -> int:
        """批量写入回放识别结果（形态 + run 元数据）。

        Args:
            symbol: 标的符号。
            timeframe: K 线周期。
            results: ``ReplayEngine.run`` 返回的 ``ReplayPattern`` 列表。
            bar_count: 本次 K 线数（用于 ``runs`` 表元数据，可选）。
            config_hash: 配置哈希（可选）。

        Returns:
            实际写入的形态条数（``INSERT OR IGNORE`` 去重后）。
            旧逻辑返回 ``len(results)``（传入总数），忽略了唯一键冲突被跳过
            的行，导致返回值偏高。新逻辑累计 ``cursor.rowcount`` 返回真实写入数。

        Note:
            P1-17: 使用显式事务边界（统一 commit + 异常 rollback），
            保证批量写入原子性。旧逻辑逐条调用 ``store_pattern``（每次 commit），
            中途出错会导致部分写入，破坏数据一致性。

            P1-4: ``runs.pattern_count`` 记录 ``len(results)``（本次识别总数），
            返回值 ``inserted`` 为实际写入数（去重后）。二者在首次运行时相等，
            重复运行时返回值 < 识别总数。
        """
        inserted = 0
        try:
            for r in results:
                inserted += self._insert_pattern(
                    symbol=symbol,
                    timeframe=timeframe,
                    order_level=r.pattern.order,
                    pattern=r.pattern,
                    first_seen_index=r.first_seen_index,
                )
            if bar_count is not None:
                ts = datetime.now(UTC).isoformat()
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO runs
                        (symbol, timeframe, bar_count, run_time, config_hash,
                         pattern_count, signal_count)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        symbol,
                        timeframe,
                        bar_count,
                        ts,
                        config_hash,
                        # P1-4: pattern_count 记录本次识别总数（非实际写入数），
                        # 元数据应反映"本次运行识别了多少形态"，而非存储副作用。
                        len(results),
                        0,
                    ),
                )
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        return inserted

    # ------------------------------------------------------------------
    # 查询（Task 7）
    # ------------------------------------------------------------------

    def query_patterns(
        self,
        *,
        symbol: str,
        timeframe: str,
        pattern_type: str | None = None,
        min_score: float | None = None,
        start_index: int | None = None,
        end_index: int | None = None,
        order_level: int | None = None,
        limit: int | None = None,
    ) -> list[sqlite3.Row]:
        """按组合条件查询形态。

        Args:
            symbol: 标的符号（必填）。
            timeframe: K 线周期（必填）。
            pattern_type: 形态类型过滤（如 ``"head_shoulder_top"``）。
            min_score: ``total_score`` 下限过滤（0.0-1.0）。
            start_index: 形态覆盖区间下限过滤（``end_index >= start_index``），
                即形态结束于该 index 之后的形态。
            end_index: 形态覆盖区间上限过滤（``start_index <= end_index``），
                即形态开始于该 index 之前的形态。
            order_level: ZigZag order 层级过滤（5/9/13）。
            limit: 返回条数上限。

        Returns:
            ``sqlite3.Row`` 列表，按 ``total_score`` 降序排列。
            每行字段对应 ``patterns`` 表列名（dict-like 访问）。
        """
        sql = "SELECT * FROM patterns WHERE symbol=? AND timeframe=?"
        params: list[Any] = [symbol, timeframe]
        if pattern_type is not None:
            sql += " AND pattern_type=?"
            params.append(pattern_type)
        if min_score is not None:
            sql += " AND total_score>=?"
            params.append(min_score)
        if start_index is not None:
            sql += " AND end_index>=?"
            params.append(start_index)
        if end_index is not None:
            sql += " AND start_index<=?"
            params.append(end_index)
        if order_level is not None:
            sql += " AND order_level=?"
            params.append(order_level)
        sql += " ORDER BY total_score DESC"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return self._conn.execute(sql, params).fetchall()

    def query_signals(
        self,
        *,
        symbol: str,
        timeframe: str,
        direction: str | None = None,
        min_score: float | None = None,
        pattern_type: str | None = None,
        start_index: int | None = None,
        end_index: int | None = None,
        limit: int | None = None,
    ) -> list[sqlite3.Row]:
        """按组合条件查询信号。

        Args:
            symbol: 标的符号（必填）。
            timeframe: K 线周期（必填）。
            direction: 方向过滤（``"long"`` / ``"short"`` / ``"neutral"``）。
            min_score: 评分下限过滤（0-100）。
            pattern_type: 关联形态类型过滤。
            start_index: 信号 index 下限（``index >= start_index``）。
            end_index: 信号 index 上限（``index <= end_index``）。
            limit: 返回条数上限。

        Returns:
            ``sqlite3.Row`` 列表，按 ``score`` 降序排列。
        """
        sql = "SELECT * FROM signals WHERE symbol=? AND timeframe=?"
        params: list[Any] = [symbol, timeframe]
        if direction is not None:
            sql += " AND direction=?"
            params.append(direction)
        if min_score is not None:
            sql += " AND score>=?"
            params.append(min_score)
        if pattern_type is not None:
            sql += " AND pattern_type=?"
            params.append(pattern_type)
        if start_index is not None:
            sql += " AND bar_index>=?"
            params.append(start_index)
        if end_index is not None:
            sql += " AND bar_index<=?"
            params.append(end_index)
        sql += " ORDER BY score DESC"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return self._conn.execute(sql, params).fetchall()

    def query_runs(
        self,
        *,
        symbol: str,
        timeframe: str,
        limit: int | None = None,
    ) -> list[sqlite3.Row]:
        """查询历史运行元数据。

        Args:
            symbol: 标的符号（必填）。
            timeframe: K 线周期（必填）。
            limit: 返回条数上限。

        Returns:
            ``sqlite3.Row`` 列表，按 ``run_time`` 降序排列（最新在前）。
        """
        sql = "SELECT * FROM runs WHERE symbol=? AND timeframe=? ORDER BY run_time DESC"
        params: list[Any] = [symbol, timeframe]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return self._conn.execute(sql, params).fetchall()

    def count_patterns(self, symbol: str, timeframe: str) -> int:
        """统计指定 symbol/timeframe 的形态总数（便于验证写入）。"""
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM patterns WHERE symbol=? AND timeframe=?",
            (symbol, timeframe),
        ).fetchone()
        return int(row["n"] if row else 0)

    def count_signals(self, symbol: str, timeframe: str) -> int:
        """统计指定 symbol/timeframe 的信号总数。"""
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM signals WHERE symbol=? AND timeframe=?",
            (symbol, timeframe),
        ).fetchone()
        return int(row["n"] if row else 0)

    # ------------------------------------------------------------------
    # 反序列化（A2: 支持 query 结果 → v3 dataclass 对象）
    # ------------------------------------------------------------------

    @staticmethod
    def pattern_from_row(row: sqlite3.Row) -> Pattern:
        """将 ``query_patterns`` 返回的 Row 重建为 ``Pattern`` 对象。

        A2: 补全字段后可完整重建 Pattern（含 k/b/timestamps/volatility 等）。
        缺失字段（旧 DB 迁移前的数据）用默认值兜底。

        Returns:
            ``Pattern`` 实例，字段与写入时一致。
        """
        from ..patterns.models import Pattern, PatternDirection

        return Pattern(
            type=row["pattern_type"],
            k=row["k"],
            b=row["b"],
            start_index=row["start_index"],
            start_timestamp=row["start_timestamp"],
            end_index=row["end_index"],
            end_timestamp=row["end_timestamp"],
            segments_count=row["segments_count"],
            volatility=row["volatility"],
            sub_scores=json.loads(row["sub_scores_json"] or "{}"),
            total_score=row["total_score"],
            extra_data=json.loads(row["extra_data_json"] or "{}"),
            direction=PatternDirection(row["direction"]),
            order=row["order_level"],
            has_tentative_points=bool(row["has_tentative_points"]),
        )

    @staticmethod
    def signal_from_row(row: sqlite3.Row) -> Signal:
        """将 ``query_signals`` 返回的 Row 重建为 ``Signal`` 对象。

        A2: 补全 look-ahead 审计字段后可完整重建 Signal。
        缺失字段（旧 DB 迁移前的数据）为 None，由 ``Signal.__post_init__`` 回退。

        Returns:
            ``Signal`` 实例，字段与写入时一致。
        """
        from ..signals.models import Signal, SignalDirection, SignalSource

        return Signal(
            signal_id=row["signal_id"],
            index=row["bar_index"],
            timestamp=row["timestamp"],
            direction=SignalDirection(row["direction"]),
            entry_price=row["entry_price"],
            source=SignalSource(row["source"]),
            score=row["score"],
            pattern_type=row["pattern_type"] or "",
            stop_loss_hint=row["stop_loss_hint"],
            target_hint=row["target_hint"],
            decision_timestamp=row["decision_timestamp"],
            data_available_until=row["data_available_until"],
            first_seen_index=row["first_seen_index"],
            first_seen_timestamp=row["first_seen_timestamp"],
        )


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------


def _extract_entry_price(pattern: Pattern) -> float | None:
    """从 Pattern 提取入场价，优先级与 SignalGenerator._extract_entry_price 一致。

    优先级：``extra_data['neckline_rate']`` > ``extra_data['breakout_level']``
    > ``pattern.b``（截距作为兜底）。

    Returns:
        入场价 float；若 ``pattern.b`` 为 NaN 则返回 None。
    """
    ed = pattern.extra_data
    if "neckline_rate" in ed:
        try:
            return float(ed["neckline_rate"])
        except (TypeError, ValueError):
            pass
    if "breakout_level" in ed:
        try:
            return float(ed["breakout_level"])
        except (TypeError, ValueError):
            pass
    try:
        b = float(pattern.b)
        if b != b:  # NaN check
            return None
        return b
    except (TypeError, ValueError):
        return None


def _json_default(obj: Any) -> str:
    """JSON 序列化兜底：datetime → ISO 字符串，其它 → repr。"""
    if isinstance(obj, datetime):
        return obj.isoformat()
    return repr(obj)
