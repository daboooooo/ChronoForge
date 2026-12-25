"""DuckDBQueryService — 研究查询服务（D07 §1，QUERY-001）。

query() 六规则（按序执行，生成单条 SQL）：
1. dataset_id → registry 查 canonical_type → 视图名（type 小写）
2. 时间列选择：D02 §4 时间字段矩阵（storage.base.partition_time_field）；
   无独立时间业务字段的参考类型（ENTITY/INSTRUMENT，审计 M-5）回退 ingest_timestamp
3. as-of 语义：revision_supported=true → 切换 {type}_asof 点时视图 + SET VARIABLE "asof"
   （asof 缺省=now()）；false → 直接放行（现 27 类型中无 revision 外的 release_time 载体）
4. filters/columns 白名单校验：列名来自视图 introspection（防注入），
   值全部参数化（? 占位符）
5. columns 投影；恒附加 dataset_version/schema_version 元信息到 QueryResult
6. 默认排序：主时间列升序 + natural key 次列稳定排序；不可配置关闭（确定性/可复现）
7. 行数上限（READY-003/SR-10）：恒附加 LIMIT ?（缺省 Settings 的
   DEFAULT_QUERY_MAX_ROWS，可构造注入 max_rows）；用户显式 limit 可调低不可调高
   （min(limit, max_rows)）；LIMIT effective+1 取数探测截断，超限截断返回并以
   QueryResult.truncated 元信息标注（决策 A：截断 + 元信息，不抛错）

只读契约：本服务持有的 DuckDB 连接由调用方以 read_only 模式打开（架构 02 规则 4
的执行点），服务自身不产生任何写路径。

dataset_version 语义（D07 §1）：该 dataset 最近一次 SUCCESS run 的
code_version+schema_version 复合（"{code}+{schema}" 格式，无 SUCCESS run 时为 ""）。
语义经 run_log 查询实现（D07 §1 提及的 dataset_registry.current_version 扩展列
对应迁移 0003 未派发；run_log 为同一事实源，无需 schema 变更）。
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import structlog

from chronoforge.config.settings import DEFAULT_QUERY_MAX_ROWS
from chronoforge.models.enums import CanonicalType
from chronoforge.models.identity import encode_entity_dir
from chronoforge.storage.base import natural_key, partition_time_field
from chronoforge.storage.views import _PARTITION_TIME_FIELD_MAP

# 审计 M-5：ENTITY/INSTRUMENT 无独立时间业务字段，时间列回退（canonical 层
# 同以此字段做分区 fallback）
_NO_TIME_FIELD_FALLBACK = "ingest_timestamp"

_QUERY_LOGGER = structlog.get_logger()


@dataclass(frozen=True)
class QueryResult:
    """查询结果（D07 §1，元信息恒附加；truncated 为 READY-003/SR-10 扩展）。"""

    frame: pl.DataFrame  # polars（批量语义）；.to_pandas() 惰性供研究
    dataset_id: str
    dataset_version: str
    schema_version: str
    row_count: int
    elapsed_ms: int
    truncated: bool = False  # True = 结果被 LIMIT 截断，可能存在更多行


@dataclass(frozen=True)
class DatasetEntry:
    """dataset_registry 行的只读投影（查询所需最小字段集）。"""

    dataset_id: str
    canonical_type: CanonicalType
    revision_supported: bool


@dataclass(frozen=True)
class DatasetVersionInfo:
    """最近一次 SUCCESS run 的版本信息（dataset_version 的事实源）。"""

    code_version: str
    schema_version: str


class DatasetRegistry:
    """dataset_registry 表的只读查询接口（D07 §1 构造参数 `registry`）。

    连接来自 MetaStore.connection（SQLite，只读使用；与 pipeline/runner.py
    查询 dataset_registry 同一模式）。完整注册表服务按 D01 §2 规划于
    registry/service.py（未派发），QUERY-001 依赖读侧最小接口。
    """

    def __init__(self, connection: sqlite3.Connection) -> None:
        """Args:
            connection: SQLite 连接（MetaStore.connection，meta 已 migrate）。
        """
        self._conn = connection

    def get(self, dataset_id: str) -> DatasetEntry | None:
        """按 dataset_id 查询数据集登记项；不存在返回 None。"""
        row = self._conn.execute(
            "SELECT dataset_id, canonical_type, revision_supported "
            "FROM dataset_registry WHERE dataset_id = ?",
            (dataset_id,),
        ).fetchone()
        if row is None:
            return None
        return DatasetEntry(
            dataset_id=str(row[0]),
            canonical_type=CanonicalType(str(row[1])),
            revision_supported=bool(row[2]),
        )

    def version_info(self, dataset_id: str) -> DatasetVersionInfo | None:
        """最近一次 SUCCESS run 的版本信息；无 SUCCESS run 返回 None。"""
        row = self._conn.execute(
            "SELECT code_version, schema_version FROM run_log "
            "WHERE dataset_id = ? AND status = 'SUCCESS' "
            "ORDER BY started_at DESC LIMIT 1",
            (dataset_id,),
        ).fetchone()
        if row is None:
            return None
        return DatasetVersionInfo(
            code_version=str(row[0]), schema_version=str(row[1])
        )


def _naive_utc(dt: datetime) -> datetime:
    """规范化为 naive-UTC（canonical 层 timestamp[us] 存储约定，D03 §3）。"""
    if dt.tzinfo is not None:
        return dt.astimezone(UTC).replace(tzinfo=None)
    return dt


class DuckDBQueryService:
    """DuckDB 只读查询服务（研究者与 AI Agent 的唯一数据出口，D07 §1）。"""

    def __init__(
        self,
        con: duckdb.DuckDBPyConnection,
        registry: DatasetRegistry,
        max_rows: int = DEFAULT_QUERY_MAX_ROWS,
        data_dir: str | None = None,
    ) -> None:
        """
        Args:
            con: read_only DuckDB 连接（视图经 STORAGE-004 register_views 预注册）。
            registry: DatasetRegistry 实例（dataset_registry 表只读查询接口）。
            max_rows: 查询行数上限（READY-003/SR-10）；缺省取 Settings 的
                DEFAULT_QUERY_MAX_ROWS。组合根（wiring）未注入时即用缺省。
            data_dir: canonical 数据根目录（性能 100x L2）；提供且查询按
                entity 等值过滤时改走 entity 分区直读（read_parquet 文件清单
                替代全量视图 glob），避免每查询重付秒级绑定开销。None = 纯
                视图路径（向后兼容测试与未注入场景）。
        """
        if max_rows < 1:
            raise ValueError(f"max_rows must be >= 1, got {max_rows}")
        self.con = con
        self.registry = registry
        self._max_rows = max_rows
        self._data_dir = Path(data_dir) if data_dir else None
        # 视图列缓存：DESCRIBE 会重新绑定 read_parquet 全量 glob（NUMBER 视图
        # 约 3 万文件、单次约 2s）；列集合在只读连接生命周期内不变，缓存安全。
        self._view_columns: dict[str, set[str]] = {}
        # 分区直读文件清单缓存（L2）：键 (canonical_type, entity)，值
        # (canonical/{TYPE} 目录 mtime, 文件清单)。失效键 = 类型目录
        # mtime——新 entity 子目录创建或类型目录内新增文件都会使其前移。
        self._entity_files: dict[
            tuple[str, str], tuple[float, list[Path]]
        ] = {}

    def query(
        self,
        dataset_id: str,
        columns: list[str] | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        asof: datetime | None = None,
        filters: Mapping[str, Any] | None = None,
        limit: int | None = None,
    ) -> QueryResult:
        """查询入口（D07 §1 六规则 + READY-003 行数上限规则）。

        Args:
            dataset_id: 数据集 ID（dataset_registry 主键）。
            columns: 投影列（白名单校验）；None = 全列。
            start: 主时间列下界（含）；naive 视为 UTC。
            end: 主时间列上界（不含）。
            asof: 点时语义时刻；缺省 now()。仅 revision_supported 类型生效。
            filters: 相等过滤（列名白名单校验，值参数化）。
            limit: 用户显式行数上限；可调低不可调高（有效上限 =
                min(limit, max_rows)），超出 max_rows 不报错按上限截断。

        Returns:
            QueryResult（frame + 恒附加的元信息；truncated=True 表示结果被
            LIMIT 截断、可能存在更多行）。

        Raises:
            ValueError: dataset_id 不存在；columns/filters 含视图外列名；
                limit 非正整数。
        """
        start_ts = time.monotonic()

        # 规则 7（READY-003）：行数上限——limit 参数校验 + 有效上限
        if limit is not None and limit < 1:
            raise ValueError(f"limit must be a positive integer, got {limit}")
        effective_limit = (
            self._max_rows if limit is None else min(limit, self._max_rows)
        )

        # 规则 1：dataset_id → canonical_type → 视图名
        entry = self.registry.get(dataset_id)
        if entry is None:
            raise ValueError(f"Dataset not found: {dataset_id}")
        view_name = entry.canonical_type.value.lower()

        # 规则 2：时间列选择（D02 §4 矩阵）
        time_col = self._resolve_time_column(entry.canonical_type)

        # 规则 3：as-of 语义（revision_supported → 点时视图，缺省 now()）
        asof_value: datetime | None = None
        if entry.revision_supported:
            view_name = f"{view_name}_asof"
            asof_value = (
                _naive_utc(asof) if asof is not None
                else datetime.now(UTC).replace(tzinfo=None)
            )
            # datetime.isoformat() 仅含 [0-9T:.-]，无注入面（与 STORAGE-004 测试同模式）
            self.con.execute(f'SET VARIABLE "asof" = \'{asof_value.isoformat()}\'')

        # L2 entity 分区直读探测：filters 含 entity 等值且 data_dir 注入。
        # 直读与视图读的是同一批 parquet（entity= 目录过滤等价于 WHERE
        # entity= 谓词），列集合恒同（schema + hive 列 entity/year）。
        entity_value = filters.get("entity") if filters else None
        direct_files = self._entity_partition_files(
            entry.canonical_type, entity_value
        )

        # 规则 4：列白名单（列名来自 introspection）
        view_columns = self._get_view_columns(view_name)
        if view_columns is None and direct_files is None:
            # 视图未注册（数据未写入，STORAGE-004 惰性语义）→ 空结果。
            # 审计 C-A1：绑定失败已在 register_views 处抛错；此处缺视图
            # 仅应为"该类型尚无数据"，仍记录告警以便排查。
            _QUERY_LOGGER.warning(
                "research.query_view_missing",
                dataset_id=dataset_id,
                view_name=view_name,
            )
            return self._empty_result(entry, start_ts)
        if view_columns is not None:
            # 直读路径白名单复用视图列集（同一批 parquet，列集合相同）；
            # 视图缺失且直读有文件时无法 introspect，跳过校验（列名仍经
            # 白名单+引号包裹才进入 SQL，注入面不变）。
            if columns:
                unknown = [c for c in columns if c not in view_columns]
                if unknown:
                    raise ValueError(f"Unknown column(s): {unknown}")
            if filters:
                for col in filters:
                    if col not in view_columns:
                        raise ValueError(f"Unknown column: {col}")

        # 规则 5+6：投影/过滤（值参数化）+ 默认稳定排序
        # 规则 7：LIMIT 取 effective+1 以探测截断（恰好等于上限时 truncated=False）
        if direct_files is not None:
            if not direct_files:
                # 该 entity 无分区目录 ≡ 视图空结果
                frame = pl.DataFrame()
            else:
                frame = self._read_entity_partitions(
                    canonical_type=entry.canonical_type,
                    files=direct_files,
                    valid_columns=view_columns or set(),
                    projection=columns,
                    time_col=time_col,
                    start=start,
                    end=end,
                    asof_value=asof_value,
                    asof=entry.revision_supported,
                    entity_col="entity",
                    entity_values=[entity_value],
                    extra_filters={
                        k: v for k, v in (filters or {}).items()
                        if k != "entity"
                    },
                    row_limit=effective_limit + 1,
                )
        else:
            sql, params = self._build_sql(
                view_name=view_name,
                time_col=time_col,
                canonical_type=entry.canonical_type,
                view_columns=view_columns or set(),
                columns=columns,
                start=start,
                end=end,
                filters=filters,
                row_limit=effective_limit + 1,
            )
            frame = self.con.execute(sql, params).pl()
        truncated = frame.height > effective_limit
        if truncated:
            frame = frame.head(effective_limit)

        elapsed_ms = int((time.monotonic() - start_ts) * 1000)
        dataset_version, schema_version = self._version_pair(entry.dataset_id)
        return QueryResult(
            frame=frame,
            dataset_id=entry.dataset_id,
            dataset_version=dataset_version,
            schema_version=schema_version,
            row_count=frame.height,
            elapsed_ms=elapsed_ms,
            truncated=truncated,
        )

    def query_batch(
        self,
        requests: Sequence[tuple[str, Any]],
        columns: list[str] | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        asof: datetime | None = None,
        entity_column: str = "entity",
    ) -> dict[str, QueryResult]:
        """一次 SQL 拉取同一 canonical 视图下多个 dataset（entity 等值过滤）。

        动机：日报需要对同一视图发起数十次单 entity 查询，每次视图绑定
        （read_parquet 全量 glob）都有秒级固定开销；合并为一条
        ``entity IN (...)`` 查询后总耗时从 O(N×绑定) 降为 O(绑定)。

        Args:
            requests: (dataset_id, entity 值) 序列；entity 值必须两两不同。
            columns: 投影列（白名单校验）；None = 全列。
            start/end: 主时间列范围（对整批生效）。
            asof: 点时语义（仅 revision_supported 类型）。
            entity_column: entity 过滤列（缺省 "entity"）。

        Returns:
            dataset_id → QueryResult（frame 为整批结果按 entity 切分的子集）。

        Raises:
            ValueError: dataset 不存在、跨视图混批、entity 重复、列不在白名单，
                或整批结果超过 max_rows（批量截断会静默丢实体，故显式报错）。
        """
        if not requests:
            return {}
        start_ts = time.monotonic()

        entries: list[DatasetEntry] = []
        view_name = ""
        for dataset_id, _entity in requests:
            entry = self.registry.get(dataset_id)
            if entry is None:
                raise ValueError(f"Dataset not found: {dataset_id}")
            name = entry.canonical_type.value.lower()
            if entry.revision_supported:
                name = f"{name}_asof"
            if view_name and name != view_name:
                raise ValueError(
                    f"query_batch 只支持同一视图：{view_name} vs {name}"
                )
            view_name = name
            entries.append(entry)

        entity_by_dataset: dict[str, Any] = {}
        seen: dict[Any, str] = {}
        for (dataset_id, entity), _entry in zip(requests, entries, strict=True):
            if entity is None:
                raise ValueError(f"entity 不能为空: {dataset_id}")
            if entity in seen:
                raise ValueError(
                    f"entity 重复（{entity!r}）：{seen[entity]} 与 {dataset_id}"
                )
            seen[entity] = dataset_id
            entity_by_dataset[dataset_id] = entity

        entry0 = entries[0]
        time_col = self._resolve_time_column(entry0.canonical_type)
        asof_value: datetime | None = None
        if entry0.revision_supported:
            asof_value = (
                _naive_utc(asof) if asof is not None
                else datetime.now(UTC).replace(tzinfo=None)
            )
            self.con.execute(f'SET VARIABLE "asof" = \'{asof_value.isoformat()}\'')

        view_columns = self._get_view_columns(view_name)

        def _elapsed_ms() -> int:
            return int((time.monotonic() - start_ts) * 1000)

        if view_columns is None:
            empty: dict[str, QueryResult] = {}
            for dataset_id in entity_by_dataset:
                dataset_version, schema_version = self._version_pair(dataset_id)
                empty[dataset_id] = QueryResult(
                    frame=pl.DataFrame(),
                    dataset_id=dataset_id,
                    dataset_version=dataset_version,
                    schema_version=schema_version,
                    row_count=0,
                    elapsed_ms=_elapsed_ms(),
                )
            return empty
        if entity_column not in view_columns:
            raise ValueError(f"Unknown column: {entity_column}")
        if columns:
            unknown = [c for c in columns if c not in view_columns]
            if unknown:
                raise ValueError(f"Unknown column(s): {unknown}")

        entity_values = list(entity_by_dataset.values())

        # L2 entity 分区直读：entity_column == "entity" 且批内全部分区命中
        # 文件清单（任一 entity 不满足 → 整批回退视图路径，保持单条 SQL）。
        direct_files: list[Path] | None = None
        if entity_column == "entity":
            merged: dict[str, Path] = {}
            eligible = True
            for entity in entity_values:
                files = self._entity_partition_files(
                    entry0.canonical_type, entity
                )
                if files is None:
                    eligible = False
                    break
                for f in files:
                    merged[str(f)] = f
            if eligible:
                direct_files = list(merged.values())

        if direct_files:
            direct_projection = list(columns) if columns else None
            if (
                direct_projection
                and entity_column not in direct_projection
            ):
                direct_projection.append(entity_column)
            frame = self._read_entity_partitions(
                canonical_type=entry0.canonical_type,
                files=direct_files,
                valid_columns=view_columns,
                projection=direct_projection,
                time_col=time_col,
                start=start,
                end=end,
                asof_value=asof_value,
                asof=entry0.revision_supported,
                entity_col=entity_column,
                entity_values=entity_values,
                extra_filters=None,
                row_limit=self._max_rows + 1,
            )
        else:
            projection = (
                ", ".join(f'"{c}"' for c in columns) if columns else "*"
            )
            if columns and entity_column not in columns:
                projection += f', "{entity_column}"'
            placeholders = ", ".join("?" for _ in entity_values)
            sql = (
                f'SELECT {projection} FROM "{view_name}" '
                f'WHERE "{entity_column}" IN ({placeholders})'
            )
            params: list[Any] = list(entity_values)
            if start is not None:
                sql += f' AND "{time_col}" >= ?'
                params.append(_naive_utc(start))
            if end is not None:
                sql += f' AND "{time_col}" < ?'
                params.append(_naive_utc(end))
            order_cols = [time_col]
            order_cols += [
                c for c in natural_key(entry0.canonical_type)
                if c != time_col and c in view_columns
            ]
            sql += " ORDER BY " + ", ".join(f'"{c}" ASC' for c in order_cols)
            sql += " LIMIT ?"
            params.append(self._max_rows + 1)

            frame = self.con.execute(sql, params).pl()
        if frame.height > self._max_rows:
            raise ValueError(
                f"query_batch 结果超过 max_rows={self._max_rows}；"
                "请缩小 start 范围或分批查询（批量截断会静默丢实体）"
            )

        elapsed_ms = _elapsed_ms()
        out: dict[str, QueryResult] = {}
        for dataset_id, entity in entity_by_dataset.items():
            sub = frame.filter(pl.col(entity_column) == entity)
            dataset_version, schema_version = self._version_pair(dataset_id)
            out[dataset_id] = QueryResult(
                frame=sub,
                dataset_id=dataset_id,
                dataset_version=dataset_version,
                schema_version=schema_version,
                row_count=sub.height,
                elapsed_ms=elapsed_ms,
            )
        return out

    # ── L2：entity 分区直读（13-performance-100x §L2） ───────────────

    def _entity_partition_files(
        self, canonical_type: CanonicalType, entity: Any
    ) -> list[Path] | None:
        """entity 分区目录下的 parquet 文件清单（进程内缓存，mtime 失效）。

        Returns:
            文件清单（空列表 = 该 entity 无分区目录，等价视图空结果）；
            None = 不适用直读（data_dir 未注入 / entity 非字符串 /
            canonical 类型目录不存在），调用方回退视图路径。
        """
        if self._data_dir is None or not isinstance(entity, str):
            return None
        type_dir = self._data_dir / "canonical" / canonical_type.value
        try:
            type_mtime = type_dir.stat().st_mtime
        except OSError:
            return None
        key = (canonical_type.value, entity)
        cached = self._entity_files.get(key)
        if cached is not None and cached[0] == type_mtime:
            return cached[1]
        entity_dir = type_dir / f"entity={encode_entity_dir(entity)}"
        if entity_dir.is_dir():
            files = sorted(entity_dir.glob("**/*.parquet"))
        else:
            files = []
        self._entity_files[key] = (type_mtime, files)
        return files

    def _read_entity_partitions(
        self,
        *,
        canonical_type: CanonicalType,
        files: list[Path],
        valid_columns: set[str],
        projection: list[str] | None,
        time_col: str,
        start: datetime | None,
        end: datetime | None,
        asof_value: datetime | None,
        asof: bool,
        entity_col: str,
        entity_values: list[Any],
        extra_filters: Mapping[str, Any] | None,
        row_limit: int,
    ) -> pl.DataFrame:
        """entity 分区直读 SQL（与 _build_sql / _asof_view_sql 语义对齐）。

        - revision 类型复刻 as-of 视图模式（row_number PARTITION BY
          _PARTITION_TIME_FIELD_MAP + release_time <= asof + rn=1）；
        - 列名经白名单+引号包裹，值（含文件清单）全部 ? 参数化；
        - 排序 = 主时间列升序 + natural key 次列（与视图路径一致）。
        """
        if projection:
            projection_sql = ", ".join(f'"{c}"' for c in projection)
        else:
            # as-of 全列时排除窗口辅助列（对齐 _asof_view_sql 的 EXCLUDE (rn)）
            projection_sql = "* EXCLUDE (rn)" if asof else "*"
        entity_clause = (
            f'"{entity_col}" IN ({", ".join("?" for _ in entity_values)})'
        )
        params: list[Any] = [[str(f) for f in files]]
        where: list[str] = []
        if asof:
            partition_cols = _PARTITION_TIME_FIELD_MAP.get(
                canonical_type, "source_id"
            )
            # entity 过滤置于窗口子查询**内层**（与 release_time 同列）：
            # DuckDB 缺陷——外层 entity 过滤经窗口子查询下推 hive 分区时
            # 会错误剪枝（文件清单中第 2+ 个文件被丢弃，最小例已隔离复现）；
            # 内层放置剪枝语义不变（entity 非分区列，行不跨 entity 重排 rn）。
            sql = (
                "SELECT " + projection_sql + " FROM ("
                "  SELECT *, row_number() OVER ("
                f"    PARTITION BY {partition_cols} "
                "    ORDER BY revision_time DESC"
                "  ) AS rn"
                "  FROM read_parquet(?, hive_partitioning=1)"
                f"  WHERE release_time <= ? AND {entity_clause}"
                ") "
            )
            params.append(asof_value)
            params.extend(entity_values)
            where.append("rn = 1")
        else:
            sql = (
                f"SELECT {projection_sql} "
                "FROM read_parquet(?, hive_partitioning=1)"
            )
            where.append(entity_clause)
            params.extend(entity_values)
        if extra_filters:
            for col, value in extra_filters.items():
                where.append(f'"{col}" = ?')
                params.append(value)
        if start is not None:
            where.append(f'"{time_col}" >= ?')
            params.append(_naive_utc(start))
        if end is not None:
            where.append(f'"{time_col}" < ?')
            params.append(_naive_utc(end))
        sql += " WHERE " + " AND ".join(where)

        order_cols = [time_col]
        order_cols += [
            c for c in natural_key(canonical_type)
            if c != time_col and c in valid_columns
        ]
        sql += " ORDER BY " + ", ".join(f'"{c}" ASC' for c in order_cols)
        sql += " LIMIT ?"
        params.append(row_limit)
        return self.con.execute(sql, params).pl()

    # ── 规则 2：时间列选择 ────────────────────────────────────────────

    def _resolve_time_column(self, canonical_type: CanonicalType) -> str:
        """主时间列（D02 §4 矩阵；无独立时间字段的参考类型回退 ingest_timestamp）。"""
        field = partition_time_field(canonical_type)
        if field is None:
            return _NO_TIME_FIELD_FALLBACK
        return field

    # ── 规则 4：视图列白名单 ──────────────────────────────────────────

    def _get_view_columns(self, view_name: str) -> set[str] | None:
        """视图列 introspection；视图未注册返回 None。

        列名来自 DuckDB catalog（非用户输入），这是防注入的第一道防线：
        白名单之外的任何列名在规则 4 即被 ValueError 拒绝。

        走 `duckdb_columns()` 目录表而非 `DESCRIBE`：后者每次都会重新绑定
        read_parquet 全量 glob（NUMBER 视图约 3 万文件、单次约 2s），
        目录查询约 6ms；成功结果按视图名缓存（只读连接内列集合不变）。
        """
        cached = self._view_columns.get(view_name)
        if cached is not None:
            return cached
        try:
            rows = self.con.execute(
                "SELECT column_name FROM duckdb_columns() "
                "WHERE table_name = ? AND schema_name = 'main' "
                "AND database_name = current_database()",
                [view_name],
            ).fetchall()
        except duckdb.Error:
            return None
        if not rows:
            return None
        columns = {str(r[0]) for r in rows}
        self._view_columns[view_name] = columns
        return columns

    # ── 规则 5+6：SQL 构建（单条） ────────────────────────────────────

    def _build_sql(
        self,
        *,
        view_name: str,
        time_col: str,
        canonical_type: CanonicalType,
        view_columns: set[str],
        columns: list[str] | None,
        start: datetime | None,
        end: datetime | None,
        filters: Mapping[str, Any] | None,
        row_limit: int,
    ) -> tuple[str, list[Any]]:
        """构建单条 SQL；列名经白名单+引号包裹，值全部 ? 参数化（含 LIMIT）。"""
        projection = ", ".join(f'"{c}"' for c in columns) if columns else "*"
        sql = f'SELECT {projection} FROM "{view_name}"'

        params: list[Any] = []
        clauses: list[str] = []
        if start is not None:
            clauses.append(f'"{time_col}" >= ?')
            params.append(_naive_utc(start))
        if end is not None:
            clauses.append(f'"{time_col}" < ?')
            params.append(_naive_utc(end))
        if filters:
            for col, value in filters.items():
                clauses.append(f'"{col}" = ?')
                params.append(value)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)

        # 规则 6：主时间列升序 + natural key 次列稳定排序（不可关闭）。
        # nk 列不在视图列集中时跳过（schema 缺列防御，正常 canonical 数据恒有）
        order_cols = [time_col]
        order_cols += [
            c for c in natural_key(canonical_type)
            if c != time_col and c in view_columns
        ]
        sql += " ORDER BY " + ", ".join(f'"{c}" ASC' for c in order_cols)
        # 规则 7：LIMIT 参数化（DuckDB 支持 LIMIT ?）；TOP-K 排序内存随上限有界
        sql += " LIMIT ?"
        params.append(row_limit)
        return sql, params

    # ── 规则 5：恒附加元信息 ──────────────────────────────────────────

    def _version_pair(self, dataset_id: str) -> tuple[str, str]:
        """一次查 run_log 得到 (dataset_version, schema_version)（原两次重复查询）。"""
        info = self.registry.version_info(dataset_id)
        if info is None:
            return "", "1.0"
        return (
            f"{info.code_version}+{info.schema_version}",
            info.schema_version or "1.0",
        )

    def _get_dataset_version(self, dataset_id: str) -> str:
        """最近一次 SUCCESS run 的 code_version+schema_version 复合（D07 §1）。"""
        return self._version_pair(dataset_id)[0]

    def _get_schema_version(self, dataset_id: str) -> str:
        """canonical schema 版本：最近 SUCCESS run 的 schema_version，缺省 "1.0"（D02 §1）。"""
        return self._version_pair(dataset_id)[1]

    def _empty_result(self, entry: DatasetEntry, start_ts: float) -> QueryResult:
        """视图未注册（数据未写入）时的空结果（元信息仍恒附加）。"""
        dataset_version, schema_version = self._version_pair(entry.dataset_id)
        return QueryResult(
            frame=pl.DataFrame(),
            dataset_id=entry.dataset_id,
            dataset_version=dataset_version,
            schema_version=schema_version,
            row_count=0,
            elapsed_ms=int((time.monotonic() - start_ts) * 1000),
        )
