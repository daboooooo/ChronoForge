"""L2 entity 分区直读对拍测试（13-performance-100x §L2）。

同一 (dataset, entity, start/asof) 分别经**视图路径**（read_parquet 全量
glob 视图）与**分区直读路径**（canonical/{TYPE}/entity=… glob 文件清单）
查询，frame 逐值相等——路径替换不是语义替换。

覆盖：
- NUMBER（revision_supported）as-of 直读复刻 row_number 点时语义
- OHLCV（非 revision）直读基础路径
- entity 目录编码（encode_entity_dir：`=` → `%3D`）
- query_batch 直读（entity IN + 文件清单合并）
- 无分区 entity ≡ 视图空结果
- 列白名单 / truncated / 排序在两条路径下一致

测试数据注意（DuckDB hive 分区下推缺陷规避）：同一 glob 下若存在含
`%` 编码的兄弟目录（如 entity=ENT%3DC），as-of **视图**路径对其它
entity 值的等值过滤会被错误下推丢弃（DuckDB 最小例已隔离复现；基础
视图与直读路径不受影响）。生产 entity 目录当前无 %（NUMBER/FLOW/TGA
无、OHLCV 有冒号无 %），故 % 编码用例（ENT=C）放入独立 FLOW 类型
（独立 glob），NUMBER 侧 entity 不含 %。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from chronoforge.models.enums import CanonicalType
from chronoforge.research import DatasetRegistry, DuckDBQueryService
from chronoforge.storage.meta import MetaStore
from chronoforge.storage.views import register_views

BASE_TIME = datetime(2026, 9, 11, 10, 0, 0)
T1 = BASE_TIME - timedelta(hours=1)
T2 = BASE_TIME + timedelta(hours=1)

DATASET_NUMBER = "FRED:MACRO"
DATASET_NUMBER_2 = "FRED:MACRO2"  # 同视图第二 dataset（一 entity 一 dataset）
DATASET_FLOW = "FRED:FLOW"
DATASET_OHLCV = "BINANCE:BTCUSDT:OHLCV"

# entity 值：普通 / 第二实体（batch）/ 含 `=`（目录编码 %3D，独立 FLOW
# 类型规避 hive 下推缺陷，见 docstring）/ 不存在（空结果）。
ENTITY_A = "SERIES_A"
ENTITY_B = "SERIES_B"
ENTITY_EQ = "ENT=C"
ENTITY_MISSING = "SERIES_MISSING"
OHLCV_ENTITY = "BINANCE:BTCUSDT:SPOT"


@dataclass(frozen=True)
class DirectEnv:
    """双路径环境：同一 read_only 连接构造 direct / view 两个 service。"""

    direct: DuckDBQueryService
    view: DuckDBQueryService
    con: duckdb.DuckDBPyConnection
    meta: MetaStore
    data_dir: Path


def _number_records(entity: str) -> list[dict[str, Any]]:
    """单 entity 的 NUMBER 记录（不含 entity 列——由 hive 分区目录提供）。

    source_id 随 entity 唯一化：as-of 窗口 PARTITION BY
    (source_id, observation_time)——多 entity 共享 source_id 时同分区
    行会跨 entity 去重（视图/直读同语义，但与 batch 对拍意图无关）。
    """
    base = {
        "schema_version": "1.0",
        "source": "FRED",
        "source_id": f"FRED:{entity}",
        "source_timestamp": BASE_TIME,
        "ingest_timestamp": BASE_TIME,
    }
    return [
        {**base, "raw_record_id": f"FRED:macro:{entity}:1",
         "observation_time": BASE_TIME, "release_time": T1, "revision_time": T1,
         "value": 100.0},
        {**base, "raw_record_id": f"FRED:macro:{entity}:2",
         "observation_time": BASE_TIME, "release_time": T2, "revision_time": T2,
         "value": 200.0},
        {**base, "raw_record_id": f"FRED:macro:{entity}:3",
         "observation_time": BASE_TIME + timedelta(days=1),
         "release_time": T1, "revision_time": T1,
         "value": 300.0},
    ]


def _ohlcv_records() -> list[dict[str, Any]]:
    base = {
        "schema_version": "1.0",
        "source": "BINANCE",
        "source_id": "btcusdt",
        "source_timestamp": BASE_TIME,
        "ingest_timestamp": BASE_TIME,
    }
    return [
        {**base, "raw_record_id": f"BINANCE:ohlcv:{i}",
         "market_id": OHLCV_ENTITY,
         "event_time": BASE_TIME + timedelta(minutes=i),
         "interval": "1d", "close": 50500.0 + i, "volume": 100.0 + i}
        for i in range(3)
    ]


def _write_parquet(
    data_dir: Path,
    canonical_type: CanonicalType,
    entity: str,
    records: list[dict[str, Any]],
) -> None:
    """写 canonical/{TYPE}/entity={encode(entity)}/year=…/part-0001.parquet。"""
    from chronoforge.models.identity import encode_entity_dir

    first = records[0]
    obs = first["observation_time"] if "observation_time" in first else first["event_time"]
    partition_dir = (
        data_dir / "canonical" / canonical_type.value
        / f"entity={encode_entity_dir(entity)}" / f"year={obs.strftime('%Y')}"
    )
    partition_dir.mkdir(parents=True, exist_ok=True)

    columns: dict[str, list[Any]] = {}
    for rec in records:
        for k, v in rec.items():
            columns.setdefault(k, []).append(v)

    arrays: dict[str, pa.Array] = {}
    for name, values in columns.items():
        non_none = [v for v in values if v is not None]
        if non_none and all(isinstance(v, datetime) for v in non_none):
            arrays[name] = pa.array(
                [v.replace(tzinfo=None) if v.tzinfo else v for v in values],
                type=pa.timestamp("us"),
            )
        elif non_none and all(isinstance(v, str) for v in non_none):
            arrays[name] = pa.array(values, type=pa.string())
        else:
            arrays[name] = pa.array(values, type=pa.float64())
    pq.write_table(
        pa.table(arrays), str(partition_dir / "part-0001.parquet"),
        compression="zstd",
    )


def _register_dataset(meta: MetaStore, dataset_id: str, source_id: str,
                      canonical_type: str, revision_supported: bool) -> None:
    meta.connection.execute(
        "INSERT OR IGNORE INTO source_registry"
        "(source_id, display_name, access_type, base_url, rate_limit_json, "
        "historical_limit_days, license, enabled) "
        "VALUES (?, ?, 'PUBLIC', 'https://example.com', '{}', NULL, 'public', 1)",
        (source_id, source_id),
    )
    meta.connection.execute(
        "INSERT OR IGNORE INTO dataset_registry"
        "(dataset_id, source_id, canonical_type, entity_id, params_json, frequency, "
        "continuity_model, status, revision_supported, enabled, created_at) "
        "VALUES (?, ?, ?, 'test', '{}', NULL, 'ALWAYS_OPEN', 'UNKNOWN', ?, 1, "
        "datetime('now'))",
        (dataset_id, source_id, canonical_type, int(revision_supported)),
    )
    meta.connection.commit()


def _make_env(tmp_stores: Any) -> DirectEnv:
    meta = MetaStore(str(tmp_stores.meta_dir))
    meta.migrate()
    _register_dataset(meta, DATASET_NUMBER, "FRED", "NUMBER", True)
    _register_dataset(meta, DATASET_NUMBER_2, "FRED", "NUMBER", True)
    _register_dataset(meta, DATASET_FLOW, "FRED", "FLOW", True)
    _register_dataset(meta, DATASET_OHLCV, "BINANCE", "OHLCV", False)

    data_dir: Path = tmp_stores.data_dir
    _write_parquet(data_dir, CanonicalType.NUMBER, ENTITY_A, _number_records(ENTITY_A))
    _write_parquet(data_dir, CanonicalType.NUMBER, ENTITY_B, _number_records(ENTITY_B))
    # % 编码 entity 独立于 FLOW 类型（独立 glob，规避 hive 下推缺陷）
    _write_parquet(data_dir, CanonicalType.FLOW, ENTITY_EQ, _number_records(ENTITY_EQ))
    _write_parquet(data_dir, CanonicalType.OHLCV, OHLCV_ENTITY, _ohlcv_records())

    catalog_path = data_dir / "query.duckdb"
    con_write = duckdb.connect(str(catalog_path))
    register_views(con_write, str(data_dir))
    con_write.close()

    con_ro = duckdb.connect(str(catalog_path), read_only=True)
    registry = DatasetRegistry(meta.connection)
    direct = DuckDBQueryService(con_ro, registry, data_dir=str(data_dir))
    view = DuckDBQueryService(con_ro, registry)  # 无 data_dir → 纯视图路径
    return DirectEnv(
        direct=direct, view=view, con=con_ro, meta=meta, data_dir=data_dir
    )


def _assert_frames_equal(a, b) -> None:
    """双路径 frame 对拍：列集合与逐值相等（polars frame.equals）。"""
    assert a.columns == b.columns
    assert a.height == b.height
    assert a.equals(b), f"frame mismatch:\ndirect={a}\nview={b}"


# ── query()：NUMBER as-of 直读 ─────────────────────────────────────────


class TestQueryDualPath:

    def test_asof_direct_equals_view(self, tmp_stores) -> None:
        env = _make_env(tmp_stores)
        cols = ["observation_time", "value", "revision_time"]
        r_direct = env.direct.query(
            DATASET_NUMBER, columns=cols, asof=T2,
            filters={"entity": ENTITY_A},
        )
        r_view = env.view.query(
            DATASET_NUMBER, columns=cols, asof=T2,
            filters={"entity": ENTITY_A},
        )
        assert r_direct.row_count == 2  # BASE 取 v2(200) + BASE+1d(300)
        _assert_frames_equal(r_direct.frame, r_view.frame)

    def test_start_range_direct_equals_view(self, tmp_stores) -> None:
        env = _make_env(tmp_stores)
        r_direct = env.direct.query(
            DATASET_NUMBER, asof=T1,
            start=BASE_TIME, end=BASE_TIME + timedelta(days=2),
            filters={"entity": ENTITY_A},
        )
        r_view = env.view.query(
            DATASET_NUMBER, asof=T1,
            start=BASE_TIME, end=BASE_TIME + timedelta(days=2),
            filters={"entity": ENTITY_A},
        )
        assert r_direct.row_count == 2
        _assert_frames_equal(r_direct.frame, r_view.frame)

    def test_entity_with_equals_sign_encodes_dir(self, tmp_stores) -> None:
        """encode_entity_dir 语义：entity 含 `=` → 目录 %3D，双路径同值。"""
        env = _make_env(tmp_stores)
        r_direct = env.direct.query(
            DATASET_FLOW, asof=T2, filters={"entity": ENTITY_EQ},
        )
        r_view = env.view.query(
            DATASET_FLOW, asof=T2, filters={"entity": ENTITY_EQ},
        )
        assert r_direct.row_count == 2
        _assert_frames_equal(r_direct.frame, r_view.frame)
        # 分区目录确实按编码名存在
        assert (env.data_dir / "canonical" / "FLOW"
                / "entity=ENT%3DC").is_dir()

    def test_missing_entity_empty(self, tmp_stores) -> None:
        """无分区 entity → 直读空结果（等价视图 WHERE entity 零匹配）。"""
        env = _make_env(tmp_stores)
        r = env.direct.query(
            DATASET_NUMBER, asof=T2, filters={"entity": ENTITY_MISSING},
        )
        assert r.row_count == 0

    def test_ohlcv_non_revision_direct_equals_view(self, tmp_stores) -> None:
        """非 revision 类型（OHLCV）直读基础路径对拍。"""
        env = _make_env(tmp_stores)
        r_direct = env.direct.query(
            DATASET_OHLCV, columns=["event_time", "close"],
            filters={"entity": OHLCV_ENTITY},
        )
        r_view = env.view.query(
            DATASET_OHLCV, columns=["event_time", "close"],
            filters={"entity": OHLCV_ENTITY},
        )
        assert r_direct.row_count == 3
        _assert_frames_equal(r_direct.frame, r_view.frame)

    def test_truncation_semantics_preserved(self, tmp_stores) -> None:
        """truncated 探测（LIMIT cap+1）在直读路径同样生效。"""
        env = _make_env(tmp_stores)
        svc = DuckDBQueryService(
            env.con, DatasetRegistry(env.meta.connection),
            max_rows=1, data_dir=str(env.data_dir),
        )
        r = svc.query(
            DATASET_OHLCV, filters={"entity": OHLCV_ENTITY},
        )
        assert r.row_count == 1
        assert r.truncated is True

    def test_unknown_column_rejected_on_direct_path(self, tmp_stores) -> None:
        """白名单校验不因直读绕过（列名仍来自视图 introspection）。"""
        env = _make_env(tmp_stores)
        with pytest.raises(ValueError, match="Unknown column"):
            env.direct.query(
                DATASET_NUMBER, columns=["evil_col"],
                filters={"entity": ENTITY_A},
            )

    def test_cache_invalidated_on_new_partition_dir(self, tmp_stores) -> None:
        """清单缓存失效：类型目录 mtime 变化（新 entity 子目录）后重枚举。"""
        env = _make_env(tmp_stores)
        first = env.direct.query(
            DATASET_NUMBER, asof=T2, filters={"entity": ENTITY_MISSING},
        )
        assert first.row_count == 0
        # 新写入一个 entity 分区（目录创建 → 类型目录 mtime 前移）
        _write_parquet(
            env.data_dir, CanonicalType.NUMBER, ENTITY_MISSING,
            _number_records(ENTITY_MISSING),
        )
        second = env.direct.query(
            DATASET_NUMBER, asof=T2, filters={"entity": ENTITY_MISSING},
        )
        assert second.row_count == 2


# ── query_batch()：直读路径 ────────────────────────────────────────────


class TestBatchDualPath:

    def test_batch_direct_equals_view(self, tmp_stores) -> None:
        """直读 batch vs 视图路径。

        视图基线用**单 entity** query()（而非 query_batch）：多值
        ``entity IN (?, ?)`` 经 as-of 视图外层过滤同样触发 DuckDB 窗口
        下推错误剪枝（与直读侧规避的缺陷同源）——单值过滤不受影响。
        """
        env = _make_env(tmp_stores)
        cols = ["observation_time", "value", "revision_time"]
        reqs = [
            (DATASET_NUMBER, ENTITY_A),
            (DATASET_NUMBER_2, ENTITY_B),
        ]
        out_direct = env.direct.query_batch(reqs, columns=cols, asof=T2)
        for dataset_id, entity in reqs:
            baseline = env.view.query(
                dataset_id, columns=[*cols, "entity"], asof=T2,
                filters={"entity": entity},
            )
            assert out_direct[dataset_id].row_count == 2
            _assert_frames_equal(
                out_direct[dataset_id].frame, baseline.frame
            )

    def test_batch_entity_column_other_than_entity_falls_back(self, tmp_stores) -> None:
        """entity_column != "entity" → 视图路径回退（仍正确）。"""
        env = _make_env(tmp_stores)
        out = env.direct.query_batch(
            [(DATASET_NUMBER, f"FRED:{ENTITY_A}")],
            columns=["source_id", "value"],
            asof=T2,
            entity_column="source_id",
        )
        assert out[DATASET_NUMBER].row_count == 2
        assert out[DATASET_NUMBER].frame["value"].to_list() == [200.0, 300.0]
