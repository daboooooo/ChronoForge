"""SQLite 迁移注册中心（D03 §1）。

单一事实源：每个迁移一个版本化文件（``{version}_{slug}.py``，含
MIGRATION_VERSION / MIGRATION_DESCRIPTION / SQL），本模块仅按序加载并
注册。MetaStore 顺序执行未应用的迁移（见 storage/meta.py）。

审计 L-A1（2026-11-27）：此前 SQL 在版本化文件与旧版 __init__.py 各存
一份、"两处需同步维护"——已实际发生注释级漂移（0001）。现为单点维护，
新增迁移 = 新增一个版本化文件 + 在下方 _MIGRATION_MODULES 追加模块名。

注：模块名以数字开头（如 0001_init），无法用普通 import 语句，统一经
importlib 加载。
"""

from __future__ import annotations

import importlib

# 按应用顺序登记；新增迁移在此追加模块名（不含包前缀）
_MIGRATION_MODULES: list[str] = [
    "0001_init",
    "0002_quality_flags_resolved",
    "0003_snapshot",
    "0004_circuit_breaker",
    "0005_forecast_metadata",
    "0006_config_hash_v2",
]

_all_migrations: list[dict[str, str]] = [
    {
        "version": module.MIGRATION_VERSION,
        "sql": module.SQL,
        "description": module.MIGRATION_DESCRIPTION,
    }
    for module in (
        importlib.import_module(f"chronoforge.storage.migrations.{name}")
        for name in _MIGRATION_MODULES
    )
]
