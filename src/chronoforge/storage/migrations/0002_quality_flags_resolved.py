"""迁移 0002 — quality_flags 处理状态（审计 H-6）。

支持 resolved 机制（derive_dataset_status 只统计未处理 ERROR flags）。
幂等性：SQLite 无 ADD COLUMN IF NOT EXISTS，重复执行由 schema_versions
注册表保证不重放。
"""

from __future__ import annotations

MIGRATION_VERSION = "0002"
MIGRATION_DESCRIPTION = "Add resolved/resolved_at to quality_flags (audit H-6)"

SQL = """
ALTER TABLE quality_flags ADD COLUMN resolved INT NOT NULL DEFAULT 0;
ALTER TABLE quality_flags ADD COLUMN resolved_at TEXT;
CREATE INDEX IF NOT EXISTS idx_quality_flags_ds_unresolved
  ON quality_flags(dataset_id, severity, resolved);
"""
