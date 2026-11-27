#!/usr/bin/env python3
"""entity 分区目录名转义迁移（一次性，审计 C-A1 修复配套）。

背景：
    hive 分区值含 `=` 时（如 Yahoo 期货 `YAHOO:CL=F:SPOT`），DuckDB 的 hive
    解析无法还原 entity 键，与其他实体 schema 不一致导致整个 type 的视图绑定
    失败——OHLCV 查询曾因此静默返回空（C-A1）。

    写入层已改为 `encode_entity_dir` 转义（`%`→`%25`、`=`→`%3D`，DuckDB 对
    hive 值自动 URL 解码）。本脚本将存量目录重命名为转义形式，纯 rename、
    不改文件内容，幂等可重跑。

默认 dry-run；`--apply` 才执行重命名。

用法：
    uv run python scripts/migrate_entity_partitions.py             # dry-run
    uv run python scripts/migrate_entity_partitions.py --apply     # 执行
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from chronoforge.models.identity import encode_entity_dir

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA_DIR = PROJECT_ROOT / "data" / "canonical"


def find_renames(canonical_root: Path) -> list[tuple[Path, Path]]:
    """枚举需要重命名的 entity 分区目录 (旧路径 → 新路径)。"""
    renames: list[tuple[Path, Path]] = []
    if not canonical_root.is_dir():
        return renames
    for ct_dir in sorted(canonical_root.iterdir()):
        if not ct_dir.is_dir() or ct_dir.name.startswith("."):
            continue
        for ent_dir in sorted(ct_dir.iterdir()):
            if not ent_dir.is_dir() or not ent_dir.name.startswith("entity="):
                continue
            raw = ent_dir.name[len("entity="):]
            # 已编码（无裸 `%`/`=`）或不含特殊字符 → 跳过
            if "%" not in raw and "=" not in raw:
                continue
            new_name = f"entity={encode_entity_dir(raw)}"
            target = ent_dir.parent / new_name
            if target.exists():
                print(f"  !! 目标已存在，跳过: {ent_dir} -> {target}")
                continue
            renames.append((ent_dir, target))
    return renames


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--canonical-root",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="canonical 根目录（默认 data/canonical）",
    )
    parser.add_argument("--apply", action="store_true", help="执行重命名（默认 dry-run）")
    args = parser.parse_args()

    renames = find_renames(args.canonical_root)
    if not renames:
        print("无需迁移：所有 entity 分区目录名均已合规。")
        return 0

    for old, new in renames:
        print(f"{'RENAME' if args.apply else 'PLAN  '} {old.name} -> {new.name}")
    if not args.apply:
        print(f"\ndry-run：共 {len(renames)} 个目录待重命名；--apply 执行。")
        return 0

    for old, new in renames:
        old.rename(new)
    print(f"\n完成：重命名 {len(renames)} 个目录。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
