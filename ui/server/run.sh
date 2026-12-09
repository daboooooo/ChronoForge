#!/usr/bin/env bash
# ChronoForge UI 控制台启动（ui/DESIGN.md §9.1）。
# 端口取 CHRONOFORGE_UI_PORT（默认 8501）；仅绑定 127.0.0.1；workers 固定 1
# （多 worker 会使内存任务表与 SSE 订阅分裂，审计 L-1）。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

exec uv run --extra ui uvicorn server.app:app \
  --app-dir "$ROOT/ui" \
  --host 127.0.0.1 \
  --workers 1 \
  --port "${CHRONOFORGE_UI_PORT:-8501}"
