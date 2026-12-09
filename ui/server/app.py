"""FastAPI 入口：只读 API + 任务执行 + 静态托管 + 请求来源校验（M1/M2）。

安全边界（ui/DESIGN.md §9）：
- 仅由 run.sh 以 --host 127.0.0.1 --workers 1 启动，端口取 CHRONOFORGE_UI_PORT；
- Host/Origin 校验：非本机主机名一律 403（127.0.0.1 绑定不能防浏览器侧 CSRF /
  DNS rebinding，故叠加应用层校验，审计 M-3）；
- POST/PUT/DELETE 强制 `Content-Type: application/json` + 自定义头 `X-CF-UI: 1`
  （触发 CORS 预检，天然拦截跨站表单/简单请求）；任务端点自动受保护。GET 不变。
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import kline, registry, views
from .kline import KlineBadParam, KlineNotFound
from .registry import ParamError
from .tasks import LockBusy, TaskManager, TaskNotFound, WriteSlotBusy

ROOT = Path(__file__).resolve().parents[2]
UI_WEB = Path(__file__).resolve().parents[1] / "web"

UI_PORT = int(os.environ.get("CHRONOFORGE_UI_PORT", "8501"))
ALLOWED_HOSTNAMES = {"127.0.0.1", "localhost"}

manager = TaskManager()


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await manager.recover()  # 遗留任务标记 interrupted + 孤儿清理（§9.6）
    yield
    await manager.shutdown()


app = FastAPI(title="ChronoForge UI Console", lifespan=lifespan,
              docs_url=None, redoc_url=None, openapi_url=None)


@app.middleware("http")
async def guard(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    host = request.headers.get("host", "")
    hostname = host.rsplit(":", 1)[0].strip("[]") if ":" in host else host
    if hostname not in ALLOWED_HOSTNAMES:
        return JSONResponse({"error": f"forbidden host: {hostname!r}"}, status_code=403)
    if request.method in ("POST", "PUT", "DELETE"):
        origin = request.headers.get("origin")
        if origin and urlparse(origin).hostname not in ALLOWED_HOSTNAMES:
            return JSONResponse({"error": f"forbidden origin: {origin!r}"}, status_code=403)
        content_type = request.headers.get("content-type", "").split(";", 1)[0].strip()
        if content_type != "application/json" or request.headers.get("x-cf-ui") != "1":
            return JSONResponse({"error": "bad request headers"}, status_code=400)
    response = await call_next(request)
    # 静态资产无 Cache-Control 时浏览器走启发式缓存，前端改版后拿旧模块不重验；
    # no-cache = 每次协商（ETag 未变走 304，变了立即生效）
    response.headers["Cache-Control"] = "no-cache"
    return response


class TaskStartRequest(BaseModel):
    task_id: str
    params: dict[str, Any] = Field(default_factory=dict)


@app.post("/api/tasks")
async def api_start_task(body: TaskStartRequest) -> dict[str, Any]:
    try:
        run = await manager.start(body.task_id, body.params)
    except ParamError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except (LockBusy, WriteSlotBusy) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except TaskNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {"task_run_id": run.id, **run.record()}


@app.post("/api/tasks/{task_run_id}/cancel")
async def api_cancel_task(task_run_id: str) -> dict[str, Any]:
    try:
        run = await manager.cancel(task_run_id)
    except TaskNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return run.record()


@app.get("/api/health")
def api_health() -> dict[str, Any]:
    return views.health()


@app.get("/api/overview")
def api_overview() -> dict[str, Any]:
    return views.overview()


@app.get("/api/reports")
def api_reports() -> dict[str, Any]:
    return {"entries": views.scan_reports()}


@app.get("/api/datasets")
def api_datasets(request: Request) -> dict[str, Any]:
    types_param = request.query_params.get("types")
    refresh = request.query_params.get("refresh") == "1"
    types = [t for t in types_param.split(",") if t] if types_param else None
    try:
        return views.datasets(types=types, refresh=refresh)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/kline/runs")
def api_kline_runs() -> dict[str, Any]:
    return {"runs": kline.runs()}


@app.get("/api/kline/datasets")
def api_kline_datasets(run_id: str) -> dict[str, Any]:
    try:
        return {"datasets": kline.datasets(run_id)}
    except KlineBadParam as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except KlineNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/kline/patterns")
def api_kline_patterns(run_id: str, key: str) -> dict[str, Any]:
    try:
        return kline.dataset_payload(run_id, key)
    except KlineBadParam as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except KlineNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/kline/bars")
def api_kline_bars(run_id: str, key: str, limit: int = 120) -> dict[str, Any]:
    try:
        return kline.bars(run_id, key, limit)
    except KlineBadParam as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except KlineNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/kline/stats")
def api_kline_stats(run_id: str) -> dict[str, Any]:
    try:
        return kline.stats(run_id)
    except KlineBadParam as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except KlineNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/tasks")
def api_task_list() -> dict[str, Any]:
    return {"runs": manager.list_runs()}


@app.get("/api/tasks/registry")
def api_task_registry() -> dict[str, Any]:
    return {"tasks": registry.public_specs()}


@app.get("/api/tasks/{task_run_id}")
def api_task_detail(task_run_id: str) -> dict[str, Any]:
    try:
        return manager.get(task_run_id).record()
    except TaskNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/tasks/{task_run_id}/stream")
async def api_task_stream(task_run_id: str) -> Response:
    try:
        run = manager.get(task_run_id)
    except TaskNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
    run.subscribers.add(queue)

    async def gen() -> AsyncIterator[str]:
        try:
            for line in list(run.log_lines):
                yield f"data: {json.dumps({'type': 'log', 'line': line}, ensure_ascii=False)}\n\n"
            yield f"data: {json.dumps({'type': 'state', **run.record()}, ensure_ascii=False)}\n\n"
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=15)
                except TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                if item is None:
                    break
                yield f"data: {json.dumps(item, ensure_ascii=False)}\n\n"
        finally:
            run.subscribers.discard(queue)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# 静态托管（只读）：报告产物 / 可视化站点 / 控制台前端（html=True 使目录根自动服务 index.html）
app.mount(
    "/reports",
    StaticFiles(directory=ROOT / "reports", html=True, follow_symlink=True),
    name="reports",
)
app.mount("/viz", StaticFiles(directory=ROOT / "visualization", html=True), name="viz")
app.mount("/", StaticFiles(directory=UI_WEB, html=True), name="web")
