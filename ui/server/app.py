"""FastAPI 入口：只读 API + 静态托管 + 请求来源校验（M1）。

安全边界（ui/DESIGN.md §9）：
- 仅由 run.sh 以 --host 127.0.0.1 --workers 1 启动，端口取 CHRONOFORGE_UI_PORT；
- Host/Origin 校验：非本机主机名一律 403（127.0.0.1 绑定不能防浏览器侧 CSRF /
  DNS rebinding，故叠加应用层校验，审计 M-3）；
- POST/PUT/DELETE 强制 `Content-Type: application/json` + 自定义头 `X-CF-UI: 1`
  （触发 CORS 预检，天然拦截跨站表单/简单请求）；M1 无 POST 端点，校验先行落地，
  M2 任务端点自动受保护。GET 不变。
"""

from __future__ import annotations

import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from . import views

ROOT = Path(__file__).resolve().parents[2]
UI_WEB = Path(__file__).resolve().parents[1] / "web"

UI_PORT = int(os.environ.get("CHRONOFORGE_UI_PORT", "8501"))
ALLOWED_HOSTNAMES = {"127.0.0.1", "localhost"}

app = FastAPI(title="ChronoForge UI Console", docs_url=None, redoc_url=None, openapi_url=None)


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
    return await call_next(request)


@app.get("/api/health")
def api_health() -> dict[str, Any]:
    return views.health()


@app.get("/api/overview")
def api_overview() -> dict[str, Any]:
    return views.overview()


@app.get("/api/reports")
def api_reports() -> dict[str, Any]:
    return {"entries": views.scan_reports()}


# 静态托管（只读）：报告产物 / 可视化站点 / 控制台前端
app.mount("/reports", StaticFiles(directory=ROOT / "reports", follow_symlink=True), name="reports")
app.mount("/viz", StaticFiles(directory=ROOT / "visualization"), name="viz")
app.mount("/", StaticFiles(directory=UI_WEB, html=True), name="web")
