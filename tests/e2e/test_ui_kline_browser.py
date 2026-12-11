"""UI 形态浏览器浏览器级验收（只读；smoke 标记，需本地起服务后手动运行）。

前置（只读，端口自定，默认 8511）：
  uv run --extra ui uvicorn server.app:app --app-dir ui --host 127.0.0.1 --workers 1 --port 8511
运行：
  uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
"""

from __future__ import annotations

import json
import os
import re
import urllib.request

import pytest

pytestmark = [pytest.mark.smoke]

BASE = os.environ.get("CF_UI_TEST_BASE", "http://127.0.0.1:8511")


def _get(path: str) -> dict:
    req = urllib.request.Request(BASE + path, headers={"X-CF-UI": "1"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read())


@pytest.fixture(scope="module")
def page():
    from playwright.sync_api import sync_playwright

    try:
        _get("/api/health")
    except OSError:
        pytest.skip(f"UI 服务未启动：{BASE}（先按模块 docstring 起服务）")
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        yield browser.new_page()
        browser.close()


def _goto_kline(page, query: str = "") -> None:
    page.goto(f"{BASE}/#/kline{query}", wait_until="networkidle")
    page.wait_for_timeout(3000)


def test_default_limit_is_500(page) -> None:
    """G-K1+需求变更：默认 500 根且仅一个选项带 selected（修复前三个选项全部误设 selected）。"""
    _goto_kline(page)
    assert page.evaluate("document.querySelectorAll('#main select')[2].value") == "500"
    bars_url = page.evaluate(
        "performance.getEntriesByType('resource').map(r => r.name)"
        ".find(u => u.includes('/api/kline/bars'))"
    )
    assert bars_url and "limit=500" in bars_url, bars_url
    assert page.evaluate(
        "[...document.querySelectorAll('#main select')[2].options]"
        ".filter(o => o.hasAttribute('selected')).length"
    ) == 1
