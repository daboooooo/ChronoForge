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


def test_tooltip_ohlc_matches_api(page) -> None:
    """G-K2：tooltip 的 O/C/L/H 与 bars API 同索引数值一致（修复前 O=索引、L/H 错位）。"""
    runs = _get("/api/kline/runs")["runs"]
    run_id = runs[0]["run_id"]
    key = _get(f"/api/kline/datasets?run_id={run_id}")["datasets"][0]["key"]
    # 图表默认显示最近 500 根（Task 1）且初始 dataZoom 只显示后 40%，bars 窗口必须与图表一致才能同址比对
    bars = _get(f"/api/kline/bars?run_id={run_id}&key={key}&limit=500")["bars"]
    _goto_kline(page)
    idx = len(bars) - 2
    tip = page.evaluate(
        """(idx) => {
          const el = [...document.querySelectorAll('#main div')]
            .find(d => d.style && d.style.height === '440px');
          const inst = window.echarts.getInstanceByDom(el);
          inst.dispatchAction({ type: 'showTip', seriesIndex: 0, dataIndex: idx });
          const tip = [...el.querySelectorAll('div')]
            .find(d => d.textContent.includes('O ') && d.textContent.includes('C '));
          return tip ? tip.textContent : '';
        }""",
        idx,
    )
    m = re.search(r"O\s+([\d.]+)\s+C\s+([\d.]+)\s+L\s+([\d.]+)\s+H\s+([\d.]+)", tip)
    assert m, f"tooltip 无法解析: {tip!r}"
    o, c, low, high = (float(x) for x in m.groups())
    b = bars[idx]
    assert o == pytest.approx(b["o"], abs=1e-6)
    assert c == pytest.approx(b["c"], abs=1e-6)
    assert low == pytest.approx(b["l"], abs=1e-6)
    assert high == pytest.approx(b["h"], abs=1e-6)


def test_interval_mismatch_warns_on_legacy_run(page) -> None:
    """G-K4：历史错标 run 浏览时 info 显示真实周期（标注 1d，实际 4h）。"""
    runs = _get("/api/kline/runs")["runs"]
    if not any(r["run_id"] == "20261209T145236Z" for r in runs):
        pytest.skip("历史错标 run 已清理")
    _goto_kline(page, "?run=20261209T145236Z&key=CCXT_BTCUSDT_SPOT_OHLCV_1d")
    info = page.evaluate("document.querySelector('#main .st')?.textContent ?? ''")
    assert "实际 4h" in info, info
