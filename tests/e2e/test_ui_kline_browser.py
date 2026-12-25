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
import time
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
    # hash 带参数时 route() 会 replaceState 清掉 query（app.js），module 级共享 page 的
    # 下一次同 hash goto 将不再触发导航、停留在上一用例的视图；cache-buster 强制真实加载。
    page.goto(f"{BASE}/?_={time.time_ns()}#/kline{query}", wait_until="networkidle")
    page.wait_for_timeout(3000)


def _expected_layers(payload: dict, bars: list[dict]) -> tuple[int, int]:
    """与前端一致：时间与显示窗口相交即绘制（端点 clamp 到窗口后按 k·index+b
    线性外推），不做价格带过滤——区间内所有 segment/envelope 都显示。"""
    from datetime import datetime

    t0, t1 = bars[0]["t"], bars[-1]["t"]
    fT, lT = datetime.fromisoformat(t0), datetime.fromisoformat(t1)
    st = payload.get("structure") or {}

    def visible(item: dict) -> bool:
        sT = datetime.fromisoformat(item["start_time"])
        eT = datetime.fromisoformat(item["end_time"])
        if eT <= sT:
            return False
        return max(sT, fT) <= min(eT, lT)

    env = sum(1 for e in st.get("envelopes") or [] if visible(e))
    seg = sum(1 for s in st.get("segments") or [] if visible(s))
    return env, seg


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
    # 图表默认显示最近 500 根（Task 1），初始 dataZoom 只显示后 40%；
    # bars 窗口必须与图表一致才能同址比对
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


def test_signals_sidebar_matches_window(page) -> None:
    """M-1：侧栏 signals 计数 == 时间窗内信号数（修复前计入窗外旧信号）。"""
    runs = _get("/api/kline/runs")["runs"]
    run_id = runs[0]["run_id"]
    key = _get(f"/api/kline/datasets?run_id={run_id}")["datasets"][0]["key"]
    payload = _get(f"/api/kline/patterns?run_id={run_id}&key={key}")
    bars = _get(f"/api/kline/bars?run_id={run_id}&key={key}&limit=500")["bars"]  # 与图表窗口一致
    t0 = bars[0]["t"] if bars else ""
    expected = sum(1 for s in payload["signals"] if (s.get("time") or "") >= t0)
    _goto_kline(page)
    side = page.evaluate(
        "() => [...document.querySelectorAll('h3')]"
        ".find(h => h.textContent.startsWith('signals'))?.textContent ?? ''"
    )
    assert side == f"signals · {expected}", side


def test_empty_run_dir_change_keeps_pane_cleared(page) -> None:
    """M-2：空 run 下切方向过滤器不得用上一个数据集重建图表（修复前复活 9 series）。"""
    runs = _get("/api/kline/runs")["runs"]
    empty = [r["run_id"] for r in runs if r.get("dataset_count") == 0]
    if not empty:
        pytest.skip("当前无空数据集 run")
    _goto_kline(page)
    page.select_option("#main select >> nth=0", empty[0])
    page.wait_for_timeout(2000)

    def count() -> int:
        return page.evaluate(
            "() => { const el = [...document.querySelectorAll('#main div')]"
            ".find(d => d.style && d.style.height === '440px');"
            "const s = window.echarts.getInstanceByDom(el).getOption().series;"
            "return (s || []).length; }"
        )

    assert count() == 0
    page.select_option("#main select >> nth=3", "short")
    page.wait_for_timeout(600)
    assert count() == 0


def test_preselect_run_and_key(page) -> None:
    """M-3：#/kline?run=X&key=Y 先切 run 再载该 run 的数据集（修复前跨 run 错配）。"""
    runs = _get("/api/kline/runs")["runs"]
    if len(runs) < 2:
        pytest.skip("可用 run 不足两个")
    second = runs[1]["run_id"]
    ds2 = _get(f"/api/kline/datasets?run_id={second}")["datasets"]
    if not ds2:
        pytest.skip("第二个 run 无数据集")
    key = ds2[0]["key"]
    _goto_kline(page, f"?run={second}&key={key}")
    state = page.evaluate(
        "() => ({ run: document.querySelectorAll('#main select')[0].value,"
        " key: document.querySelectorAll('#main select')[1].value,"
        " info: document.querySelector('#main .st')?.textContent ?? '' })"
    )
    assert state["run"] == second, state
    assert state["key"] == key, state
    assert second in state["info"], state


def test_rapid_dataset_switch_lands_on_last_selection(page) -> None:
    """M-4：快速连续切换后图表落在最后一次选择（请求令牌防竞态）。"""
    runs = _get("/api/kline/runs")["runs"]
    run_id = runs[0]["run_id"]
    ds = _get(f"/api/kline/datasets?run_id={run_id}")["datasets"]
    if len(ds) < 2:
        pytest.skip("数据集不足两个")
    key_b = ds[1]["key"]
    # 与图表默认窗口（500 根）一致才能同址比对
    bars_b = _get(f"/api/kline/bars?run_id={run_id}&key={key_b}&limit=500")["bars"]
    _goto_kline(page)
    page.select_option("#main select >> nth=1", ds[0]["key"])
    page.select_option("#main select >> nth=1", key_b)  # 立即切第二个，制造在途竞态
    page.wait_for_timeout(3000)
    first_cat = page.evaluate(
        "() => { const el = [...document.querySelectorAll('#main div')]"
        ".find(d => d.style && d.style.height === '440px');"
        "return window.echarts.getInstanceByDom(el).getOption().xAxis[0].data[0]; }"
    )
    assert first_cat == bars_b[0]["t"], (first_cat, bars_b[0]["t"])


def test_vegas_multi_and_envelope_layers(page) -> None:
    """需求变更：2x/4x 通道带渲染，envelope 直线数 == 窗口内 envelopes 数。"""
    runs = _get("/api/kline/runs")["runs"]
    run_id = runs[0]["run_id"]
    ds = _get(f"/api/kline/datasets?run_id={run_id}")["datasets"]
    key = next((d["key"] for d in ds if "BTCUSDT" in d["key"]), ds[0]["key"])
    bars = _get(f"/api/kline/bars?run_id={run_id}&key={key}&limit=500")
    if "vegas_2x_upper" not in (bars.get("indicators") or {}):
        pytest.skip("最新 run 无 vegas_multi series（重跑 report_kline 后再运行）")
    payload = _get(f"/api/kline/patterns?run_id={run_id}&key={key}")
    expected_env, _ = _expected_layers(payload, bars["bars"])
    _goto_kline(page)
    page.select_option("#main select >> nth=1", key)
    page.wait_for_timeout(2500)
    state = page.evaluate(
        """() => {
          const el = [...document.querySelectorAll('#main div')]
            .find(d => d.style && d.style.height === '440px');
          const s = window.echarts.getInstanceByDom(el).getOption().series;
          const b2 = s.find(x => x.name === 'vegas2x_band');
          return { band2: b2 ? b2.data.filter(v => v != null).length : -1,
                   envs: s.filter(x => x.name === 'envelope').length };
        }"""
    )
    assert state["band2"] > 0, state
    assert state["envs"] == expected_env, (state, expected_env)


def test_dataset_prev_next_buttons(page) -> None:
    """需求变更 2026-12-12：顶部 前一个/后一个 按钮循环切换数据集，等效下拉选择。"""
    runs = _get("/api/kline/runs")["runs"]
    run_id = runs[0]["run_id"]
    ds = _get(f"/api/kline/datasets?run_id={run_id}")["datasets"]
    if len(ds) < 2:
        pytest.skip("数据集不足两个")
    _goto_kline(page)
    cur = page.evaluate("document.querySelectorAll('#main select')[1].value")
    idx0 = next(i for i, d in enumerate(ds) if d["key"] == cur)
    prev_key = ds[(idx0 - 1) % len(ds)]["key"]
    next_key = ds[(idx0 + 1) % len(ds)]["key"]
    page.locator("#main button", has_text="前一个").click()
    page.wait_for_timeout(2000)
    assert page.evaluate("document.querySelectorAll('#main select')[1].value") == prev_key
    page.locator("#main button", has_text="后一个").click()
    page.wait_for_timeout(2000)
    assert page.evaluate("document.querySelectorAll('#main select')[1].value") == cur
    page.locator("#main button", has_text="后一个").click()
    page.wait_for_timeout(2000)
    assert page.evaluate("document.querySelectorAll('#main select')[1].value") == next_key


def test_envelope_segment_toggle_buttons(page) -> None:
    """需求变更：envelope/segment 为可选图层——按钮切换即时生效，segment 按 direction 着色。"""
    runs = _get("/api/kline/runs")["runs"]
    run_id = runs[0]["run_id"]
    ds = _get(f"/api/kline/datasets?run_id={run_id}")["datasets"]
    key = next((d["key"] for d in ds if "BTCUSDT" in d["key"]), ds[0]["key"])
    payload = _get(f"/api/kline/patterns?run_id={run_id}&key={key}")
    bars = _get(f"/api/kline/bars?run_id={run_id}&key={key}&limit=500")["bars"]  # 与图表窗口一致
    expected_env, expected_seg = _expected_layers(payload, bars)
    _goto_kline(page)
    page.select_option("#main select >> nth=1", key)
    page.wait_for_timeout(2500)

    def counts() -> dict:
        return page.evaluate(
            "() => { const el = [...document.querySelectorAll('#main div')]"
            ".find(d => d.style && d.style.height === '440px');"
            "const s = window.echarts.getInstanceByDom(el).getOption().series;"
            "return { env: s.filter(x => x.name === 'envelope').length,"
            " seg: s.filter(x => x.name === 'segment').length }; }"
        )

    assert counts() == {"env": expected_env, "seg": expected_seg}, counts()
    # 像素级断言：所有 envelope/segment 数据点必须被 ECharts 真实定位（NaN=丢点=不可见）
    px_ok = page.evaluate(
        """() => {
          const el = [...document.querySelectorAll('#main div')]
            .find(d => d.style && d.style.height === '440px');
          const chart = window.echarts.getInstanceByDom(el);
          const opt = chart.getOption();
          const pts = [];
          for (const name of ['envelope', 'segment']) {
            const idx = opt.series.findIndex(s => s.name === name);
            if (idx >= 0) for (const p of opt.series[idx].data || []) pts.push({idx, p});
          }
          return pts.every(({idx, p}) =>
            chart.convertToPixel({seriesIndex: idx}, p).every(Number.isFinite));
        }"""
    )
    assert px_ok, "存在无法定位的数据点（跨窗口端点未 clamp）"
    page.locator("#main button", has_text="envelope").click()
    page.wait_for_timeout(600)
    assert counts() == {"env": 0, "seg": expected_seg}, counts()
    page.locator("#main button", has_text="segment").click()
    page.wait_for_timeout(600)
    assert counts() == {"env": 0, "seg": 0}, counts()
    page.locator("#main button", has_text="envelope").click()
    page.locator("#main button", has_text="segment").click()
    page.wait_for_timeout(600)
    assert counts() == {"env": expected_env, "seg": expected_seg}, counts()
