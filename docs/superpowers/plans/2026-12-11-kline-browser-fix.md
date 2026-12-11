# K线形态浏览器修复实施计划（按审计门禁 G-K1~G-K6 + 回归）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按 [2026-12-11-kline-browser-audit.md](../../review/2026-12-11-kline-browser-audit.md) 的 7 条卡控门禁顺序修复形态浏览器（前端状态/tooltip/根因截断与错标），使浏览器核心路径（选数据集 → 看最近形态 → 悬停读数）可信。

**Architecture:** 改动全部落在既有文件内：前端 `h()` 布尔属性语义修复 + `kline.js` 状态机加固；后端 `ui/server/kline.py` stats 增加截断口径；上游 `scripts/kline_analysis_report.py` 修 json 截断策略与 `fetch_bars` 缺失的 interval 过滤（H-3/M-9 根因）；DESIGN.md 与实现对齐。验收采用 pytest 单测（importlib 路径加载先例）+ Playwright 浏览器级 smoke 测试（`pytest -m smoke`，CI 默认跳过）。

**Tech Stack:** FastAPI（既有）+ 原生 ES modules 前端 + ECharts（/viz/vendor 挂载）+ DuckDB/pandas + pytest + Playwright（已在依赖中）。

---

## 执行约定（用户工作流，优先级高于本计划其他条款）

1. **严格按 Task 编号顺序串行执行**（含 4A/5A 插入序），不跳步、不并行修改同一批文件。
2. **TDD**：每个 Task 先写失败复现用例，运行确认失败，再修，再确认通过。
3. **提交确认卡点**：每个 Task 末尾的 commit 步骤**必须先向用户汇报本 Task 结果并获确认**，确认后才执行 `git add`（逐文件显式，禁用 `-A`）与 `git commit`；不 push、不 force、不 amend、不跳 hooks。
4. 运行产物（`reports/`、`data/`、`meta/`、`var/`、`output/`、`.trae*`）一律不入提交。
5. 验证服务（8511）在 Task 1 启动、Task 7 复用于 smoke 后停止；全程只读使用。

## 需求变更记录（2026-12-11，用户提出，已确认口径）

> 显示效果对标原 kline-analysis 可视化（用户截图）：完整 Vegas 通道族 + ZigZag 包络线 + 形态标记。

1. **生成/显示口径**：series 输出最近 **1000 根**的 K 线与指标序列（分析仍用全量历史），浏览器**默认显示后 500 根**。G-K1 的验收标准随之更新：不再要求"默认 120"，改为"**UI 所选根数与实际请求一致**"（默认 500）。
2. **Vegas channel**：画 1x/2x/4x 三对上下轨（EMA 144/169、288/338、576/676，共 6 条），series 需增加 2x/4x 上下轨四列。
3. **Envelope**：structure 模块产出的全部 envelopes 入 json（原只留最近 2 条），UI 以直线绘制（`y = k·index + b`，量纲已实测验证）。
4. 形态标记（markArea + 信号点）已有，保持。

## 前置事实（执行者必读，来自审计实测）

- 错标根因：`LocalOHLCVSource.fetch_bars()`（scripts/kline_analysis_report.py:460-469）SQL **无 `interval` 过滤**，entity 分区混合周期 → BTC 1d/4h 数据集读到同一份"每天 00:00 混入日线 bar"的污染序列。
- canonical 分区列：`event_time` naive TIMESTAMP、`interval` VARCHAR（'1d'/'4h'）；`Timeframe` 枚举值即 `'1d'/'4h'/...`（src/kline_analysis/marketdata/models.py:17-26）。
- 时间戳格式全链路统一 `+00:00` 后缀 ISO，字符串比较/类目匹配成立。
- `ui/server/__init__.py` 存在，`sys.path.insert(0, ROOT/"ui")` 后可 `from server import kline`。
- 静态资产带 `Cache-Control: no-cache`（app.py:70），JS 改动即时生效，无需版本号 bump。
- 历史错标 run `20261209T145236Z`（含 BTC/ETH 错标 1d）与最新 run `20261211T022628Z`（含 BTC/ETH/SOL 错标 1d）为现成验收数据；run 为运行产物，测试对其存在性做 skip 保护。

---

### Task 1: G-K1（H-1）`h()` 布尔属性语义修复 + 默认显示 500 根

**Files:**
- Modify: `ui/web/assets/components.js:3-16`（`h()` 属性循环）
- Modify: `ui/web/assets/views/kline.js:28-29`（`selLimit` 默认选项）
- Create: `tests/e2e/test_ui_kline_browser.py`

> 需求变更（2026-12-11）：默认根数按用户要求为 **500**（原设计 120）。G-K1 验收标准 = UI 所选根数与实际请求一致。

- [ ] **Step 1: 启动验证服务（后台，全程只读）**

```bash
cd /Users/horsenli/Works/ChronoForge
CHRONOFORGE_UI_PORT=8511 uv run --extra ui uvicorn server.app:app --app-dir ui --host 127.0.0.1 --workers 1 --port 8511
```

以 run_in_background 方式运行；探活：`curl -s -o /dev/null -w "%{http_code}" -H "X-CF-UI: 1" http://127.0.0.1:8511/api/health` → 200。

- [ ] **Step 2: 写失败测试（创建 smoke 测试文件骨架 + 第一个用例）**

创建 `tests/e2e/test_ui_kline_browser.py`（完整文件）：

```python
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
```

- [ ] **Step 3: 运行测试确认失败**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：`test_default_limit_is_500` **FAIL**（修复前三个选项均带 `selected` 属性，count==3；value/URL 恰为 500 不红，红在 selected 计数）。

- [ ] **Step 4: 修复 `h()`**

`ui/web/assets/components.js` 属性循环改为：

```js
export function h(tag, attrs = {}, children = []) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") el.className = v;
    else if (k === "text") el.textContent = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2).toLowerCase(), v);
    else if (v === false) continue; // 布尔属性 false = 不设置（selected/disabled/checked…）
    else el.setAttribute(k, v === true ? "" : v); // 布尔属性 true = 空值属性
  }
  for (const c of [].concat(children)) {
    if (c == null) continue;
    el.append(c.nodeType ? c : document.createTextNode(String(c)));
  }
  return el;
}
```

行为核对（已 grep 全量确认）：`selected:` 仅 kline.js:29 一处使用布尔；其余视图均用 property 赋值（`.disabled =`/`.checked =`），本改动不影响它们。

- [ ] **Step 4b: 默认根数改为 500（需求变更）**

`ui/web/assets/views/kline.js:28-29`：

```js
  const selLimit = h("select", {}, [120, 250, 500].map((n) =>
    h("option", { value: String(n), text: `↑ ${n} 根`, selected: n === 500 })));
```

- [ ] **Step 5: 运行测试确认通过**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：1 passed（下拉=500、首笔请求 `limit=500`、selected 属性唯一）。

- [ ] **Step 6: 汇报并等确认后提交**

```bash
git add ui/web/assets/components.js ui/web/assets/views/kline.js tests/e2e/test_ui_kline_browser.py
git commit -m "fix(ui): h() 布尔属性语义 + 默认显示 500 根（审计 G-K1/H-1 + 2026-12-11 显示需求）"
```

---

### Task 2: G-K2（H-4）candlestick tooltip 四值错位修复

**Files:**
- Modify: `ui/web/assets/views/kline.js:154-156`
- Modify: `tests/e2e/test_ui_kline_browser.py`（追加用例）

- [ ] **Step 1: 追加失败测试**

在 `tests/e2e/test_ui_kline_browser.py` 追加（`import re` 已在骨架中）：

```python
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
```

- [ ] **Step 2: 运行确认失败**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py::test_tooltip_ohlc_matches_api -m smoke -v
```

预期：FAIL（O 解析出的是类目索引，与 `b["o"]` 不等）。

- [ ] **Step 3: 修复 tooltip 解构**

`ui/web/assets/views/kline.js` formatter 中 candlestick 分支：

```js
          for (const p of params) {
            if (p.seriesType === "candlestick") {
              const [, o, c, l, hgh] = p.value; // ECharts 内部布局 [xIndex, open, close, low, high]
              lines.push(`O ${o}  C ${c}  L ${l}  H ${hgh}`);
            } else if (p.seriesName === "volume") {
```

（仅替换 `const [o, c, l, hgh] = p.data;` 一行为 `const [, o, c, l, hgh] = p.value;` 并补注释；其余分支不动。）

- [ ] **Step 4: 运行确认通过**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：2 passed。

- [ ] **Step 5: 汇报并等确认后提交**

```bash
git add ui/web/assets/views/kline.js tests/e2e/test_ui_kline_browser.py
git commit -m "fix(ui): kline tooltip OHLC 四值错位——ECharts 内部 [xIndex,o,c,l,h] 五维布局（审计 G-K2/H-4）"
```

---

### Task 3: G-K3（H-2/M-7）json 截断策略：上限 300 + 显式截断标记 + stats 口径

**Files:**
- Modify: `scripts/kline_analysis_report.py`（`DEFAULT_MAX_JSON_ITEMS`、`_build_payload`）
- Modify: `ui/server/kline.py`（`stats()` 返回 `truncated_datasets`）
- Modify: `ui/web/assets/views/kline.js`（`loadStats` 标题提示）
- Create: `tests/unit/test_kline_report_payload.py`
- Create: `tests/unit/test_ui_kline_stats.py`

设计决策（对应门禁"保留近端/可配置，summary 与 json 口径对齐或显式标注截断"）：
- **不改排序**（score 降序，report.md 的 top_pattern 等语义不变，改动面最小）；
- **上限 100 → 300**：覆盖现网最大形态数（实测 SOL 213）并留余量，stats 全扫体积约 2.5 倍（本地毫秒级可承受）；json 体积最坏 ~700KB/数据集；
- **payload 顶层增加 `patterns_truncated`/`signals_truncated` 布尔**：未来再触顶时不再静默，UI 可见。

- [ ] **Step 1: 写脚本侧失败测试**

创建 `tests/unit/test_kline_report_payload.py`（完整文件，沿用 test_kline_report_history.py 的 importlib 加载先例）：

```python
"""报告 payload 截断口径：max_json_items 上限与显式截断标记（审计 H-2）。"""

from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = ROOT / "scripts" / "kline_analysis_report.py"


def _load():
    name = "kline_report_payload_test_module"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


kr = _load()


class _FakeBars(list):
    """最小 BarArray 替身：len/索引/to_struct_arrays。"""

    def to_struct_arrays(self):
        closes = np.array([100.0 + i * 0.1 for i in range(len(self))])
        volumes = np.full(len(self), 1000.0)
        return (None, None, None, closes, volumes)


def _pattern(i: int, n_bars: int) -> SimpleNamespace:
    end_index = min(60 + i, n_bars - 2)  # end_index+delay < n-1 → 待确认 False
    return SimpleNamespace(
        type="double_bottom",
        start_index=max(0, end_index - 40),
        end_index=end_index,
        order=1,
        total_score=0.99 - i * 0.001,  # 分数严格降序
        direction=SimpleNamespace(value="long"),
        segments_count=3,
        volatility=0.1,
        extra_data={},
        has_tentative_points=False,
        sub_scores={},
        start_timestamp=(datetime(2020, 1, 1, tzinfo=UTC) + timedelta(days=i)).timestamp(),
        end_timestamp=(datetime(2020, 2, 1, tzinfo=UTC) + timedelta(days=i)).timestamp(),
    )


def _result(n_bars: int = 600, n_patterns: int = 150) -> SimpleNamespace:
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars = _FakeBars(
        SimpleNamespace(timestamp=base - timedelta(days=n_bars - i))  # UTC-aware，同生产 loader 口径
        for i in range(n_bars)
    )
    ind = SimpleNamespace(
        ema_144=np.full(n_bars, np.nan),
        ema_169=np.full(n_bars, np.nan),
        atr_14_raw=np.full(n_bars, np.nan),
        atr_14=np.full(n_bars, np.nan),
        vegas=None,
        vegas_multi=None,
    )
    return SimpleNamespace(
        bars=bars,
        indicators=ind,
        patterns=[_pattern(i, n_bars) for i in range(n_patterns)],
        signals=[],
        reversal_points=[],
        segments=[],
        envelopes=[],
    )


def _args(cap: int) -> SimpleNamespace:
    return SimpleNamespace(
        min_pattern_score=0.0,
        min_signal_score=0.0,
        min_bars=200,
        replay=False,
        series_bars=120,
        max_json_items=cap,
    )


_RECORD = SimpleNamespace(
    dataset_id="d1",
    source_id="ccxt",
    entity_id="BTCUSDT",
    symbol="BTCUSDT",
    frequency="1d",
    available_from=None,
    available_to=None,
)


def _build(cap: int) -> dict:
    payload, _, _, _ = kr._build_payload(
        record=_RECORD,
        entity="CCXT-BINANCE:BTCUSDT:SPOT",
        result=_result(n_patterns=150),
        args=_args(cap),
        run_id="run_test",
        generated_at=datetime(2026, 12, 11, tzinfo=UTC),
        first_seen_map={},
        first_seen_source="confirmation_delay",
    )
    return payload


def test_payload_marks_truncation_when_capped() -> None:
    """修复前：json 截断为前 100 且无任何标记（KeyError）。"""
    payload = _build(cap=100)
    assert len(payload["patterns"]) == 100
    assert payload["patterns_truncated"] is True
    assert payload["signals_truncated"] is False
    assert payload["summary"]["pattern_count"] == 150  # summary 始终全量口径


def test_payload_not_truncated_within_cap() -> None:
    payload = _build(cap=300)
    assert len(payload["patterns"]) == 150
    assert payload["patterns_truncated"] is False
    assert payload["summary"]["pattern_count"] == 150
```

- [ ] **Step 2: 运行确认失败**

```bash
uv run pytest tests/unit/test_kline_report_payload.py -v
```

预期：`test_payload_marks_truncation_when_capped` **FAIL**（KeyError: 'patterns_truncated'，且 len==100）；`test_payload_not_truncated_within_cap` 现状即通过（150<100 不成立——实际 150>100 会 FAIL len==100，两用例都红）。

- [ ] **Step 3: 修改脚本**

`scripts/kline_analysis_report.py:82`：

```python
DEFAULT_MAX_JSON_ITEMS = 300
```

`scripts/kline_analysis_report.py` `_build_payload` 中 payload 组装段（原 941-971 行区域）：

```python
    patterns_capped = pattern_dicts[: args.max_json_items]
    signals_capped = signal_dicts[: args.max_json_items]

    payload = {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "generated_at": _iso(generated_at),
        "pattern_fwd_events": _pattern_fwd_events(pattern_dicts, closes),
        "dataset": {
            "dataset_id": record.dataset_id,
            "source_id": record.source_id,
            "entity_id": record.entity_id,
            "symbol": record.symbol,
            "canonical_entity": entity,
            "timeframe": record.frequency,
            "available_from": record.available_from,
            "available_to": record.available_to,
        },
        "parameters": {
            "orders": list(DEFAULT_ORDERS),
            "min_pattern_score": args.min_pattern_score,
            "min_signal_score": args.min_signal_score,
            "min_bars": args.min_bars,
            "replay": bool(args.replay),
            "first_seen_source": first_seen_source,
            "pipeline_market_profile": "CRYPTO（create_default_pipeline 默认）",
        },
        "summary": summary,
        "indicators": indicators,
        "structure": structure,
        "patterns": patterns_capped,
        "signals": signals_capped,
        "patterns_truncated": len(patterns) > len(patterns_capped),
        "signals_truncated": len(signals) > len(signals_capped),
        "series": _series_for_report(result, args.series_bars),
    }
```

（仅新增 `patterns_capped/signals_capped` 两行与 payload 末尾两个布尔键；`patterns`/`signals` 变量是截断前的全量对象列表，len 相等性成立——pattern_dicts/signals_dicts 与之一一对应。）

- [ ] **Step 4: 运行确认通过**

```bash
uv run pytest tests/unit/test_kline_report_payload.py tests/unit/test_kline_report_history.py -v
```

预期：全部 passed（含既有 history 用例无回归）。

- [ ] **Step 5: 写 stats() 侧失败测试**

创建 `tests/unit/test_ui_kline_stats.py`（完整文件）：

```python
"""ui/server/kline.py stats() 截断口径测试（server 为包，sys.path 注入 ui/）。"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ui"))

from server import kline as kl  # noqa: E402


@pytest.fixture()
def run_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    rd = tmp_path / "kline_analysis" / "run_x"
    (rd / "datasets").mkdir(parents=True)
    monkeypatch.setattr(kl, "KLINE_DIR", tmp_path / "kline_analysis")
    return rd


def _write_ds(run_dir: Path, key: str, n_patterns: int, truncated: bool) -> None:
    payload = {
        "dataset": {"symbol": key.split("_")[0], "canonical_entity": "E", "timeframe": "1d"},
        "summary": {"trend": "多头", "pattern_count": n_patterns},
        "patterns": [
            {"type": "double_bottom", "type_label": "双重底", "direction": "long",
             "direction_label": "看多", "score": 0.9}
            for _ in range(n_patterns)
        ],
        "signals": [],
        "patterns_truncated": truncated,
        "signals_truncated": False,
    }
    (run_dir / "datasets" / f"{key}.json").write_text(json.dumps(payload), encoding="utf-8")


def test_stats_reports_truncated_datasets(run_dir) -> None:
    """修复前：stats() 无 truncated_datasets 键（KeyError）。"""
    _write_ds(run_dir, "AAA_1d", 3, truncated=True)
    _write_ds(run_dir, "BBB_1d", 3, truncated=False)
    out = kl.stats("run_x")
    assert out["truncated_datasets"] == ["AAA_1d"]
    assert out["scanned_datasets"] == 2
    assert out["rows"][0]["count"] == 6  # 截断标记只做提示，不改计数
```

- [ ] **Step 6: 运行确认失败**

```bash
uv run pytest tests/unit/test_ui_kline_stats.py -v
```

预期：FAIL（KeyError: 'truncated_datasets'）。

- [ ] **Step 7: 修改 stats()**

`ui/server/kline.py` `stats()`（原 197-228 行）整体替换为：

```python
def stats(run_id: str) -> dict[str, Any]:
    """跨 symbol 汇总当前 run 的 patterns（按 形态×方向 计数），并标注 json 截断的数据集。"""
    run_dir = _run_dir(run_id)
    agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    scanned = 0
    truncated: list[str] = []
    for p in (run_dir / "datasets").glob("*.json"):
        data = _read_json(p)
        if data is None:
            continue
        scanned += 1
        if data.get("patterns_truncated") or data.get("signals_truncated"):
            truncated.append(p.stem)
        symbol = data.get("dataset", {}).get("symbol") or p.stem
        for pat in data.get("patterns", []):
            k = (pat.get("type_label") or pat.get("type") or "?",
                 pat.get("direction_label") or pat.get("direction") or "?",
                 pat.get("type") or "?")
            entry = agg.setdefault(k, {"count": 0, "symbols": set(), "max_score": 0.0})
            entry["count"] += 1
            entry["symbols"].add(symbol)
            entry["max_score"] = max(entry["max_score"], float(pat.get("score") or 0))
    rows = [
        {
            "type_label": k[0],
            "type": k[2],
            "direction_label": k[1],
            "count": v["count"],
            "symbols": sorted(v["symbols"]),
            "max_score": round(v["max_score"], 3),
        }
        for k, v in agg.items()
    ]
    rows.sort(key=lambda r: r["count"], reverse=True)
    return {"run_id": run_id, "scanned_datasets": scanned,
            "truncated_datasets": sorted(truncated), "rows": rows}
```

- [ ] **Step 8: 修改前端 stats 标题消费截断提示**

`ui/web/assets/views/kline.js` `loadStats`：

```js
  async function loadStats(runId, seq) {
    const st = await api.get(`/api/kline/stats?run_id=${runId}`);
    if (seq !== undefined && seq !== loadSeq) return;
    const truncNote = st.truncated_datasets?.length
      ? ` · ⚠ ${st.truncated_datasets.length} 个数据集 json 截断`
      : "";
    statsBox.replaceChildren(h("h3", {}, [
      `本 run 形态统计（跨 symbol · ${st.scanned_datasets} 个数据集 · ${st.rows.length} 类）${truncNote}`,
    ]), table(["形态", "方向", "次数", "最高分", "涉及 symbol"], st.rows.map((r) => h("tr", {}, [
      h("td", { text: r.type_label }),
      h("td", { style: `color:${DIR_COLOR[r.direction_label] ?? ""}`, text: r.direction_label }),
      h("td", { class: "num", text: r.count }),
      h("td", { class: "num", text: r.max_score }),
      h("td", { class: "dim", text: r.symbols.slice(0, 4).join(" ") + (r.symbols.length > 4 ? ` …(${r.symbols.length})` : "") }),
    ]))));
  }
```

（`loadStats` 签名加 `seq` 可选参数；`loadAll` 中调用改为 `loadStats(runId, seq);`——seq 形参在 Task 5 的 loadAll 重构中落地，本 Task 先保持 `loadStats(runId)` 兼容调用不报错，Task 5 一并统一。）

- [ ] **Step 9: 运行全部单测确认通过**

```bash
uv run pytest tests/unit/test_kline_report_payload.py tests/unit/test_ui_kline_stats.py tests/unit/test_ui_registry.py tests/unit/test_kline_report_history.py -v
```

预期：全部 passed。

- [ ] **Step 10: 汇报并等确认后提交**

```bash
git add scripts/kline_analysis_report.py ui/server/kline.py ui/web/assets/views/kline.js tests/unit/test_kline_report_payload.py tests/unit/test_ui_kline_stats.py
git commit -m "fix(report): json 截断上限 300 + 显式截断标记，stats 口径同步（审计 G-K3/H-2/M-7）"
```

---

### Task 4A: 需求变更——series 输出 1000 根 + Vegas 2x/4x 上下轨 + envelopes 全保留

> 置于 Task 4 之前：使 Task 4 Step 8 的重跑一次性产出全部新列。改动均为上游 json 产物口径，用户 2026-12-11 确认。

**Files:**
- Modify: `scripts/kline_analysis_report.py`（`DEFAULT_SERIES_BARS`、`_series_for_report`、`_structure_snapshot`）
- Modify: `tests/unit/test_kline_report_payload.py`（扩展 fake + 新用例）

- [ ] **Step 1: 扩展失败测试**

`tests/unit/test_kline_report_payload.py`：`_result` 扩展为带 `with_vegas_multi`/`n_envelopes` 参数（默认值保持 Task 3 行为不变），并追加 `_channel` helper 与新用例：

```python
def _channel(n: int) -> SimpleNamespace:
    vals = np.linspace(40000.0, 60000.0, n)
    return SimpleNamespace(upper=vals + 500, lower=vals - 500, middle=vals,
                           width=np.full(n, np.nan), state=[])


def _result(n_bars: int = 600, n_patterns: int = 150,
            with_vegas_multi: bool = False, n_envelopes: int = 0) -> SimpleNamespace:
    """在 Task 3 版本基础上扩展：vegas_multi 替身与 envelopes 数量（默认行为不变）。"""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    bars = _FakeBars(
        SimpleNamespace(timestamp=base - timedelta(days=n_bars - i))  # UTC-aware，同生产 loader 口径
        for i in range(n_bars)
    )
    vegas_multi = None
    if with_vegas_multi:
        vegas_multi = SimpleNamespace(variants={
            "0.5x": _channel(n_bars), "1x": _channel(n_bars),
            "2x": _channel(n_bars), "4x": _channel(n_bars),
        })
    envelopes = [
        SimpleNamespace(
            start_point=SimpleNamespace(index=100 + i * 10,
                                        timestamp=datetime(2020, 3, 1, tzinfo=UTC) + timedelta(days=i)),
            end_point=SimpleNamespace(index=200 + i * 10,
                                      timestamp=datetime(2020, 4, 1, tzinfo=UTC) + timedelta(days=i)),
            k=1.0 + i, b=50000.0, weight=3, movable_distance=1.0,
            breakout_pivot=None,
        )
        for i in range(n_envelopes)
    ]
    ind = SimpleNamespace(
        ema_144=np.full(n_bars, np.nan),
        ema_169=np.full(n_bars, np.nan),
        atr_14_raw=np.full(n_bars, np.nan),
        atr_14=np.full(n_bars, np.nan),
        vegas=None,
        vegas_multi=vegas_multi,
    )
    return SimpleNamespace(
        bars=bars,
        indicators=ind,
        patterns=[_pattern(i, n_bars) for i in range(n_patterns)],
        signals=[],
        reversal_points=[],
        segments=[],
        envelopes=envelopes,
    )
```

追加用例：

```python
def test_series_includes_vegas_multi_and_all_envelopes() -> None:
    """需求变更 2026-12-11：series 输出 2x/4x 上下轨；envelopes 全保留（原 [-2:] 只剩 2 条）。"""
    result = _result(with_vegas_multi=True, n_envelopes=3)
    payload, _, _, _ = kr._build_payload(
        record=_RECORD,
        entity="CCXT-BINANCE:BTCUSDT:SPOT",
        result=result,
        args=_args(cap=300),
        run_id="run_test",
        generated_at=datetime(2026, 12, 11, tzinfo=UTC),
        first_seen_map={},
        first_seen_source="confirmation_delay",
    )
    s = payload["series"]
    for key in ("vegas_2x_upper", "vegas_2x_lower", "vegas_4x_upper", "vegas_4x_lower"):
        assert key in s, key
        assert any(v is not None for v in s[key]), key
    assert len(payload["structure"]["envelopes"]) == 3
```

- [ ] **Step 2: 运行确认失败**

```bash
uv run pytest tests/unit/test_kline_report_payload.py -v
```

预期：新用例 FAIL（series 无 `vegas_2x_upper` 键 → KeyError；envelopes 仅 2 条）。

- [ ] **Step 3: 修改脚本（三处）**

`scripts/kline_analysis_report.py:78`：

```python
DEFAULT_SERIES_BARS = 1000
```

`_series_for_report`（原 534-574 行）：键元组与返回 dict 增加四列，从 `ind.vegas_multi` 取值：

```python
    multi = ind.vegas_multi if ind is not None else None
    v2 = multi.variants.get("2x") if multi else None
    v4 = multi.variants.get("4x") if multi else None

    return {
        "timestamps": [_iso(bars[i].timestamp) for i in indices],
        "close": [_safe_float(closes[i]) for i in indices],
        "ema_144": [_safe_float(ema_144[i]) for i in indices],
        "ema_169": [_safe_float(ema_169[i]) for i in indices],
        "vegas_upper": [_safe_float(vegas.upper[i]) if vegas else None for i in indices],
        "vegas_middle": [_safe_float(vegas.middle[i]) if vegas else None for i in indices],
        "vegas_lower": [_safe_float(vegas.lower[i]) if vegas else None for i in indices],
        "vegas_2x_upper": [_safe_float(v2.upper[i]) if v2 else None for i in indices],
        "vegas_2x_lower": [_safe_float(v2.lower[i]) if v2 else None for i in indices],
        "vegas_4x_upper": [_safe_float(v4.upper[i]) if v4 else None for i in indices],
        "vegas_4x_lower": [_safe_float(v4.lower[i]) if v4 else None for i in indices],
        "atr_14": [_safe_float(atr_14[i]) for i in indices],
        "volume": [_safe_float(volumes[i]) for i in indices],
    }
```

（空 bars 的早退分支键列表同样补齐四列，保持键集合一致。）

`_structure_snapshot`（原 634-637 行）：

```python
    points = result.reversal_points[-6:]
    segments = result.segments[-3:]
    envelopes = list(result.envelopes)  # 需求变更：全保留，UI 按显示窗口过滤
```

- [ ] **Step 4: 运行确认通过**

```bash
uv run pytest tests/unit/test_kline_report_payload.py tests/unit/test_kline_report_history.py -v
```

预期：全部 passed。

- [ ] **Step 5: 汇报并等确认后提交**

```bash
git add scripts/kline_analysis_report.py tests/unit/test_kline_report_payload.py
git commit -m "feat(report): series 输出 1000 根 + vegas 2x/4x 上下轨 + envelopes 全保留（2026-12-11 显示需求）"
```

---

### Task 4: G-K4（H-3/M-9）根因修复：fetch_bars 按 interval 过滤 + UI 展示真实周期 + 重跑 run

**Files:**
- Modify: `scripts/kline_analysis_report.py`（`LocalOHLCVSource.fetch_bars`，约 460-469 行）
- Modify: `ui/web/assets/views/kline.js`（`loadAll` 增加周期错标提示）
- Create: `tests/unit/test_kline_report_source_interval.py`
- Modify: `tests/e2e/test_ui_kline_browser.py`（追加用例）

- [ ] **Step 1: 写失败单测**

创建 `tests/unit/test_kline_report_source_interval.py`（完整文件）：

```python
"""LocalOHLCVSource.fetch_bars 按 interval 过滤回归（审计 H-3/M-9 根因：
无过滤时 1d 数据集读到混合周期序列——每天 00:00 混入日线 bar）。"""

from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = ROOT / "scripts" / "kline_analysis_report.py"


def _load():
    name = "kline_report_source_test_module"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


kr = _load()


@pytest.fixture()
def hive_glob(tmp_path: Path) -> str:
    """entity=TEST 下并存 interval=1d（20 根日线）与 interval=4h（120 根四小时线）。"""
    base = tmp_path / "canonical" / "OHLCV" / "entity=TEST"
    ingest = pd.Timestamp("2025-01-25")
    daily = pd.DataFrame({
        "event_time": pd.date_range("2025-01-01", periods=20, freq="D"),
        "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0,
        "ingest_timestamp": ingest,
    })
    fourh = pd.DataFrame({
        "event_time": pd.date_range("2025-01-01", periods=120, freq="4h"),
        "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0,
        "ingest_timestamp": ingest,
    })
    (base / "interval=1d").mkdir(parents=True)
    (base / "interval=4h").mkdir(parents=True)
    daily.to_parquet(base / "interval=1d" / "part.parquet")
    fourh.to_parquet(base / "interval=4h" / "part.parquet")
    return (base / "**" / "*.parquet").as_posix()


def test_fetch_bars_filters_by_interval(hive_glob: str) -> None:
    con = duckdb.connect()
    profile = kr.MarketProfile.for_market(kr.Market.CRYPTO)
    src = kr.LocalOHLCVSource(con, hive_glob, "TEST", kr.Timeframe.D1, profile)
    bars = src.fetch_bars(
        "TEST", kr.Timeframe.D1,
        datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 2, 1, tzinfo=UTC),
    )
    ts = [b.timestamp for b in bars]
    assert len(ts) == 20  # 修复前：混合序列 120 根（去重后）
    assert all(t.hour == 0 and t.minute == 0 for t in ts)  # 全部为日线时刻
```

- [ ] **Step 2: 运行确认失败**

```bash
uv run pytest tests/unit/test_kline_report_source_interval.py -v
```

预期：FAIL（len(ts) == 120，且含 4h 时刻）。

- [ ] **Step 3: 修复 fetch_bars**

`scripts/kline_analysis_report.py` `LocalOHLCVSource.fetch_bars`（原 460-469 行）：

```python
        df = self._con.execute(
            """
            SELECT event_time AS timestamp, open, high, low, close, volume,
                   ingest_timestamp
            FROM read_parquet(?, hive_partitioning=1)
            WHERE interval = ? AND event_time >= ? AND event_time < ?
            ORDER BY event_time
            """,
            [self._glob, timeframe.value, _naive_utc(start), _naive_utc(end)],
        ).fetchdf()
```

（仅 WHERE 增加 `interval = ?` 与参数表插入 `timeframe.value`；`self._glob`、去重与未收盘剔除逻辑不动。`timeframe` 取方法入参——pipeline 调用时与注册周期一致。）

- [ ] **Step 4: 运行确认通过**

```bash
uv run pytest tests/unit/test_kline_report_source_interval.py tests/unit/test_kline_report_payload.py -v
```

预期：全部 passed。

- [ ] **Step 5: UI 增加周期错标提示（历史 run 浏览用）**

`ui/web/assets/views/kline.js` `loadAll` 中，`barsData = await api.get(...)` 成功后、`const types = ...` 之前插入：

```js
    if (payload.dataset?.timeframe && barsData.interval !== payload.dataset.timeframe) {
      info.replaceChildren(`${runId} · ${selDataset.options.length} 个数据集 · ⚠ 标注 ${payload.dataset.timeframe}，实际 ${barsData.interval}`);
    }
```

- [ ] **Step 6: 追加 smoke 用例（历史错标 run）**

`tests/e2e/test_ui_kline_browser.py` 追加：

```python
def test_interval_mismatch_warns_on_legacy_run(page) -> None:
    """G-K4：历史错标 run 浏览时 info 显示真实周期（标注 1d，实际 4h）。"""
    runs = _get("/api/kline/runs")["runs"]
    if not any(r["run_id"] == "20261209T145236Z" for r in runs):
        pytest.skip("历史错标 run 已清理")
    _goto_kline(page, "?run=20261209T145236Z&key=CCXT_BTCUSDT_SPOT_OHLCV_1d")
    info = page.evaluate("document.querySelector('#main .st')?.textContent ?? ''")
    assert "实际 4h" in info, info
```

- [ ] **Step 7: 运行 smoke 确认通过**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：3 passed。

- [ ] **Step 8: 重跑 report_kline 生成修正 run（运行产物，不提交）**

```bash
uv run python scripts/kline_analysis_report.py --quiet
```

- [ ] **Step 9: 只读核验新 run 口径（不修改任何数据）**

```bash
.venv/bin/python - <<'PYCODE'
import json
from pathlib import Path
from datetime import datetime
ROOT = Path("/Users/horsenli/Works/ChronoForge")
KL = ROOT / "reports/kline_analysis"
runs = sorted((d for d in KL.iterdir() if d.is_dir() and (d / "manifest.json").exists()
               and d.name[0].isdigit()),  # 排除 full_20261123 等历史命名（字典序在时间戳之后）
              key=lambda d: d.name)[-1]
print("最新 run:", runs.name)
bad = []
btc = {}
for p in sorted((runs / "datasets").glob("*.json")):
    j = json.loads(p.read_text())
    ts = (j.get("series") or {}).get("timestamps") or []
    gaps = sorted(int((datetime.fromisoformat(b) - datetime.fromisoformat(a)).total_seconds())
                  for a, b in zip(ts[-21:], ts[-20:]))
    med = {60: "1m", 300: "5m", 900: "15m", 3600: "1h", 14400: "4h",
           86400: "1d", 604800: "1w"}[gaps[len(gaps) // 2]]
    tf = j["dataset"]["timeframe"]
    if med != tf:
        bad.append((p.stem, tf, med))
    if "BTCUSDT" in p.stem:
        btc[p.stem] = (tf, med, j["summary"]["pattern_count"], j.get("patterns_truncated"))
print("标注≠实际 数据集:", bad if bad else "无")
for k, v in btc.items(): print(k, v)
assert not bad, "仍有错标数据集"
assert btc["CCXT_BTCUSDT_SPOT_OHLCV_1d"][1] == "1d"
assert btc["CCXT_BTCUSDT_SPOT_OHLCV_1d"][1] == btc["CCXT_BTCUSDT_SPOT_OHLCV_1d"][0]
if btc["CCXT_BTCUSDT_SPOT_OHLCV_1d"][2] == btc["CCXT_BTCUSDT_SPOT_OHLCV_4h"][2]:
    # 同 pattern_count 仅在两数据集天然同构时可能出现，记录提示不作硬性失败
    print("提示：BTC 1d 与 4h pattern_count 相同，人工复核形态区间是否一致")
print("OK：口径全部一致")
PYCODE
```

预期：`标注≠实际 数据集: 无`；BTC 1d 实际周期 1d；1d 与 4h 的 pattern_count 不再相同（断言放宽为"若二者仍相同则说明该 symbol 只有单一周期数据"，以 `bad` 空为准）。

- [ ] **Step 10: 汇报并等确认后提交**

```bash
git add scripts/kline_analysis_report.py ui/web/assets/views/kline.js tests/unit/test_kline_report_source_interval.py tests/e2e/test_ui_kline_browser.py
git commit -m "fix(report): fetch_bars 按 interval 过滤——修复 1d 数据集混入混合周期序列的根因（审计 G-K4/H-3/M-9）"
```

（重跑产生的 `reports/kline_analysis/<新 run>` 为运行产物，不提交；历史 run 保留不删。）

---

### Task 5: G-K5（M-1/M-2/M-3/M-4/M-5）前端状态机加固

**Files:**
- Modify: `ui/web/assets/views/kline.js`（`loadDatasets`/`loadAll`/`filtered`/事件绑定/`loadStats`）
- Modify: `tests/e2e/test_ui_kline_browser.py`（追加用例）

- [ ] **Step 1: 追加失败 smoke 用例**

`tests/e2e/test_ui_kline_browser.py` 追加：

```python
def test_signals_sidebar_matches_window(page) -> None:
    """M-1：侧栏 signals 计数 == 时间窗内信号数（修复前计入窗外旧信号）。"""
    runs = _get("/api/kline/runs")["runs"]
    run_id = runs[0]["run_id"]
    key = _get(f"/api/kline/datasets?run_id={run_id}")["datasets"][0]["key"]
    payload = _get(f"/api/kline/patterns?run_id={run_id}&key={key}")
    bars = _get(f"/api/kline/bars?run_id={run_id}&key={key}&limit=500")["bars"]  # 与图表默认窗口一致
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
    bars_b = _get(f"/api/kline/bars?run_id={run_id}&key={key_b}&limit=500")["bars"]  # 与图表默认窗口一致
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
```

- [ ] **Step 2: 运行确认失败**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：`test_signals_sidebar_matches_window`/`test_empty_run_dir_change_keeps_pane_cleared`/`test_preselect_run_and_key`/`test_rapid_dataset_switch_lands_on_last_selection` 中至少 3 个 FAIL（M-1 计数偏大、M-2 复活旧图、M-3 run/key 不匹配；M-4 依赖时序可能偶过——失败不阻塞判断，以修复后确定性通过为准）。

- [ ] **Step 3: 修改 kline.js（五处，逐段给出）**

① `loadDatasets` 预选重排（原 59-70 行）：

```js
  async function loadDatasets() {
    if (params.run && [...selRun.options].some((o) => o.value === params.run)) {
      selRun.value = params.run; // 先切 run，再加载该 run 的数据集
    }
    const runId = selRun.value;
    const ds = (await api.get(`/api/kline/datasets?run_id=${runId}`)).datasets;
    selDataset.replaceChildren(...ds.map((d) =>
      h("option", { value: d.key, text: `${d.symbol} · ${d.timeframe} · ${(d.summary.trend ?? "?")}` })));
    info.replaceChildren(`${runId} · ${ds.length} 个数据集`);
    if (params.key && [...selDataset.options].some((o) => o.value === params.key)) selDataset.value = params.key;
    if (selDataset.options.length) await loadAll();
    else resetPane("该 run 无可用数据集（全部 skipped/error）");
  }
```

② `loadAll` 请求令牌（原 85-102 行整体替换；含 Task 3 的截断提示与 Task 4 的周期提示）：

```js
  let loadSeq = 0;
  async function loadAll() {
    const seq = ++loadSeq;
    const runId = selRun.value, key = selDataset.value, limit = selLimit.value;
    const pl = await api.get(`/api/kline/patterns?run_id=${runId}&key=${key}`);
    if (seq !== loadSeq) return;
    let bd;
    try {
      bd = await api.get(`/api/kline/bars?run_id=${runId}&key=${key}&limit=${limit}`);
    } catch (e) {
      if (seq === loadSeq) resetPane(`bars 获取失败：${e.message}`);
      return;
    }
    if (seq !== loadSeq) return;
    payload = pl;
    barsData = bd;
    if (payload.dataset?.timeframe && barsData.interval !== payload.dataset.timeframe) {
      info.replaceChildren(`${runId} · ${selDataset.options.length} 个数据集 · ⚠ 标注 ${payload.dataset.timeframe}，实际 ${barsData.interval}`);
    }
    const types = [...new Set(payload.patterns.map((p) => p.type_label || p.type))];
    selType.replaceChildren(h("option", { value: "", text: "全部形态" }),
      ...types.map((t) => h("option", { value: t, text: t })));
    renderChart();
    renderSide();
    loadStats(runId, seq).catch((e) => {
      if (seq === loadSeq) statsBox.replaceChildren(
        h("h3", { text: "本 run 形态统计（跨 symbol）" }),
        h("div", { class: "empty", text: `统计加载失败：${e.message}` }));
    });
  }
```

③ `filtered()` signals 时间窗（原 117-119 行）：

```js
    const sigs = payload.signals.filter((s) =>
      (s.time ?? "") >= t0
      && (dir === "全部" || s.direction === dir)
      && (!typ || (s.pattern_label || s.pattern_type) === typ));
```

④ `loadStats` 接收 seq（Task 3 Step 8 的签名已是 `loadStats(runId, seq)`；若 Task 3 时保留了 `runId` 单参版本，此处统一为带 `seq`，与 ② 一致）：

```js
  async function loadStats(runId, seq) {
    const st = await api.get(`/api/kline/stats?run_id=${runId}`);
    if (seq !== undefined && seq !== loadSeq) return;
    /* ……Task 3 Step 8 的标题与表格渲染不变…… */
  }
```

⑤ 事件绑定空态守卫（原 274-278 行）：

```js
  selRun.addEventListener("change", () => loadDatasets().catch((e) => resetPane(String(e))));
  selDataset.addEventListener("change", () => loadAll().catch((e) => resetPane(String(e))));
  selLimit.addEventListener("change", () => loadAll().catch((e) => resetPane(String(e))));
  selDir.addEventListener("change", () => { if (!payload || !barsData) return; renderChart(); renderSide(); });
  selType.addEventListener("change", () => { if (!payload || !barsData) return; renderChart(); renderSide(); });
```

**两处必要配套（执行时实测发现，随本 Task 一并落地）：**

⑥ `resetPane` 必须连同数据一起清——否则 ⑤ 的守卫判断的仍是上一数据集残留，M-2 复活旧图照旧发生：

```js
  function resetPane(msg) {
    payload = null; // 空态必须连同数据一起清，否则 dir/type 过滤守卫失效（M-2）
    barsData = null;
    if (chart) chart.clear();
    /* ……原 UI 清空逻辑不变…… */
  }
```

⑦ 测试 helper `_goto_kline` 加 cache-buster（仅测试侧）：app.js 的 `route()` 用 `replaceState` 清掉地址栏 query，共享 module 级 page 下一次同 hash goto 不再触发导航、停留在上一用例视图；时间戳 query 强制真实文档加载，使各用例独立于执行顺序：

```python
def _goto_kline(page, query: str = "") -> None:
    # hash 带参数时 route() 会 replaceState 清掉 query（app.js），共享 page 的下一次
    # 同 hash goto 将不再触发导航；cache-buster 强制真实加载。
    page.goto(f"{BASE}/?_={time.time_ns()}#/kline{query}", wait_until="networkidle")
    page.wait_for_timeout(3000)
```

（需在测试文件头部补 `import time`。）

- [ ] **Step 4: 运行 smoke 确认通过**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：7 passed。

- [ ] **Step 5: 汇报并等确认后提交**

```bash
git add ui/web/assets/views/kline.js tests/e2e/test_ui_kline_browser.py
git commit -m "fix(ui): 形态浏览器状态机——signals 时间窗/空态守卫/预选重排/请求令牌/统计容错（审计 G-K5/M-1~M-5）"
```

---

### Task 5A: 需求变更——UI 图层增强（Vegas 2x/4x 通道带 + envelope 直线）

> 依赖 Task 4 Step 8 重跑后的新 run（含 vegas_2x/4x 列）；smoke 对旧 run 自动 skip。

**Files:**
- Modify: `ui/web/assets/views/kline.js`（`alignIndicators`、`renderChart` series、新增 helpers）
- Modify: `tests/e2e/test_ui_kline_browser.py`（追加用例）

- [ ] **Step 1: 追加失败 smoke 用例**

`tests/e2e/test_ui_kline_browser.py` 追加：

```python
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
    envs = (payload.get("structure") or {}).get("envelopes") or []
    t0, t1 = bars["bars"][0]["t"], bars["bars"][-1]["t"]
    expected_env = sum(1 for e in envs if e["end_time"] >= t0 and e["start_time"] <= t1)
    _goto_kline(page)
    page.select_option("#main select >> nth=1", key)
    page.wait_for_timeout(2500)
    state = page.evaluate(
        "() => { const el = [...document.querySelectorAll('#main div')]"
        ".find(d => d.style && d.style.height === '440px');"
        "const s = window.echarts.getInstanceByDom(el).getOption().series;"
        "const b2 = s.find(x => x.name === 'vegas2x_band');"
        "return { band2: b2 ? b2.data.filter(v => v != null).length : -1,"
        " envs: s.filter(x => x.name === 'envelope').length }; }"
    )
    assert state["band2"] > 0, state
    assert state["envs"] == expected_env, (state, expected_env)
```

- [ ] **Step 2: 运行确认失败**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：新用例 FAIL（`band2 == -1`，图表无 vegas2x_band series）。

- [ ] **Step 3: 修改 kline.js（三处）**

① `alignIndicators` 的 `out` 键集合扩充（原 285 行）：

```js
  const out = { ema_144: {}, ema_169: {}, vegas_upper: {}, vegas_lower: {}, vegas_middle: {},
    vegas_2x_upper: {}, vegas_2x_lower: {}, vegas_4x_upper: {}, vegas_4x_lower: {} };
```

② 新增两个 helper（放在 `line()` 函数旁）：

```js
function vegasBand(stack, keyU, keyL, color) {
  return [
    { name: `${stack}_base`, type: "line", data: times.map((t) => ind[keyL]?.[t] ?? null),
      stack, lineStyle: { opacity: 0 }, symbol: "none", silent: true, xAxisIndex: 0 },
    { name: `${stack}_band`, type: "line", data: times.map((t) => {
        const u = ind[keyU]?.[t], l = ind[keyL]?.[t];
        return u != null && l != null ? +(u - l).toFixed(2) : null;
      }),
      stack, lineStyle: { opacity: 0 }, areaStyle: { color },
      symbol: "none", silent: true, xAxisIndex: 0 },
  ];
}

function envelopeSeries(pl, times) {
  const t0 = times[0], t1 = times[times.length - 1];
  return ((pl?.structure?.envelopes) ?? [])
    .filter((e) => e.end_time >= t0 && e.start_time <= t1)
    .map((e) => ({
      name: "envelope", type: "line", silent: true, z: 3, symbol: "none",
      data: [
        [e.start_time, +(e.k * e.start_index + e.b).toFixed(2)],
        [e.end_time, +(e.k * e.end_index + e.b).toFixed(2)],
      ],
      lineStyle: { width: Math.min(1 + (e.weight ?? 1) * 0.5, 3), color: "#f8717166" },
    }));
}
```

（`vegasBand`/`envelopeSeries` 定义在 `renderChart` 可见的模块层级；`ind`/`times` 为 `renderChart` 内变量——`vegasBand` 以闭包使用它们，即定义位置在 `renderChart` 内部或通过参数传入。落点：两个 helper 均定义在 `renderChart` 内部，`line()` 保持模块级不变。）

③ `renderChart` series 数组：用 helper 替换手写的 vegas base/band 两段（原 196-203 行），并追加 envelope：

```js
        ...vegasBand("vegas", "vegas_upper", "vegas_lower", "#22d3ee18"),
        ...vegasBand("vegas2x", "vegas_2x_upper", "vegas_2x_lower", "#a3e63518"),
        ...vegasBand("vegas4x", "vegas_4x_upper", "vegas_4x_lower", "#fb923c15"),
        line("vegas_mid", times, ind.vegas_middle, "#22d3ee88"),
        ...envelopeSeries(payload, times),
```

- [ ] **Step 4: 运行 smoke 确认通过**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：8 passed。

- [ ] **Step 5: 汇报并等确认后提交**

```bash
git add ui/web/assets/views/kline.js tests/e2e/test_ui_kline_browser.py
git commit -m "feat(ui): vegas 2x/4x 通道带 + envelope 直线图层（2026-12-11 显示需求）"
```

---

### Task 6: G-K6（M-8）DESIGN.md 与实现对齐 + §13 补记

**Files:**
- Modify: `ui/DESIGN.md`（§7.1 两处、P4 一处、§13 追加一行）

- [ ] **Step 1: §7.1 bars 行补 `run_id` 参数（原 188 行）**

```markdown
| `GET /api/kline/bars?run_id=&key=&limit=` | 最近 N 根 OHLCV + 指标序列（合并 `series` 与 canonical parquet，前端画蜡烛） | `datasets/<key>.json` 提供映射（`dataset.dataset_id`/`canonical_entity`/`timeframe`）→ DuckDB **in-memory** 直扫 `data/canonical/OHLCV` 对应 `entity=/year=/month=` 分区（不依赖 meta/query.duckdb catalog） |
```

- [ ] **Step 2: §7.1 缓存行改为实况（原 191 行）**

```markdown
缓存策略：`datasets` 类型扫描缓存 600s + `refresh=1` 手动重扫；`reports`/`kline` 每次直读（本地文件，毫秒级）；总览实时读。
```

- [ ] **Step 3: P4 详设改为实现实况（原 244-246 行）**

```markdown
- 筛选区：run 下拉（默认最新，支持 `#/kline?run=&key=` 预选）、symbol 单选下拉、方向/形态类型过滤
- 主区：ECharts 蜡烛图（canonical OHLCV 最近 N 根，interval 按 series 间距推断）+ EMA144/169 + Vegas 1x/2x/4x 通道带 + envelope 直线叠层
- 形态层：`patterns` 以 markArea 区间叠加（多空方向着色，区间标签显示类型与分数；点击交互暂未实现）
```

- [ ] **Step 4: §13 追加一行**

```markdown
| 形态浏览器审计修复（M4 后） | 2026-12-11 只读审计（docs/review/2026-12-11-kline-browser-audit.md，NOT READY）按 G-K1~G-K6 修复：h() 布尔属性、tooltip OHLC 五维解构、json 截断上限 300+显式标记、fetch_bars 按 interval 过滤（错标根因）、前端状态机；历史错标 run 保留，口径以新 run 为准 |
```

- [ ] **Step 5: 核对文档内数字与代码一致（只读 grep）**

```bash
grep -n "max_json_items\|300" scripts/kline_analysis_report.py | head -5
grep -n "run_id=&key=" ui/DESIGN.md
```

预期：`DEFAULT_MAX_JSON_ITEMS = 300`；DESIGN.md 含新 bars 行。

- [ ] **Step 6: 汇报并等确认后提交**

```bash
git add ui/DESIGN.md
git commit -m "docs(ui): DESIGN.md 与形态浏览器实现对齐——缓存口径/bars 参数/P4 实况/§13 审计补记（审计 G-K6/M-8）"
```

---

### Task 7: 回归与收尾

**Files:** 无新改动（验证 + 结果汇报）。

- [ ] **Step 1: 静态检查**

```bash
uv run ruff check src scripts ui/server tests/e2e/test_ui_kline_browser.py tests/unit/test_kline_report_payload.py tests/unit/test_ui_kline_stats.py tests/unit/test_kline_report_source_interval.py
uv run mypy src
```

预期：ruff 0 错误（若 `ui/server` 存量告警非本次引入，停下向用户确认归属）；mypy src 与基线一致（0 错误）。

- [ ] **Step 2: 全量 pytest**

```bash
uv run pytest -q
```

预期：全绿（smoke 默认跳过；基线 3,280 passed 基础上 +新增用例，skipped 数不减少）。

- [ ] **Step 3: smoke 全套复跑（服务已在运行）**

```bash
uv run pytest tests/e2e/test_ui_kline_browser.py -m smoke -v
```

预期：8 passed；浏览器手工复核路径：BTC 新 run 下拉仅一个口径正确的 1d 数据集 + tooltip 数值与 API 一致 + Vegas 三层通道带与 envelope 直线可见。

- [ ] **Step 4: 停止验证服务并核对工作区**

```bash
kill <uvicorn pid>   # Task 1 启动的后台任务
git status --porcelain=v1
```

预期：工作区仅剩本计划相关已提交内容（干净）；无运行产物混入。

- [ ] **Step 5: 向用户汇报最终回归结果**

汇报内容：各门禁修复摘要 + pytest/smoke 数字 + 工作区状态；由用户确认后本计划关闭（不 push）。

---

## 自审记录（计划修订后已重新核对）

1. **门禁覆盖**：G-K1→Task 1（验收标准按 2026-12-11 需求更新为"默认 500 且 UI 与请求一致"）；G-K2→Task 2；G-K3（H-2/M-7）→Task 3；G-K4（H-3/M-9）→Task 4；G-K5（M-1~M-5）→Task 5；G-K6（M-8）→Task 6；回归→Task 7。需求变更（1000 生成/500 显示/Vegas 三对/envelope 全保留）→Task 1 默认值、Task 4A（上游，置于重跑前）、Task 5A（UI 图层）。审计 LOW 项（L-1~L-7）不在本轮卡控范围，保持开放。
2. **执行顺序与依赖**：1 → 2 → 3 → 4A → 4（重跑一次性产出全部新列）→ 5 → 5A → 6 → 7。Task 5A 的 smoke 对缺新列的旧 run 自动 skip；Task 4 的历史错标 run 提示用例不依赖新列。
3. **占位符扫描**：无 TBD/TODO/"类似 Task N"；所有代码块完整可粘贴；测试命令均给出预期输出。
4. **一致性**：`loadStats(runId, seq)` 签名在 Task 3 Step 8 与 Task 5 ④ 中统一（Task 3 兼容单参调用，Task 5 落地 seq）；`vegasBand`/`envelopeSeries` 定义在 `renderChart` 内部（闭包使用 `ind`/`times`），`line()` 保持模块级；字段名与后端产出一致（series 新列 `vegas_2x_upper/…`、`structure.envelopes`、`bars.interval`、`stats.truncated_datasets`）。
5. **风险与回退**：G-K4 改变分析口径（修复污染），BTC/ETH 1d 新 run 形态数与历史 run 不可比——预期修正；series_bars 1000 使 json 体积约 +250KB/数据集（stats 全扫 ~30MB、本地秒级）；重跑失败或口径断言不满足时立即停下报告，不得绕过。
