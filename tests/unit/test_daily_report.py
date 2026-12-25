"""日报 Phase 1 单元测试：交易日/新鲜度矩阵/非交易日跳过。"""

from __future__ import annotations

import json
from datetime import date

import pandas as pd
import pytest

from chronoforge.report import narrative, run_report
from chronoforge.report.freshness import build_freshness, expected_asof


def test_weekly_h41_matrix_by_weekday() -> None:
    # 周一→上周三；周五→本周三（T-2）
    assert expected_asof("weekly_h41", date(2026, 11, 9)) == date(2026, 11, 4)
    assert expected_asof("weekly_h41", date(2026, 11, 13)) == date(2026, 11, 11)
    assert expected_asof("weekly_h41", date(2026, 11, 12)) == date(2026, 11, 4)


def test_trading_lag_two_skips_weekend() -> None:
    assert expected_asof("trading_lag_2", date(2026, 11, 9)) == date(2026, 11, 5)
    assert expected_asof("trading_lag_1", date(2026, 11, 9)) == date(2026, 11, 6)


def test_freshness_marks_lagged_and_missing() -> None:
    rows = build_freshness({"WRESBAL": "2026-10-28", "DXY": "2026-11-06"}, date(2026, 11, 9))
    by_code = {row.code: row for row in rows}
    assert by_code["WRESBAL"].status == "lagged"
    assert by_code["WRESBAL"].lag_days == 7
    assert by_code["DXY"].status == "ok"
    assert by_code["VIXCLS"].status == "missing"
    assert by_code["VIXCLS"].actual is None


def test_non_trading_day_writes_nothing(tmp_path) -> None:
    result = run_report(date(2026, 11, 8), output_dir=tmp_path)
    assert result.status == "skipped"
    assert result.html_path is None
    assert list(tmp_path.iterdir()) == []


def _fail_facts(*_args):
    raise RuntimeError("meta db unavailable")


def test_non_trading_default_backfills_missing_last_trading_day(tmp_path, monkeypatch) -> None:
    """美东非交易日 + 上一交易日日报缺失 → 默认自动回补上一交易日（消除静默跳过）。"""
    import chronoforge.report.pipeline as pipeline

    monkeypatch.setattr(pipeline, "us_report_date", lambda: date(2026, 11, 8))  # 周日
    monkeypatch.setattr(pipeline, "build_facts", _fail_facts)
    result = run_report(output_dir=tmp_path)
    assert result.report_date == date(2026, 11, 6)  # 上一交易日（周五）
    assert result.status == "degraded"  # build_facts 打桩失败 → 显式降级但仍产出
    assert result.html_path == tmp_path / "2026-11-06.html"
    assert result.html_path.exists()
    assert "回补" in result.message


def test_non_trading_default_skips_when_last_trading_day_exists(tmp_path, monkeypatch) -> None:
    """美东非交易日 + 上一交易日日报已存在 → skipped，消息明确『已存在，无需生成』。"""
    import chronoforge.report.pipeline as pipeline

    monkeypatch.setattr(pipeline, "us_report_date", lambda: date(2026, 11, 8))  # 周日
    (tmp_path / "2026-11-06.html").write_text("<html></html>", encoding="utf-8")
    result = run_report(output_dir=tmp_path)
    assert result.status == "skipped"
    assert result.report_date == date(2026, 11, 6)
    assert result.html_path is None
    assert "已存在" in result.message and "无需生成" in result.message
    # 不写任何新文件（不重建 index、不动既有产物）
    assert [p.name for p in tmp_path.iterdir()] == ["2026-11-06.html"]


def test_trading_day_default_generates_for_today(tmp_path, monkeypatch) -> None:
    """美东交易日 → 默认仍生成当日日报（回补不改变交易日行为）。"""
    import chronoforge.report.pipeline as pipeline

    monkeypatch.setattr(pipeline, "us_report_date", lambda: date(2026, 11, 9))  # 周一
    monkeypatch.setattr(pipeline, "build_facts", _fail_facts)
    result = run_report(output_dir=tmp_path)
    assert result.report_date == date(2026, 11, 9)
    assert (tmp_path / "2026-11-09.html").exists()


def test_data_build_failure_still_writes_report(tmp_path, monkeypatch) -> None:
    import chronoforge.report.pipeline as pipeline

    def _boom(day):
        raise RuntimeError("meta db unavailable")

    monkeypatch.setattr(pipeline, "build_facts", _boom)
    result = pipeline.run_report(date(2026, 11, 9), output_dir=tmp_path)
    assert result.status == "degraded"
    assert result.html_path and result.html_path.exists()
    assert result.markdown_path and result.markdown_path.exists()
    assert result.json_path and result.json_path.exists()
    md = result.markdown_path.read_text(encoding="utf-8")
    assert "数据装配失败" in md
    assert "缺失" in md


def test_source_anomaly_flag_is_consumed_as_gap(tmp_path, monkeypatch) -> None:
    """任务一的源侧异常必须是报告侧可读的数据缺口，而不是孤立计数器。"""
    import chronoforge.report.facts as facts
    from chronoforge.storage.meta import MetaStore

    meta = MetaStore(str(tmp_path))
    meta.migrate()
    meta.add_quality_flags(
        [
            {
                "record_key": "normalize-source-anomaly:run-1:1",
                "dataset_id": "fred_series_DGS10",
                "rule_id": "Q-NORM-SRC-ANOMALY",
                "severity": "WARNING",
                "detail": "normalize source anomaly: 1/1 min_units=10",
                "run_id": "run-1",
            },
            {
                "record_key": "normalize-source-anomaly:run-2:1",
                "dataset_id": "fred_series_DGS10",
                "rule_id": "Q-NORM-SRC-ANOMALY",
                "severity": "WARNING",
                "detail": "normalize source anomaly: 2/2 min_units=10",
                "run_id": "run-2",
            },
        ]
    )
    monkeypatch.setattr(facts, "open_meta", lambda settings: meta)
    monkeypatch.setattr(facts.Settings, "load", classmethod(lambda cls: object()))

    anomalies = facts._source_anomalies(date(2026, 11, 9))
    assert len(anomalies) == 1
    assert anomalies[0]["dataset_id"] == "fred_series_DGS10"
    assert anomalies[0]["count"] == 2
    assert anomalies[0]["kind"] == "source_anomaly"


# ── H.4.1 明细拆分（第 4 项）────────────────────────────────────────────
_WEEKS = pd.DatetimeIndex(["2026-10-21", "2026-10-28", "2026-11-04"])


def _series(values: list[float]) -> pd.Series:
    return pd.Series(values, index=_WEEKS, dtype=float)


def _h41_split(
    *, walcl: float = 6_748_000.0, wlad: float = 24_000.0, wltlecl: float = 6_742_000.0
) -> dict:
    """构造自洽的 H.4.1 周度明细（百万美元；RRP 为十亿美元）。"""
    from chronoforge.report import facts

    mod = facts.load_export_module()
    detail = {
        "WLTLECL": _series([6_647_000.0, 6_647_000.0, wltlecl]),
        "WLDLCL": _series([3_950_000.0, 3_950_000.0, 4_022_000.0]),
        "WLAD": _series([22_000.0, 22_000.0, wlad]),
        "WLDACLC": _series([-10_000.0, -10_000.0, -10_000.0]),
        "TERMT": _series([0.0, 0.0, 0.0]),
        "WLRRAL": _series([325_000.0, 325_000.0, 330_000.0]),
        "WLFN": _series([2_360_000.0, 2_360_000.0, 2_376_000.0]),
    }
    districts = {f"D{i}WLFOL": _series([0.0, 0.0, 0.0]) for i in range(1, 13)}
    return mod.compute_h41_detail(
        _series([2_895_000.0, 2_928_000.0, 2_956_000.0]),  # WRESBAL 周均
        _series([815_000.0, 824_000.0, 865_000.0]),  # WTREGEN 周均
        _series([6_648_000.0, 6_650_000.0, walcl]),
        _series([2_295_000.0, 2_300_000.0, 2_305_000.0]),
        _series([2_925_000.0, 2_925_000.0, 2_955_000.0]),
        _series([825_000.0, 825_000.0, 865_000.0]),
        _series([0.2, 0.2, 0.2]),
        detail,
        districts,
    )


def test_h41_detail_splits_other_and_keeps_timing_separate() -> None:
    out = _h41_split()
    by_key = {item["key"]: item for item in out["items"]}
    assert by_key["capital"]["contribution_b"] == pytest.approx(-3.0)
    assert by_key["cash_gap"]["contribution_b"] == pytest.approx(-11.0)
    assert by_key["foreign_repo"]["contribution_b"] == pytest.approx(-5.0)
    assert by_key["other_deposits"]["contribution_b"] == pytest.approx(-2.0)
    assert by_key["other_liabilities"]["contribution_b"] == pytest.approx(-2.0)
    assert out["named_sum_b"] == pytest.approx(-23.0)
    assert out["timing"]["reserve_diff_b"] == pytest.approx(-2.0)
    assert out["timing"]["tga_diff_b"] == pytest.approx(1.0)
    assert out["timing"]["sum_b"] == pytest.approx(-1.0)
    assert out["other_reported_b"] == pytest.approx(-24.0)
    assert out["residual_b"] == pytest.approx(0.0)


def test_h41_detail_reports_nonzero_residual_as_is() -> None:
    # 破坏 WLTLECL 恒等式后，残差必须如实输出，不被抹平。
    out = _h41_split(wlad=26_000.0)
    assert out["residual_b"] == pytest.approx(2.0)
    lines = narrative._h41_split_lines({"h41_detail": out}, out["other_reported_b"])
    assert "残差 +2.0 B" in lines[1]


def test_h41_narrative_has_timing_row_and_wlrral_semantics() -> None:
    out = _h41_split()
    lines = narrative._h41_split_lines({"h41_detail": out}, out["other_reported_b"])
    joined = "\n".join(lines)
    assert "时点核对" in joined
    assert "准备金周均与时点差 -2.0 B" in joined
    assert "残差 +0.0 B" in joined
    assert "WLRRAL" in joined
    assert "两池框架不变" in joined


def test_h41_narrative_degrades_without_detail() -> None:
    lines = narrative._h41_split_lines({"h41_detail": {"error": "H.4.1 明细观测不足两周"}}, -5.0)
    assert lines[0].startswith("H.4.1 明细不可用")


# ── 缺口分类：等发布 vs 需核查 ──────────────────────────────────────────
def _series_gap(code: str) -> dict[str, object]:
    return {
        "kind": "series_lagged",
        "series": code,
        "label": "美元指数",
        "expected_asof": "2026-11-06",
        "actual_asof": "2026-11-05",
        "detail": "比矩阵下限滞后 1 天",
    }


def test_gap_classification_uses_quality_flags_not_dataset_allowlist() -> None:
    from chronoforge.report.freshness import classify_gaps

    gaps = [_series_gap("DXY"), _series_gap("SPX")]
    classify_gaps(gaps, {"YAHOO:DX-Y.NYB:OHLCV:1d"})
    assert [g["category"] for g in gaps] == ["needs_check", "await_release"]
    assert len(gaps) == 2  # 分类不删除任何条目
    assert "上游" in str(gaps[0]["next_step"])
    assert "等待下一次官方发布" in str(gaps[1]["next_step"])


def test_gap_classification_without_flags_treats_lag_as_awaiting_release() -> None:
    from chronoforge.report.freshness import classify_gaps

    gaps = [_series_gap("DXY")]
    classify_gaps(gaps, set())
    assert gaps[0]["category"] == "await_release"


def test_gap_narrative_keeps_both_categories_and_next_steps() -> None:
    from chronoforge.report.freshness import classify_gaps

    gaps = [
        _series_gap("SPX"),
        {
            "kind": "source_anomaly",
            "dataset_id": "YAHOO:DX-Y.NYB:OHLCV:1d",
            "count": 1,
            "last_at": "2026-11-08T13:08:34Z",
            "detail": "reasons={'invalid_bar': 1}",
        },
        {
            "kind": "batch_status",
            "status": "partial",
            "finished_at": "2026-11-08T13:14:50Z",
            "exit_code": 1,
            "detail": "最近一次数据更新批次非成功态",
        },
    ]
    classify_gaps(gaps, {"YAHOO:DX-Y.NYB:OHLCV:1d"})
    facts = {
        "freshness_summary": {
            "core_ok": 7,
            "core_total": 7,
            "total": 17,
            "ok": 16,
            "lagged": 1,
            "missing": 0,
        },
        "batch_status": {
            "status": "partial",
            "finished_at": "2026-11-08T13:14:50Z",
            "exit_code": 1,
        },
        "gaps": gaps,
    }
    lines = narrative._gap_bullets(facts)
    joined = "\n".join(lines)
    assert "未到发布时点（正常）：1 项。" in joined
    assert "源侧数据异常或批次问题（需查）：1 项（另有 1 个非核心数据集自动处理已折叠）。" in joined
    assert joined.count("下一步：") == 3
    assert "YAHOO:DX-Y.NYB:OHLCV:1d" in joined
    assert "等待下一次官方发布" in joined
    assert "检查 var/log/daily_batch.log" in joined


# ── 阶段 A：调度与运维闭环 ────────────────────────────────────────────
def test_calendar_block_marks_early_close_and_next_events() -> None:
    from chronoforge.report import facts

    normal = facts._calendar_block(date(2026, 11, 9))
    assert normal["early_close"] is False
    assert normal["next_early_close"] == "2026-11-27"
    assert normal["next_holiday"] == "2026-11-26"

    early = facts._calendar_block(date(2026, 11, 27))
    assert early["early_close"] is True
    assert early["early_close_time_et"] == "13:00"
    assert early["next_early_close"] == "2026-12-24"


def test_run_report_skips_holiday_without_writing_files(tmp_path) -> None:
    r = run_report(report_day=date(2026, 11, 26), output_dir=tmp_path)
    assert r.status == "skipped"
    assert list(tmp_path.iterdir()) == []


def test_write_set_keeps_previous_products_on_failure(tmp_path, monkeypatch) -> None:
    from chronoforge.report import pipeline

    html = tmp_path / "a.html"
    html.write_text("old", encoding="utf-8")
    md = tmp_path / "b.md"

    real_write = pipeline.Path.write_text

    def flaky(self, content, encoding=None, **kwargs):
        # 临时文件名唯一（<name>.tmp-<pid>-<hex>）：按前缀判定目标文件
        if self.name.startswith("b.md.tmp-"):
            raise OSError("disk full")
        return real_write(self, content, encoding=encoding, **kwargs)

    monkeypatch.setattr(pipeline.Path, "write_text", flaky)
    with pytest.raises(OSError):
        pipeline._write_set({html: "new", md: "new"})
    assert html.read_text(encoding="utf-8") == "old"
    assert not list(tmp_path.glob("a.html.tmp*"))
    assert not list(tmp_path.glob("b.md.tmp*"))
    assert not md.exists()


def test_prune_reports_removes_only_expired(tmp_path) -> None:
    from chronoforge.report.pipeline import _prune_reports

    for day in ("2026-11-09", "2026-01-01"):
        for suffix in (".html", ".md", ".json"):
            (tmp_path / f"{day}{suffix}").write_text("x", encoding="utf-8")
    removed = _prune_reports(tmp_path, date(2026, 11, 9))
    assert removed == ["2026-01-01"]
    assert not (tmp_path / "2026-01-01.html").exists()
    assert (tmp_path / "2026-11-09.json").exists()


def test_prune_reports_removes_orphan_md_html(tmp_path) -> None:
    """只有 md/html 没有 json 的孤儿旧产物也要清理，避免永久滞留。"""
    from chronoforge.report.pipeline import _prune_reports

    (tmp_path / "2026-01-01.md").write_text("x", encoding="utf-8")
    (tmp_path / "2026-01-01.html").write_text("x", encoding="utf-8")
    removed = _prune_reports(tmp_path, date(2026, 11, 9))
    assert removed == ["2026-01-01"]
    assert not (tmp_path / "2026-01-01.md").exists()
    assert not (tmp_path / "2026-01-01.html").exists()


def test_index_lists_reports_and_survives_bad_json(tmp_path) -> None:
    import json

    from chronoforge.report.pipeline import _index_entries
    from chronoforge.report.render import render_index

    good = {
        "report_date": "2026-11-09",
        "status": "generated",
        "metrics": {"reserve": {"level_t": 2.95, "chg_4w_b": -125.0}},
        "freshness_summary": {"core_ok": 7, "core_total": 7},
        "gaps": [],
    }
    (tmp_path / "2026-11-09.json").write_text(json.dumps(good), encoding="utf-8")
    (tmp_path / "2026-11-08.json").write_text("{not json", encoding="utf-8")

    entries = _index_entries(tmp_path)
    assert [item["date"] for item in entries] == ["2026-11-09"]
    html = render_index(entries, date(2026, 11, 9))
    assert "2026-11-09.html" in html
    assert "已生成" in html
    assert "保留最近 180 天" in html


def test_health_reasons_flags_stale_core_and_batch() -> None:
    """数据停更但进程仍成功时，状态必须降级（否则 cron 永远看到 exit 0）。"""
    from chronoforge.report.pipeline import _health_reasons

    facts = {
        "freshness": [
            {"series": "TGA_DAILY", "core": True, "status": "lagged", "lag_days": 12},
            {"series": "EFFR", "core": True, "status": "lagged", "lag_days": 1},
            {"series": "WRESBAL", "core": True, "status": "ok", "lag_days": 0},
            {"series": "DGS10", "core": False, "status": "missing", "lag_days": None},
        ],
        "batch_status": {"status": "partial", "finished_at": "2026-11-08T13:14:50Z"},
    }
    reasons = _health_reasons(facts, date(2026, 11, 19))
    assert any("TGA_DAILY" in item for item in reasons)
    assert any("批次状态 partial" in item for item in reasons)
    assert any("停留在 2026-11-08" in item for item in reasons)
    # 1–2 天发布节奏滞后与「非核心序列缺失」不降级
    assert not any("EFFR" in item for item in reasons)
    assert not any("DGS10" in item for item in reasons)


def test_health_reasons_empty_when_fresh_and_batch_ok() -> None:
    from chronoforge.report.pipeline import _health_reasons

    facts = {
        "freshness": [
            {"series": "WRESBAL", "core": True, "status": "ok", "lag_days": 0},
        ],
        "batch_status": {"status": "success", "finished_at": "2026-11-19T13:00:00Z"},
    }
    assert _health_reasons(facts, date(2026, 11, 19)) == []


def test_health_reasons_accepts_ok_with_warnings() -> None:
    """H-1：批次 ok_with_warnings（仅 PARTIAL 告警）不应把日报标成降级。"""
    from chronoforge.report.pipeline import _health_reasons

    facts = {
        "freshness": [
            {"series": "WRESBAL", "core": True, "status": "ok", "lag_days": 0},
        ],
        "batch_status": {
            "status": "ok_with_warnings",
            "finished_at": "2026-12-17T12:00:00Z",
        },
    }
    assert _health_reasons(facts, date(2026, 12, 17)) == []


# ── H-2：真失败置顶 + 自动处理噪音折叠 ────────────────────────────────
def _arkb_failure_gap() -> dict[str, object]:
    return {
        "kind": "dataset_failed",
        "dataset_id": "sosovalue_etf_us_btc_ARKB_net_inflow",
        "source_id": "sosovalue",
        "status": "FAILED",
        "error_summary": (
            "chunk 88f9b82b fetch failed: ProviderError: sosovalue: "
            "provider error on /etfs/ARKB/history: code=400401 "
            "message=ETF ticker not found: ARKB"
        ),
        "started_at": "2026-12-17T11:14:28.993824Z",
        "failed_count": 3,
        "enabled": True,
    }


def _ccxt_anomaly_gaps(n: int = 17) -> list[dict[str, object]]:
    return [
        {
            "kind": "source_anomaly",
            "dataset_id": f"CCXT:TEST{i:02d}USDT:SPOT:OHLCV:1d",
            "count": 1,
            "last_at": "2026-12-17T00:00:00Z",
            "detail": "reasons={'invalid_bar': 1}",
        }
        for i in range(n)
    ]


def test_run_failures_surfaces_latest_failed_dataset(tmp_path, monkeypatch) -> None:
    """只把「最近一次 run 仍为 FAILED/CANCELLED」的数据集视为当前真失败。"""
    import chronoforge.report.facts as facts
    from chronoforge.storage.meta import MetaStore

    meta = MetaStore(str(tmp_path))
    meta.migrate()
    rows = [
        (
            "run-1", "sosovalue", "sosovalue_etf_us_btc_ARKB_net_inflow",
            "FAILED", "2026-12-16T11:00:00Z",
            "ProviderError: sosovalue: message=ETF ticker not found: ARKB",
        ),
        (
            "run-2", "sosovalue", "sosovalue_etf_us_btc_ARKB_net_inflow",
            "FAILED", "2026-12-17T11:00:00Z",
            "ProviderError: sosovalue: message=ETF ticker not found: ARKB",
        ),
        # 先失败后成功 → 已恢复，不算当前失败
        (
            "run-3", "yahoo", "YAHOO:SPY:OHLCV:1d",
            "FAILED", "2026-12-16T12:00:00Z", "SchemaError: x",
        ),
        (
            "run-4", "yahoo", "YAHOO:SPY:OHLCV:1d",
            "SUCCESS", "2026-12-17T12:00:00Z", None,
        ),
        # 窗口外历史失败 → 不算当前失败
        (
            "run-5", "ccxt", "CCXT:OLD:SPOT:OHLCV:1d",
            "FAILED", "2026-11-01T00:00:00Z", "old failure",
        ),
    ]
    for run_id, source, dataset_id, status, started_at, error_summary in rows:
        meta.connection.execute(
            "INSERT INTO run_log(run_id, source_id, dataset_id, status, started_at, "
            "error_summary, schema_version, code_version, ingest_batch_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (run_id, source, dataset_id, status, started_at,
             error_summary, "1.0", "0.1.0", "batch-1"),
        )
    meta.connection.commit()
    monkeypatch.setattr(facts, "open_meta", lambda settings: meta)
    monkeypatch.setattr(facts.Settings, "load", classmethod(lambda cls: object()))

    failures = facts._run_failures(date(2026, 12, 17))
    assert len(failures) == 1
    gap = failures[0]
    assert gap["kind"] == "dataset_failed"
    assert gap["dataset_id"] == "sosovalue_etf_us_btc_ARKB_net_inflow"
    assert "ETF ticker not found: ARKB" in str(gap["error_summary"])
    assert gap["failed_count"] == 2
    from chronoforge.report.freshness import classify_gaps

    classify_gaps(failures, set())
    assert gap["category"] == "needs_check"


def test_gap_classification_marks_failure_and_fixes_log_hint() -> None:
    from chronoforge.report.freshness import classify_gaps

    failure = _arkb_failure_gap()
    batch_gap: dict[str, object] = {
        "kind": "batch_status",
        "status": "failed",
        "finished_at": "2026-12-17T12:00:00Z",
        "exit_code": 1,
    }
    classify_gaps([failure, batch_gap], set())

    assert failure["category"] == "needs_check"
    assert "error_summary" in str(failure["next_step"])
    step = str(batch_gap["next_step"])
    assert "检查 var/log/daily_batch.log" in step
    assert "var/log/run_batch.log" in step
    assert "error_summary" in step


def test_gap_html_surfaces_failure_and_folds_auto_anomalies() -> None:
    from chronoforge.report.freshness import classify_gaps
    from chronoforge.report.render import _gap_html

    anomalies = _ccxt_anomaly_gaps(17)
    gaps = [
        _arkb_failure_gap(),
        {
            "kind": "series_lagged",
            "series": "TGA_DAILY",
            "label": "TGA（日值）",
            "expected_asof": "2026-12-15",
            "actual_asof": "2026-12-14",
            "detail": "滞后 1 天",
        },
        *anomalies,
    ]
    classify_gaps(gaps, {str(g["dataset_id"]) for g in anomalies})

    html = _gap_html({"gaps": gaps})
    assert "采集失败" in html
    assert "ETF ticker not found: ARKB" in html
    assert "17 个非核心数据集已自动跳过坏行" in html
    assert html.index("ETF ticker not found: ARKB") < html.index("17 个非核心数据集")
    details_start = html.index("<details")
    for gap in anomalies:
        assert html.index(str(gap["dataset_id"])) > details_start


def test_gap_md_lines_collapse_auto_anomalies() -> None:
    from chronoforge.report.freshness import classify_gaps
    from chronoforge.report.render import _gap_md_lines

    anomalies = _ccxt_anomaly_gaps(17)
    gaps = [_arkb_failure_gap(), *anomalies]
    classify_gaps(gaps, {str(g["dataset_id"]) for g in anomalies})

    lines = _gap_md_lines({"gaps": gaps})
    text = "\n".join(lines)
    assert "ETF ticker not found: ARKB" in text
    assert "17 个非核心数据集已自动跳过坏行" in text
    for gap in anomalies:
        assert str(gap["dataset_id"]) not in text


def test_gap_bullets_fold_auto_anomalies_after_failure() -> None:
    from chronoforge.report import narrative
    from chronoforge.report.freshness import classify_gaps

    anomalies = _ccxt_anomaly_gaps(17)
    gaps = [
        _arkb_failure_gap(),
        {
            "kind": "batch_status",
            "status": "failed",
            "finished_at": "2026-12-17T12:00:00Z",
            "exit_code": 1,
        },
        *anomalies,
    ]
    classify_gaps(gaps, {str(g["dataset_id"]) for g in anomalies})
    facts = {
        "freshness_summary": {
            "core_ok": 7, "core_total": 7, "total": 17,
            "ok": 17, "lagged": 0, "missing": 0,
        },
        "batch_status": {
            "status": "failed",
            "finished_at": "2026-12-17T12:00:00Z",
            "exit_code": 1,
        },
        "gaps": gaps,
    }
    lines = narrative._gap_bullets(facts)
    joined = "\n".join(lines)
    assert "采集失败" in joined
    assert "ETF ticker not found: ARKB" in joined
    assert "非核心源侧异常已自动处理 17 个数据集" in joined
    assert joined.index("采集失败") < joined.index("非核心源侧异常已自动处理")
    assert sum(1 for line in lines if "非核心源侧异常已自动处理" in line) == 1
    assert sum(1 for line in lines if "CCXT:TEST" in line) == 0


def test_record_manual_report_result_only_matches_same_et_day(tmp_path) -> None:
    from chronoforge.report import pipeline

    state = tmp_path / "daily_update.json"
    state.write_text(
        json.dumps({"finished_at": "2026-12-24T13:00:00Z", "status": "ok"}),
        encoding="utf-8",
    )
    assert pipeline.record_manual_report_result(date(2026, 12, 23), 0, state) is False
    assert "report" not in json.loads(state.read_text(encoding="utf-8"))

    assert pipeline.record_manual_report_result(date(2026, 12, 24), 2, state) is True
    saved = json.loads(state.read_text(encoding="utf-8"))
    assert saved["status"] == "ok"
    assert saved["report"] == {"exit_code": 2, "status": "degraded"}


def test_chg_normalizes_negative_zero() -> None:
    assert narrative._chg(-0.0) == "+0.0 B"
    from chronoforge.report.render import _chg as render_chg

    assert render_chg(-0.0) == "+0.0"


def test_pool_bullets_fix_tga_sign_and_rrp_wording() -> None:
    facts = {
        "metrics": {
            "three_pool": {
                "levels": {"reserve": 2.996, "tga": 0.85, "onrrp": 0.01},
                "chg_1w": {"reserve": 1.0, "tga": -2.0, "onrrp": 0.2},
                "chg_4w": {"reserve": 10.0, "tga": -66.9, "onrrp": 9.5},
                "latest_date": "2026-12-16",
            },
            "tga": {"daily_asof": "2026-12-22"},
        },
        "charts": {
            "three_pool": {"onrrp_zero": True},
            "tga_daily": {"v": [905.8]},
        },
    }
    lines = narrative._pool_bullets(facts)
    joined = "\n".join(lines)
    assert "+55.8 B" in joined
    assert "-55.8 B" not in joined
    assert "小幅回落" not in joined
    assert "小幅回升" in joined
    assert "零值平台" in joined
    assert any("4 周变化" in line and "2026-12-16" in line for line in lines)


def test_regime_components_include_asof_and_no_negative_zero() -> None:
    from chronoforge.report.render import _regime_components_text

    components = {
        "reserve": {"level_t": 2.996, "zone": "紧张区", "chg4w_b": -10.0},
        "rrp_chg4w_b": -0.0,
        "tga_chg4w_b": -52.6,
        "spread_bp": 2.0,
        "srf_max30d_b": 0.0,
        "vix": 15.0,
        "asof": {"rrp": "2026-12-22", "tga": "2026-12-22"},
    }
    text = _regime_components_text({"components": components})
    assert "-0.0B" not in text
    assert "+0.0B" in text
    assert "2026-12-22" in text


def test_model_output_warns_when_reserve_forecast_target_is_stale() -> None:
    stale_facts = {
        "report_date": "2026-12-24",
        "metrics": {
            "reserve_forecast": {
                "run_date": "2026-11-04",
                "h1": {
                    "target_date": "2026-11-11",
                    "predicted_t": 2.902,
                    "lower_t": 2.8,
                    "upper_t": 3.0,
                },
            }
        },
    }
    text = narrative._model_output_text(stale_facts)
    assert "已过期" in text
    assert "2026-11-11" in text

    fresh_facts = {
        "report_date": "2026-12-24",
        "metrics": {
            "reserve_forecast": {
                "run_date": "2026-12-22",
                "h1": {
                    "target_date": "2026-12-31",
                    "predicted_t": 2.95,
                    "lower_t": 2.8,
                    "upper_t": 3.1,
                },
            }
        },
    }
    assert "已过期" not in narrative._model_output_text(fresh_facts)


def test_event_config_stale_note() -> None:
    assert narrative._event_config_stale_note("2026-11-08", "2026-12-24") != ""
    assert "46 天" in narrative._event_config_stale_note("2026-11-08", "2026-12-24")
    assert narrative._event_config_stale_note("2026-12-20", "2026-12-24") == ""


def test_disabled_dataset_failure_is_info_and_not_flagged_as_action() -> None:
    from chronoforge.report.freshness import classify_gaps
    from chronoforge.report.render import _attention_md_lines, _gap_html

    disabled = _arkb_failure_gap()
    disabled["enabled"] = False
    anomalies = _ccxt_anomaly_gaps(17)
    batch_gap: dict[str, object] = {
        "kind": "batch_status",
        "status": "ok_with_warnings",
        "finished_at": "2026-12-24T13:00:00Z",
        "exit_code": 0,
    }
    gaps = [disabled, batch_gap, *anomalies]
    classify_gaps(gaps, {str(g["dataset_id"]) for g in anomalies})
    assert disabled["category"] == "info"
    assert "已停用" in str(disabled["category_label"])

    facts = {
        "freshness_summary": {
            "core_ok": 7, "core_total": 7, "total": 17,
            "ok": 17, "lagged": 0, "missing": 0,
        },
        "batch_status": batch_gap,
        "gaps": gaps,
    }
    joined = "\n".join(narrative._gap_bullets(facts))
    assert "已停用（无需处理）：1 项。" in joined
    assert "需查" in joined
    assert "（需查）：1 项" in joined
    assert "18 项" not in joined and "19 项" not in joined

    attention = "\n".join(_attention_md_lines(facts))
    assert "需你处理" not in attention
    assert "已停用" in attention and "无需处理" in attention

    html = _gap_html(facts)
    assert "已停用数据集 1 项" in html
    assert "需要你处理" not in html
