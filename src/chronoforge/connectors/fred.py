"""FRED (Federal Reserve Economic Data) connector（D04 §4.6，DATA-SOURCE-006）。

通过 FRED REST API 获取宏观经济指标：
- `/series/observations` — 系列观测值（NUMBER 类型）
- `/series` — 系列元数据（units / seasonal_adjustment，一次获取并缓存）
- `/release/dates` — 发布日历（备用，当前快照语义直接用观测 vintage）
- 保守限流：120 req/min（FRED 官方限制）

快照语义（revision_supported=0，审计 M7 修订）：
- 增量采集以 realtime_start=今天-`fred_revision_window_days`（默认 60 天）
  请求修订回补窗口，不再每次重拉全 vintage 历史；显式历史回补
  （start 为空或早于窗口）仍用 realtime_start=1776-07-04 取真实 vintage
- FRED 会把早于窗口起点的 vintage 钳制到窗口起点（实测 UNRATE）；
  normalize 对这类钳制行改用保守观察日次日（vintage_date 留空），
  避免 revision_time 随采集日漂移、自然键每天撞新键 → 全量复制
- normalize 对同一 observation 日期仅保留 vintage 最新的一行（= 当前值），
  revision_time 取真实 vintage 日；真实修订发生时才产生新版本行
- units / seasonal_adjustment 取自 `/series` 元数据（不从 observation
  行推断，也不用输出单位码如 LIN1）；历史旧版本由 number_asof 视图
  （rn=1）屏蔽

时间语义（审计 F-09）：
- observation `date` 日期型 → T00:00:00Z
- vintage 日期无时刻 → T23:59:59Z（防 look-ahead）
- vintage = realtime_date；无 vintage → 观察日次日
- continuity_model: RELEASE_SCHEDULE

"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, ClassVar, cast

import httpx

from chronoforge.config.settings import Settings
from chronoforge.connectors.base import (
    CapabilityMatrix,
    DataConnector,
    FetchRequest,
    HealthStatus,
    InstrumentRef,
    RawBatch,
)
from chronoforge.connectors.errors import (
    ProviderError,
    RateLimitError,
    SchemaError,
    TransportError,
)
from chronoforge.connectors.http_obs import HttpObs, observed_event_hooks
from chronoforge.connectors.normalize_stats import note_skip
from chronoforge.connectors.ratelimit import RateLimiter
from chronoforge.models.base import BaseRecord
from chronoforge.models.enums import CanonicalType, QualityStatus
from chronoforge.models.macro import NUMBER
from chronoforge.models.quality import QualityFinding, QualityReport
from chronoforge.security import SecretStr

# FRED 官方限流：120 req/min。令牌桶参数须保证任意 1 分钟窗口内
# 请求数 ≤ 120：worst-case ≈ burst + 60×rate。rate=114/60=1.9 req/s
# （持续 114/min）+ burst=5 → 最坏 ≈119/min，留 1 req 余量。
# 回测证据（2026-12-09，方案 A 并行验收）：旧参数 rate=120/min +
# burst=120 在 4 worker 并行下 1 分钟窗口内可发 240 请求，触发 FRED
# 真实 429（M1SL/M2SL/MICH/PAYEMS 四 dataset RateLimitError FAILED）。
_DEFAULT_RATE = 114.0  # requests per minute（契约 120/min 内留余量）
_DEFAULT_BURST = 5

# FRED realtime 窗口最早允许日（ALFRED vintage 下界）。固定下限请求
# observations，使每条观测回传其真实 vintage（realtime_start），
# 而非被钳制成采集日——快照语义下 revision_time 必须跨重跑稳定。
_REALTIME_START_FLOOR = "1776-07-04"

# FRED 限制：单个 realtime 窗口内 vintage 日期 ≤2000（超出 HTTP 400）；
# /series/vintagedates 单页 ≤1000。长历史序列按前者切窗分页。
_OBS_VINTAGE_WINDOW = 2000
_VINTAGEDATES_PAGE_SIZE = 1000


@dataclass(frozen=True)
class _FREDSettings:
    """FRED 连接器最小配置（向后兼容）。"""

    api_key: str
    http_timeout_s: float = 30.0
    revision_window_days: int = 60


class FREDConnector(DataConnector):
    """FRED 数据连接器（D04 §4.6）。

    Args:
        settings: 配置对象。可以是 Settings（主入口）或 _FREDSettings（向后兼容）。
                  如果为 None，则调用 Settings.load() 自动加载。
    """

    source_id = "fred"

    # D13 L1-2：系列元数据（units/seasonal_adjustment）进程级缓存。
    # build_connector 每 dataset 新建实例，实例级缓存跨 dataset 不生效
    # （93 序列 = 93 次冗余 /series 请求）；同 series_id 元数据恒定，
    # 提升为类级共享。GIL 下 dict 读写安全，竞态至多重复拉一次（正确性不变）。
    _SERIES_META_CACHE: ClassVar[dict[str, dict[str, str]]] = {}

    def __init__(self, settings: Settings | _FREDSettings | None = None) -> None:
        if settings is None:
            settings = Settings.load()

        if isinstance(settings, Settings):
            self._api_key = settings.fred_api_key.get_secret_value()
            self._http_timeout_s = settings.http_timeout_s
            self._revision_window_days = settings.fred_revision_window_days
        else:
            # _FREDSettings backward compat
            key = settings.api_key
            # SecretStr 防误传：httpx 会把 SecretStr 序列化成 "******" 发出
            self._api_key = (
                key.get_secret_value() if isinstance(key, SecretStr) else key
            )
            self._http_timeout_s = settings.http_timeout_s
            self._revision_window_days = settings.revision_window_days

        # 系列元数据（units/seasonal_adjustment）单次获取后缓存（审计 M7）；
        # D13 L1-2：类级共享（见 _SERIES_META_CACHE）
        self._series_meta_cache = FREDConnector._SERIES_META_CACHE
        self._http_obs = HttpObs()
        self._client = self._init_client()
        self._rate_limiter = RateLimiter(
            rate=_DEFAULT_RATE / 60.0,
            burst=_DEFAULT_BURST,
        )

    @property
    def request_count(self) -> int:
        """_ConnectorObs（D13 L7）：HTTP 响应计数。"""
        return self._http_obs.request_count

    @property
    def retry_count(self) -> int:
        """_ConnectorObs（D13 L7）：连接器内部重试计数（本连接器无内部重试）。"""
        return self._http_obs.retry_count

    def _init_client(self) -> httpx.Client:
        """初始化 httpx Client。"""
        return httpx.Client(
            base_url="https://api.stlouisfed.org/fred",
            timeout=self._http_timeout_s,
            event_hooks=observed_event_hooks(self._http_obs),
        )

    def capabilities(self) -> CapabilityMatrix:
        """能力矩阵（D04 §4.6）。"""
        return CapabilityMatrix(
            canonical_types=frozenset({
                CanonicalType.NUMBER,
                CanonicalType.FLOW,
                CanonicalType.MACRO_EVENT,
            }),
            intervals=frozenset(),  # FRED 无 interval 概念
            supports_revision=True,
            supports_websocket=False,
            max_history_days=None,  # 无限制
        )

    def health(self) -> HealthStatus:
        """健康检查（D04 §1）。"""
        import time

        start = time.monotonic()
        try:
            # 简单检查：用已知 series_id 查询近 60 天（月频，响应轻量）。
            # 不传 realtime 下限 → 默认窗口（=今天）的当前快照即可。
            recent_start = (
                datetime.now(UTC).date() - timedelta(days=60)
            ).strftime("%Y-%m-%d")
            self._fetch_observations("UNRATE", obs_start=recent_start)
            elapsed_ms = int((time.monotonic() - start) * 1000)
            return HealthStatus(ok=True, latency_ms=elapsed_ms)
        except Exception as exc:
            elapsed_ms = int((time.monotonic() - start) * 1000)
            return HealthStatus(
                ok=False, latency_ms=elapsed_ms, detail=str(exc)
            )

    def discover(self) -> list[InstrumentRef]:
        """FRED discover 可选（P0 不实现，系列静态注册）。"""
        return []

    def fetch(self, request: FetchRequest) -> Iterator[RawBatch]:
        """获取 FRED 观测值数据（D04 §4.6）。

        窗口选择（D13 L1-1）：request.cursor 非空（续跑轮，历史已在库）
        或 start 落在修订窗口内 → 有界 realtime 窗口（60 天修订捕获，
        免 vintagedates 探测）；显式首回填（无 cursor 且 start 早于窗口）
        → FLOOR 全 vintage 真值。FLOOR→有界切换后，续跑轮对窗口前 vintage
        的旧观测日期会入库一行 clamp 回退行（normalize 取观测次日，键稳定
        不逐日漂移）；as-of 视图按 revision_time 取最大，真 vintage 行不被
        回退行遮挡。

        Args:
            request: 包含 series_id 参数，start/end 为观测时间窗口。

        Yields:
            RawBatch 迭代器。
        """
        series_id = request.params.get("series_id", "")
        if not series_id:
            raise ValueError("fred: series_id is required in request.params")

        obs_start = (
            request.start.strftime("%Y-%m-%d") if request.start else None
        )
        obs_end = (
            request.end.strftime("%Y-%m-%d") if request.end else None
        )

        # 审计 M7：修订回补限制在可配置 realtime 窗口（默认 60 天），
        # 不做每次全历史重拉。显式历史回补仍取全 vintage 真值——否则
        # 历史观测拿不到真实 release_time。
        #
        # D13 L1-1：有界窗口的判定加入 cursor 信号。生产 daily/loop 批次
        # 恒为 backfill 模式 + start=2021（full_window 配置），旧判定
        # 「start 早于窗口 → FLOOR」使 60 天修订窗从未生效（每序列 3-10
        # 次请求：vintagedates 分页 + observations 多窗）。但 request.cursor
        # 非空 = 续跑轮（checkpoint 存在，历史数据已在库）→ 修订捕获语义
        # 成立，走有界窗口；只有显式首回填（无 cursor 且 start 早于窗口）
        # 才取 FLOOR 真 vintage。
        window_start: str | None = None
        realtime_start = _REALTIME_START_FLOOR
        if self._revision_window_days > 0:
            bounded_start = (
                datetime.now(UTC).date()
                - timedelta(days=self._revision_window_days)
            ).isoformat()
            recent_window = (
                request.start is not None
                and request.start.date() >= date.fromisoformat(bounded_start)
            )
            if request.cursor is not None or recent_window:
                window_start = bounded_start
                realtime_start = bounded_start

        metadata = self._fetch_series_metadata(series_id)
        batch = self._fetch_observations(
            series_id,
            obs_start,
            obs_end,
            realtime_start=realtime_start,
            revision_window_start=window_start,
        )
        batch.raw_meta["units"] = metadata["units"]
        batch.raw_meta["seasonal_adjustment"] = metadata["seasonal_adjustment"]
        yield batch

    def _fetch_observations(
        self,
        series_id: str,
        obs_start: str | None = None,
        obs_end: str | None = None,
        realtime_start: str | None = None,
        revision_window_start: str | None = None,
    ) -> RawBatch:
        """请求 FRED observations 端点（D04 §4.6）。

        全 vintage 模式（realtime_start 非空）下，FRED observations 端点
        限制单个 realtime 窗口内 vintage 日期数 ≤ _OBS_VINTAGE_WINDOW（否则
        HTTP 400；该端点会把非 vintage 日的右端也计一个隐式 vintage，故右端
        必须正好落在 vintage 日上）。先取系列 vintage 日期，按上限切窗：
        每窗 [v[i], v[i+N-1]] 含恰 N 个 vintage 日，末窗口右端不封。逐页
        拉取后合并为单个 RawBatch，合并按 (date, realtime_start) 去重，
        交给 normalize 做快照折叠。

        Args:
            series_id: FRED 系列 ID（如 CPIAUCSL, UNRATE）。
            obs_start: 观测起始日期（YYYY-MM-DD）。
            obs_end: 观测结束日期（YYYY-MM-DD）。
            realtime_start: vintage 窗口下界（YYYY-MM-DD）。生产增量路径传
                「今天 - 修订窗口」以限制回补范围；显式历史回补传
                _REALTIME_START_FLOOR 取回每条观测的真实 vintage；
                None 时用 FRED 默认（=采集日，仅健康检查等轻量场景）。
            revision_window_start: 本次使用的有界 realtime 窗口起点
                （YYYY-MM-DD）；None = 全历史 vintage 模式。

        Returns:
            RawBatch 合并后的原始响应。
        """
        windows: list[tuple[str | None, str | None]]
        if revision_window_start is not None and self._window_fits_single(
            revision_window_start
        ):
            # D13 L1-1：有界修订窗口快路径。窗口跨度 ≤ _OBS_VINTAGE_WINDOW
            # 天时，窗口内 vintage 日数上界 = 跨度+1 ≤ 2000 恒成立，
            # 切窗判断可证走单窗 → 免 /series/vintagedates 往返
            # （增量路径每序列省 1 请求；60 天窗口下上界 61）。
            windows = [(realtime_start, None)]
        elif realtime_start:
            vintage_dates = self._fetch_vintage_dates(
                series_id, realtime_start
            )
            if len(vintage_dates) <= _OBS_VINTAGE_WINDOW:
                windows = [(realtime_start, None)]
            else:
                windows = []
                for i in range(0, len(vintage_dates), _OBS_VINTAGE_WINDOW):
                    rt_start = vintage_dates[i]
                    last_idx = min(
                        i + _OBS_VINTAGE_WINDOW, len(vintage_dates)
                    ) - 1
                    # 右端取本窗最后一个 vintage 日（端点隐式 vintage 计数）
                    rt_end = (
                        vintage_dates[last_idx]
                        if last_idx + 1 < len(vintage_dates)
                        else None
                    )
                    windows.append((rt_start, rt_end))
        else:
            windows = [(None, None)]

        merged_payload: dict[str, Any] | None = None
        seen_rows: set[tuple[str, str]] = set()
        merged_rows: list[dict[str, Any]] = []

        for w_start, w_end in windows:
            params: dict[str, Any] = {
                "series_id": series_id,
                "api_key": self._api_key,
                "file_type": "json",
            }
            if obs_start:
                params["observation_start"] = obs_start
            if obs_end:
                params["observation_end"] = obs_end
            if w_start:
                # 全 vintage 历史：同 observation 日期可回多行（每次修订一行），
                # normalize 折叠为当前值快照
                params["realtime_start"] = w_start
            if w_end:
                params["realtime_end"] = w_end

            data = self._get_json("/series/observations", params, series_id)
            if merged_payload is None:
                merged_payload = data
            for row in data.get("observations") or []:
                key = (str(row.get("date", "")), str(row.get("realtime_start", "")))
                if key not in seen_rows:
                    seen_rows.add(key)
                    merged_rows.append(row)

        assert merged_payload is not None  # 至少一个窗口
        merged_payload["observations"] = merged_rows
        return RawBatch(
            endpoint="/series/observations",
            payload=merged_payload,
            raw_meta={
                "http_status": 200,
                "series_id": series_id,
                "realtime_windows": len(windows),
                "revision_window_start": revision_window_start or "",
            },
        )

    def _fetch_series_metadata(self, series_id: str) -> dict[str, str]:
        """取 FRED 系列元数据（units/seasonal_adjustment）并缓存（审计 M7）。

        不从 observation 行推断：FRED observations 的 `units` 是输出单位码
        （如 LIN1），不代表系列口径；`seasonal_adjustment` 也不总是回显。
        改为调用 `/series` 元数据端点一次，后续 fetch 复用缓存。

        Raises:
            ProviderError: 响应缺少 `seriess` 数组（契约不符，不做猜测兜底）。
        """
        cached = self._series_meta_cache.get(series_id)
        if cached is not None:
            return cached

        data = self._get_json(
            "/series",
            {
                "series_id": series_id,
                "api_key": self._api_key,
                "file_type": "json",
            },
            series_id,
        )
        seriess = data.get("seriess")
        if not isinstance(seriess, list) or not seriess:
            raise ProviderError(
                f"fred: /series metadata missing seriess for {series_id}",
                context={
                    "source": "fred",
                    "endpoint": "/series",
                    "series_id": series_id,
                },
            )
        row = seriess[0]
        if not isinstance(row, dict):
            raise ProviderError(
                f"fred: /series metadata malformed for {series_id}",
                context={
                    "source": "fred",
                    "endpoint": "/series",
                    "series_id": series_id,
                },
            )
        metadata = {
            "units": str(row.get("units") or ""),
            "seasonal_adjustment": str(row.get("seasonal_adjustment") or ""),
        }
        self._series_meta_cache[series_id] = metadata
        return metadata

    def _window_fits_single(self, revision_window_start: str) -> bool:
        """有界修订窗口是否可证明单窗（免 vintagedates 探测）。

        窗口跨度（含右端今天）+1 ≤ _OBS_VINTAGE_WINDOW 时，窗口内 vintage
        日数上界不超过 _OBS_VINTAGE_WINDOW，切窗判断恒走单窗。
        """
        try:
            window_start = date.fromisoformat(revision_window_start[:10])
        except ValueError:
            return False
        span_days = (datetime.now(UTC).date() - window_start).days + 1
        return span_days <= _OBS_VINTAGE_WINDOW

    def _fetch_vintage_dates(
        self, series_id: str, realtime_start: str
    ) -> list[str]:
        """分页取回系列在 realtime_start 之后的全部 vintage 日期（升序）。

        /series/vintagedates 单页最多 1000 条，用 offset 翻页。
        """
        dates: list[str] = []
        offset = 0
        while True:
            data = self._get_json(
                "/series/vintagedates",
                {
                    "series_id": series_id,
                    "api_key": self._api_key,
                    "file_type": "json",
                    "realtime_start": realtime_start,
                    "limit": _VINTAGEDATES_PAGE_SIZE,
                    "offset": offset,
                },
                series_id,
            )
            page = data.get("vintage_dates") or []
            dates.extend(page)
            total = int(data.get("count", len(dates)))
            offset += _VINTAGEDATES_PAGE_SIZE
            if not page or offset >= total:
                break
        return dates

    def _get_json(
        self, endpoint: str, params: dict[str, Any], series_id: str = ""
    ) -> dict[str, Any]:
        """执行单次 FRED GET：统一限流、错误映射，返回 JSON dict。"""
        self._rate_limiter.acquire(1)

        try:
            response = self._client.get(endpoint, params=params)
        except httpx.TransportError as e:
            raise TransportError(
                f"fred: {endpoint} request failed: {e}",
                context={
                    "source": "fred",
                    "endpoint": endpoint,
                    "series_id": series_id,
                },
            ) from e

        status_code = response.status_code

        # 错误映射（D04 §3）
        if status_code == 429:
            raise RateLimitError(
                f"fred: rate limited on {endpoint}/{series_id}",
                context={
                    "source": "fred",
                    "endpoint": endpoint,
                    "series_id": series_id,
                },
                retry_after=1,
            )
        if status_code in (401, 403):
            raise ProviderError(
                f"fred: auth failed on {endpoint} series {series_id}",
                context={
                    "source": "fred",
                    "endpoint": endpoint,
                    "status": status_code,
                    "series_id": series_id,
                },
            )
        if status_code >= 400:
            raise ProviderError(
                f"fred: HTTP {status_code} on {endpoint}",
                context={
                    "source": "fred",
                    "endpoint": endpoint,
                    "status": status_code,
                    "series_id": series_id,
                },
            )

        return cast(dict[str, Any], response.json())

    def _fetch_release_dates(self) -> list[dict[str, Any]]:
        """获取 FRED 发布日历（D04 §4.6）。

        Returns:
            发布日历列表。
        """
        self._rate_limiter.acquire(1)

        response = self._client.get(
            "/release/dates",
            params={
                "api_key": self._api_key,
                "file_type": "json",
            },
        )

        if response.status_code != 200:
            raise ProviderError(
                f"fred: HTTP {response.status_code} on release/dates",
                context={
                    "source": "fred",
                    "endpoint": "/release/dates",
                    "status": response.status_code,
                },
            )

        return response.json().get("releasedates", [])  # type: ignore[no-any-return]

    def normalize(self, raw: RawBatch) -> list[BaseRecord]:
        """将 FRED observations 响应转为 NUMBER 记录（D04 §4.6）。

        快照语义（revision_supported=0）：全 vintage 窗口响应中同一
        observation 日期可能有多行，仅归一化 realtime_start 最新的一行；
        输出按 observation 日期升序。

        时间语义（审计 F-09）：
        - observation date → T00:00:00Z
        - vintage 日期 → T23:59:59Z（保守，防 look-ahead）
        - vintage = realtime_date；无 vintage → 观察日次日
        - 个别序列（如 IORB）ALFRED 预置的 realtime_start 可早于观测日，
          此时 release/revision 钳制为 observation_time（vintage_date 保留真值）

        Args:
            raw: RawBatch from fetch().

        Returns:
            list of NUMBER records（每 observation 日期恰一条）。
        """
        if raw.endpoint != "/series/observations":
            raise ValueError(f"fred: unknown endpoint: {raw.endpoint}")

        payload = raw.payload
        if not isinstance(payload, dict):
            return []

        observations = payload.get("observations")
        if not observations or not isinstance(observations, list):
            return []

        # FRED observations 响应不回显 series_id → 从 raw_meta 回退
        series_id = payload.get("series_id") or raw.raw_meta.get("series_id", "")
        # 审计 M7：units/seasonal_adjustment 以 /series 元数据为准（fetch 注入
        # raw_meta）；payload 仅作旧 fixture/直喂响应的兼容回退，不做推断。
        units = str(raw.raw_meta.get("units") or payload.get("units") or "")
        seasonal_adjustment = str(
            raw.raw_meta.get("seasonal_adjustment")
            or payload.get("seasonal_adjustment")
            or ""
        )
        revision_window_start = str(
            raw.raw_meta.get("revision_window_start") or ""
        )

        # 快照折叠（revision_supported=0）：全 vintage 窗口下同一 observation
        # 日期会返回多行（每次修订一行），仅保留 realtime_start 最新的当前值。
        # 空 realtime_start 视为最低优先；同日期同 vintage 保留先出现的行。
        # 折叠后 revision_time=真实 vintage 日 → 跨重跑自然键稳定。
        latest_by_date: dict[str, dict[str, Any]] = {}
        for obs in observations:
            date_key = str(obs.get("date", ""))
            if not date_key:
                note_skip("malformed_row")
                continue
            incumbent = latest_by_date.get(date_key)
            if incumbent is not None:
                # 同一 observation 日期的历史 vintage 行 → 收敛为最新一条
                note_skip("duplicate_observation")
            if incumbent is None or str(obs.get("realtime_start", "")) > str(
                incumbent.get("realtime_start", "")
            ):
                latest_by_date[date_key] = obs

        records: list[NUMBER] = []
        now = datetime.now(UTC).replace(tzinfo=None)

        for date_str in sorted(latest_by_date):
            obs = latest_by_date[date_str]

            value_str = obs.get("value", "")
            realtime_date = str(obs.get("realtime_start", ""))
            if (
                revision_window_start
                and realtime_date == revision_window_start
            ):
                # 有界 realtime 窗口下，FRED 把窗口起点之前仍有效的 vintage
                # 钳制到窗口起点（实测 UNRATE）。直接用作 vintage 会让
                # revision_time 随采集日漂移、自然键每天撞新键 → 全量复制。
                # 真实 vintage 不可知 → 走保守观察日次日（vintage_date 留空）。
                realtime_date = ""

            # 解析 observation 日期 → T00:00:00Z（审计 F-09）
            try:
                year = int(date_str[:4])
                month = int(date_str[5:7])
                day = int(date_str[8:10])
                observation_time = datetime(
                    year=year, month=month, day=day,
                    hour=0, minute=0, second=0
                )
            except (ValueError, IndexError):
                note_skip("malformed_row")
                continue

            # release_time：T23:59:59Z 保守（防 look-ahead）
            if realtime_date and len(realtime_date) >= 10:
                try:
                    r_year = int(realtime_date[:4])
                    r_month = int(realtime_date[5:7])
                    r_day = int(realtime_date[8:10])
                    release_time = datetime(
                        year=r_year, month=r_month, day=r_day,
                        hour=23, minute=59, second=59
                    )
                except (ValueError, IndexError):
                    release_time = observation_time + timedelta(days=1)
            else:
                # 无 realtime_date → 观察日次日
                release_time = observation_time + timedelta(days=1)

            # vintage 早于观测日（ALFRED 预置历史）→ 最早可用于观测时点
            if release_time < observation_time:
                release_time = observation_time

            revision_time = release_time

            # value: "." = missing → None
            if value_str == "." or value_str == "":
                value: float | None = None
            else:
                try:
                    value = float(value_str)
                except (ValueError, TypeError):
                    note_skip("non_numeric_value")
                    continue

            record = NUMBER(
                schema_version="1.0",
                source="fred",
                source_id=series_id,
                source_timestamp=observation_time,
                ingest_timestamp=now,
                raw_record_id=f"fred:{series_id}:{date_str}",
                quality_status=QualityStatus.VALID,
                quality_reason=None,
                observation_time=observation_time,
                release_time=release_time,
                revision_time=revision_time,
                value=value,
                units=units,
                seasonal_adjustment=seasonal_adjustment,
                vintage_date=realtime_date or "",
            )
            records.append(record)

        return list[BaseRecord](records)

    def validate(self, records: list[BaseRecord]) -> QualityReport:
        """验证 NUMBER 记录（D04 §1，委托 quality.rules）。

        P0：基础校验（release_time >= observation_time）。
        """
        findings: list[QualityFinding] = []

        for record in records:
            if not isinstance(record, NUMBER):
                continue

            key = str(record.natural_key())

            # release_time >= observation_time
            if record.release_time < record.observation_time:
                findings.append(QualityFinding(
                    record_key=key,
                    rule_id="Q-TS-001",
                    severity="ERROR",
                    detail=(
                        f"release_time {record.release_time} "
                        f"< observation_time {record.observation_time}"
                    ),
                ))

            # revision_time >= observation_time
            if record.revision_time < record.observation_time:
                findings.append(QualityFinding(
                    record_key=key,
                    rule_id="Q-TS-002",
                    severity="ERROR",
                    detail=(
                        f"revision_time {record.revision_time} "
                        f"< observation_time {record.observation_time}"
                    ),
                ))

        return QualityReport(findings=findings)

    def row_units(self, raw: RawBatch) -> int | None:
        """FRED 观测行单位：``observations`` 数组长度（空列表返回 0）。"""
        payload = raw.payload
        if not isinstance(payload, dict):
            raise SchemaError(
                "fred: payload is not a dict",
                context={"source": "fred", "endpoint": raw.endpoint},
            )
        rows = payload.get("observations")
        if not isinstance(rows, list):
            raise SchemaError(
                "fred: observations is not a list",
                context={"source": "fred", "endpoint": raw.endpoint},
            )
        return len(rows)

    def checkpoint_from(
        self, raw: RawBatch | list[BaseRecord]
    ) -> str | None:
        """从 raw batch 或 records 中提取 checkpoint cursor（D04 §1）。

        返回最后一个观测值的日期字符串（YYYY-MM-DD）。
        """
        if isinstance(raw, RawBatch):
            payload = raw.payload
            if isinstance(payload, dict):
                observations = payload.get("observations", [])
                if observations:
                    last_obs = observations[-1]
                    date_str = last_obs.get("date", "")
                    if date_str:
                        return date_str  # type: ignore[no-any-return]

        elif isinstance(raw, list) and raw and len(raw) > 0:
            last_record = raw[-1]
            if isinstance(last_record, NUMBER):
                return last_record.observation_time.strftime("%Y-%m-%d")

        return None

    def close(self) -> None:
        """关闭 HTTP 客户端。"""
        try:
            self._client.close()
        except Exception:
            pass

    def __del__(self) -> None:
        """确保资源清理。"""
        try:
            self.close()
        except Exception:
            pass
