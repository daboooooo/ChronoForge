#!/usr/bin/env python3
"""美股 5 分钟 K 线波动监控告警。

数据源：
- Yahoo Finance chart API（优先, 走 --proxy 或环境变量 https_proxy）: 5 分钟 K 线含盘前/盘后，
  振幅检查覆盖全部交易时段（美东 04:00–20:00）。curl 请求，无需 key。
- 东财公开 K 线 API（降级, 直连无需 key）: 仅覆盖常规时段（美东 09:30–16:00），
  Yahoo 获取失败时自动降级，此时振幅检查仅在常规开盘时段进行。
  振幅 = (High - Low) / 前一根收盘价 * 100%
  若超过阈值（默认 2%），发出 macOS 语音提醒（say）并循环播放警报音（afplay）。
- OKX xStock（X{SYMBOL}-USDT）5 分钟 K 线：以东方财富收盘价为基准，
  计算偏离 (okx - eastmoney) / eastmoney * 100%，超过偏离阈值（默认 2%）时同样告警。
  OKX 需代理访问：--proxy 显式指定，或自动读取环境变量 https_proxy；东财保持直连。
- 休市时提示距离下一交易时段（盘前 04:00 ET）的剩余时间（自动跳过周末与节假日）。
- 交易时段含节假日与提前收盘日校验（见 HOLIDAY_CALENDAR，每年需追加下一年度数据）。
- 输出经 rich 美化：行情表格、超阈值红色高亮、告警面板；未安装 rich 时降级为纯文本。

用法:
    scripts/.venv/bin/python scripts/stock_alert.py     # 推荐（含 rich 美化）
    python3 scripts/stock_alert.py                      # 无 rich 时纯文本输出
    ... -s TSLA            # 指定股票代码
    ... -t 3               # 振幅告警阈值改为 3%
    ... -d 0.5             # OKX 偏离告警阈值改为 0.5%
    ... -w 60              # 每 60 秒循环监控（Ctrl+C 停止）
    ... --proxy http://127.0.0.1:7897    # 指定代理
    ... --okx-host https://aws.okx.com   # OKX 备用域名

参数:
    -s, --symbol       股票代码（默认 NVDA；OKX 上对应 X{SYMBOL}-USDT）
    -t, --threshold    东财最后一根 5 分钟 K 线振幅告警阈值百分比（默认 2）
    -d, --dev-threshold OKX xStock 相对东财收盘价偏离告警阈值百分比（默认 2）
    --okx-host         OKX API 域名（默认 https://www.okx.com，可换 aws.okx.com 等备用域名）
    --proxy            OKX 请求代理地址（东财始终直连）
    -w, --watch        循环监控间隔秒数，0 或缺省表示只检查一次

代理:
    OKX 在国内网络通常需代理访问。优先级: --proxy > 环境变量 https_proxy > HTTPS_PROXY。
    可先 export https_proxy=http://127.0.0.1:7897 再运行，脚本自动识别。

退出码:
    0  正常（振幅与偏离均未超阈值，或数据不可用）
    1  触发告警（振幅超阈值，或 OKX 偏离超阈值）；监控模式下始终为 0
"""

import argparse
import json
import subprocess
import sys
import time
import urllib.parse
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

try:
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
except ImportError:  # rich 未安装时降级为纯文本输出
    Console = None

_console = Console() if Console else None

# 东财市场代码: 105=纳斯达克, 106=纽交所, 107=美交所
MARKET_IDS = (105, 106, 107)
KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
OKX_HOST = "https://www.okx.com"
ALARM_SOUNDS = (
    "/System/Library/Sounds/Sosumi.aiff",
    "/System/Library/Sounds/Funk.aiff",
    "/System/Library/Sounds/Basso.aiff",
)

# 美股交易日历（NYSE/Nasdaq，美东时间 ET）
#   "全休"  = 法定节假日全天休市（盘前/盘后同样休市）
#   "13:00" = 提前收盘日: 开盘 09:30–13:00，盘后 13:00–17:00
# 常规时段（周一至周五，ET）: 盘前 04:00–09:30, 开盘 09:30–16:00, 盘后 16:00–20:00
# 注意: 每年需追加下一年度数据
HOLIDAY_CALENDAR = {
    # ---- 2026 ----
    "2026-01-01": "全休",   # 元旦
    "2026-01-19": "全休",   # 马丁·路德·金纪念日
    "2026-02-16": "全休",   # 华盛顿诞辰日
    "2026-04-03": "全休",   # 耶稣受难日
    "2026-05-25": "全休",   # 阵亡将士纪念日
    "2026-06-19": "全休",   # 六月节
    "2026-07-03": "全休",   # 独立日补休（7/4 为周六）
    "2026-09-07": "全休",   # 劳工节
    "2026-11-26": "全休",   # 感恩节
    "2026-12-25": "全休",   # 圣诞节
    "2026-11-27": "13:00",  # 感恩节次日提前收盘
    "2026-12-24": "13:00",  # 平安夜提前收盘
    # ---- 2027 ----
    "2027-01-01": "全休",   # 元旦
    "2027-01-18": "全休",   # 马丁·路德·金纪念日
    "2027-02-15": "全休",   # 华盛顿诞辰日
    "2027-03-26": "全休",   # 耶稣受难日
    "2027-05-31": "全休",   # 阵亡将士纪念日
    "2027-06-18": "全休",   # 六月节补休（6/19 为周六）
    "2027-07-05": "全休",   # 独立日补休（7/4 为周日）
    "2027-09-06": "全休",   # 劳工节
    "2027-11-25": "全休",   # 感恩节
    "2027-12-24": "全休",   # 圣诞节补休（12/25 为周六）
    "2027-11-26": "13:00",  # 感恩节次日提前收盘
}


def pick_alarm_sound() -> str | None:
    import os
    for path in ALARM_SOUNDS:
        if os.path.exists(path):
            return path
    return None


def us_session(now: datetime | None = None) -> str:
    """按美东时间判断交易时段: 盘前/开盘/盘后/休市。

    含周末、节假日（HOLIDAY_CALENDAR 全休日）与提前收盘日校验。
    """
    if now is None:
        now = datetime.now(ZoneInfo("America/New_York"))
    holiday = HOLIDAY_CALENDAR.get(now.strftime("%Y-%m-%d"))
    if now.weekday() >= 5 or holiday == "全休":
        return "休市"
    hm = now.hour * 60 + now.minute
    if 4 * 60 <= hm < 9 * 60 + 30:
        return "盘前"
    if holiday:  # 提前收盘日 "HH:MM": 盘后相应提前 4 小时结束
        h, m = map(int, holiday.split(":"))
        early_close = h * 60 + m
        if 9 * 60 + 30 <= hm < early_close:
            return "开盘"
        if early_close <= hm < early_close + 4 * 60:
            return "盘后"
        return "休市"
    if 9 * 60 + 30 <= hm < 16 * 60:
        return "开盘"
    if 16 * 60 <= hm < 20 * 60:
        return "盘后"
    return "休市"


def next_open_countdown(now: datetime | None = None) -> str:
    """休市时计算距离下一交易时段（盘前 04:00 ET）的剩余时间，跳过周末与节假日。"""
    if now is None:
        now = datetime.now(ZoneInfo("America/New_York"))
    cand = now.replace(hour=4, minute=0, second=0, microsecond=0)
    if cand <= now:
        cand += timedelta(days=1)
    while (cand.weekday() >= 5
           or HOLIDAY_CALENDAR.get(cand.strftime("%Y-%m-%d")) == "全休"):
        cand += timedelta(days=1)
    total = int((cand - now).total_seconds())
    return f"{total // 3600}小时{(total % 3600) // 60}分"


def fetch_5m_klines(symbol: str, limit: int = 2, retries: int = 3):
    """获取最近 limit 根 5 分钟 K 线，返回 [(time, open, close, high, low), ...]。"""
    for _ in range(retries):
        bars = _fetch_once(symbol, limit)
        if bars:
            return bars
        time.sleep(1)
    return None


def _fetch_once(symbol: str, limit: int):
    """按 纳斯达克/纽交所/美交所 顺序尝试获取，返回解析后的 K 线列表。"""
    for market in MARKET_IDS:
        params = urllib.parse.urlencode({
            "secid": f"{market}.{symbol}",
            "klt": 5,           # 5 分钟 K 线
            "fqt": 1,
            "fields1": "f1,f2,f3,f4,f5",
            "fields2": "f51,f52,f53,f54,f55",
            "end": "20500101",
            "lmt": limit,
        })
        # Python TLS 指纹会被东财风控断连，curl 可正常访问
        try:
            proc = subprocess.run(
                ["curl", "-s", "--max-time", "10", f"{KLINE_URL}?{params}",
                 "-H", "User-Agent: Mozilla/5.0"],
                capture_output=True, text=True, timeout=15,
            )
            data = json.loads(proc.stdout)
        except Exception:
            time.sleep(1)
            continue
        if not data.get("data") or not data["data"].get("klines"):
            continue
        bars = []
        for line in data["data"]["klines"]:
            t, o, c, h, low = line.split(",")
            bars.append((t, float(o), float(c), float(h), float(low)))
        return bars
    return None


def _fetch_yahoo(symbol: str, limit: int = 2, proxy: str | None = None):
    """Yahoo chart API 5 分钟K线（含盘前/盘后）。

    返回东财格式 [(北京时间, open, close, high, low), ...]。
    通过 curl 请求以避开 Yahoo 对 Python 客户端的 429 限流，失败返回 None，无数据返回 []。
    """
    params = urllib.parse.urlencode({
        "interval": "5m", "range": "1d", "includePrePost": "true",
    })
    cmd = [
        "curl", "-s", "--max-time", "10",
        f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?{params}",
        "-H", "User-Agent: Mozilla/5.0",
    ]
    if proxy:
        cmd += ["-x", proxy]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        data = json.loads(proc.stdout)
    except Exception:
        return None
    results = (data.get("chart") or {}).get("result")
    if not results:
        return None
    result = results[0]
    ts = result.get("timestamp") or []
    quote = result["indicators"]["quote"][0]
    sh = ZoneInfo("Asia/Shanghai")
    bars = []
    for i, t in enumerate(ts):
        o, c, h, low = quote["open"][i], quote["close"][i], quote["high"][i], quote["low"][i]
        if c is None:
            continue
        bars.append((
            datetime.fromtimestamp(t, sh).strftime("%Y-%m-%d %H:%M"),
            float(o), float(c), float(h), float(low),
        ))
    return bars


def fetch_bars(symbol: str, proxy: str | None):
    """优先 Yahoo chart API（覆盖盘前/盘后），失败降级东财（仅常规时段）。

    返回 (bars, source, covers_prepost)；两源均失败返回 (None, None, False)。
    """
    bars = _fetch_yahoo(symbol, proxy=proxy)
    if bars and len(bars) >= 2:
        return bars, "yahoo", True
    if bars is None:
        print("[yahoo] 获取失败，降级东财（仅常规时段）", file=sys.stderr)
    bars = fetch_5m_klines(symbol)
    if bars and len(bars) >= 2:
        return bars, "eastmoney", False
    return None, None, False


def fetch_okx_close(symbol: str, okx_host: str = OKX_HOST,
                    proxy: str | None = None):
    """获取 OKX xStock（X{symbol}-USDT）最新 5 分钟收盘价，失败返回 (None, None)。"""
    inst = f"X{symbol.upper()}-USDT"
    url = f"{okx_host}/api/v5/market/candles?instId={inst}&bar=5m&limit=2"
    cmd = ["curl", "-s", "--max-time", "10", url]
    if proxy:
        cmd += ["-x", proxy]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        data = json.loads(proc.stdout)
    except Exception as e:
        print(f"[OKX] {inst} 请求失败: {e}", file=sys.stderr)
        return None, None
    rows = data.get("data") or []
    if data.get("code") != "0" or not rows:
        print(f"[OKX] {inst} 无数据: {data.get('msg') or '接口异常'}", file=sys.stderr)
        return None, None
    # rows 按时间倒序, 行格式 [ts, open, high, low, close, ...]
    ts, close = rows[0][0], rows[0][4]
    t = datetime.fromtimestamp(int(ts) / 1000, ZoneInfo("Asia/Shanghai"))
    return float(close), t.strftime("%m-%d %H:%M")


def _session_markup(session: str) -> str:
    """交易时段着色: 盘前黄 / 开盘绿 / 盘后紫 / 休市暗灰。"""
    if session.startswith("盘前"):
        return f"[yellow]{session}[/]"
    if session.startswith("开盘"):
        return f"[green]{session}[/]"
    if session.startswith("盘后"):
        return f"[magenta]{session}[/]"
    return f"[dim]{session}[/]"


def _amp_markup(value: float, threshold: float) -> str:
    """振幅标记: 超阈值红色加粗，否则绿色。"""
    style = "bold red" if value > threshold else "green"
    return f"[{style}]{value:.2f}%[/{style}] / 阈值 {threshold:.2f}%"


def _dev_markup(value: float, threshold: float) -> str:
    """偏离标记: 绝对值超阈值红色加粗（带正负号），否则绿色。"""
    style = "bold red" if abs(value) > threshold else "green"
    return f"[{style}]{value:+.2f}%[/{style}] / 阈值 {threshold:.2f}%"


def _alert_panel(title: str, message: str):
    """以红色面板突出告警信息。"""
    _console.print(
        Panel(f"[bold red]{message}[/]", title=f"[bold red]告警 {title}[/]",
              title_align="left", border_style="red")
    )


def check_once(symbol: str, threshold: float, dev_threshold: float,
               okx_host: str, proxy: str | None) -> bool:
    base_session = us_session()
    session = base_session
    if base_session == "休市":
        session += f"（距交易开始 {next_open_countdown()}）"

    bars, source, covers_prepost = fetch_bars(symbol, proxy)
    if not bars or len(bars) < 2:
        msg = (f"[{symbol}/{source or 'eastmoney'}] [{session}] "
               "无 5 分钟 K 线数据（可能已收盘或代码无效）")
        if _console:
            _console.print(f"[yellow]{msg}[/]")
        else:
            print(msg)
        return False

    prev_close = bars[-2][2]
    t, _, close, high, low = bars[-1]
    # K 线时间戳为北京时间, 转美东日期判断是否属于当前交易时段
    bar_et_date = datetime.strptime(t, "%Y-%m-%d %H:%M").replace(
        tzinfo=ZoneInfo("Asia/Shanghai")
    ).astimezone(ZoneInfo("America/New_York")).date()
    today_et_date = datetime.now(ZoneInfo("America/New_York")).date()
    if covers_prepost:  # yahoo: 盘前/盘后/开盘均覆盖
        live_bar = base_session in ("盘前", "开盘", "盘后") and bar_et_date == today_et_date
        note = "" if live_bar else "（数据为上一常规时段，振幅检查跳过）"
    else:               # 东财: 仅常规时段
        live_bar = base_session == "开盘" and bar_et_date == today_et_date
        note = "" if live_bar else (
            "（开盘初期新K线未生成，振幅检查跳过）" if base_session == "开盘"
            else "（东财K线仅覆盖常规时段，振幅检查跳过）"
        )
    amplitude = (high - low) / prev_close * 100

    # OKX xStock 偏离检查（基准为最近常规收盘价, 盘前/盘后亦适用）
    okx_close, okx_t = fetch_okx_close(symbol, okx_host, proxy)
    deviation = (okx_close - close) / close * 100 if okx_close is not None else None

    if _console:
        table = Table(
            title=f"[bold cyan]{symbol}[/] · {_session_markup(session)}",
            title_justify="left",
            show_header=True,
            header_style="bold dim",
        )
        table.add_column("来源")
        table.add_column("K线时间", style="dim")
        table.add_column("价格", justify="right")
        table.add_column("振幅/偏离", justify="right")
        table.add_column("备注", style="dim")
        table.add_row(source, t, f"[bold]{close:.2f}[/]",
                      _amp_markup(amplitude, threshold), note)
        if okx_close is not None:
            table.add_row(f"OKX X{symbol}", okx_t, f"[bold]{okx_close:.2f}[/]",
                          _dev_markup(deviation, dev_threshold), "")
        _console.print(table)
    else:
        print(
            f"[{symbol}/{source}] [{session}] {t} 收盘价 {close:.2f} "
            f"振幅 {amplitude:.2f}% / 阈值 {threshold:.2f}%{note}"
        )
        if okx_close is not None:
            print(
                f"[OKX] X{symbol} {okx_t} 价格 {okx_close:.2f} "
                f"偏离 {deviation:+.2f}% / 阈值 {dev_threshold:.2f}%"
            )

    alerted = False
    if okx_close is not None and abs(deviation) > dev_threshold:
        if _console:
            _alert_panel(
                f"X{symbol}",
                f"OKX 价格 {okx_close:.2f} 偏离 {deviation:+.2f}%，"
                f"超阈值 {dev_threshold:.2f}%（东财基准 {close:.2f}）"
            )
        else:
            print(f"[OKX] !!! X{symbol} 偏离超阈值，触发告警 !!!")
        fire_alert(
            f"Warning! X{symbol} on OKX price {okx_close:.2f} deviates "
            f"{abs(deviation):.1f} percent from eastmoney price {close:.2f}."
        )
        alerted = True

    if live_bar and amplitude > threshold:
        if _console:
            _alert_panel(
                symbol,
                f"振幅 {amplitude:.2f}% 超阈值 {threshold:.2f}%，当前价 {close:.2f}"
            )
        else:
            print(f"[{symbol}] !!! 振幅超阈值，触发告警 !!!")
        fire_alert(
            f"Warning! {symbol} last 5 minute bar range {amplitude:.1f} percent, "
            f"over {threshold:.1f} percent. Current price {close:.2f}."
        )
        alerted = True
    return alerted


def fire_alert(text: str):
    """播放警报音并语音播报。"""
    sound = pick_alarm_sound()
    for _ in range(3):
        if sound:
            subprocess.run(["afplay", sound], check=False)
    subprocess.run(["say", text], check=False)


def main():
    parser = argparse.ArgumentParser(description="美股 5 分钟 K 线波动告警")
    parser.add_argument("-s", "--symbol", default="NVDA", help="股票代码（默认 NVDA）")
    parser.add_argument("-t", "--threshold", type=float, default=2.0,
                        help="振幅告警阈值百分比（默认 2）")
    parser.add_argument("-d", "--dev-threshold", type=float, default=2.0,
                        help="OKX xStock 相对东财价格的偏离告警阈值百分比（默认 2）")
    parser.add_argument("--okx-host", default=OKX_HOST,
                        help=f"OKX API 域名（默认 {OKX_HOST}，可换 aws.okx.com 等备用域名）")
    parser.add_argument("--proxy", default=None,
                        help="OKX 请求代理（如 http://127.0.0.1:7897），默认取环境变量 https_proxy")
    parser.add_argument("-w", "--watch", type=int, default=0,
                        help="循环监控间隔秒数，0 表示只检查一次")
    args = parser.parse_args()

    import os
    proxy = args.proxy or os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY")

    if args.watch <= 0:
        sys.exit(1 if check_once(
            args.symbol, args.threshold, args.dev_threshold,
            args.okx_host, proxy) else 0)

    if _console:
        _console.print(
            f"[bold cyan]开始监控[/] {args.symbol} · 每 {args.watch}s 检查一次 · "
            f"振幅阈值 [bold]{args.threshold:.2f}%[/] · "
            f"偏离阈值 [bold]{args.dev_threshold:.2f}%[/]"
        )
    else:
        print(f"开始监控 {args.symbol}，每 {args.watch} 秒检查一次，"
              f"振幅阈值 {args.threshold}%，偏离阈值 {args.dev_threshold}%")
    try:
        while True:
            try:
                check_once(args.symbol, args.threshold,
                           args.dev_threshold, args.okx_host, proxy)
            except Exception as e:
                print(f"检查出错: {e}", file=sys.stderr)
            time.sleep(args.watch)
    except KeyboardInterrupt:
        print("\n停止监控")


if __name__ == "__main__":
    main()
