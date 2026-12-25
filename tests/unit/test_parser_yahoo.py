"""parse_yahoo / parse_ccxt 解析器单测（MODEL-003.2 + D13 L5）。

覆盖 TC-M-014、边界、失败用例。
"""

import pytest

from chronoforge.exceptions import ProviderError
from chronoforge.models.reference import parse_ccxt, parse_yahoo

# ————————————————————————————————————————————————————————————————
# TC-M-014: 基本解析

def test_tc_m014_basic() -> None:
    """TC-M-014: AAPL → ("AAPL", "AAPL-SPOT", "YAHOO:AAPL:SPOT")。"""
    result = parse_yahoo("AAPL")
    assert result == ("AAPL", "AAPL-SPOT", "YAHOO:AAPL:SPOT")


# ————————————————————————————————————————————————————————————————
# 边界用例

def test_boundary_mixed_case() -> None:
    """边界: 混合大小写 "aapl" → 正确转大写。"""
    result = parse_yahoo("aapl")
    assert result == ("AAPL", "AAPL-SPOT", "YAHOO:AAPL:SPOT")


def test_boundary_with_spaces() -> None:
    """边界: 带空格的 ticker " AAPL " → 正确去空格。"""
    result = parse_yahoo(" AAPL ")
    assert result == ("AAPL", "AAPL-SPOT", "YAHOO:AAPL:SPOT")


def test_boundary_multiple_stocks() -> None:
    """边界: 多个常见 ticker。"""
    for symbol in ["MSFT", "SPY", "GOOGL", "AMZN"]:
        entity_id, instrument_id, market_id = parse_yahoo(symbol)
        assert entity_id == symbol.upper()
        assert instrument_id == f"{symbol.upper()}-SPOT"
        assert market_id == f"YAHOO:{symbol.upper()}:SPOT"


# ————————————————————————————————————————————————————————————————
# 失败用例

def test_failure_empty() -> None:
    """失败: symbol="" → ProviderError。"""
    with pytest.raises(ProviderError):
        parse_yahoo("")


def test_failure_whitespace_only() -> None:
    """失败: symbol="   " → ProviderError。"""
    with pytest.raises(ProviderError):
        parse_yahoo("   ")


def test_failure_none() -> None:
    """失败: symbol=None → ProviderError。"""
    with pytest.raises(ProviderError):
        parse_yahoo(None)  # type: ignore


# ————————————————————————————————————————————————————————————————
# parse_ccxt（D13 L5：ccxt 分区键推导，与 CcxtBridge 写盘 market_id 同构）


def test_ccxt_spot_basic() -> None:
    """BTC/USDT spot → ("BTCUSDT", "BTCUSDT-SPOT", "CCXT-BINANCE:BTCUSDT:SPOT")。"""
    assert parse_ccxt("binance", "BTC/USDT", "spot") == (
        "BTCUSDT", "BTCUSDT-SPOT", "CCXT-BINANCE:BTCUSDT:SPOT"
    )


def test_ccxt_swap_suffix() -> None:
    """BTC/USDT:USDT swap → FUTURES 后缀 + 去斜杠保留冒号（与 normalize
    `_market_suffix` / 写盘 market_id 同构）。"""
    assert parse_ccxt("binance", "BTC/USDT:USDT", "swap") == (
        "BTCUSDT:USDT", "BTCUSDT:USDT-FUTURES", "CCXT-BINANCE:BTCUSDT:USDT:FUTURES"
    )


def test_ccxt_market_type_missing_defaults_spot() -> None:
    """market_type=None → SPOT 回退（_market_suffix 缺失回退一致）。"""
    assert parse_ccxt("okx", "ETH/USDT")[2] == "CCXT-OKX:ETHUSDT:SPOT"


def test_ccxt_uppercase_and_spaces() -> None:
    """边界: 大写 exchange、带空格 symbol（生产清单 ticker 为大写）。"""
    assert parse_ccxt(" BINANCE ", " BTC/USDT ") == (
        "BTCUSDT", "BTCUSDT-SPOT", "CCXT-BINANCE:BTCUSDT:SPOT"
    )


def test_ccxt_symbol_case_preserved_in_market_id() -> None:
    """symbol 段保留原始大小写（与 normalize 写盘严格同构——分区目录名
    大小写敏感，生产清单为大写；小写输入仅影响 entity/instrument 大写
    归一，market_id 段不转换）。"""
    assert parse_ccxt("binance", "btc/usdt") == (
        "BTCUSDT", "BTCUSDT-SPOT", "CCXT-BINANCE:btcusdt:SPOT"
    )


def test_ccxt_failure_empty_symbol() -> None:
    with pytest.raises(ProviderError):
        parse_ccxt("binance", "")


def test_ccxt_failure_empty_exchange() -> None:
    with pytest.raises(ProviderError):
        parse_ccxt("", "BTC/USDT")
