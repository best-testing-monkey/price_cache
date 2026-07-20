"""One-time missing-API-key warnings — no network, no database required."""
import datetime
import logging

import pytest

import price_cache._cache as _cache

START = datetime.date(2024, 1, 1)
END = datetime.date(2024, 1, 31)

ALL_KEY_GLOBALS = [
    "TIINGO_API_KEY",
    "FMP_API_KEY",
    "ALPHA_VANTAGE_API_KEY",
    "EODHD_API_KEY",
    "FINNHUB_API_KEY",
]


@pytest.fixture
def no_keys(monkeypatch, caplog):
    """Blank every API key, reset the warned-set, and make caplog see the logger."""
    for name in ALL_KEY_GLOBALS:
        monkeypatch.setattr(_cache, name, "")
    monkeypatch.setattr(_cache, "_no_key_warned", set())
    monkeypatch.setattr(_cache.logger, "propagate", True)
    caplog.set_level(logging.WARNING, logger="price_cache")
    return caplog


def _no_key_warnings(caplog):
    return [r for r in caplog.records if "API key configured" in r.getMessage()]


def test_fetch_tiingo_no_key_no_http(no_keys, monkeypatch):
    def _boom(*args, **kwargs):
        raise AssertionError("HTTP call attempted without an API key")

    monkeypatch.setattr(_cache.requests, "get", _boom)
    assert _cache._fetch_tiingo("SPY", START, END) is None


def test_fetch_tiingo_warns_once(no_keys):
    _cache._fetch_tiingo("SPY", START, END)
    _cache._fetch_tiingo("QQQ", START, END)
    warnings = _no_key_warnings(no_keys)
    assert len(warnings) == 1
    assert "No Tiingo API key configured" in warnings[0].getMessage()
    assert "TIINGO_API_KEY" in warnings[0].getMessage()


def test_fetch_tiingo_with_key_reaches_http(no_keys, monkeypatch):
    calls = []

    def _fake_get(*args, **kwargs):
        calls.append(args)
        raise RuntimeError("stop here")

    monkeypatch.setattr(_cache, "TIINGO_API_KEY", "some-key")
    monkeypatch.setattr(_cache.requests, "get", _fake_get)
    assert _cache._fetch_tiingo("SPY", START, END) is None  # RuntimeError swallowed
    assert len(calls) == 1
    assert _no_key_warnings(no_keys) == []


def test_fallback_chain_warns_once_per_provider(no_keys, monkeypatch):
    def _boom(*args, **kwargs):
        raise AssertionError("HTTP call attempted without an API key")

    monkeypatch.setattr(_cache.requests, "get", _boom)
    monkeypatch.setattr(_cache, "_fetch_yfinance", lambda *a, **k: (None, False))
    monkeypatch.setattr(_cache, "_fetch_stooq", lambda *a, **k: None)

    assert _cache._fetch_with_fallback("SPY", START, END) is None
    messages = [r.getMessage() for r in _no_key_warnings(no_keys)]
    assert len(messages) == 5
    for provider in ["FMP", "Alpha Vantage", "EODHD", "Finnhub", "Tiingo"]:
        assert any(f"No {provider} API key configured" in m for m in messages)

    # A second ticker must not produce any new warnings
    assert _cache._fetch_with_fallback("QQQ", START, END) is None
    assert len(_no_key_warnings(no_keys)) == 5
