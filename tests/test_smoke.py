"""Smoke tests — no network, no database required."""
import datetime
import importlib

import pytest


def test_import():
    import price_cache
    assert hasattr(price_cache, "get_price_data")
    assert hasattr(price_cache, "fetch_bars_bulk_from_local")
    assert hasattr(price_cache, "lookup_ticker_by_name")
    assert hasattr(price_cache, "configure")
    assert hasattr(price_cache, "configure_logging")
    assert hasattr(price_cache, "reconfigure_from_config")
    assert hasattr(price_cache, "close_all_connections")
    assert hasattr(price_cache, "migrate")
    assert hasattr(price_cache, "__version__")


def test_configure_local():
    import price_cache
    # Should not raise; just switches the internal mode flag
    price_cache.configure(remote=False)
    price_cache.close_all_connections()


def test_configure_logging():
    import price_cache
    # Should not raise even if called multiple times
    price_cache.configure_logging(verbose=False)
    price_cache.configure_logging(verbose=True)


def test_get_price_data_blank_ticker():
    import price_cache
    price_cache.configure(remote=False)
    assert price_cache.get_price_data("", "2024-01-01", "2024-01-31") is None
    assert price_cache.get_price_data("   ", "2024-01-01", "2024-01-31") is None
    assert price_cache.get_price_data(None, "2024-01-01", "2024-01-31") is None  # type: ignore[arg-type]


def test_get_price_data_bad_interval():
    import price_cache
    price_cache.configure(remote=False)
    with pytest.raises(ValueError, match="Unsupported interval"):
        price_cache.get_price_data("AAPL", "2024-01-01", "2024-01-31", interval="99x")


def test_fetch_bars_bulk_empty_input():
    import price_cache
    price_cache.configure(remote=False)
    assert price_cache.fetch_bars_bulk_from_local([]) == {}


def test_fetch_bars_bulk_no_local_conn():
    import price_cache
    # remote=True without a local_mirror_path → no local conn → empty result
    price_cache.configure(remote=True)
    result = price_cache.fetch_bars_bulk_from_local([
        ("AAPL", datetime.date(2024, 1, 1), datetime.date(2024, 1, 31)),
    ])
    assert result == {}
    price_cache.configure(remote=False)  # restore for other tests


def test_reconfigure_from_config_empty():
    import price_cache
    # Should not raise on an empty config
    price_cache.reconfigure_from_config({})


def test_reconfigure_from_config_secrets():
    """reconfigure_from_config updates _cache module globals (not the re-exported names in __init__,
    which are string copies captured at import time)."""
    import os
    import price_cache
    import price_cache._cache as _cache
    os.environ.pop("TIINGO_API_KEY", None)
    _cache.TIINGO_API_KEY = ""  # reset
    price_cache.reconfigure_from_config({"secrets": {"tiingo_api_key": "test-key-abc"}})
    assert _cache.TIINGO_API_KEY == "test-key-abc"
    # Env var takes priority — reconfigure should not overwrite when env var is set
    os.environ["TIINGO_API_KEY"] = "env-key"
    price_cache.reconfigure_from_config({"secrets": {"tiingo_api_key": "config-key"}})
    assert _cache.TIINGO_API_KEY == "test-key-abc"  # unchanged; env var blocked update
    os.environ.pop("TIINGO_API_KEY", None)


def test_version():
    import price_cache
    assert isinstance(price_cache.__version__, str)
    assert price_cache.__version__ == "0.1.0"
