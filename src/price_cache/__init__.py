"""price_cache — SQLite / PostgreSQL-backed OHLCV price data cache.

Provides a gap-aware, multi-provider price caching layer that stores data in
SQLite (local) or PostgreSQL (remote) and falls back through seven data
sources when the cache is cold.

Quick start (local SQLite)::

    import price_cache

    price_cache.configure(remote=False)
    df = price_cache.get_price_data("AAPL", "2023-01-01", "2023-12-31")

Quick start (PostgreSQL)::

    import price_cache

    price_cache.POSTGRES_URL = "postgresql://user:pass@host/db"
    price_cache.configure(remote=True)
    df = price_cache.get_price_data("AAPL", "2023-01-01", "2023-12-31")

See :mod:`price_cache._cache` for full implementation details.
"""

from price_cache._cache import (  # noqa: F401
    # Configuration
    configure,
    configure_logging,
    reconfigure_from_config,
    close_all_connections,
    # Main data API
    get_price_data,
    fetch_bars_bulk_from_local,
    lookup_ticker_by_name,
    # Migration utility
    migrate,
    # Module-level settings (readable + writable)
    DB_PATH,
    POSTGRES_URL,
    TIINGO_API_KEY,
    FMP_API_KEY,
    ALPHA_VANTAGE_API_KEY,
    EODHD_API_KEY,
    FINNHUB_API_KEY,
)

__version__ = "0.1.0"

__all__ = [
    # Configuration
    "configure",
    "configure_logging",
    "reconfigure_from_config",
    "close_all_connections",
    # Main data API
    "get_price_data",
    "fetch_bars_bulk_from_local",
    "lookup_ticker_by_name",
    # Migration
    "migrate",
    # Settings
    "DB_PATH",
    "POSTGRES_URL",
    "TIINGO_API_KEY",
    "FMP_API_KEY",
    "ALPHA_VANTAGE_API_KEY",
    "EODHD_API_KEY",
    "FINNHUB_API_KEY",
    "__version__",
]
