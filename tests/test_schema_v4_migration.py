"""Regression tests for the schema v3->v4 migration.

Sub-daily rows written before the crypto tz fix (see test_dst_fallback.py)
stored yfinance's UTC index mislabeled as America/New_York for 24/7 assets
like crypto -- every such row is silently off by 4-5 hours, not just around
a DST transition. `_migrate_schema` purges interval_minutes<1440 rows on
upgrade to v4 so they get correctly re-fetched under the fixed
`_fetch_yfinance` tz-conversion; daily-or-longer rows are untouched.
"""
import sqlite3

import price_cache._cache as _cache


def _v3_conn() -> sqlite3.Connection:
    """A DB pre-populated as if it were left at schema v3."""
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE prices (
            ticker TEXT NOT NULL, date TEXT NOT NULL,
            interval_minutes INTEGER NOT NULL DEFAULT 1440,
            open REAL, high REAL, low REAL, close REAL, volume INTEGER,
            dividends REAL, stock_splits REAL, market_cap INTEGER,
            PRIMARY KEY (ticker, date, interval_minutes)
        );
        CREATE TABLE fetched_ranges (
            ticker TEXT NOT NULL, fetched_from TEXT NOT NULL, fetched_to TEXT NOT NULL,
            interval_minutes INTEGER NOT NULL DEFAULT 1440,
            UNIQUE(ticker, fetched_from, fetched_to, interval_minutes)
        );
        CREATE TABLE no_data_tickers (ticker TEXT PRIMARY KEY, noted_at TEXT);
        CREATE TABLE ticker_lookup (company_name TEXT PRIMARY KEY, ticker TEXT, searched_at TEXT);
        CREATE TABLE _schema_version (version INTEGER PRIMARY KEY);
        INSERT INTO _schema_version VALUES (3);

        INSERT INTO prices (ticker, date, interval_minutes, close)
            VALUES ('BTC-USD', '2025-11-02 01:00:00', 60, 100.0);
        INSERT INTO prices (ticker, date, interval_minutes, close)
            VALUES ('AAPL', '2025-11-02', 1440, 200.0);
        INSERT INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes)
            VALUES ('BTC-USD', '2025-11-01', '2025-11-03', 60);
        INSERT INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes)
            VALUES ('AAPL', '2025-11-01', '2025-11-03', 1440);
    """)
    conn.commit()
    return conn


def test_migration_purges_sub_daily_rows_only():
    conn = _v3_conn()
    _cache._migrate_schema(conn)

    version = conn.execute("SELECT MAX(version) FROM _schema_version").fetchone()[0]
    assert version == 4

    remaining_prices = conn.execute("SELECT ticker, interval_minutes FROM prices").fetchall()
    assert remaining_prices == [("AAPL", 1440)]

    remaining_ranges = conn.execute(
        "SELECT ticker, interval_minutes FROM fetched_ranges"
    ).fetchall()
    assert remaining_ranges == [("AAPL", 1440)]


def test_migration_is_idempotent():
    conn = _v3_conn()
    _cache._migrate_schema(conn)
    _cache._migrate_schema(conn)  # must not raise or double-purge daily rows
    version = conn.execute("SELECT MAX(version) FROM _schema_version").fetchone()[0]
    assert version == 4
    assert conn.execute("SELECT COUNT(*) FROM prices").fetchone()[0] == 1


def test_fresh_db_initialises_at_v4():
    conn = sqlite3.connect(":memory:")
    _cache._init_schema(conn)
    version = conn.execute("SELECT MAX(version) FROM _schema_version").fetchone()[0]
    assert version == 4
