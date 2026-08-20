#!/usr/bin/env python3
"""
price_cache — SQLite / PostgreSQL-backed OHLCV price data cache.

Caches data by ``(ticker, date, interval)`` so overlapping or adjacent date
ranges are served from the local database without extra network calls.  Gap
detection ensures only genuinely missing date ranges are fetched.

Fallback chain (in order):
  1. yfinance (adaptive AIMD rate-limiting)
  2. FMP — requires ``FMP_API_KEY``; paid intraday subscription
  3. Alpha Vantage — requires ``ALPHA_VANTAGE_API_KEY``; paid intraday
  4. EODHD — requires ``EODHD_API_KEY``; free tier EOD-only
  5. Finnhub — requires ``FINNHUB_API_KEY``; paid candle subscription
  6. Tiingo — requires ``TIINGO_API_KEY``; free daily only (45 symbols/hr)
  7. Stooq — free, no key, daily / weekly / monthly only

CLI usage::

    price-cache --local-db --fetch AAPL 2020-01-01 2020-12-31
    price-cache --local-db --stats
    price-cache --local-db --migrate
    price-cache --local-db --migrate --dry-run
"""

import argparse
import datetime
import glob
import json
import logging
import os
import random
import re
import sqlite3
import time
from io import StringIO
from typing import Optional, Union

import pandas as pd
import psycopg2
import psycopg2.extras
import requests
import yfinance as yf
from tqdm import tqdm
from yfinance.exceptions import YFPricesMissingError, YFTzMissingError

# Always raise delisted/missing exceptions so we can catch and demote them to
# debug-level ourselves, instead of letting yfinance print logger.error() messages.
yf.config.debug.hide_exceptions = False

logger = logging.getLogger("price_cache")


def configure_logging(verbose: bool = False) -> None:
    """Attach a stream handler to the ``price_cache`` logger.

    Call this once at the start of your script so the library's log messages
    are visible on stderr.  Without it, all ``price_cache`` messages are
    silently discarded (standard Python logging behaviour for unconfigured
    loggers).

    Args:
        verbose: When ``True``, sets the log level to ``DEBUG`` so detailed
            messages about fallback sources, rate limits, and gap detection are
            shown.  When ``False`` (default), only ``WARNING`` and above are
            emitted.

    Example::

        import price_cache
        price_cache.configure_logging(verbose=True)
    """
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG if verbose else logging.WARNING)
    logger.propagate = False


# ---------------------------------------------------------------------------
# Fallback data-source config
# ---------------------------------------------------------------------------

def _load_api_key(env_var: str) -> str:
    """Read an API key from an environment variable.  Returns empty string if absent."""
    return os.environ.get(env_var, "")


TIINGO_API_KEY:        str = _load_api_key("TIINGO_API_KEY")
FMP_API_KEY:           str = _load_api_key("FMP_API_KEY")
ALPHA_VANTAGE_API_KEY: str = _load_api_key("ALPHA_VANTAGE_API_KEY")
EODHD_API_KEY:         str = _load_api_key("EODHD_API_KEY")
FINNHUB_API_KEY:       str = _load_api_key("FINNHUB_API_KEY")

DB_PATH = os.path.join("data", "yfd_prices.db")
"""Default path for the local SQLite price database."""

POSTGRES_URL = ""
"""PostgreSQL connection URL.  Set via ``config.json`` or :func:`reconfigure_from_config`."""

NO_DATA_TTL_SECONDS = 3600
"""TTL (seconds) for ``no_data_tickers`` markers before they're treated as stale.

Provider outages (rate limits, a flaky endpoint, one bad day) are usually
transient. Without a TTL, a single failed fetch permanently blacklists a
ticker in ``get_price_data`` even after the provider recovers and the local
DB already has cached prices for it — a marker written once poisons every
future call forever. Expired markers are purged lazily (self-healing) the
next time they're read, so no migration or background job is needed.
"""

# Default to remote PostgreSQL; call configure(remote=False) for local SQLite.
_remote_mode: bool = True
_local_mirror_path: str | None = None  # when set alongside remote=True, enables 3-tier cache


def configure(remote: bool = True, local_mirror_path: str | None = None) -> None:
    """Switch between remote PostgreSQL (default) and local SQLite.

    Call this before any database operation — typically at the start of your
    ``main()`` function.

    Args:
        remote: When ``True`` (default), all reads and writes go to the
            PostgreSQL database identified by :data:`POSTGRES_URL`.  When
            ``False``, a local SQLite file at :data:`DB_PATH` is used instead.
        local_mirror_path: Optional path to a local SQLite database file.
            When provided *alongside* ``remote=True``, enables the three-tier
            cache strategy:

            1. **Local SQLite** (``local_mirror_path``) — checked first; fastest.
            2. **Remote PostgreSQL** — checked on a local miss.
            3. **External API** — called when remote also lacks the data.

            New API fetches are written to both stores so the local mirror stays
            in sync.  Pass ``None`` (default) to disable the local mirror.

    Example::

        import price_cache

        # Local SQLite only (no PostgreSQL required):
        price_cache.configure(remote=False)

        # Remote PostgreSQL only:
        price_cache.POSTGRES_URL = "postgresql://user:pass@host/db"
        price_cache.configure(remote=True)

        # Three-tier (local mirror + remote):
        price_cache.configure(remote=True, local_mirror_path="data/yfd_prices.db")
    """
    global _remote_mode, _local_mirror_path, _pg_connection
    _remote_mode = remote
    _local_mirror_path = local_mirror_path
    _connections.clear()
    _pg_connection = None


def reconfigure_from_config(cfg: dict) -> None:
    """Apply settings from a loaded config dict, overriding module defaults.

    This is the recommended way to propagate ``config.json`` values (loaded via
    :func:`price_cache._config.load_config`) into the cache module.  Call it
    in ``main()`` after loading config but before any DB or API operations.

    Environment variables always take priority over config file values.

    Args:
        cfg: Config dict with the following optional top-level keys:

            ``secrets`` (dict):
                API keys to override the environment-variable defaults.

                .. code-block:: json

                    {
                      "tiingo_api_key": "...",
                      "fmp_api_key": "...",
                      "alpha_vantage_api_key": "...",
                      "eodhd_api_key": "...",
                      "finnhub_api_key": "..."
                    }

            ``database`` (dict):
                ``postgres_url`` — PostgreSQL connection string.  Setting this
                triggers a reconnect on the next database access.

            ``paths`` (dict):
                ``yfd_db`` — Override the default local SQLite path
                (:data:`DB_PATH`).

    Example::

        from price_cache._config import load_config
        import price_cache

        cfg = load_config("config.json")
        price_cache.reconfigure_from_config(cfg)
        price_cache.configure(remote=False)
    """
    global TIINGO_API_KEY, FMP_API_KEY, ALPHA_VANTAGE_API_KEY
    global EODHD_API_KEY, FINNHUB_API_KEY, POSTGRES_URL, DB_PATH
    global _pg_connection

    secrets = cfg.get("secrets", {})
    if not os.environ.get("TIINGO_API_KEY") and secrets.get("tiingo_api_key"):
        TIINGO_API_KEY = secrets["tiingo_api_key"]
    if not os.environ.get("FMP_API_KEY") and secrets.get("fmp_api_key"):
        FMP_API_KEY = secrets["fmp_api_key"]
    if not os.environ.get("ALPHA_VANTAGE_API_KEY") and secrets.get("alpha_vantage_api_key"):
        ALPHA_VANTAGE_API_KEY = secrets["alpha_vantage_api_key"]
    if not os.environ.get("EODHD_API_KEY") and secrets.get("eodhd_api_key"):
        EODHD_API_KEY = secrets["eodhd_api_key"]
    if not os.environ.get("FINNHUB_API_KEY") and secrets.get("finnhub_api_key"):
        FINNHUB_API_KEY = secrets["finnhub_api_key"]

    db_cfg = cfg.get("database", {})
    if "postgres_url" in db_cfg:
        new_url = db_cfg["postgres_url"]
        if new_url != POSTGRES_URL:
            POSTGRES_URL = new_url
            _pg_connection = None  # reconnect with new URL on next access

    paths_cfg = cfg.get("paths", {})
    if "yfd_db" in paths_cfg:
        DB_PATH = paths_cfg["yfd_db"]


# ---------------------------------------------------------------------------
# Interval mapping  (Yahoo Finance strings → minutes for DB storage)
# ---------------------------------------------------------------------------

_YF_INTERVAL_MINUTES: dict[str, int] = {
    "1m": 1,
    "2m": 2,
    "5m": 5,
    "15m": 15,
    "30m": 30,
    "60m": 60,
    "90m": 90,
    "1h": 60,
    "1d": 1440,
    "5d": 7200,
    "1wk": 10080,
    "1mo": 43200,
    "3mo": 129600,
}


def _yf_interval_to_minutes(interval: str) -> int:
    """Convert a Yahoo Finance interval string to minutes."""
    interval = interval.strip().lower()
    if interval not in _YF_INTERVAL_MINUTES:
        raise ValueError(
            f"Unsupported interval {interval!r}. "
            f"Supported: {', '.join(sorted(_YF_INTERVAL_MINUTES))}"
        )
    return _YF_INTERVAL_MINUTES[interval]


# ---------------------------------------------------------------------------
# Connection management  (module-level singleton per db path)
# ---------------------------------------------------------------------------

_connections: dict[str, sqlite3.Connection] = {}
_pg_connection: Optional["_PGConn"] = None
_worker_no_db: bool = False  # set True in worker processes after price loading is done


# ---------------------------------------------------------------------------
# PostgreSQL adapter
# ---------------------------------------------------------------------------

_RE_INSERT_OR_IGNORE = re.compile(r"\bINSERT\s+OR\s+IGNORE\b", re.IGNORECASE)
_RE_INSERT_OR_REPLACE_PRICES = re.compile(
    r"\bINSERT\s+OR\s+REPLACE\s+INTO\s+prices\b", re.IGNORECASE
)
_RE_INSERT_OR_REPLACE_TICKER = re.compile(
    r"\bINSERT\s+OR\s+REPLACE\s+INTO\s+ticker_lookup\b", re.IGNORECASE
)


def _pg_adapt(sql: str) -> str:
    """Translate SQLite-dialect SQL to PostgreSQL and convert ? → %s."""
    sql = sql.strip()
    if not sql or sql.upper().startswith("PRAGMA"):
        return ""
    sql = sql.replace("?", "%s")
    if _RE_INSERT_OR_IGNORE.search(sql):
        sql = _RE_INSERT_OR_IGNORE.sub("INSERT", sql)
        return sql + " ON CONFLICT DO NOTHING"
    if _RE_INSERT_OR_REPLACE_PRICES.search(sql):
        sql = _RE_INSERT_OR_REPLACE_PRICES.sub("INSERT INTO prices", sql)
        return (
            sql
            + " ON CONFLICT (ticker, date, interval_minutes) DO UPDATE SET"
            " open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low,"
            " close=EXCLUDED.close, volume=EXCLUDED.volume,"
            " dividends=EXCLUDED.dividends, stock_splits=EXCLUDED.stock_splits,"
            " market_cap=EXCLUDED.market_cap"
        )
    if _RE_INSERT_OR_REPLACE_TICKER.search(sql):
        sql = _RE_INSERT_OR_REPLACE_TICKER.sub("INSERT INTO ticker_lookup", sql)
        return (
            sql
            + " ON CONFLICT (company_name) DO UPDATE SET"
            " ticker=EXCLUDED.ticker, searched_at=EXCLUDED.searched_at"
        )
    return sql


class _PGConn:
    """Wraps a psycopg2 connection to expose a sqlite3-compatible API."""

    _RETRY_ATTEMPTS = 4
    _RETRY_BASE_DELAY = 2  # seconds; doubles each attempt (2, 4, 8)

    def __init__(self, pgconn) -> None:
        self._pg = pgconn
        self.backend = "pg"

    def retry(self, fn):
        """Run fn(), reconnecting on transient SSL / connection errors."""
        for attempt in range(self._RETRY_ATTEMPTS):
            try:
                return fn()
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
                if attempt + 1 == self._RETRY_ATTEMPTS:
                    raise
                wait = self._RETRY_BASE_DELAY ** attempt
                print(
                    f"\n  PostgreSQL connection lost ({exc}). "
                    f"Reconnecting in {wait}s (attempt {attempt + 1}/{self._RETRY_ATTEMPTS - 1})..."
                )
                time.sleep(wait)
                fresh = _reconnect_pg()
                self._pg = fresh._pg

    def execute(self, sql: str, params=()):
        sql = _pg_adapt(sql)
        if not sql:
            return None

        def _do():
            cur = self._pg.cursor()
            cur.execute(sql, params or None)
            return cur
        return self.retry(_do)

    def executemany(self, sql: str, params_list):
        sql = _pg_adapt(sql)
        if not sql:
            return None
        rows = list(params_list)

        def _do():
            cur = self._pg.cursor()
            cur.executemany(sql, rows)
            return cur
        return self.retry(_do)

    def commit(self):
        self.retry(self._pg.commit)


def _reconnect_pg() -> "_PGConn":
    """Drop the cached PG connection and open a fresh one."""
    global _pg_connection
    _pg_connection = None
    return _get_pg_conn()


def _get_pg_conn() -> "_PGConn":
    global _pg_connection
    if _pg_connection is None or _pg_connection._pg.closed:
        raw = psycopg2.connect(POSTGRES_URL, connect_timeout=10)
        raw.autocommit = False
        _pg_connection = _PGConn(raw)
        _init_schema(_pg_connection)
    return _pg_connection


def _get_local_conn():
    """Return the local SQLite price connection for the three-tier cache.

    Always SQLite regardless of _remote_mode.  Uses _local_mirror_path when
    set, otherwise falls back to the default DB_PATH.
    """
    if not (_local_mirror_path or DB_PATH):
        return None

    path = _local_mirror_path or DB_PATH
    if path not in _connections:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        conn = sqlite3.connect(path, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout = 30000")
        _init_schema(conn)
        _connections[path] = conn
    return _connections[path]


def _get_conn(db_path: str = DB_PATH, force_reconnect: bool = False) -> "Union[_PGConn, sqlite3.Connection]":
    """Return the active DB connection (PostgreSQL or local SQLite)."""
    if _remote_mode:
        return _get_pg_conn()
    if db_path not in _connections or force_reconnect:
        try:
            if db_path in _connections.keys():
                _connections[db_path].close()
        except Exception:
            print(f"Disconnecting {db_path} failed")

        os.makedirs(os.path.dirname(db_path) if os.path.dirname(db_path) else ".", exist_ok=True)
        conn = sqlite3.connect(db_path, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout = 30000")
        _init_schema(conn)
        _connections[db_path] = conn
    return _connections[db_path]


def close_all_connections() -> None:
    """Close every open database connection held by this module.

    Closes all cached SQLite connections (one per ``db_path``) and the shared
    PostgreSQL connection if one is open.  Safe to call multiple times.

    Call this at process exit or when switching between test scenarios to avoid
    stale file handles or idle-in-transaction PostgreSQL sessions.

    Example::

        import atexit
        import price_cache
        atexit.register(price_cache.close_all_connections)
    """
    global _pg_connection
    for path, conn in list(_connections.items()):
        try:
            conn.close()
        except Exception:
            pass
    _connections.clear()

    if _pg_connection is not None:
        try:
            _pg_connection._pg.close()
        except Exception:
            pass
        _pg_connection = None


def _init_schema(conn) -> None:
    if isinstance(conn, _PGConn):
        _init_schema_pg(conn)
    else:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS prices (
                ticker           TEXT NOT NULL,
                date             TEXT NOT NULL,
                interval_minutes INTEGER NOT NULL DEFAULT 1440,
                open             REAL,
                high             REAL,
                low              REAL,
                close            REAL,
                volume           INTEGER,
                dividends        REAL,
                stock_splits     REAL,
                market_cap       INTEGER,
                PRIMARY KEY (ticker, date, interval_minutes)
            );

            CREATE TABLE IF NOT EXISTS fetched_ranges (
                ticker           TEXT NOT NULL,
                fetched_from     TEXT NOT NULL,
                fetched_to       TEXT NOT NULL,
                interval_minutes INTEGER NOT NULL DEFAULT 1440,
                UNIQUE(ticker, fetched_from, fetched_to, interval_minutes)
            );
            CREATE INDEX IF NOT EXISTS idx_fetched_ticker ON fetched_ranges(ticker);

            CREATE TABLE IF NOT EXISTS no_data_tickers (
                ticker    TEXT PRIMARY KEY,
                noted_at  TEXT
            );

            CREATE TABLE IF NOT EXISTS ticker_lookup (
                company_name TEXT PRIMARY KEY,
                ticker       TEXT,
                searched_at  TEXT
            );

            CREATE TABLE IF NOT EXISTS _schema_version (version INTEGER PRIMARY KEY);
        """)
        conn.commit()
    _migrate_schema(conn)


def _init_schema_pg(conn: _PGConn) -> None:
    """Create all tables in PostgreSQL (idempotent)."""
    stmts = [
        """CREATE TABLE IF NOT EXISTS prices (
            ticker           TEXT NOT NULL,
            date             TEXT NOT NULL,
            interval_minutes INTEGER NOT NULL DEFAULT 1440,
            open             DOUBLE PRECISION,
            high             DOUBLE PRECISION,
            low              DOUBLE PRECISION,
            close            DOUBLE PRECISION,
            volume           BIGINT,
            dividends        DOUBLE PRECISION,
            stock_splits     DOUBLE PRECISION,
            market_cap       BIGINT,
            PRIMARY KEY (ticker, date, interval_minutes)
        )""",
        """CREATE TABLE IF NOT EXISTS fetched_ranges (
            ticker           TEXT NOT NULL,
            fetched_from     TEXT NOT NULL,
            fetched_to       TEXT NOT NULL,
            interval_minutes INTEGER NOT NULL DEFAULT 1440,
            UNIQUE(ticker, fetched_from, fetched_to, interval_minutes)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_fetched_ticker ON fetched_ranges(ticker)",
        """CREATE TABLE IF NOT EXISTS no_data_tickers (
            ticker    TEXT PRIMARY KEY,
            noted_at  TEXT
        )""",
        """CREATE TABLE IF NOT EXISTS ticker_lookup (
            company_name TEXT PRIMARY KEY,
            ticker       TEXT,
            searched_at  TEXT
        )""",
        "CREATE TABLE IF NOT EXISTS _schema_version (version INTEGER PRIMARY KEY)",
    ]
    for stmt in stmts:
        conn.execute(stmt)
    conn.commit()


def _migrate_schema(conn) -> None:
    """Upgrade an existing DB to the current schema in-place."""
    if isinstance(conn, _PGConn):
        row = conn.execute("SELECT MAX(version) FROM _schema_version").fetchone()
        version = row[0] if row and row[0] is not None else 0
        if version == 0:
            conn.execute("INSERT OR IGNORE INTO _schema_version VALUES (?)", (4,))
            conn.commit()
            logger.debug("[PRICE_CACHE DEBUG] PostgreSQL DB initialised at schema v4.")
            return
        if version < 4:
            # v3→v4: sub-daily rows written before the crypto tz fix stored
            # yfinance's UTC index mislabeled as America/New_York (see
            # _fetch_yfinance). Purge them so they get correctly re-fetched;
            # daily-or-longer rows are unaffected and kept.
            try:
                conn.execute("DELETE FROM prices WHERE interval_minutes < 1440")
                conn.execute("DELETE FROM fetched_ranges WHERE interval_minutes < 1440")
                conn.execute("INSERT OR IGNORE INTO _schema_version VALUES (?)", (4,))
                conn.commit()
                logger.debug("[PRICE_CACHE DEBUG] PostgreSQL schema migrated to v4 "
                             "(stale sub-daily cache purged).")
            except Exception as exc:
                logger.warning("[PRICE_CACHE WARNING] Schema migration to v4 failed: %s", exc)
        return

    version = conn.execute("SELECT MAX(version) FROM _schema_version").fetchone()[0] or 0

    if version == 0:
        # Brand-new DB: v4 schema was already created by _init_schema.
        conn.execute("INSERT INTO _schema_version VALUES (4)")
        conn.commit()
        logger.debug("[PRICE_CACHE DEBUG] New DB initialised at schema v4.")
        return

    if version < 2:
        # v1→v2: add UNIQUE constraint to fetched_ranges (rebuild table) and
        # drop the auto-increment primary key that made deduplication impossible.
        try:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS fetched_ranges_v2 (
                    ticker       TEXT NOT NULL,
                    fetched_from TEXT NOT NULL,
                    fetched_to   TEXT NOT NULL,
                    UNIQUE(ticker, fetched_from, fetched_to)
                );
                INSERT OR IGNORE INTO fetched_ranges_v2
                    SELECT ticker, fetched_from, fetched_to FROM fetched_ranges;
                DROP TABLE fetched_ranges;
                ALTER TABLE fetched_ranges_v2 RENAME TO fetched_ranges;
                CREATE INDEX IF NOT EXISTS idx_fetched_ticker ON fetched_ranges(ticker);
                INSERT OR IGNORE INTO _schema_version VALUES (2);
            """)
            conn.commit()
            logger.debug("[PRICE_CACHE DEBUG] Schema migrated to v2.")
        except Exception as exc:
            logger.warning("[PRICE_CACHE WARNING] Schema migration to v2 failed: %s", exc)

    if version < 3:
        # v2→v3: add interval_minutes to prices and fetched_ranges.
        # Rebuild tables because SQLite does not support ALTER PRIMARY KEY.
        try:
            conn.executescript("""
                -- prices
                CREATE TABLE prices_v3 (
                    ticker           TEXT NOT NULL,
                    date             TEXT NOT NULL,
                    interval_minutes INTEGER NOT NULL DEFAULT 1440,
                    open             REAL,
                    high             REAL,
                    low              REAL,
                    close            REAL,
                    volume           INTEGER,
                    dividends        REAL,
                    stock_splits     REAL,
                    market_cap       INTEGER,
                    PRIMARY KEY (ticker, date, interval_minutes)
                );
                INSERT INTO prices_v3
                    (ticker, date, interval_minutes, open, high, low, close,
                     volume, dividends, stock_splits, market_cap)
                SELECT ticker, date, 1440, open, high, low, close,
                       volume, dividends, stock_splits, market_cap
                FROM prices;
                DROP TABLE prices;
                ALTER TABLE prices_v3 RENAME TO prices;

                -- fetched_ranges
                CREATE TABLE fetched_ranges_v3 (
                    ticker           TEXT NOT NULL,
                    fetched_from     TEXT NOT NULL,
                    fetched_to       TEXT NOT NULL,
                    interval_minutes INTEGER NOT NULL DEFAULT 1440,
                    UNIQUE(ticker, fetched_from, fetched_to, interval_minutes)
                );
                INSERT INTO fetched_ranges_v3
                    (ticker, fetched_from, fetched_to, interval_minutes)
                SELECT DISTINCT ticker, fetched_from, fetched_to, 1440
                FROM fetched_ranges;
                DROP TABLE fetched_ranges;
                ALTER TABLE fetched_ranges_v3 RENAME TO fetched_ranges;
                CREATE INDEX IF NOT EXISTS idx_fetched_ticker ON fetched_ranges(ticker);

                INSERT OR IGNORE INTO _schema_version VALUES (3);
            """)
            conn.commit()
            logger.debug("[PRICE_CACHE DEBUG] Schema migrated to v3.")
        except Exception as exc:
            logger.warning("[PRICE_CACHE WARNING] Schema migration to v3 failed: %s", exc)

    if version < 4:
        # v3→v4: sub-daily rows written before the crypto tz fix stored
        # yfinance's UTC index mislabeled as America/New_York (see
        # _fetch_yfinance). Purge them so they get correctly re-fetched;
        # daily-or-longer rows are unaffected and kept.
        try:
            conn.executescript("""
                DELETE FROM prices WHERE interval_minutes < 1440;
                DELETE FROM fetched_ranges WHERE interval_minutes < 1440;
                INSERT OR IGNORE INTO _schema_version VALUES (4);
            """)
            conn.commit()
            logger.debug("[PRICE_CACHE DEBUG] Schema migrated to v4 "
                         "(stale sub-daily cache purged).")
        except Exception as exc:
            logger.warning("[PRICE_CACHE WARNING] Schema migration to v4 failed: %s", exc)


# ---------------------------------------------------------------------------
# Gap detection
# ---------------------------------------------------------------------------

def _covered_intervals(
        conn, ticker: str, interval_minutes: int = 1440) -> list[tuple[datetime.date, datetime.date]]:
    """Return merged list of (from, to) date intervals already fetched for ticker at given interval."""
    rows = conn.execute(
        "SELECT fetched_from, fetched_to FROM fetched_ranges"
        " WHERE ticker=? AND interval_minutes=? ORDER BY fetched_from",
        (ticker, interval_minutes),
    ).fetchall()

    merged: list[tuple[datetime.date, datetime.date]] = []
    for r_from_s, r_to_s in rows:
        r_from = datetime.date.fromisoformat(r_from_s)
        r_to = datetime.date.fromisoformat(r_to_s)
        if merged and r_from <= merged[-1][1] + datetime.timedelta(days=1):
            # Overlapping or adjacent — extend
            merged[-1] = (merged[-1][0], max(merged[-1][1], r_to))
        else:
            merged.append((r_from, r_to))
    return merged


_RE_DATE_ONLY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _no_data_marker_expired(noted_at: str | None) -> bool:
    """Return True if a ``no_data_tickers.noted_at`` value should be treated as stale.

    A marker is considered expired (and eligible for lazy deletion) when:
      - ``noted_at`` is missing or fails to parse as a timestamp, or
      - it's a legacy bare ``YYYY-MM-DD`` date (predates the TTL mechanism —
        these carry no time-of-day, so we can't know their true age and
        always treat them as stale), or
      - it parses fine but is older than :data:`NO_DATA_TTL_SECONDS`.

    All comparisons are done in Python (not SQL) so SQLite and PostgreSQL
    behave identically.
    """
    if not noted_at:
        return True
    if _RE_DATE_ONLY.match(noted_at):
        return True
    try:
        parsed = datetime.datetime.fromisoformat(noted_at)
    except ValueError:
        return True
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    age_seconds = (datetime.datetime.now(datetime.timezone.utc) - parsed).total_seconds()
    return age_seconds >= NO_DATA_TTL_SECONDS


def _ticker_delisted(
        conn: sqlite3.Connection | _PGConn | None,
        ticker: str,
):
    if conn is None:
        return False
    rows = conn.execute(
        "SELECT ticker, noted_at FROM no_data_tickers where ticker=?",
        (ticker,),
    ).fetchall()
    if not rows:
        return False
    noted_at = rows[0][1]
    if _no_data_marker_expired(noted_at):
        # Self-heal: purge the stale/legacy marker so the ticker becomes
        # fetchable again instead of staying poisoned forever.
        conn.execute("DELETE FROM no_data_tickers WHERE ticker=?", (ticker,))
        conn.commit()
        return False
    return True


def _compute_gaps(
    conn: sqlite3.Connection | _PGConn | None,
    ticker: str,
    start: datetime.date,
    end: datetime.date,
    interval_minutes: int = 1440,
) -> list[tuple[datetime.date, datetime.date]]:
    """Return sub-intervals of [start, end] not yet fetched for ticker at given
    interval.

    Deliberately does NOT consult `no_data_tickers`/`_ticker_delisted` here.
    That marker only ever meant "the most recent fetch attempt for SOME range
    found nothing" — treating it as grounds to withhold data for a *different*,
    already-cached range discarded real data (a real incident: 2026-08, a
    ticker with 400k+ cached price rows returned None for a date range that
    had nothing to do with the marker at all, because ANY row in
    `no_data_tickers` used to block the entire ticker regardless of what was
    actually being asked for). `fetched_ranges` (via `_mark_fetched_empty`)
    already tracks known-empty sub-ranges at the correct per-range
    granularity, so no separate ticker-wide gate is needed to avoid repeat
    network calls for genuinely empty periods -- this function now always
    delivers as much already-cached data as exists for the requested range.
    """
    if not conn:
        return [(start, end)]

    covered = _covered_intervals(conn, ticker, interval_minutes)
    gaps: list[tuple[datetime.date, datetime.date]] = []
    cursor = start

    for c_from, c_to in covered:
        if c_from > end:
            break
        if cursor < c_from:
            gaps.append((cursor, min(c_from - datetime.timedelta(days=1), end)))
        cursor = max(cursor, c_to + datetime.timedelta(days=1))

    if cursor <= end:
        gaps.append((cursor, end))

    return gaps


# ---------------------------------------------------------------------------
# yfinance fetch + store
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# yfinance rate-limiter (adaptive AIMD)
# ---------------------------------------------------------------------------

_call_times: list[float] = []
_yf_rate_limit: int = 240        # current self-imposed calls/min cap (adaptive)
_YF_RATE_LIMIT_MIN: int = 15    # floor — never throttle harder than this
_YF_RATE_LIMIT_MAX: int = 580   # ceiling — never exceed this
_YF_BLOCK_DURATION: float = 65.0  # seconds to freeze YF calls after a real 429
_yf_429_at: float = 0.0         # monotonic timestamp of last 429; 0 = never
_yf_success_count: int = 0      # consecutive successes since last 429
_YF_SUCCESSES_PER_STEP: int = 10  # how many clean calls before nudging cap up by 1

# ---------------------------------------------------------------------------
# Tiingo rate-limiter  (free tier: 45 unique symbols/hr, 900 requests/hr)
# ---------------------------------------------------------------------------

_tiingo_req_times: list[float] = []          # timestamps of every request
_tiingo_sym_window: list[tuple[float, str]] = []   # (timestamp, symbol) pairs
_TIINGO_MAX_REQUESTS = 900
_TIINGO_MAX_SYMBOLS = 45
_TIINGO_WINDOW = 3600.0  # seconds


def _tiingo_is_busy(ticker: str) -> bool:
    """Return True if calling Tiingo now would exceed either rate limit."""
    now = time.monotonic()
    _tiingo_req_times[:] = [t for t in _tiingo_req_times if now - t < _TIINGO_WINDOW]
    _tiingo_sym_window[:] = [(t, s) for t, s in _tiingo_sym_window if now - t < _TIINGO_WINDOW]
    if len(_tiingo_req_times) >= _TIINGO_MAX_REQUESTS:
        return True
    unique_syms = {s for _, s in _tiingo_sym_window}
    if ticker not in unique_syms and len(unique_syms) >= _TIINGO_MAX_SYMBOLS:
        return True
    return False


def _tiingo_record_call(ticker: str) -> None:
    now = time.monotonic()
    _tiingo_req_times.append(now)
    _tiingo_sym_window.append((now, ticker))


def _yf_is_busy() -> bool:
    """Return True if yfinance is currently 429-blocked or at the adaptive call cap."""
    now = time.monotonic()
    if now < _yf_429_at + _YF_BLOCK_DURATION:
        return True
    _call_times[:] = [t for t in _call_times if now - t < 60.0]
    return len(_call_times) >= _yf_rate_limit


def _rate_limit() -> None:
    """Sleep if needed to honour the adaptive rate cap, then record this call."""
    now = time.monotonic()
    block_remaining = (_yf_429_at + _YF_BLOCK_DURATION) - now
    if block_remaining > 0:
        logger.warning("[PRICE_CACHE WARNING] yfinance 429 block active — waiting %.0fs before retry", block_remaining)
        time.sleep(block_remaining)
    now = time.monotonic()
    _call_times[:] = [t for t in _call_times if now - t < 60.0]
    if len(_call_times) >= _yf_rate_limit:
        sleep_for = 60.0 - (now - _call_times[0]) + random.uniform(0.1, 0.5)
        logger.warning("[PRICE_CACHE WARNING] yfinance rate-limit hit (%d/%d calls/min cap) — sleeping %.1fs",
                       len(_call_times), _yf_rate_limit, sleep_for)
        time.sleep(sleep_for)
    _call_times.append(time.monotonic())


def _on_yf_success() -> None:
    """Additive increase: nudge the per-minute cap up by 1 every _YF_SUCCESSES_PER_STEP calls."""
    global _yf_rate_limit, _yf_success_count
    _yf_success_count += 1
    if _yf_success_count % _YF_SUCCESSES_PER_STEP == 0 and _yf_rate_limit < _YF_RATE_LIMIT_MAX:
        _yf_rate_limit += 10
        logger.warning("[PRICE_CACHE WARNING] yfinance rate cap +10 → %d/min (after %d successes)",
                       _yf_rate_limit, _yf_success_count)
    _yf_rate_limit = max(_YF_RATE_LIMIT_MIN, _yf_rate_limit)


def _on_yf_429(ticker: str) -> None:
    """Multiplicative decrease: back off 25% and reset the success counter."""
    global _yf_rate_limit, _yf_429_at, _yf_success_count
    _yf_429_at = time.monotonic()
    _yf_success_count = 0
    old_limit = _yf_rate_limit
    _yf_rate_limit = max(_YF_RATE_LIMIT_MIN, int(_yf_rate_limit * 0.75))
    logger.warning("[PRICE_CACHE WARNING] yfinance 429 for %s — cap %d → %d/min; freezing YF for %.0fs",
                   ticker, old_limit, _yf_rate_limit, _YF_BLOCK_DURATION)


def _fetch_yfinance(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> tuple[Optional[pd.DataFrame], bool]:
    """Call yfinance and return (DataFrame | None, rate_limited).

    rate_limited=True means the failure looked like a 429 / connection error
    and callers should try a fallback source.
    """
    _rate_limit()
    rate_limited = False
    try:
        hist = yf.Ticker(ticker).history(
            start=start.isoformat(),
            end=(end + datetime.timedelta(days=1)).isoformat(),  # yfinance end is exclusive
            interval=interval,
        )
    except (YFPricesMissingError, YFTzMissingError) as exc:
        logger.debug("[PRICE_CACHE DEBUG] yfinance: %s", exc)
        if 'possibly delisted' in str(exc):
            _mark_no_data(_get_local_conn(), ticker)
            _mark_no_data(_get_conn(), ticker)
        return None, False
    except Exception as exc:
        exc_str = str(exc).lower()
        rate_limited = any(k in exc_str for k in (
            "429", "too many requests", "rate limit",
            "connection", "timeout", "read timed out",
            "bad parameter", "api misuse", "400"))
        if rate_limited:
            logger.debug("[PRICE_CACHE DEBUG] yfinance rate-limited for %s: %s", ticker, exc)
            _on_yf_429(ticker)
        else:
            logger.warning("[PRICE_CACHE WARNING] yfinance error for %s: %s", ticker, exc)
        return None, rate_limited

    if hist is None or hist.empty:
        return None, False

    _on_yf_success()
    interval_minutes = _yf_interval_to_minutes(interval)
    if interval_minutes >= 1440:
        # Daily, weekly, monthly — store as date only
        hist.index = pd.to_datetime(hist.index).normalize().tz_localize(None)
    else:
        # Intraday — yfinance returns tz-aware timestamps in the asset's
        # *native* timezone: America/New_York for US equities, but UTC for
        # 24/7 assets like crypto. Convert to NY before stripping the tz so
        # the naive value stored actually represents NY wall-clock time
        # (matching the documented get_price_data() contract) instead of
        # silently mislabeling UTC values as if they were already NY-local.
        idx = pd.to_datetime(hist.index)
        if idx.tz is not None:
            idx = idx.tz_convert("America/New_York").tz_localize(None)
        hist.index = idx
    return hist, False


def _fetch_tiingo(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> Optional[pd.DataFrame]:
    """Fetch adjusted daily OHLCV from Tiingo REST API.

    Tiingo free tier only supports daily data.  Returns None for non-daily intervals.
    """
    if not TIINGO_API_KEY:
        _warn_no_key("Tiingo", "TIINGO_API_KEY", "tiingo_api_key")
        return None
    interval_minutes = _yf_interval_to_minutes(interval)
    if interval_minutes != 1440:
        logger.debug("[PRICE_CACHE DEBUG] Tiingo does not support interval %s — skipping.", interval)
        return None

    url = f"https://api.tiingo.com/tiingo/daily/{ticker}/prices"
    params = {
        "startDate": start.isoformat(),
        "endDate":   end.isoformat(),
        "token":     TIINGO_API_KEY,
        "resampleFreq": "daily",
    }
    try:
        resp = requests.get(url, params=params, timeout=30)
        if resp.status_code == 404:
            return None
        if resp.status_code == 429:
            logger.debug("[PRICE_CACHE DEBUG] Tiingo rate-limited for %s", ticker)
            return None
        resp.raise_for_status()
        _tiingo_record_call(ticker)
        if not resp.content or not resp.content.strip():
            return None
        try:
            data = resp.json()
        except ValueError:
            return None
        if not data:
            return None
        df = pd.DataFrame(data)
        df["date"] = pd.to_datetime(df["date"]).dt.normalize().dt.tz_localize(None)
        df = df.set_index("date")
        col_map = {
            "adjOpen":     "Open",
            "adjHigh":     "High",
            "adjLow":      "Low",
            "adjClose":    "Close",
            "adjVolume":   "Volume",
            "divCash":     "Dividends",
            "splitFactor": "Stock Splits",
        }
        df = df.rename(columns=col_map)
        for src, dst in [("open", "Open"), ("high", "High"), ("low", "Low"),
                         ("close", "Close"), ("volume", "Volume")]:
            if dst not in df.columns and src in df.columns:
                df[dst] = df[src]
        for col in ["Dividends", "Stock Splits"]:
            if col not in df.columns:
                df[col] = 0.0
        return df[["Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits"]]
    except Exception as exc:
        exc_str = str(exc).lower()
        if "429" in exc_str or "too many requests" in exc_str:
            logger.debug("[PRICE_CACHE DEBUG] Tiingo rate-limited for %s: %s", ticker, exc)
        else:
            logger.warning("[PRICE_CACHE WARNING] Tiingo error for %s: %s", ticker, exc)
        return None


def _fetch_stooq(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> Optional[pd.DataFrame]:
    """Fetch daily/weekly/monthly OHLCV from Stooq (free, no key).

    Maps Yahoo intervals to Stooq letter codes:
        1d  → d   (daily)
        1wk → w   (weekly)
        1mo → m   (monthly)
    All other intervals are unsupported and return None.
    """
    interval_map = {"1d": "d", "1wk": "w", "1mo": "m"}
    if interval not in interval_map:
        logger.debug("[PRICE_CACHE DEBUG] Stooq does not support interval %s — skipping.", interval)
        return None

    stooq_ticker = ticker.lower() + ".us"
    stooq_interval = interval_map[interval]
    url = (f"https://stooq.com/q/d/l/?s={stooq_ticker}"
           f"&d1={start.strftime('%Y%m%d')}&d2={end.strftime('%Y%m%d')}&i={stooq_interval}")
    try:
        resp = requests.get(url, timeout=30, headers={"User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        text = resp.text.strip()
        if not text or "No data" in text or text.startswith("<!"):
            return None
        try:
            df = pd.read_csv(StringIO(text))
        except Exception:
            return None  # malformed response — ticker not on Stooq
        if df.empty or "Date" not in df.columns:
            return None
        df["Date"] = pd.to_datetime(df["Date"]).dt.normalize().dt.tz_localize(None)
        df = df.set_index("Date")
        for col in ["Dividends", "Stock Splits"]:
            df[col] = 0.0
        keep = [c for c in ["Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits"]
                if c in df.columns]
        return df[keep]
    except Exception as exc:
        logger.debug("[PRICE_CACHE DEBUG] Stooq unavailable for %s: %s", ticker, type(exc).__name__)
        return None


# ---------------------------------------------------------------------------
# FMP rate-limiter  (free tier: 250 calls/day)
# ---------------------------------------------------------------------------

_fmp_req_times: list[float] = []
_FMP_MAX_REQUESTS = 250
_FMP_WINDOW = 86400.0  # 24 hours


def _fmp_is_busy() -> bool:
    now = time.monotonic()
    _fmp_req_times[:] = [t for t in _fmp_req_times if now - t < _FMP_WINDOW]
    return len(_fmp_req_times) >= _FMP_MAX_REQUESTS


def _fmp_record_call() -> None:
    _fmp_req_times.append(time.monotonic())


# ---------------------------------------------------------------------------
# Alpha Vantage rate-limiter  (free tier: 25 calls/day, 5 calls/min)
# ---------------------------------------------------------------------------

_av_req_times: list[float] = []
_AV_MAX_REQUESTS = 25
_AV_WINDOW = 86400.0


def _av_is_busy() -> bool:
    now = time.monotonic()
    _av_req_times[:] = [t for t in _av_req_times if now - t < _AV_WINDOW]
    return len(_av_req_times) >= _AV_MAX_REQUESTS


def _av_record_call() -> None:
    _av_req_times.append(time.monotonic())


# ---------------------------------------------------------------------------
# EODHD rate-limiter  (free tier: 1000 calls/day)
# ---------------------------------------------------------------------------

_eodhd_req_times: list[float] = []
_EODHD_MAX_REQUESTS = 1000
_EODHD_WINDOW = 86400.0


def _eodhd_is_busy() -> bool:
    now = time.monotonic()
    _eodhd_req_times[:] = [t for t in _eodhd_req_times if now - t < _EODHD_WINDOW]
    return len(_eodhd_req_times) >= _EODHD_MAX_REQUESTS


def _eodhd_record_call() -> None:
    _eodhd_req_times.append(time.monotonic())


# ---------------------------------------------------------------------------
# Finnhub rate-limiter  (free tier: 60 calls/min)
# ---------------------------------------------------------------------------

_finnhub_req_times: list[float] = []
_FINNHUB_MAX_REQUESTS = 60
_FINNHUB_WINDOW = 60.0


def _finnhub_is_busy() -> bool:
    now = time.monotonic()
    _finnhub_req_times[:] = [t for t in _finnhub_req_times if now - t < _FINNHUB_WINDOW]
    return len(_finnhub_req_times) >= _FINNHUB_MAX_REQUESTS


def _finnhub_record_call() -> None:
    _finnhub_req_times.append(time.monotonic())


# ---------------------------------------------------------------------------
# FMP fetch
# ---------------------------------------------------------------------------

_FMP_INTERVAL_MAP = {
    "1m": "1min", "2m": "2min", "5m": "5min", "15m": "15min",
    "30m": "30min", "60m": "1hour", "1h": "1hour",
}


def _fetch_fmp(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> Optional[pd.DataFrame]:
    """Fetch intraday OHLCV from Financial Modeling Prep.

    Note: FMP intraday requires a paid subscription (free tier is EOD-only).
    """
    if not FMP_API_KEY or interval not in _FMP_INTERVAL_MAP:
        return None
    fmp_interval = _FMP_INTERVAL_MAP[interval]
    url = (
        f"https://financialmodelingprep.com/stable/historical-chart/{fmp_interval}"
        f"?symbol={ticker}&apikey={FMP_API_KEY}"
    )
    try:
        resp = requests.get(url, timeout=30)
        if resp.status_code == 402:
            logger.debug("[PRICE_CACHE DEBUG] FMP intraday requires paid subscription — skipping.")
            return None
        resp.raise_for_status()
        data = resp.json()
        if not data or not isinstance(data, list):
            return None
        df = pd.DataFrame(data)
        if df.empty or "date" not in df.columns:
            return None
        df["date"] = pd.to_datetime(df["date"])
        # Filter to requested date range
        df = df[(df["date"].dt.date >= start) & (df["date"].dt.date <= end)]
        if df.empty:
            return None
        df = df.rename(columns={
            "date": "Date", "open": "Open", "high": "High",
            "low": "Low", "close": "Close", "volume": "Volume",
        })
        df = df.set_index("Date").sort_index()
        for col in ["Dividends", "Stock Splits"]:
            df[col] = 0.0
        return df[["Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits"]]
    except Exception as exc:
        logger.debug("[PRICE_CACHE DEBUG] FMP error for %s: %s", ticker, type(exc).__name__)
        return None


# ---------------------------------------------------------------------------
# Alpha Vantage fetch
# ---------------------------------------------------------------------------

_AV_INTERVAL_MAP = {
    "1m": "1min", "2m": "1min", "5m": "5min", "15m": "15min",
    "30m": "30min", "60m": "60min", "1h": "60min",
}


def _fetch_alpha_vantage(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> Optional[pd.DataFrame]:
    """Fetch intraday OHLCV from Alpha Vantage."""
    if not ALPHA_VANTAGE_API_KEY or interval not in _AV_INTERVAL_MAP:
        return None
    av_interval = _AV_INTERVAL_MAP[interval]
    url = (
        f"https://www.alphavantage.co/query"
        f"?function=TIME_SERIES_INTRADAY"
        f"&symbol={ticker}&interval={av_interval}"
        f"&apikey={ALPHA_VANTAGE_API_KEY}&outputsize=full"
    )
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        ts_key = f"Time Series ({av_interval})"
        if ts_key not in data:
            return None
        records = []
        for ts, vals in data[ts_key].items():
            dt = pd.to_datetime(ts)
            if start <= dt.date() <= end:
                records.append({
                    "Date": dt,
                    "Open": float(vals.get("1. open", 0)),
                    "High": float(vals.get("2. high", 0)),
                    "Low": float(vals.get("3. low", 0)),
                    "Close": float(vals.get("4. close", 0)),
                    "Volume": float(vals.get("5. volume", 0)),
                })
        if not records:
            return None
        df = pd.DataFrame(records).set_index("Date").sort_index()
        for col in ["Dividends", "Stock Splits"]:
            df[col] = 0.0
        return df[["Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits"]]
    except Exception as exc:
        exc_str = str(exc).lower()
        if "premium" in exc_str:
            logger.debug("[PRICE_CACHE DEBUG] Alpha Vantage intraday requires premium plan — skipping.")
        else:
            logger.debug("[PRICE_CACHE DEBUG] Alpha Vantage error for %s: %s", ticker, type(exc).__name__)
        return None


# ---------------------------------------------------------------------------
# EODHD fetch
# ---------------------------------------------------------------------------

_EODHD_INTERVAL_MAP = {"1m": "1m", "5m": "5m", "60m": "60m", "1h": "60m"}


def _fetch_eodhd(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> Optional[pd.DataFrame]:
    """Fetch intraday OHLCV from EODHD."""
    if not EODHD_API_KEY or interval not in _EODHD_INTERVAL_MAP:
        return None
    eodhd_interval = _EODHD_INTERVAL_MAP[interval]
    from_ts = int(datetime.datetime.combine(start, datetime.time.min).timestamp())
    to_ts = int(datetime.datetime.combine(end, datetime.time.max).timestamp())
    url = (
        f"https://eodhd.com/api/intraday/{ticker}.US"
        f"?api_token={EODHD_API_KEY}&interval={eodhd_interval}"
        f"&from={from_ts}&to={to_ts}&fmt=json"
    )
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        if not data or not isinstance(data, list):
            return None
        df = pd.DataFrame(data)
        if df.empty:
            return None
        df["Date"] = pd.to_datetime(df["datetime"])
        df = df.rename(columns={
            "open": "Open", "high": "High", "low": "Low",
            "close": "Close", "volume": "Volume",
        })
        df = df.set_index("Date").sort_index()
        for col in ["Dividends", "Stock Splits"]:
            df[col] = 0.0
        return df[["Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits"]]
    except Exception as exc:
        exc_str = str(exc).lower()
        if "only eod data allowed" in exc_str:
            logger.debug("[PRICE_CACHE DEBUG] EODHD free tier only supports EOD — skipping.")
        else:
            logger.debug("[PRICE_CACHE DEBUG] EODHD error for %s: %s", ticker, type(exc).__name__)
        return None


# ---------------------------------------------------------------------------
# Finnhub fetch
# ---------------------------------------------------------------------------

_FINNHUB_INTERVAL_MAP = {
    "1m": "1", "5m": "5", "15m": "15", "30m": "30",
    "60m": "60", "1h": "60", "1d": "D", "1wk": "W", "1mo": "M",
}


def _fetch_finnhub(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> Optional[pd.DataFrame]:
    """Fetch OHLCV from Finnhub (supports intraday and daily/weekly/monthly)."""
    if not FINNHUB_API_KEY or interval not in _FINNHUB_INTERVAL_MAP:
        return None
    resolution = _FINNHUB_INTERVAL_MAP[interval]
    from_ts = int(datetime.datetime.combine(start, datetime.time.min).timestamp())
    to_ts = int(datetime.datetime.combine(end, datetime.time.max).timestamp())
    url = (
        f"https://finnhub.io/api/v1/stock/candle"
        f"?symbol={ticker}&resolution={resolution}"
        f"&from={from_ts}&to={to_ts}&token={FINNHUB_API_KEY}"
    )
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        if data.get("s") != "ok" or not data.get("t"):
            return None
        df = pd.DataFrame({
            "Date": pd.to_datetime(data["t"], unit="s"),
            "Open": data["o"],
            "High": data["h"],
            "Low": data["l"],
            "Close": data["c"],
            "Volume": data["v"],
        }).set_index("Date").sort_index()
        for col in ["Dividends", "Stock Splits"]:
            df[col] = 0.0
        return df[["Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits"]]
    except Exception as exc:
        exc_str = str(exc).lower()
        if "don't have access" in exc_str:
            logger.debug("[PRICE_CACHE DEBUG] Finnhub candle data requires paid plan — skipping.")
        else:
            logger.debug("[PRICE_CACHE DEBUG] Finnhub error for %s: %s", ticker, type(exc).__name__)
        return None


# ---------------------------------------------------------------------------
# Fallback chain
# ---------------------------------------------------------------------------


_no_key_warned: set[str] = set()


def _warn_no_key(provider: str, env_var: str, config_key: str) -> None:
    """Warn once per process that a provider is disabled for lack of an API key."""
    if provider in _no_key_warned:
        return
    _no_key_warned.add(provider)
    logger.warning(
        "[PRICE_CACHE WARNING] No %s API key configured — %s source disabled. "
        "Set the %s env var or '%s' in config.json (see README 'API Key Configuration').",
        provider, provider, env_var, config_key,
    )


def _fetch_with_fallback(
    ticker: str, start: datetime.date, end: datetime.date, interval: str = "1d"
) -> Optional[pd.DataFrame]:
    """Try sources in order, returning the first non-empty result.

    Order: yfinance → FMP → Alpha Vantage → EODHD → Finnhub → Tiingo → Stooq.
    Skips a source immediately if its rate limit is reached.
    """

    hist, yf_rate_limited = _fetch_yfinance(ticker, start, end, interval)
    if hist is not None and not hist.empty:
        return hist

    # Try FMP
    if FMP_API_KEY and not _fmp_is_busy():
        fallback = _fetch_fmp(ticker, start, end, interval)
        if fallback is not None and not fallback.empty:
            _fmp_record_call()
            return fallback
    else:
        if not FMP_API_KEY:
            _warn_no_key("FMP", "FMP_API_KEY", "fmp_api_key")
        logger.debug("[PRICE_CACHE DEBUG] %s: FMP skipped (no key or busy)", ticker)

    # Try Alpha Vantage
    if ALPHA_VANTAGE_API_KEY and not _av_is_busy():
        fallback = _fetch_alpha_vantage(ticker, start, end, interval)
        if fallback is not None and not fallback.empty:
            _av_record_call()
            return fallback
    else:
        if not ALPHA_VANTAGE_API_KEY:
            _warn_no_key("Alpha Vantage", "ALPHA_VANTAGE_API_KEY", "alpha_vantage_api_key")
        logger.debug("[PRICE_CACHE DEBUG] %s: Alpha Vantage skipped (no key or busy)", ticker)

    # Try EODHD
    if EODHD_API_KEY and not _eodhd_is_busy():
        fallback = _fetch_eodhd(ticker, start, end, interval)
        if fallback is not None and not fallback.empty:
            _eodhd_record_call()
            return fallback
    else:
        if not EODHD_API_KEY:
            _warn_no_key("EODHD", "EODHD_API_KEY", "eodhd_api_key")
        logger.debug("[PRICE_CACHE DEBUG] %s: EODHD skipped (no key or busy)", ticker)

    # Try Finnhub
    if FINNHUB_API_KEY and not _finnhub_is_busy():
        fallback = _fetch_finnhub(ticker, start, end, interval)
        if fallback is not None and not fallback.empty:
            _finnhub_record_call()
            return fallback
    else:
        if not FINNHUB_API_KEY:
            _warn_no_key("Finnhub", "FINNHUB_API_KEY", "finnhub_api_key")
        logger.debug("[PRICE_CACHE DEBUG] %s: Finnhub skipped (no key or busy)", ticker)

    # Try Tiingo (daily only)
    if TIINGO_API_KEY and not _tiingo_is_busy(ticker):
        fallback = _fetch_tiingo(ticker, start, end, interval)
        if fallback is not None and not fallback.empty:
            return fallback
    else:
        if not TIINGO_API_KEY:
            _warn_no_key("Tiingo", "TIINGO_API_KEY", "tiingo_api_key")
        logger.debug("[PRICE_CACHE DEBUG] %s: Tiingo skipped (no key or busy) → Stooq", ticker)
        fallback = None

    # Try Stooq
    if fallback is None or fallback.empty:
        fallback = _fetch_stooq(ticker, start, end, interval)

    if fallback is not None and not fallback.empty:
        return fallback

    return None


def _upsert_prices(
    conn: sqlite3.Connection | _PGConn | None,
    ticker: str,
    hist: pd.DataFrame,
    interval_minutes: int = 1440,
    market_cap: Optional[int] = None,
    fetched_from: Optional[datetime.date] = None,
    fetched_to: Optional[datetime.date] = None,
) -> int:
    """Insert/replace rows into prices table. Returns row count.

    fetched_from / fetched_to record what date range was *requested* (not just
    the dates where data exists). Pass them explicitly so that holidays and
    weekends at the boundaries are marked as covered and won't trigger spurious
    re-fetches. Defaults to the actual data min/max if omitted.
    """
    if conn is None:
        return 0
    is_daily_or_longer = interval_minutes >= 1440
    rows = []
    for dt, row in hist.iterrows():
        if is_daily_or_longer:
            date_str = pd.Timestamp(dt).strftime("%Y-%m-%d")
        else:
            date_str = pd.Timestamp(dt).strftime("%Y-%m-%d %H:%M:%S")
        rows.append((
            ticker,
            date_str,
            interval_minutes,
            _float(row.get("Open")),
            _float(row.get("High")),
            _float(row.get("Low")),
            _float(row.get("Close")),
            _int(row.get("Volume")),
            _float(row.get("Dividends")),
            _float(row.get("Stock Splits")),
            market_cap or _int(row.get("market_cap")),
        ))

    conn.executemany(
        """INSERT OR REPLACE INTO prices
           (ticker, date, interval_minutes, open, high, low, close, volume, dividends, stock_splits, market_cap)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        rows,
    )

    # Use explicitly provided range so holidays/weekends at boundaries are covered
    if is_daily_or_longer:
        r_from = fetched_from.isoformat() if fetched_from else hist.index.min().strftime("%Y-%m-%d")
        r_to = fetched_to.isoformat() if fetched_to else hist.index.max().strftime("%Y-%m-%d")
    else:
        # Intraday: record the actual data date range, not the requested gap
        r_from = hist.index.min().strftime("%Y-%m-%d")
        r_to = hist.index.max().strftime("%Y-%m-%d")
    conn.execute(
        "INSERT OR IGNORE INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes) VALUES (?, ?, ?, ?)",
        (ticker, r_from, r_to, interval_minutes),
    )
    conn.commit()
    return len(rows)


def _mark_no_data(conn: sqlite3.Connection | _PGConn | None, ticker: str) -> None:
    if conn is None:
        return
    conn.execute(
        "INSERT OR IGNORE INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        (ticker, datetime.datetime.now(datetime.timezone.utc).isoformat()),
    )
    conn.commit()


def _mark_fetched_empty(
        conn: sqlite3.Connection | _PGConn | None, ticker: str,
        start: datetime.date, end: datetime.date, interval_minutes: int = 1440) -> None:
    """Record that we fetched a range but got no rows (weekends/holidays/delisted).

    Uses INSERT OR IGNORE so re-running after an interrupted migration never
    creates duplicate fetched_ranges rows.
    """
    if conn is None:
        return
    conn.execute(
        "INSERT OR IGNORE INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes) VALUES (?, ?, ?, ?)",
        (ticker, start.isoformat(), end.isoformat(), interval_minutes),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Read from DB → DataFrame  (same format as old parquet cache)
# ---------------------------------------------------------------------------

def _localize_ny(naive: pd.Series) -> pd.Series:
    """Localize a naive wall-clock Series to America/New_York, tolerating a
    missing DST fall-back duplicate.

    ``ambiguous="infer"`` needs the repeated wall-clock hour to appear twice
    (once pre-transition, once post) to tell which is which. For 24/7 assets
    (crypto) whose intraday bars share a (ticker, date, interval_minutes)
    primary key, ``INSERT OR REPLACE`` collapses that duplicate at write
    time -- only the later (post-transition, standard-time) row survives --
    so on read only one occurrence remains and ``infer`` raises. Fall back to
    ``ambiguous=False`` (standard time), matching whichever row actually won
    the write-time collision.
    """
    try:
        return naive.dt.tz_localize(
            "America/New_York", nonexistent="shift_forward", ambiguous="infer"
        )
    except ValueError:
        return naive.dt.tz_localize(
            "America/New_York", nonexistent="shift_forward", ambiguous=False
        )


def _df_from_db(
    conn: sqlite3.Connection | _PGConn | None,
    ticker: str,
    start: datetime.date,
    end: datetime.date,
    interval_minutes: int = 1440,
) -> Optional[pd.DataFrame]:
    if conn is None:
        return None
    rows = conn.execute(
        """SELECT date, open, high, low, close, volume, dividends, stock_splits, market_cap
           FROM prices
           WHERE ticker=? AND date >= ? AND date <= ? AND interval_minutes=?
           ORDER BY date""",
        (ticker, start.isoformat(), end.isoformat(), interval_minutes),
    ).fetchall()

    if not rows:
        return None

    df = pd.DataFrame(rows, columns=[
        "Date", "Open", "High", "Low", "Close",
        "Volume", "Dividends", "Stock Splits", "market_cap"])
    df["Date"] = _localize_ny(pd.to_datetime(df["Date"]))
    df.set_index("Date", inplace=True)
    return df


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def _get_price_data_tiered(
    ticker: str,
    start: datetime.date,
    end: datetime.date,
    interval: str,
    interval_minutes: int,
) -> Optional[pd.DataFrame]:
    """Three-tier price lookup: local SQLite → remote PostgreSQL → external API.

    On a local cache hit the remote DB is never touched.  On a miss the data
    is pulled from remote (or fetched from the API if remote also lacks it)
    and written to the local mirror so the next call is a fast local hit.
    Both stores are kept in sync: every new API fetch is saved to remote first,
    then copied to local.
    """
    local_conn = _get_local_conn()
    remote_conn = _get_pg_conn()

    local_gaps = _compute_gaps(local_conn, ticker, start, end, interval_minutes)
    if len(local_gaps) == 0:
        return _df_from_db(local_conn, ticker, start, end, interval_minutes)

    for gap_start, gap_end in local_gaps:
        # Tier 2: what does remote still lack for this gap?
        remote_gaps = _compute_gaps(remote_conn, ticker, gap_start, gap_end, interval_minutes)

        # Tier 3: fetch from API for anything remote doesn't have yet
        for api_start, api_end in remote_gaps:
            hist = _fetch_with_fallback(ticker, api_start, api_end, interval)
            if hist is not None and not hist.empty:
                _upsert_prices(remote_conn, ticker, hist, interval_minutes,
                               fetched_from=api_start, fetched_to=api_end)
            else:
                _mark_fetched_empty(remote_conn, ticker, api_start, api_end, interval_minutes)

        # Sync this gap from remote → local (remote is now authoritative for the gap)
        remote_data = _df_from_db(remote_conn, ticker, gap_start, gap_end, interval_minutes)
        if remote_data is not None and not remote_data.empty:
            _upsert_prices(local_conn, ticker, remote_data, interval_minutes,
                           fetched_from=gap_start, fetched_to=gap_end)
        else:
            _mark_fetched_empty(local_conn, ticker, gap_start, gap_end, interval_minutes)

    return _df_from_db(local_conn, ticker, start, end, interval_minutes)


def fetch_bars_bulk_from_local(
    tickers_and_ranges: list[tuple[str, datetime.date, datetime.date]],
) -> dict[str, pd.DataFrame | None]:
    """Fetch daily OHLCV bars for many tickers from the local SQLite cache in exactly 3 queries.

    This is a high-throughput bulk-read designed for batch workers that need
    price data for hundreds of tickers simultaneously.  It avoids N individual
    round-trips by fetching all ``fetched_ranges`` and all ``prices`` rows in
    two SQL queries regardless of how many tickers are requested. Does NOT
    consult ``no_data_tickers`` -- coverage is determined purely from
    ``fetched_ranges``/``prices``, so a stale or unrelated no-data marker for
    a ticker never withholds data that's genuinely cached (see
    ``_compute_gaps``'s docstring for the incident that motivated this).

    Only tickers whose *entire* requested date range is fully covered by the
    local cache (no gaps) are included in the result.  Tickers absent from the
    returned dict have coverage gaps and callers should fall back to
    :func:`get_price_data` for them.

    Args:
        tickers_and_ranges: List of ``(ticker, start_date, end_date)`` tuples.
            Multiple entries for the same ticker are handled correctly.

    Returns:
        A dict mapping ``ticker → DataFrame | None``:

        - **DataFrame** — OHLCV data with columns ``datetime`` (UTC-aware),
          ``open``, ``high``, ``low``, ``close``, ``volume``; sorted by
          ``datetime`` ascending.
        - **None** — range is fully covered by the cache but contains zero
          price rows (a confirmed-empty period, e.g. pre-IPO/delisted).
        - **Absent key** — local cache has gaps; caller must fall back to
          :func:`get_price_data`.

    Note:
        Requires :func:`configure` to have been called with either
        ``remote=False`` or ``local_mirror_path`` set.  Returns ``{}`` when no
        local connection is available or the input list is empty.

    Example::

        import datetime
        import price_cache

        price_cache.configure(remote=False)
        result = price_cache.fetch_bars_bulk_from_local([
            ("AAPL", datetime.date(2024, 1, 1), datetime.date(2024, 3, 31)),
            ("MSFT", datetime.date(2024, 1, 1), datetime.date(2024, 3, 31)),
        ])
        if "AAPL" in result and result["AAPL"] is not None:
            print(result["AAPL"].head())
    """
    local_conn = _get_local_conn()
    if not local_conn or not tickers_and_ranges:
        return {}

    tickers = sorted({t for t, _, _ in tickers_and_ranges})
    if not tickers:
        return {}
    ph = ",".join("?" * len(tickers))
    iv = 1440  # daily

    # Query 1 — fetched_ranges (to detect coverage gaps per ticker)
    fr_rows = local_conn.execute(
        f"SELECT ticker, fetched_from, fetched_to FROM fetched_ranges"
        f" WHERE ticker IN ({ph}) AND interval_minutes=? ORDER BY ticker, fetched_from",
        (*tickers, iv),
    ).fetchall()
    fetched_by: dict[str, list[tuple[datetime.date, datetime.date]]] = {}
    for tkr, fr_s, to_s in fr_rows:
        fetched_by.setdefault(tkr, []).append(
            (datetime.date.fromisoformat(fr_s), datetime.date.fromisoformat(to_s))
        )

    # Determine which tickers are fully covered for their requested range
    covered: set[str] = set()
    for ticker, start, end in tickers_and_ranges:
        if ticker in covered:
            continue
        merged: list[tuple[datetime.date, datetime.date]] = []
        for r_from, r_to in fetched_by.get(ticker, []):
            if merged and r_from <= merged[-1][1] + datetime.timedelta(days=1):
                merged[-1] = (merged[-1][0], max(merged[-1][1], r_to))
            else:
                merged.append((r_from, r_to))
        cursor = start
        gap = False
        for c_from, c_to in merged:
            if c_from > end:
                break
            if cursor < c_from:
                gap = True
                break
            cursor = max(cursor, c_to + datetime.timedelta(days=1))
        if cursor <= end:
            gap = True
        if not gap:
            covered.add(ticker)

    result: dict[str, pd.DataFrame | None] = {}

    if covered:
        # Query 2 — price rows for all covered tickers in one shot
        covered_sorted = sorted(covered)
        ranges_for_covered = [
            (s, e) for tkr, s, e in tickers_and_ranges if tkr in covered
        ]
        global_min = min(s for s, _ in ranges_for_covered)
        global_max = max(e for _, e in ranges_for_covered)

        ph2 = ",".join("?" * len(covered_sorted))
        pr_rows = local_conn.execute(
            f"SELECT ticker, date, open, high, low, close, volume"
            f" FROM prices WHERE ticker IN ({ph2})"
            f" AND date >= ? AND date <= ? AND interval_minutes=?"
            f" ORDER BY ticker, date",
            (*covered_sorted, global_min.isoformat(),
             global_max.isoformat(), iv),
        ).fetchall()

        prices_by: dict[str, list] = {}
        for tkr, dt_s, o, h, l, c, v in pr_rows:
            prices_by.setdefault(tkr, []).append((dt_s, o, h, l, c, v))

        for ticker, start, end in tickers_and_ranges:
            if ticker not in covered:
                continue
            s_iso, e_iso = start.isoformat(), end.isoformat()
            rows = [r for r in prices_by.get(ticker, []) if s_iso <= r[0] <= e_iso]
            if not rows:
                result[ticker] = None
            else:
                df = pd.DataFrame(rows, columns=["datetime", "open", "high", "low", "close", "volume"])
                df["datetime"] = _localize_ny(pd.to_datetime(df["datetime"])).dt.tz_convert("UTC")
                df = df.sort_values("datetime").reset_index(drop=True)
                result[ticker] = df

    return result


def get_price_data(
    ticker: str,
    start_date: str,
    end_date: str,
    interval: str = "1d",
    db_path: str = DB_PATH,
) -> Optional[pd.DataFrame]:
    """Return OHLCV data for *ticker* between *start_date* and *end_date*.

    This is the primary entry point for fetching price data.  Only calls
    external APIs for date ranges not already present in the cache.  When
    called in remote mode with a local mirror configured (see
    :func:`configure`), uses a three-tier strategy:
    local SQLite → remote PostgreSQL → external API.

    Args:
        ticker: The stock ticker symbol (e.g. ``"AAPL"``).  Empty strings and
            non-string values are rejected and return ``None``.
        start_date: Start of the requested date range as an ISO-8601 string
            (``"YYYY-MM-DD"``), inclusive.
        end_date: End of the requested date range as an ISO-8601 string
            (``"YYYY-MM-DD"``), inclusive.
        interval: Bar interval using Yahoo Finance notation.  Supported values:
            ``"1m"``, ``"2m"``, ``"5m"``, ``"15m"``, ``"30m"``, ``"60m"``,
            ``"90m"``, ``"1h"``, ``"1d"`` (default), ``"5d"``, ``"1wk"``,
            ``"1mo"``, ``"3mo"``.
        db_path: Path to the local SQLite database.  Only used in local mode
            (``remote=False``); ignored in remote / three-tier mode.

    Returns:
        A ``pandas.DataFrame`` with a timezone-aware ``DatetimeIndex``
        (``America/New_York``) and columns:

        ``Open``, ``High``, ``Low``, ``Close``, ``Volume``, ``Dividends``,
        ``Stock Splits``, ``market_cap``

        Returns ``None`` when:

        - *ticker* is blank or not a string.
        - No price data exists for the requested range from any provider
          (already-cached data for OTHER ranges is unaffected -- a ticker
          with a `no_data_tickers` marker for one period still returns
          whatever is genuinely cached for a different period).

    Raises:
        ValueError: If *interval* is not one of the supported strings.

    Example::

        import price_cache

        price_cache.configure(remote=False)
        df = price_cache.get_price_data("AAPL", "2023-01-01", "2023-12-31")
        if df is not None:
            print(df[["Open", "Close"]].tail())
    """
    # Reject blank / NaN tickers before touching the DB
    if not ticker or not isinstance(ticker, str) or not ticker.strip():
        return None

    interval_minutes = _yf_interval_to_minutes(interval)
    start = datetime.date.fromisoformat(start_date)
    end = datetime.date.fromisoformat(end_date)

    if _remote_mode:
        return _get_price_data_tiered(ticker, start, end, interval, interval_minutes)

    conn = _get_conn(db_path)

    # Fill any gaps not yet fetched.  fetched_ranges tracks every attempted
    # range (with or without data), so the same network call is never repeated
    # for the same (ticker, period, interval) — including periods that genuinely have no
    # data (delisted, pre-IPO, holidays, etc.).
    gaps = _compute_gaps(conn, ticker, start, end, interval_minutes)

    for gap_start, gap_end in gaps:
        hist = _fetch_with_fallback(ticker, gap_start, gap_end, interval)
        if hist is not None and not hist.empty:
            market_cap = None
            try:
                info = yf.Ticker(ticker).info
                market_cap = info.get("marketCap")
            except Exception:
                pass
            _upsert_prices(conn, ticker, hist, interval_minutes, market_cap,
                           fetched_from=gap_start, fetched_to=gap_end)
        else:
            # No data returned — record the range so we never retry it.
            _mark_fetched_empty(conn, ticker, gap_start, gap_end, interval_minutes)

    return _df_from_db(conn, ticker, start, end, interval_minutes)


# ---------------------------------------------------------------------------
# Ticker lookup by company name
# ---------------------------------------------------------------------------

def _search_yahoo_finance(name: str) -> list[dict]:
    """Query Yahoo Finance search API and return list of quote dicts."""
    import urllib.request
    import urllib.parse
    import json

    query = urllib.parse.quote(name)
    url = (
        f"https://query1.finance.yahoo.com/v1/finance/search"
        f"?q={query}&quotesCount=5&newsCount=0&listsCount=0"
    )
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=10) as response:
            data = json.loads(response.read().decode("utf-8"))
    except Exception:
        return []
    return data.get("quotes", [])


def _strip_corporate_suffixes(name: str) -> str:
    """Remove common corporate form suffixes to improve search hits."""
    stripped = re.sub(r"\s+AB\s*\(publ\)\s*$", "", name, flags=re.IGNORECASE)
    stripped = re.sub(r"\s+AB\s*$", "", stripped, flags=re.IGNORECASE)
    stripped = re.sub(r"\s+Inc\.?\s*$", "", stripped, flags=re.IGNORECASE)
    stripped = re.sub(r"\s+Corp\.?\s*$", "", stripped, flags=re.IGNORECASE)
    stripped = re.sub(r"\s+Ltd\.?\s*$", "", stripped, flags=re.IGNORECASE)
    stripped = re.sub(r"\s+LLC\s*$", "", stripped, flags=re.IGNORECASE)
    stripped = re.sub(r"\s+PLC\s*$", "", stripped, flags=re.IGNORECASE)
    return stripped.strip()


def _pick_best_ticker(quotes: list[dict], original_name: str) -> Optional[str]:
    """Score Yahoo Finance quotes and return the best-matching ticker."""
    original_lower = original_name.lower().strip()
    best_match: Optional[str] = None
    best_score = -1

    for quote in quotes:
        symbol = quote.get("symbol")
        if not symbol:
            continue

        score = 0
        shortname = (quote.get("shortname") or "").lower()
        longname = (quote.get("longname") or "").lower()

        if original_lower == shortname or original_lower == longname:
            score = 100
        elif original_lower in shortname or original_lower in longname:
            score = 50
        elif shortname in original_lower or longname in original_lower:
            score = 40
        else:
            company_words = set(original_lower.split())
            name_words = set((shortname + " " + longname).split())
            overlap = len(company_words & name_words)
            score = overlap * 10

        if quote.get("quoteType") == "EQUITY":
            score += 5

        if score > best_score:
            best_score = score
            best_match = symbol

    return best_match


def lookup_ticker_by_name(company_name: str, db_path: str = DB_PATH) -> Optional[str]:
    """Return a ticker symbol for *company_name*, querying Yahoo Finance if needed.

    Results are cached in the ``ticker_lookup`` table so each unique company
    name is looked up at most once.  A two-stage search is performed: first the
    raw name, then the name with common corporate suffixes stripped (e.g.
    ``"Apple Inc."`` → ``"Apple"``).

    Args:
        company_name: The company name to look up (case-insensitive).
        db_path: Path to the local SQLite database used for caching results.
            Only relevant when the module is configured for local mode.

    Returns:
        The best-matching ticker symbol (e.g. ``"AAPL"``), or ``None`` when no
        ticker can be found.

    Example::

        import price_cache
        price_cache.configure(remote=False)
        ticker = price_cache.lookup_ticker_by_name("Apple Inc.")
        print(ticker)  # "AAPL"
    """
    if not company_name or not isinstance(company_name, str):
        return None

    normalized = company_name.strip().lower()
    conn = _get_conn(db_path)

    # Check cache first
    row = conn.execute(
        "SELECT ticker FROM ticker_lookup WHERE company_name = ?",
        (normalized,),
    ).fetchone()
    if row is not None:
        # empty string means "searched but not found"
        return row[0] or None

    # Not cached — search Yahoo Finance
    candidates = _search_yahoo_finance(company_name)
    best = _pick_best_ticker(candidates, company_name)

    # Fallback: try stripping corporate suffixes
    if best is None:
        stripped = _strip_corporate_suffixes(company_name)
        if stripped and stripped != company_name:
            candidates = _search_yahoo_finance(stripped)
            best = _pick_best_ticker(candidates, company_name)

    # Cache result (empty string = not found)
    conn.execute(
        "INSERT OR REPLACE INTO ticker_lookup (company_name, ticker, searched_at) VALUES (?, ?, ?)",
        (normalized, best or "", datetime.date.today().isoformat()),
    )
    conn.commit()
    return best


# ---------------------------------------------------------------------------
# Migration from old parquet cache
# ---------------------------------------------------------------------------

def migrate(dry_run: bool = False, db_path: str = DB_PATH) -> None:
    """Import all ``data/yfd_cache/*.parquet`` files into the SQLite price database.

    This is a one-time migration from the legacy per-call parquet file cache
    (``data/yfd_cache/``) into the new SQLite cache.  The parquet filenames
    encode the ticker and date range (``"TICKER YYYY-MM-DD YYYY-MM-DD.parquet"``);
    the migration reads each file, upserts its rows into ``prices``, and records
    the fetched range in ``fetched_ranges`` so those periods won't be re-fetched.

    Also imports ``data/yfd_cache/ticker_nodata.json`` (delisted / no-data
    tickers) into the ``no_data_tickers`` table.

    Args:
        dry_run: When ``True``, print what would be imported but make no
            database changes.
        db_path: Path to the target SQLite database.  Defaults to
            :data:`DB_PATH`.  Ignored in remote mode (writes to PostgreSQL).

    Example::

        import price_cache
        price_cache.configure(remote=False)
        price_cache.migrate(dry_run=True)   # preview
        price_cache.migrate()               # run for real
    """
    cache_dir = os.path.join("data", "yfd_cache")
    parquet_files = sorted(glob.glob(os.path.join(cache_dir, "*.parquet")))
    nodata_path = os.path.join(cache_dir, "ticker_nodata.json")

    print(f"Migration: {len(parquet_files)} parquet files → {db_path}")
    if dry_run:
        print("Dry run — no changes will be made.")
        for p in parquet_files[:10]:
            print(f"  would import: {os.path.basename(p)}")
        if len(parquet_files) > 10:
            print(f"  … and {len(parquet_files) - 10} more")
        return

    conn = _get_conn(db_path)
    total_rows = 0
    errors = 0

    for path in tqdm(parquet_files, desc="Importing parquets"):
        fname = os.path.splitext(os.path.basename(path))[0]
        parts = fname.rsplit(" ", 2)   # "TICKER YYYY-MM-DD YYYY-MM-DD"
        if len(parts) != 3:
            tqdm.write(f"  [skip] unrecognised filename: {fname}")
            errors += 1
            continue

        ticker, date_from_s, date_to_s = parts

        try:
            hist = pd.read_parquet(path)
        except Exception as exc:
            tqdm.write(f"  [skip] {fname}: {exc}")
            errors += 1
            continue

        try:
            d_from = datetime.date.fromisoformat(date_from_s)
            d_to = datetime.date.fromisoformat(date_to_s)
        except ValueError:
            tqdm.write(f"  [skip] bad dates in filename: {fname}")
            errors += 1
            continue

        if hist.empty:
            # Empty parquet = no data for this period; record so it's not re-fetched.
            _mark_fetched_empty(conn, ticker, d_from, d_to)
            continue

        # Normalise index
        hist.index = pd.to_datetime(hist.index).normalize().tz_localize(None)

        # Use filename dates for fetched_ranges so holidays at boundaries are
        # covered and won't cause spurious re-fetches later.
        n = _upsert_prices(conn, ticker, hist, interval_minutes=1440,
                           fetched_from=d_from, fetched_to=d_to)
        total_rows += n

    # Import no-data tickers
    if os.path.exists(nodata_path):
        with open(nodata_path) as f:
            nodata = json.load(f)
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        conn.executemany(
            "INSERT OR IGNORE INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
            [(t, now_iso) for t in nodata],
        )
        conn.commit()
        print(f"Imported {len(nodata)} no-data tickers.")

    print(f"\nDone. {total_rows:,} price rows imported. {errors} files skipped.")
    _print_stats(conn)


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

def _print_stats(conn) -> None:
    n_tickers = conn.execute("SELECT COUNT(DISTINCT ticker) FROM prices").fetchone()[0]
    n_rows = conn.execute("SELECT COUNT(*) FROM prices").fetchone()[0]
    n_ranges = conn.execute("SELECT COUNT(*) FROM fetched_ranges").fetchone()[0]
    date_min = conn.execute("SELECT MIN(date) FROM prices").fetchone()[0]
    date_max = conn.execute("SELECT MAX(date) FROM prices").fetchone()[0]
    n_empty_tk = conn.execute("""
        SELECT COUNT(DISTINCT f.ticker)
        FROM fetched_ranges f
        WHERE NOT EXISTS (SELECT 1 FROM prices p WHERE p.ticker = f.ticker)
    """).fetchone()[0]

    if isinstance(conn, _PGConn):
        db_label = "remote PostgreSQL (" + POSTGRES_URL.split("@")[-1].split("/")[0] + ")"
    else:
        db_label = DB_PATH

    print(f"""
Cache stats ({db_label}):
  Tickers with data    : {n_tickers:,}
  Tickers empty/dead   : {n_empty_tk:,}  (fetched, no data returned — won't retry same period)
  Total price rows     : {n_rows:,}
  Date range           : {date_min} → {date_max}
  Fetched ranges total : {n_ranges:,}
""")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _float(v) -> Optional[float]:
    try:
        return float(v) if v is not None and v == v else None
    except (TypeError, ValueError):
        return None


def _int(v) -> Optional[int]:
    try:
        return int(v) if v is not None and v == v else None
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    from . import _config as _config_mod
    cfg = _config_mod.load_config_from_args()
    reconfigure_from_config(cfg)

    parser = argparse.ArgumentParser(description="Price cache tools")
    parser.add_argument("--configfile", help=argparse.SUPPRESS)
    parser.add_argument("--migrate",    action="store_true", help="Import existing parquet files")
    parser.add_argument("--dry-run",    action="store_true", help="With --migrate: show plan only")
    parser.add_argument("--stats",      action="store_true", help="Print cache coverage stats")
    parser.add_argument("--fetch",      nargs=3, metavar=("TICKER", "START", "END"),
                        help="Test a fetch, e.g. --fetch AAPL 2020-01-01 2020-12-31")
    parser.add_argument("--interval",   default="1d",
                        help="Bar interval (1m, 2m, 5m, 15m, 30m, 60m, 90m, 1h, 1d, 5d, 1wk, 1mo, 3mo)")
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="Show debug-level messages (fallback sources, rate limits, etc.)")
    db_group = parser.add_mutually_exclusive_group()
    db_group.add_argument("--remote-db", dest="db_mode", action="store_const", const="remote",
                          help="Use remote PostgreSQL database (default)")
    db_group.add_argument("--local-db",  dest="db_mode", action="store_const", const="local",
                          help="Use local SQLite database (data/yfd_prices.db)")
    args = parser.parse_args()
    configure_logging(verbose=args.verbose)
    if args.db_mode is None:
        args.db_mode = "local" if cfg.get("database", {}).get("local_db", False) else "remote"
    configure(remote=(args.db_mode != "local"))

    if args.migrate:
        migrate(dry_run=args.dry_run)
    elif args.stats:
        _print_stats(_get_conn())
    elif args.fetch:
        ticker, start, end = args.fetch
        print(f"Fetching {ticker} {start} → {end} (interval={args.interval}) …")
        df = get_price_data(ticker, start, end, interval=args.interval)
        if df is None:
            print("No data returned.")
        else:
            print(df)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
