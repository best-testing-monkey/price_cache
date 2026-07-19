"""Tests for the no_data_tickers TTL mechanism.

A provider outage must not permanently poison a ticker: markers written to
``no_data_tickers`` are only trusted for `_cache.NO_DATA_TTL_SECONDS`
(1 hour). Expired markers — including legacy bare-date rows from before the
TTL existed — are purged lazily the next time they're read and the ticker is
treated as fetchable again.
"""
import datetime
import sqlite3

import price_cache
import price_cache._cache as _cache


def _utc_iso(delta: datetime.timedelta = datetime.timedelta(0)) -> str:
    return (datetime.datetime.now(datetime.timezone.utc) - delta).isoformat()


def _memory_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    _cache._init_schema(conn)
    return conn


def _no_data_rows(conn) -> list:
    return conn.execute("SELECT ticker, noted_at FROM no_data_tickers").fetchall()


# ---------------------------------------------------------------------------
# _no_data_marker_expired — pure logic
# ---------------------------------------------------------------------------

def test_marker_expired_none_or_empty():
    assert _cache._no_data_marker_expired(None) is True
    assert _cache._no_data_marker_expired("") is True


def test_marker_expired_fresh_timestamp_not_expired():
    assert _cache._no_data_marker_expired(_utc_iso()) is False


def test_marker_expired_old_timestamp_is_expired():
    old = _utc_iso(datetime.timedelta(seconds=_cache.NO_DATA_TTL_SECONDS + 60))
    assert _cache._no_data_marker_expired(old) is True


def test_marker_expired_just_under_ttl_not_expired():
    recent = _utc_iso(datetime.timedelta(seconds=_cache.NO_DATA_TTL_SECONDS - 60))
    assert _cache._no_data_marker_expired(recent) is False


def test_marker_expired_legacy_date_only_always_expired():
    # Legacy rows store a bare YYYY-MM-DD with no time component. Even
    # "today's" date must be treated as expired since we can't know its age.
    today = datetime.date.today().isoformat()
    assert _cache._no_data_marker_expired(today) is True


def test_marker_expired_unparseable_is_expired():
    assert _cache._no_data_marker_expired("not-a-timestamp") is True


# ---------------------------------------------------------------------------
# _mark_no_data — writes a parseable UTC timestamp
# ---------------------------------------------------------------------------

def test_mark_no_data_writes_parseable_utc_timestamp():
    conn = _memory_conn()
    _cache._mark_no_data(conn, "ZZZZ")
    rows = _no_data_rows(conn)
    assert len(rows) == 1
    ticker, noted_at = rows[0]
    assert ticker == "ZZZZ"
    parsed = datetime.datetime.fromisoformat(noted_at)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    age = (datetime.datetime.now(datetime.timezone.utc) - parsed).total_seconds()
    assert 0 <= age < 5
    assert _cache._no_data_marker_expired(noted_at) is False


# ---------------------------------------------------------------------------
# _ticker_delisted — single-row read path
# ---------------------------------------------------------------------------

def test_ticker_delisted_fresh_marker_blocks_ticker():
    conn = _memory_conn()
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("AAPL", _utc_iso()),
    )
    conn.commit()
    assert _cache._ticker_delisted(conn, "AAPL") is True
    # Fresh marker must not be purged.
    assert len(_no_data_rows(conn)) == 1


def test_ticker_delisted_expired_marker_ignored_and_removed():
    conn = _memory_conn()
    old = _utc_iso(datetime.timedelta(seconds=_cache.NO_DATA_TTL_SECONDS + 3600))
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("MSFT", old),
    )
    conn.commit()
    assert _cache._ticker_delisted(conn, "MSFT") is False
    # Self-healing: the stale row must be deleted.
    assert _no_data_rows(conn) == []


def test_ticker_delisted_legacy_date_only_marker_ignored_and_removed():
    conn = _memory_conn()
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("TSLA", "2026-07-10"),
    )
    conn.commit()
    assert _cache._ticker_delisted(conn, "TSLA") is False
    assert _no_data_rows(conn) == []


def test_ticker_delisted_no_marker_returns_false():
    conn = _memory_conn()
    assert _cache._ticker_delisted(conn, "NOPE") is False


def test_ticker_delisted_none_conn_returns_false():
    assert _cache._ticker_delisted(None, "AAPL") is False


# ---------------------------------------------------------------------------
# fetch_bars_bulk_from_local — bulk-hints path honors the same TTL rule
# ---------------------------------------------------------------------------

def _insert_price_row(conn, ticker: str, date: str) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO prices "
        "(ticker, date, interval_minutes, open, high, low, close, volume) "
        "VALUES (?, ?, 1440, 1.0, 1.0, 1.0, 1.0, 100)",
        (ticker, date),
    )


def test_fetch_bars_bulk_honors_no_data_ttl(tmp_path):
    db_path = str(tmp_path / "bulk_ttl.db")
    price_cache.configure(remote=False, local_mirror_path=db_path)
    conn = _cache._get_local_conn()

    start = datetime.date(2024, 1, 1)
    end = datetime.date(2024, 1, 3)

    # FRESH: marker inside the TTL window -> stays delisted (None result).
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("FRESH", _utc_iso()),
    )

    # EXPIRED: marker outside the TTL window, but fully covered by cached
    # prices -> must be treated as fetchable, not delisted.
    old = _utc_iso(datetime.timedelta(seconds=_cache.NO_DATA_TTL_SECONDS + 60))
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("EXPIRED", old),
    )
    conn.execute(
        "INSERT INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes) "
        "VALUES (?, ?, ?, 1440)",
        ("EXPIRED", start.isoformat(), end.isoformat()),
    )
    for d in ("2024-01-01", "2024-01-02", "2024-01-03"):
        _insert_price_row(conn, "EXPIRED", d)

    # LEGACY: bare date-only marker, also fully covered -> fetchable.
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("LEGACY", "2026-07-10"),
    )
    conn.execute(
        "INSERT INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes) "
        "VALUES (?, ?, ?, 1440)",
        ("LEGACY", start.isoformat(), end.isoformat()),
    )
    for d in ("2024-01-01", "2024-01-02", "2024-01-03"):
        _insert_price_row(conn, "LEGACY", d)

    conn.commit()

    result = price_cache.fetch_bars_bulk_from_local([
        ("FRESH", start, end),
        ("EXPIRED", start, end),
        ("LEGACY", start, end),
    ])

    assert result["FRESH"] is None
    assert result["EXPIRED"] is not None
    assert len(result["EXPIRED"]) == 3
    assert result["LEGACY"] is not None
    assert len(result["LEGACY"]) == 3

    # Expired / legacy rows must be purged from no_data_tickers as a
    # side-effect of the read; the fresh one must survive.
    remaining = {t for t, _ in conn.execute(
        "SELECT ticker, noted_at FROM no_data_tickers"
    ).fetchall()}
    assert remaining == {"FRESH"}

    price_cache.close_all_connections()
    price_cache.configure(remote=False)  # restore default for other tests
