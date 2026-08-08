"""Tests for the no_data_tickers TTL mechanism and _ticker_delisted's own logic.

`_ticker_delisted`/`_no_data_marker_expired`/`_mark_no_data` remain as a
self-contained, tested audit trail of "a fetch attempt for this ticker found
nothing at time X" — useful for diagnostics — but as of 2026-08, NEITHER
`_compute_gaps` (used by `get_price_data`, both the local-mode and
remote-tiered paths) NOR `fetch_bars_bulk_from_local` consult it anymore to
decide whether to return data. A single no_data_tickers row used to block an
entire ticker for every future call, including date ranges that had nothing
to do with the marker and had hundreds of thousands of rows of real cached
data (see `_compute_gaps`'s docstring for the incident). `fetched_ranges`
already tracks known-empty sub-ranges at the correct per-range granularity
via `_mark_fetched_empty`, which is sufficient on its own to avoid repeat
network calls for genuinely empty periods — no separate ticker-wide gate is
needed, and the class of tests below now proves the opposite of what an
earlier version of this suite asserted: a fresh marker must NOT suppress
already-cached data.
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

def test_ticker_delisted_fresh_marker_returns_true():
    # Note: _ticker_delisted() itself is unchanged and still correctly
    # reports "yes, there's a fresh marker" -- it's just no longer consulted
    # by get_price_data/fetch_bars_bulk_from_local to gate what they return
    # (see the module docstring and test_compute_gaps_* below).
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
# fetch_bars_bulk_from_local — no_data_tickers must never suppress data that
# is genuinely cached (see _compute_gaps' docstring for the 2026-08 incident
# this fixes: a single no_data_tickers row used to block an entire ticker,
# including date ranges that had nothing to do with the marker and had
# hundreds of thousands of real cached rows).
# ---------------------------------------------------------------------------

def _insert_price_row(conn, ticker: str, date: str) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO prices "
        "(ticker, date, interval_minutes, open, high, low, close, volume) "
        "VALUES (?, ?, 1440, 1.0, 1.0, 1.0, 1.0, 100)",
        (ticker, date),
    )


def test_fetch_bars_bulk_ignores_no_data_marker_when_range_is_cached(tmp_path):
    db_path = str(tmp_path / "bulk_ttl.db")
    price_cache.configure(remote=False, local_mirror_path=db_path)
    conn = _cache._get_local_conn()

    start = datetime.date(2024, 1, 1)
    end = datetime.date(2024, 1, 3)

    # MARKED_BUT_CACHED: a FRESH no_data_tickers marker exists, but the
    # requested range is fully covered by real cached prices -- the fix
    # under test is that this must still return the cached data, not None
    # and not be silently dropped from the result.
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("MARKED_BUT_CACHED", _utc_iso()),
    )
    conn.execute(
        "INSERT INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes) "
        "VALUES (?, ?, ?, 1440)",
        ("MARKED_BUT_CACHED", start.isoformat(), end.isoformat()),
    )
    for d in ("2024-01-01", "2024-01-02", "2024-01-03"):
        _insert_price_row(conn, "MARKED_BUT_CACHED", d)

    # MARKED_AND_UNCACHED: a fresh marker AND no cached data at all for the
    # requested range -- must be a genuine gap (absent from result, caller
    # falls back to get_price_data), not an incorrect explicit None.
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("MARKED_AND_UNCACHED", _utc_iso()),
    )

    conn.commit()

    result = price_cache.fetch_bars_bulk_from_local([
        ("MARKED_BUT_CACHED", start, end),
        ("MARKED_AND_UNCACHED", start, end),
    ])

    assert result["MARKED_BUT_CACHED"] is not None
    assert len(result["MARKED_BUT_CACHED"]) == 3
    assert "MARKED_AND_UNCACHED" not in result

    # no_data_tickers is no longer consulted by this function at all -- both
    # rows must be left exactly as they were (this function neither reads
    # nor purges that table anymore).
    remaining = {t for t, _ in conn.execute(
        "SELECT ticker, noted_at FROM no_data_tickers"
    ).fetchall()}
    assert remaining == {"MARKED_BUT_CACHED", "MARKED_AND_UNCACHED"}

    price_cache.close_all_connections()
    price_cache.configure(remote=False)  # restore default for other tests


# ---------------------------------------------------------------------------
# _compute_gaps / get_price_data — the direct WLD-USD-shaped repro: a fresh
# no_data_tickers marker for the TICKER must not suppress cached data for a
# date RANGE that has nothing to do with the marker.
# ---------------------------------------------------------------------------

def _insert_fetched_range(conn, ticker: str, fetched_from: str, fetched_to: str,
                           interval_minutes: int = 1440) -> None:
    conn.execute(
        "INSERT INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes) "
        "VALUES (?, ?, ?, ?)",
        (ticker, fetched_from, fetched_to, interval_minutes),
    )


def test_compute_gaps_ignores_fresh_no_data_marker_for_covered_range():
    """Direct repro of the 2026-08 incident: WLD-USD had a fresh
    no_data_tickers marker noted for 2026-07-27, and a request for
    2026-06-15..2026-07-05 (fully cached, nowhere near the marked date)
    returned None instead of the cached range. _compute_gaps must return
    an empty gap list (fully covered), not None, regardless of any marker.
    """
    conn = _memory_conn()
    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("WLD-USD", _utc_iso()),
    )
    _insert_fetched_range(conn, "WLD-USD", "2026-05-31", "2026-07-05")
    conn.commit()

    gaps = _cache._compute_gaps(
        conn, "WLD-USD",
        datetime.date(2026, 6, 15), datetime.date(2026, 7, 5),
    )
    assert gaps == []


def test_get_price_data_returns_cached_range_despite_fresh_no_data_marker(tmp_path):
    db_path = str(tmp_path / "gaps_repro.db")
    price_cache.configure(remote=False, local_mirror_path=db_path)
    conn = _cache._get_local_conn()

    conn.execute(
        "INSERT INTO no_data_tickers (ticker, noted_at) VALUES (?, ?)",
        ("WLD-USD", _utc_iso()),
    )
    _insert_fetched_range(conn, "WLD-USD", "2026-05-31", "2026-07-05")
    for d in ("2026-06-15", "2026-06-16", "2026-06-17"):
        _insert_price_row(conn, "WLD-USD", d)
    conn.commit()

    df = price_cache.get_price_data("WLD-USD", "2026-06-15", "2026-06-17", interval="1d")

    assert df is not None
    assert len(df) == 3

    price_cache.close_all_connections()
    price_cache.configure(remote=False)
