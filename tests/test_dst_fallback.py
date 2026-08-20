"""Regression tests for the US DST fall-back crash on intraday reads.

For 24/7 assets (crypto), hourly bars around a fall-back transition (e.g.
2025-11-02) both localize to the same America/New_York wall-clock hour
(01:00, once EDT once EST). Since `prices` is keyed on
(ticker, date, interval_minutes) with a naive wall-clock `date` string,
`INSERT OR REPLACE` collapses the two into one row -- so by the time a read
tries `tz_localize(..., ambiguous="infer")`, only one occurrence of the
ambiguous hour remains and `infer` cannot tell which side of the transition
it's on, raising ValueError. `_localize_ny` must fall back gracefully
instead of propagating that crash.

This is the path `get_price_data()` -> `_get_price_data_tiered()` ->
`_df_from_db()` uses for intraday reads. `fetch_bars_bulk_from_local()`
shares the same `_localize_ny` helper but is hardcoded to daily bars
(interval_minutes=1440), so it can never reach the ambiguous hour itself;
it's covered here only to confirm the refactor left its daily path intact.
"""
import datetime
import sqlite3

import pandas as pd

import price_cache
import price_cache._cache as _cache


def _memory_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    _cache._init_schema(conn)
    return conn


def _insert_hourly_row(conn, ticker: str, date: str) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO prices "
        "(ticker, date, interval_minutes, open, high, low, close, volume) "
        "VALUES (?, ?, 60, 1.0, 1.0, 1.0, 1.0, 100)",
        (ticker, date),
    )


def test_localize_ny_handles_normal_series():
    naive = pd.to_datetime(pd.Series(["2025-01-01 09:00:00", "2025-01-01 10:00:00"]))
    out = _cache._localize_ny(naive)
    assert str(out.dt.tz) == "America/New_York"


def test_localize_ny_falls_back_when_ambiguous_duplicate_is_missing():
    # Only one occurrence of the fall-back hour present (the write-time
    # collision already dropped its pair) -- ambiguous="infer" alone raises.
    naive = pd.to_datetime(pd.Series([
        "2025-11-02 00:00:00",
        "2025-11-02 01:00:00",
        "2025-11-02 02:00:00",
    ]))
    out = _cache._localize_ny(naive)  # must not raise
    assert len(out) == 3
    assert str(out.dt.tz) == "America/New_York"


def test_localize_ny_still_infers_when_duplicate_present():
    naive = pd.to_datetime(pd.Series([
        "2025-11-02 00:00:00",
        "2025-11-02 01:00:00",  # EDT occurrence
        "2025-11-02 01:00:00",  # EST occurrence
        "2025-11-02 02:00:00",
    ]))
    out = _cache._localize_ny(naive)
    offsets = [ts.utcoffset() for ts in out]
    assert offsets[1] != offsets[2]  # correctly disambiguated, not collapsed


def test_df_from_db_survives_dst_fallback_collision():
    conn = _memory_conn()
    for d in ("2025-11-02 00:00:00", "2025-11-02 01:00:00", "2025-11-02 02:00:00"):
        _insert_hourly_row(conn, "BTC-USD", d)
    conn.commit()

    df = _cache._df_from_db(
        conn, "BTC-USD",
        datetime.date(2025, 11, 1), datetime.date(2025, 11, 3),
        interval_minutes=60,
    )
    assert df is not None
    assert len(df) == 3
    assert str(df.index.tz) == "America/New_York"


def test_fetch_bars_bulk_daily_path_unaffected(tmp_path):
    # fetch_bars_bulk_from_local is hardcoded to interval_minutes=1440
    # (daily) and so can never hit the ambiguous fall-back hour itself, but
    # it shares the refactored _localize_ny helper -- confirm the ordinary
    # daily path still round-trips correctly through it.
    db_path = str(tmp_path / "dst_bulk.db")
    price_cache.configure(remote=False, local_mirror_path=db_path)
    conn = _cache._get_local_conn()

    for d in ("2025-11-01", "2025-11-02", "2025-11-03"):
        conn.execute(
            "INSERT OR REPLACE INTO prices "
            "(ticker, date, interval_minutes, open, high, low, close, volume) "
            "VALUES (?, ?, 1440, 1.0, 1.0, 1.0, 1.0, 100)",
            ("BTC-USD", d),
        )
    conn.execute(
        "INSERT INTO fetched_ranges (ticker, fetched_from, fetched_to, interval_minutes) "
        "VALUES (?, ?, ?, 1440)",
        ("BTC-USD", "2025-11-01", "2025-11-03"),
    )
    conn.commit()

    result = price_cache.fetch_bars_bulk_from_local([
        ("BTC-USD", datetime.date(2025, 11, 1), datetime.date(2025, 11, 3)),
    ])

    assert result.get("BTC-USD") is not None
    assert len(result["BTC-USD"]) == 3

    price_cache.close_all_connections()
    price_cache.configure(remote=False)
