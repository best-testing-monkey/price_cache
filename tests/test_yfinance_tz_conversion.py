"""_fetch_yfinance must convert intraday data to America/New_York before
stripping tz info, not assume the source index is already NY-local.

yfinance returns intraday bars tz-aware in the asset's *native* timezone:
America/New_York for US equities, but UTC for 24/7 assets like crypto. A
bare `tz_localize(None)` on a UTC-aware index silently mislabels every
crypto bar as NY-local (off by 4-5 hours) and, at the DST fall-back
transition, is also the deeper cause behind test_dst_fallback.py's crash
(two real, 1-hour-apart UTC bars end up with the *same* naive label only
once correctly converted to NY -- but before this fix, they never collided
in the first place because they were never converted to NY at all; they
just carried the wrong meaning).
"""
import datetime
from unittest.mock import MagicMock, patch

import pandas as pd

import price_cache._cache as _cache


def _fake_history_utc() -> pd.DataFrame:
    # Crypto-shaped: yfinance returns this tz-aware in UTC.
    idx = pd.date_range("2025-11-02 04:00:00", periods=4, freq="h", tz="UTC")
    return pd.DataFrame({
        "Open": [1.0, 2.0, 3.0, 4.0], "High": [1, 2, 3, 4], "Low": [1, 2, 3, 4],
        "Close": [1, 2, 3, 4], "Volume": [1, 1, 1, 1],
    }, index=idx)


def _fake_history_ny() -> pd.DataFrame:
    # Equity-shaped: yfinance returns this tz-aware in America/New_York already.
    idx = pd.date_range("2025-11-03 09:30:00", periods=4, freq="h", tz="America/New_York")
    return pd.DataFrame({
        "Open": [1.0, 2.0, 3.0, 4.0], "High": [1, 2, 3, 4], "Low": [1, 2, 3, 4],
        "Close": [1, 2, 3, 4], "Volume": [1, 1, 1, 1],
    }, index=idx)


def _patched_ticker(hist_df):
    mock_ticker = MagicMock()
    mock_ticker.history.return_value = hist_df
    return patch("price_cache._cache.yf.Ticker", return_value=mock_ticker)


def test_crypto_utc_index_converted_to_ny_wallclock():
    with _patched_ticker(_fake_history_utc()):
        hist, rate_limited = _cache._fetch_yfinance(
            "BTC-USD", datetime.date(2025, 11, 2), datetime.date(2025, 11, 3), interval="1h"
        )
    assert rate_limited is False
    assert hist.index.tz is None  # stored naive, but must now be NY-equivalent
    # 04:00, 05:00, 06:00, 07:00 UTC on 2025-11-02 -> 00:00, 01:00(EDT), 01:00(EST), 02:00 NY
    expected = ["2025-11-02 00:00:00", "2025-11-02 01:00:00",
                "2025-11-02 01:00:00", "2025-11-02 02:00:00"]
    assert [t.strftime("%Y-%m-%d %H:%M:%S") for t in hist.index] == expected


def test_equity_ny_index_left_correct():
    with _patched_ticker(_fake_history_ny()):
        hist, _ = _cache._fetch_yfinance(
            "AAPL", datetime.date(2025, 11, 3), datetime.date(2025, 11, 3), interval="1h"
        )
    assert hist.index.tz is None
    expected = ["2025-11-03 09:30:00", "2025-11-03 10:30:00",
                "2025-11-03 11:30:00", "2025-11-03 12:30:00"]
    assert [t.strftime("%Y-%m-%d %H:%M:%S") for t in hist.index] == expected
