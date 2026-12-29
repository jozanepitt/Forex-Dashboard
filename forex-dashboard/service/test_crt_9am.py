"""9AM CRT: NY H4 candle boundaries, signal rules, Discord grade gate.

Times use America/New_York (DST-aware) and Africa/Johannesburg (UTC+2).
Exness server time is UTC+0; NY 4H candles are built from M15, not broker H4.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import alerts
from crt_strategy import analyze_pair, analyze_pair_5am, analyze_pair_9am
from crt_utils import NY, bucket_start_ny, build_h4_buckets, ny_dt, ny_h4_candle_bounds

SAST = ZoneInfo("Africa/Johannesburg")
UTC = timezone.utc

# December 2026 is EST (UTC-5): NY hour H -> UTC H+5, SAST H+7.
# US summer 2026 is EDT (UTC-4): NY hour H -> UTC H+4, SAST H+6.


def _ny(y, m, d, hh, mm=0):
    return datetime(y, m, d, hh, mm, tzinfo=NY)


def _fmt_utc(dt):
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M")


def _fmt_sast(dt):
    return dt.astimezone(SAST).strftime("%Y-%m-%d %H:%M")


def _assert_bounds(day, hour, start_utc, end_utc, start_sast, end_sast):
    b = ny_h4_candle_bounds(day, hour)
    assert _fmt_utc(b["start_utc"]) == start_utc, (hour, _fmt_utc(b["start_utc"]), start_utc)
    assert _fmt_utc(b["end_utc"]) == end_utc
    assert _fmt_sast(b["start_sast"]) == start_sast
    assert _fmt_sast(b["end_sast"]) == end_sast
    # bucket_start_ny must agree with the open instant
    assert bucket_start_ny(b["start_ny"]) == b["start_ny"]
    mid = b["start_ny"] + timedelta(hours=1, minutes=15)
    assert bucket_start_ny(mid) == b["start_ny"]
    last = b["end_ny"] - timedelta(minutes=15)
    assert bucket_start_ny(last) == b["start_ny"]


# ── candle boundaries ─────────────────────────────────────────────────────────

def test_december_est_all_six_ny_h4_candles():
    """Tuesday 15 Dec 2026 (EST). 5PM/9PM belong to the evening of the 14th
    for the trading day that contains the 15th's 1AM, but the helper is
    keyed by the NY calendar day of the open itself."""
    d14 = _ny(2026, 12, 14, 12)
    d15 = _ny(2026, 12, 15, 12)
    _assert_bounds(d14, 17, "2026-12-14 22:00", "2026-12-15 02:00",
                   "2026-12-15 00:00", "2026-12-15 04:00")
    _assert_bounds(d14, 21, "2026-12-15 02:00", "2026-12-15 06:00",
                   "2026-12-15 04:00", "2026-12-15 08:00")
    _assert_bounds(d15, 1, "2026-12-15 06:00", "2026-12-15 10:00",
                   "2026-12-15 08:00", "2026-12-15 12:00")
    _assert_bounds(d15, 5, "2026-12-15 10:00", "2026-12-15 14:00",
                   "2026-12-15 12:00", "2026-12-15 16:00")
    _assert_bounds(d15, 9, "2026-12-15 14:00", "2026-12-15 18:00",
                   "2026-12-15 16:00", "2026-12-15 20:00")
    _assert_bounds(d15, 13, "2026-12-15 18:00", "2026-12-15 22:00",
                   "2026-12-15 20:00", "2026-12-16 00:00")


def test_us_summer_edt_9am_is_one_hour_earlier_in_sast():
    d = _ny(2026, 7, 15, 12)
    prev = _ny(2026, 7, 14, 12)
    _assert_bounds(prev, 17, "2026-07-14 21:00", "2026-07-15 01:00",
                   "2026-07-14 23:00", "2026-07-15 03:00")
    _assert_bounds(prev, 21, "2026-07-15 01:00", "2026-07-15 05:00",
                   "2026-07-15 03:00", "2026-07-15 07:00")
    _assert_bounds(d, 1, "2026-07-15 05:00", "2026-07-15 09:00",
                   "2026-07-15 07:00", "2026-07-15 11:00")
    _assert_bounds(d, 5, "2026-07-15 09:00", "2026-07-15 13:00",
                   "2026-07-15 11:00", "2026-07-15 15:00")
    _assert_bounds(d, 9, "2026-07-15 13:00", "2026-07-15 17:00",
                   "2026-07-15 15:00", "2026-07-15 19:00")
    _assert_bounds(d, 13, "2026-07-15 17:00", "2026-07-15 21:00",
                   "2026-07-15 19:00", "2026-07-15 23:00")


def test_dst_spring_forward_week_march_2026():
    """US clocks spring forward Sunday 8 Mar 2026. Friday 6th is still EST;
    Monday 9th is EDT. SAST/UTC do not change."""
    fri = _ny(2026, 3, 6, 12)
    mon = _ny(2026, 3, 9, 12)
    _assert_bounds(fri, 9, "2026-03-06 14:00", "2026-03-06 18:00",
                   "2026-03-06 16:00", "2026-03-06 20:00")
    _assert_bounds(fri, 1, "2026-03-06 06:00", "2026-03-06 10:00",
                   "2026-03-06 08:00", "2026-03-06 12:00")
    _assert_bounds(mon, 9, "2026-03-09 13:00", "2026-03-09 17:00",
                   "2026-03-09 15:00", "2026-03-09 19:00")
    _assert_bounds(mon, 1, "2026-03-09 05:00", "2026-03-09 09:00",
                   "2026-03-09 07:00", "2026-03-09 11:00")
    _assert_bounds(mon, 5, "2026-03-09 09:00", "2026-03-09 13:00",
                   "2026-03-09 11:00", "2026-03-09 15:00")


def test_dst_fall_back_week_november_2026():
    """US clocks fall back Sunday 1 Nov 2026. Friday 30 Oct is still EDT;
    Monday 2 Nov is EST."""
    fri = _ny(2026, 10, 30, 12)
    mon = _ny(2026, 11, 2, 12)
    _assert_bounds(fri, 9, "2026-10-30 13:00", "2026-10-30 17:00",
                   "2026-10-30 15:00", "2026-10-30 19:00")
    _assert_bounds(fri, 5, "2026-10-30 09:00", "2026-10-30 13:00",
                   "2026-10-30 11:00", "2026-10-30 15:00")
    _assert_bounds(mon, 9, "2026-11-02 14:00", "2026-11-02 18:00",
                   "2026-11-02 16:00", "2026-11-02 20:00")
    _assert_bounds(mon, 1, "2026-11-02 06:00", "2026-11-02 10:00",
                   "2026-11-02 08:00", "2026-11-02 12:00")
    _assert_bounds(mon, 5, "2026-11-02 10:00", "2026-11-02 14:00",
                   "2026-11-02 12:00", "2026-11-02 16:00")


def test_sunday_open_and_friday_close_december():
    """Forex week: Sunday 5PM NY open through Friday 5PM NY close."""
    sun = _ny(2026, 12, 13, 17)
    fri = _ny(2026, 12, 18, 12)
    _assert_bounds(sun, 17, "2026-12-13 22:00", "2026-12-14 02:00",
                   "2026-12-14 00:00", "2026-12-14 04:00")
    # Friday 1PM candle ends at Friday 5PM NY = 22:00 UTC = Saturday 00:00 SAST
    _assert_bounds(fri, 13, "2026-12-18 18:00", "2026-12-18 22:00",
                   "2026-12-18 20:00", "2026-12-19 00:00")
    _assert_bounds(fri, 9, "2026-12-18 14:00", "2026-12-18 18:00",
                   "2026-12-18 16:00", "2026-12-18 20:00")


def test_year_boundary_29_dec_2026_to_2_jan_2027():
    """Still EST across New Year. 9AM stays 16:00-20:00 SAST."""
    for day in (
        _ny(2026, 12, 29, 12),
        _ny(2026, 12, 30, 12),
        _ny(2026, 12, 31, 12),
        _ny(2027, 1, 1, 12),
        _ny(2027, 1, 2, 12),
    ):
        b = ny_h4_candle_bounds(day, 9)
        assert b["start_sast"].hour == 16
        assert b["end_sast"].hour == 20
        assert b["start_utc"].hour == 14
        b1 = ny_h4_candle_bounds(day, 1)
        assert b1["start_sast"].hour == 8
        b5 = ny_h4_candle_bounds(day, 5)
        assert b5["start_sast"].hour == 12


def test_existing_1am_and_5am_bucket_starts_unchanged_in_december():
    ts_1am = int(_ny(2026, 12, 15, 1, 0).astimezone(UTC).timestamp())
    ts_5am = int(_ny(2026, 12, 15, 5, 0).astimezone(UTC).timestamp())
    ts_9am = int(_ny(2026, 12, 15, 9, 0).astimezone(UTC).timestamp())
    assert bucket_start_ny(ny_dt(ts_1am)).hour == 1
    assert bucket_start_ny(ny_dt(ts_5am)).hour == 5
    assert bucket_start_ny(ny_dt(ts_9am)).hour == 9
    # Broker H4 (00/04/08 UTC) must NOT be used: 14:00 UTC is 9AM NY in EST,
    # which is 16:00 SAST, not the Exness 12:00 UTC / 14:00 SAST H4.
    assert ny_h4_candle_bounds(_ny(2026, 12, 15, 12), 9)["start_utc"].hour == 14


def test_m15_bucket_ohlc_matches_9am_window():
    start = _ny(2026, 12, 15, 9, 0)
    bars = []
    px = 1.1000
    for i in range(16):
        ts = int((start + timedelta(minutes=15 * i)).astimezone(UTC).timestamp())
        o, h, l, c = px, px + 0.0010, px - 0.0004, px + 0.0002
        if i == 3:
            l = 1.0950  # sweep low inside the 9AM candle
        if i == 10:
            h = 1.1080
        bars.append({"ts_utc": ts, "open": o, "high": h, "low": l, "close": c, "volume": 1})
        px = c
    buckets = build_h4_buckets(bars)
    key = start
    assert key in buckets
    b = buckets[key]
    assert b["open"] == 1.1000
    assert b["low"] == 1.0950
    assert b["high"] == 1.1080
    assert b["close"] == bars[-1]["close"]
    assert len(b["m15s"]) == 16


# ── synthetic 9AM signals ─────────────────────────────────────────────────────

def _m15_range(start_ny, n, o, h, l, c):
    bars = []
    for i in range(n):
        ts = int((start_ny + timedelta(minutes=15 * i)).astimezone(UTC).timestamp())
        bars.append({"ts_utc": ts, "open": o, "high": h, "low": l, "close": c, "volume": 1})
    return bars


def _history_then_day(day_ny, overrides):
    """~6 prior NY days of quiet M15, then `day_ny` with optional per-bucket OHLC.

    overrides: {hour: (o,h,l,c)} for 17/21/1/5/9 of the session that starts
    the prior evening at 17:00.
    """
    bars = []
    # history: 6 days ending the evening before day_ny's 1AM
    hist_start = day_ny.replace(hour=17, minute=0, second=0, microsecond=0) - timedelta(days=7)
    t = hist_start
    end_hist = day_ny.replace(hour=17, minute=0, second=0, microsecond=0) - timedelta(days=1)
    px = 1.1000
    while t < end_hist:
        ts = int(t.astimezone(UTC).timestamp())
        bars.append({"ts_utc": ts, "open": px, "high": px + 0.0006, "low": px - 0.0006,
                     "close": px + 0.0001, "volume": 1})
        px += 0.0001
        t += timedelta(minutes=15)

    session_5pm = day_ny.replace(hour=17, minute=0, second=0, microsecond=0) - timedelta(days=1)
    hours = [17, 21, 1, 5, 9]
    starts = {
        17: session_5pm,
        21: session_5pm + timedelta(hours=4),
        1: day_ny.replace(hour=1),
        5: day_ny.replace(hour=5),
        9: day_ny.replace(hour=9),
    }
    defaults = {
        17: (1.1020, 1.1040, 1.1000, 1.1025),
        21: (1.1025, 1.1045, 1.1005, 1.1030),
        1:  (1.1030, 1.1060, 1.1010, 1.1050),
        5:  (1.1050, 1.1065, 1.1020, 1.1040),
        9:  (1.1040, 1.1050, 1.1030, 1.1042),
    }
    for h in hours:
        o, hi, lo, c = overrides.get(h, defaults[h])
        bars.extend(_m15_range(starts[h], 16, o, hi, lo, c))
    return bars


DAY = _ny(2026, 12, 16, 12)  # Wednesday
NOW_9AM = _ny(2026, 12, 16, 9, 45)


def test_9am_valid_buy_sweeps_low_closes_inside_below_open():
    # Range low = min(1AM 1.1010, 5AM 1.1020) = 1.1010. 9AM sweeps to 1.0990,
    # closes back inside at 1.1020, and that close is below the 9AM open 1.1035.
    bars = _history_then_day(DAY, {
        9: (1.1035, 1.1040, 1.0990, 1.1020),
    })
    row = analyze_pair_9am("EUR/USD", bars, now_ny=NOW_9AM)
    assert row["crt_range_low"] == 1.1010
    assert row["candle_9am"]["low"] == 1.0990
    assert row["candle_9am"]["close"] > row["crt_range_low"]
    assert row["candle_9am"]["close"] < row["candle_9am"]["open"]
    assert row["setup"] == "BUY"
    assert row["entry_zone"]["side"] == "below_open"
    assert row["session_9am_sast"].endswith("16:00")
    assert row["session_is_live"] is True


def test_9am_valid_sell_sweeps_high_closes_inside_above_open():
    # Range high = max(1AM 1.1060, 5AM 1.1065) = 1.1065. Sweep 1.1080, close 1.1055
    # back inside and above the 9AM open 1.1048.
    bars = _history_then_day(DAY, {
        9: (1.1048, 1.1080, 1.1040, 1.1055),
    })
    row = analyze_pair_9am("EUR/USD", bars, now_ny=NOW_9AM)
    assert row["crt_range_high"] == 1.1065
    assert row["setup"] == "SELL"
    assert row["entry_zone"]["side"] == "above_open"
    assert row["candle_9am"]["close"] > row["candle_9am"]["open"]


def test_9am_sweep_that_closes_outside_is_no_setup():
    bars = _history_then_day(DAY, {
        9: (1.1035, 1.1040, 1.0990, 1.0995),  # swept low and closed below it
    })
    row = analyze_pair_9am("EUR/USD", bars, now_ny=NOW_9AM)
    assert row["setup"] == "NO-TRADE"


def test_9am_no_sweep_is_no_setup():
    bars = _history_then_day(DAY, {
        9: (1.1040, 1.1055, 1.1025, 1.1038),  # stays inside 1.1010-1.1065
    })
    row = analyze_pair_9am("EUR/USD", bars, now_ny=NOW_9AM)
    assert row["setup"] == "NO-TRADE"


def test_9am_stale_session_is_not_live():
    """A Wednesday scan looking at Tuesday's completed 9AM is not live."""
    tuesday = _ny(2026, 12, 15, 12)
    bars = _history_then_day(tuesday, {9: (1.1035, 1.1040, 1.0990, 1.1020)})
    # now = Wednesday 10:00, but bars stop at Tuesday 13:00 NY — latest 1AM
    # populated session is Tuesday, which is not Wednesday's live 9AM.
    row = analyze_pair_9am("EUR/USD", bars, now_ny=_ny(2026, 12, 16, 10, 0))
    assert row["session_is_live"] is False


def test_9am_forming_candle_reports_m15_count():
    bars = _history_then_day(DAY, {9: (1.1035, 1.1040, 1.0990, 1.1020)})
    # Drop the last 7 of the 16 nine-AM bars so the candle is still forming.
    bars = bars[:-7]
    row = analyze_pair_9am("EUR/USD", bars, now_ny=NOW_9AM)
    assert row["provisional"] is True
    assert row["m15_count"] == 9


def test_1am_and_5am_outputs_unchanged_on_same_synthetic_day():
    bars = _history_then_day(DAY, {9: (1.1035, 1.1040, 1.0990, 1.1020)})
    now = _ny(2026, 12, 16, 10, 0)
    r1 = analyze_pair("EUR/USD", bars, now_ny=now)
    r5 = analyze_pair_5am("EUR/USD", bars, now_ny=now)
    # 1AM range is 5PM+9PM; 5AM range is 5PM+9PM+1AM. 9AM work must not move these.
    assert r1["crt_high"] == 1.1045
    assert r1["crt_low"] == 1.1000
    assert r5["crt_range_high"] == 1.1060
    assert r5["crt_range_low"] == 1.1000
    assert r1["session_1am_sast"].endswith("08:00")
    assert r5["session_5am_sast"].endswith("12:00")


# ── Discord grade gate ────────────────────────────────────────────────────────

def test_discord_posts_a_and_b_at_or_above_7_only(monkeypatch):
    sent = []
    monkeypatch.setattr(alerts, "_post_discord", lambda e: sent.append(e) or True)
    monkeypatch.setattr(alerts, "_is_throttled", lambda p, r: False)
    monkeypatch.setattr(alerts, "_mark_sent", lambda p, r: None)
    monkeypatch.setattr(alerts, "DISCORD_SIGNALS", "*")
    monkeypatch.setattr(alerts, "CRT_9AM_ALERTS_ENABLED", True)
    monkeypatch.setattr(alerts, "CRT_9AM_GRADE_A_ONLY", False)
    monkeypatch.setattr(alerts, "CRT_B_MIN_SCORE", 7)

    base = {
        "setup": "BUY", "key_time_status": "ACTIVE", "session_is_live": True,
        "session_9am_sast": "2026-12-16 16:00", "score": 9, "grade": "A",
        "candle_9am": {"open": 1.10, "high": 1.11, "low": 1.09, "close": 1.095, "type": "manipulation"},
        "crt_range_high": 1.12, "crt_range_low": 1.10,
        "entry_zone": {"side": "below_open", "level": 1.10},
        "notes": "test",
    }
    alerts.alert_crt_9am_setup("EUR/USD", {**base, "grade": "A", "score": 9})
    alerts.alert_crt_9am_setup("EUR/USD", {**base, "grade": "B", "score": 7})
    alerts.alert_crt_9am_setup("EUR/USD", {**base, "grade": "B", "score": 6})
    alerts.alert_crt_9am_setup("EUR/USD", {**base, "grade": "C", "score": 5})
    assert len(sent) == 2
    assert "9AM CRT (NY PM)" in sent[0]["title"]
