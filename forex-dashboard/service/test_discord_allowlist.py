"""User decision 2026-10-21: only the starred TDI Cycle 123 [M15] grade-A
signals go to Discord; every other strategy stays on the dashboard."""
import inspect

import pytest

import alerts
import config


@pytest.fixture
def production(monkeypatch):
    monkeypatch.setattr(alerts, "DISCORD_SIGNALS", "TDI123:M15:A")
    sent = []
    monkeypatch.setattr(alerts, "_post_discord", lambda e: sent.append(e) or True)
    monkeypatch.setattr(alerts, "_is_throttled", lambda p, r: False)
    monkeypatch.setattr(alerts.forexfactory, "currencies_in_window", lambda *a, **k: set())
    return sent


def test_default_is_tdi123_m15_grade_a_only():
    assert 'DISCORD_SIGNALS", "TDI123:M15:A,HODLOB,BTMM_ANCHOR"' in inspect.getsource(config)


def test_allowlist_matching(production):
    assert alerts._signal_allowed("TDI123", "M15", "A")
    assert not alerts._signal_allowed("TDI123", "M15", "B")
    assert not alerts._signal_allowed("TDI123", "H1", "A")
    assert not alerts._signal_allowed("TDI123_WATCH", "M15", "A")
    for s in ("BTMM", "CRT1AM", "CRT5AM", "CRT9AM", "ID50", "VWAP_MR", "HODLOB", "BTMM_ANCHOR", "EMA1350", "VWAP_BOUNCE", "ENGULF", "SWEEP"):
        assert not alerts._signal_allowed(s, "M15", "A"), s


def test_hodlob_default_allowlist_accepts_a_and_b(monkeypatch):
    monkeypatch.setattr(alerts, "DISCORD_SIGNALS", "TDI123:M15:A,HODLOB,BTMM_ANCHOR")
    assert alerts._signal_allowed("HODLOB", "M15", "A")
    assert alerts._signal_allowed("BTMM_ANCHOR", "M15", "FULL")
    assert alerts._signal_allowed("HODLOB", "M15", "B")
    assert alerts._signal_allowed("HODLOB", "M5", "A")
    assert not alerts._signal_allowed("SWEEP", "M15", "A")


def test_wildcards_and_lists(monkeypatch):
    monkeypatch.setattr(alerts, "DISCORD_SIGNALS", "TDI123:*:A, SWEEP")
    assert alerts._signal_allowed("TDI123", "H1", "A")
    assert alerts._signal_allowed("SWEEP", "M15", "B")
    assert not alerts._signal_allowed("TDI123", "H1", "B")


def _a_row(**kw):
    return {"setup": "SELL", "grade": "A", "timeframe": "M15", "entry": 1.10, "sl": 1.11, "tp1": 1.08,
            "trade_plan": {"entry": 1.10, "sl": 1.11, "tp1": 1.08, "tp2": 1.07}, "state": "SIGNAL",
            "notes": "test", "model": "x", **kw}


def test_other_strategies_post_nothing(production, monkeypatch):
    for flag in ("HODLOB_ALERTS_ENABLED", "EMA1350_ALERTS_ENABLED", "SWEEP_ALERTS_ENABLED",
                 "ENGULF_ALERTS_ENABLED", "VWAP_BOUNCE_ALERTS_ENABLED", "BTMM_ID50_ALERTS_ENABLED"):
        monkeypatch.setattr(alerts, flag, True, raising=False)
    alerts.alert_hodlob_setup("EUR/USD", {**_a_row(), "fresh": True, "spike_ts": 1,
                                          "pattern": "LOD/HOB", "direction_label": "LOD/HOB short"})
    alerts.alert_btmm_anchor_setup("EUR/USD", {**_a_row(), "grade": "FULL", "fresh": True,
                                               "label": "22", "trigger_ts": 1, "extreme": 1.12,
                                               "invalidation": 1.12})
    alerts.alert_ema1350_setup("EUR/USD", _a_row())
    alerts.alert_sweep_setup("EUR/USD", _a_row())
    alerts.alert_engulfing_setup("EUR/USD", _a_row(timeframe="H1"))
    alerts.alert_vwap_bounce_setup("EUR/USD", _a_row())
    alerts.alert_id50_setup("EUR/USD", _a_row())
    alerts.alert_kill_zone_open("London")
    assert production == []


def test_the_stall_health_warning_still_goes_out(production):
    alerts.alert_scheduler_stall(45)
    assert len(production) == 1
