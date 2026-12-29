"""Flask HTTP service serving cached candles to the dashboard."""
from __future__ import annotations

import json
import logging
import socket
import sys
import threading
import time
from pathlib import Path
from urllib.parse import unquote

from flask import Flask, jsonify, request, send_from_directory
from flask_cors import CORS
from flask_socketio import SocketIO

import alerts
import backtest as bt
import vwap_mean_reversion_backtest
import engulfing_strategy
import btmm_core
import btmm_id50
import cache
import tdi_cycle_123
import vwap_mean_reversion_strategy
import hodlob_strategy
import btmm_anchor_strategy
import vwap_bounce_strategy
import sweep_strategy
import crt_strategy
import fetcher
import hang_watchdog
import restart
import scheduler
from providers import forexfactory
from config import (
    DEFAULT_BACKFILL,
    DEFAULT_INTERVAL,
    INTERVAL_SECS,
    PRIORITY_PAIRS,
    SERVICE_HOST,
    SERVICE_PORT,
    SERVICE_ROOT,
)

# Log to a rotating file (in addition to stdout) so stalls/errors are
# diagnosable even when the service runs headless under pythonw (no console).
from logging.handlers import RotatingFileHandler  # noqa: E402

_log_fmt = "%(asctime)s %(name)s %(levelname)s: %(message)s"
_file_handler = RotatingFileHandler(
    SERVICE_ROOT / "service.log", maxBytes=2_000_000, backupCount=5, encoding="utf-8"
)
_file_handler.setFormatter(logging.Formatter(_log_fmt))
logging.basicConfig(
    level=logging.INFO,
    format=_log_fmt,
    handlers=[logging.StreamHandler(), _file_handler],
)
log = logging.getLogger("app")

import os as _os
DASHBOARD_DIR = str(Path(_os.path.abspath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), '..'))))

app = Flask(__name__, static_folder=DASHBOARD_DIR, static_url_path="")
CORS(app)


@app.get("/")
def dashboard():
    return send_from_directory(DASHBOARD_DIR, "index.html")
sio = SocketIO(app, cors_allowed_origins="*", async_mode="threading", logger=False, engineio_logger=False)


def emit_refresh_complete(pairs_updated: int):
    """Called by scheduler after each successful refresh cycle. Pushes to all subscribers."""
    try:
        sio.emit("refresh-complete", {"ts": int(time.time()), "pairs_updated": pairs_updated})
    except Exception as e:
        log.warning("emit_refresh_complete failed: %s", e)


@sio.on("connect")
def _on_connect():
    log.info("websocket client connected")


@sio.on("disconnect")
def _on_disconnect():
    log.info("websocket client disconnected")


@app.get("/health")
def health():
    return restart.health_info()


@app.post("/admin/restart")
def admin_restart():
    if not restart.origin_allowed(request.headers.get("Origin"), request.headers.get("Referer")):
        log.warning("restart refused: origin=%r referer=%r",
                    request.headers.get("Origin"), request.headers.get("Referer"))
        return jsonify({"ok": False, "error": "restart is only allowed from the dashboard page"}), 403
    ok, msg = restart.request_restart(scheduler.is_refreshing)
    log.info("restart requested from the dashboard: %s", msg)
    return jsonify({"ok": ok, "message": msg, "pid": _os.getpid(),
                    "started_at": restart.health_info()["started_at"],
                    "waiting_for_refresh": scheduler.is_refreshing()}), (202 if ok else 409)


@app.get("/news")
def news():
    try:
        minutes = int(request.args.get("minutes", 60))
    except ValueError:
        return jsonify({"error": "minutes must be integer"}), 400
    impact = request.args.get("impact")  # optional: "high" | "medium" | "low"
    force = request.args.get("refresh", "").lower() in ("1", "true")
    if force:
        forexfactory.get_events(force_refresh=True)
    events = forexfactory.upcoming(minutes=minutes, impact_filter=impact or None)
    return jsonify({"count": len(events), "events": events})


@app.get("/status")
def status():
    return jsonify(fetcher.status_summary())


@app.get("/candles/<path:symbol>")
def candles(symbol: str):
    symbol = unquote(symbol).upper()
    if "/" not in symbol and len(symbol) == 6:
        symbol = f"{symbol[:3]}/{symbol[3:]}"

    interval = request.args.get("interval", DEFAULT_INTERVAL)
    if interval not in INTERVAL_SECS:
        return jsonify({"error": f"unknown interval '{interval}'"}), 400

    try:
        limit = int(request.args.get("limit", DEFAULT_BACKFILL))
    except ValueError:
        return jsonify({"error": "limit must be integer"}), 400
    limit = max(1, min(limit, DEFAULT_BACKFILL))

    bars, stale = fetcher.get_candles(symbol, interval, limit)
    return jsonify({
        "symbol":   symbol,
        "interval": interval,
        "count":    len(bars),
        "stale":    stale,
        "candles":  bars,
    })


# Short TTL for /hodlob. The scan reads the candle cache only.
_HODLOB_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_HODLOB_TTL_SECS = 60


@app.get("/hodlob")
def hodlob():
    """HOD/LOB and LOD/HOB setups from cached M15 (and M5 where it exists).

    Setup alerts, untested, not signals. See hodlob_strategy.py.
    """
    import time as _t

    now = _t.time()
    if _HODLOB_CACHE["payload"] is not None and (now - _HODLOB_CACHE["ts"]) < _HODLOB_TTL_SECS:
        return jsonify(_HODLOB_CACHE["payload"])

    candles_by_pair: dict[str, dict] = {}
    m5_book = set(hodlob_strategy.M5_SYMBOLS)
    for sym in hodlob_strategy.HODLOB_UNIVERSE:
        candles_by_pair[sym] = {
            "m15": cache.read_candles(sym, "15min", limit=hodlob_strategy.M15_LIMIT),
            "m5": cache.read_candles(sym, "5min", limit=hodlob_strategy.M5_LIMIT) if sym in m5_book else [],
        }
    result = hodlob_strategy.analyze_universe(candles_by_pair)
    result["cached_at"] = int(now)
    _HODLOB_CACHE["payload"] = result
    _HODLOB_CACHE["ts"] = now
    return jsonify(result)


_ANCHOR_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_ANCHOR_TTL_SECS = 60


@app.get("/btmm-anchor")
def btmm_anchor():
    """12/21/22 Level 3 anchors from cached M15. Watchlist only."""
    import time as _t

    now = _t.time()
    if _ANCHOR_CACHE["payload"] is not None and (now - _ANCHOR_CACHE["ts"]) < _ANCHOR_TTL_SECS:
        return jsonify(_ANCHOR_CACHE["payload"])
    candles = {
        sym: {"m15": cache.read_candles(sym, "15min", limit=btmm_anchor_strategy.M15_LIMIT)}
        for sym in btmm_anchor_strategy.ANCHOR_UNIVERSE
    }
    result = btmm_anchor_strategy.analyze_universe(candles)
    result["cached_at"] = int(now)
    _ANCHOR_CACHE["payload"] = result
    _ANCHOR_CACHE["ts"] = now
    return jsonify(result)


# Short TTL for /vwap-bounce: the scan reads the candle cache only, so it is
# cheap; the TTL just absorbs bursts of tab refreshes.
_VWAP_BOUNCE_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_VWAP_BOUNCE_TTL_SECS = 60


@app.get("/vwap-bounce")
def vwap_bounce():
    """VWAP Bounce scanner (M15) across the full pair universe, computed from
    the candle cache (no live provider fetch). UNVALIDATED — see
    vwap_bounce_strategy.py's module docstring."""
    import time as _t

    now = _t.time()
    if _VWAP_BOUNCE_CACHE["payload"] is not None and (now - _VWAP_BOUNCE_CACHE["ts"]) < _VWAP_BOUNCE_TTL_SECS:
        return jsonify(_VWAP_BOUNCE_CACHE["payload"])

    result = vwap_bounce_strategy.scan_cached(
        lambda sym, interval, limit: cache.read_candles(sym, interval, limit=limit), now)
    result["cached_at"] = int(now)
    _VWAP_BOUNCE_CACHE["payload"] = result
    _VWAP_BOUNCE_CACHE["ts"] = now
    return jsonify(result)


@app.get("/key-levels")
def key_levels_route():
    """Previous day + 2d..5d high/low/close and last week's high/low for every
    pair, from the cached MT5 daily candles (key_levels.py). Cache-only."""
    import time as _t
    import key_levels
    now = int(_t.time())
    return jsonify({sym: key_levels.levels_for(sym, cache.read_candles(sym, "1day", limit=60), now)
                    for sym in PRIORITY_PAIRS})


@app.get("/btmm-forward")
def btmm_forward_route():
    """Shark Fin forward test journal (btmm_forward.py): rule, counts, net R."""
    import btmm_forward
    return jsonify(btmm_forward.stats())


_BTMM_RULES_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}


@app.get("/btmm-rules")
def btmm_rules_route():
    """BTMM course rules per pair (btmm_rules via btmm_core.analyze on the
    cached M15 candles): Shark Fin / Blood in the Water, confirmed M/W, Half
    Batman Type 1/2, MM levels and resets, session and the trade plan. The
    BTMM tab merges these into its checklist. Cache-only, 60s TTL."""
    import time as _t
    now = _t.time()
    if _BTMM_RULES_CACHE["payload"] is not None and now - _BTMM_RULES_CACHE["ts"] < 60:
        return jsonify(_BTMM_RULES_CACHE["payload"])
    out = {}
    for sym in PRIORITY_PAIRS:
        try:
            a = btmm_core.analyze(cache.read_candles(sym, DEFAULT_INTERVAL, limit=DEFAULT_BACKFILL), symbol=sym)
        except Exception as e:
            log.warning("btmm-rules %s failed: %s", sym, e)
            continue
        if a.get("signal") == "insufficient_data":
            continue
        out[sym] = {k: a.get(k) for k in ("shark_fin", "mw_pattern", "half_batman", "mm_levels",
                                          "advanced_mw", "london_pattern", "mayo_mw", "nyc_reversal",
                                          "weekly_cycle", "straightaway", "id50", "safety",
                                          "trade_plan", "session", "cycle", "kz", "setup_bullish")}
    _BTMM_RULES_CACHE.update(ts=now, payload=out)
    return jsonify(out)


_SWEEP_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_SWEEP_TTL_SECS = 60


@app.get("/sweep")
def sweep():
    """Sweep scanner (M15 stop-run dot + close back inside), cache-only.
    UNVALIDATED — see sweep_strategy.py's module docstring."""
    import time as _t

    now = _t.time()
    if _SWEEP_CACHE["payload"] is not None and (now - _SWEEP_CACHE["ts"]) < _SWEEP_TTL_SECS:
        return jsonify(_SWEEP_CACHE["payload"])
    result = sweep_strategy.scan_cached(
        lambda sym, interval, limit: cache.read_candles(sym, interval, limit=limit), now)
    result["cached_at"] = int(now)
    _SWEEP_CACHE["payload"] = result
    _SWEEP_CACHE["ts"] = now
    return jsonify(result)


def _crt_scan_cached(analyze_fn):
    """Run a CRT universe scan from the M15 cache (same feed as the scheduler)."""
    import time as _t

    now = _t.time()
    candles_by_pair = {
        sym: {"m15": cache.read_candles(sym, "15min", limit=400)}
        for sym in crt_strategy.CRT_UNIVERSE
    }
    result = analyze_fn(candles_by_pair)
    result["cached_at"] = int(now)
    return result


_CRT_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_CRT_5AM_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_CRT_9AM_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_CRT_TTL_SECS = 60


@app.get("/crt")
def crt():
    """1AM CRT (London) scanner across the CRT universe, from cached M15."""
    import time as _t

    now = _t.time()
    if _CRT_CACHE["payload"] is not None and (now - _CRT_CACHE["ts"]) < _CRT_TTL_SECS:
        return jsonify(_CRT_CACHE["payload"])
    result = _crt_scan_cached(crt_strategy.analyze_universe)
    _CRT_CACHE["payload"] = result
    _CRT_CACHE["ts"] = now
    return jsonify(result)


@app.get("/crt-5am")
def crt_5am():
    """5AM CRT (NY Open) scanner across the CRT universe, from cached M15."""
    import time as _t

    now = _t.time()
    if _CRT_5AM_CACHE["payload"] is not None and (now - _CRT_5AM_CACHE["ts"]) < _CRT_TTL_SECS:
        return jsonify(_CRT_5AM_CACHE["payload"])
    result = _crt_scan_cached(crt_strategy.analyze_universe_5am)
    _CRT_5AM_CACHE["payload"] = result
    _CRT_5AM_CACHE["ts"] = now
    return jsonify(result)


@app.get("/crt-9am")
def crt_9am():
    """9AM CRT (NY PM) scanner across the CRT universe, from cached M15."""
    import time as _t

    now = _t.time()
    if _CRT_9AM_CACHE["payload"] is not None and (now - _CRT_9AM_CACHE["ts"]) < _CRT_TTL_SECS:
        return jsonify(_CRT_9AM_CACHE["payload"])
    result = _crt_scan_cached(crt_strategy.analyze_universe_9am)
    _CRT_9AM_CACHE["payload"] = result
    _CRT_9AM_CACHE["ts"] = now
    return jsonify(result)


# 5-minute TTL cache for /vwap-mr — M15-based, same rationale as /crt.
_VWAP_MR_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_VWAP_MR_TTL_SECS = 300


@app.get("/vwap-mr")
def vwap_mr():
    """VWAP Mean Reversion scanner (M15) across the major-pairs universe."""
    import time as _t
    from concurrent.futures import ThreadPoolExecutor

    now = _t.time()
    if _VWAP_MR_CACHE["payload"] is not None and (now - _VWAP_MR_CACHE["ts"]) < _VWAP_MR_TTL_SECS:
        return jsonify(_VWAP_MR_CACHE["payload"])

    universe = vwap_mean_reversion_strategy.VWAP_MR_UNIVERSE
    jobs: list[tuple[str, str]] = [(sym, "15min") for sym in universe]

    def _fetch(job):
        sym, iv = job
        bars, stale = fetcher.get_candles(sym, iv, limit=400)
        return sym, bars, stale

    candles_by_pair: dict[str, dict] = {sym: {"m15": []} for sym in universe}
    stale_set: set[str] = set()
    with ThreadPoolExecutor(max_workers=8) as pool:
        for sym, bars, stale in pool.map(_fetch, jobs):
            candles_by_pair[sym]["m15"] = bars
            if stale:
                stale_set.add(sym)

    result = vwap_mean_reversion_strategy.analyze_universe(candles_by_pair)
    result["stale_pairs"] = sorted(stale_set)
    result["cached_at"] = int(now)
    _VWAP_MR_CACHE["payload"] = result
    _VWAP_MR_CACHE["ts"] = now
    return jsonify(result)


# ── TDI Cycle 123 endpoint ──────────────────────────────────────────────────
# Improvements-on-BTMM scanner: FSO_TDI + 123 Peak Formation + divergence.
_TDI123_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_TDI123_TTL_SECS = 180  # 3-min cache — H1 primary TF, so slightly fresher than SNR/CRT


@app.get("/tdi123")
def tdi123():
    """TDI Cycle 123 Reversal scanner across the universe.

    Fetches H1 (primary), H4 (HTF bias), and D1 (context). Uses a
    parallel-fetch pattern so per-symbol IPC to MT5 is serialised inside
    the client but symbols are fetched concurrently.
    """
    import time as _t

    now = _t.time()
    if _TDI123_CACHE["payload"] is not None and (now - _TDI123_CACHE["ts"]) < _TDI123_TTL_SECS:
        return jsonify(_TDI123_CACHE["payload"])

    universe = tdi_cycle_123.TDI123_UNIVERSE

    # Read from the candle cache directly. The scheduler's refresh_all() keeps
    # the cache fresh every 30 min via MT5, so we don't need a per-call
    # get_candles() (which does its own max_ts + refresh + read). Doing so
    # spawned 100 concurrent SQLite connections that collided with the
    # service's own writer and timed the endpoint out to 85-120s under load;
    # a straight read is single-connection-per-call and ~10x faster.
    #
    # Staleness: derive from the cache's own max_ts vs interval expected window.
    # H1 primary — only flag stale if H1 hasn't updated within 2 intervals.
    limits = {"1h": DEFAULT_BACKFILL, "4h": 200, "1day": 60, "15min": DEFAULT_BACKFILL}
    intervals = (("1h", "1h"), ("4h", "4h"), ("1day", "1d"), ("15min", "m15"))
    now_ts = int(now)

    candles_by_pair: dict[str, dict] = {}
    stale_set: set[str] = set()
    for sym in universe:
        candles_by_pair[sym] = {}
        for iv, key in intervals:
            candles_by_pair[sym][key] = cache.read_candles(sym, iv, limit=limits[iv])
        # Flag stale from the H1 bar age — same rule the old code used.
        h1_last = cache.max_ts(sym, "1h")
        if h1_last is None or now_ts > h1_last + 2 * INTERVAL_SECS["1h"] + 60:
            stale_set.add(sym)

    result = tdi_cycle_123.analyze_universe(candles_by_pair)
    result["stale_pairs"] = sorted(stale_set)
    result["cached_at"] = int(now)
    _TDI123_CACHE["payload"] = result
    _TDI123_CACHE["ts"] = now
    return jsonify(result)


TDI123_CHART_DISPLAY_BARS = 400  # candles actually drawn on the chart (readability + payload size)


@app.get("/tdi123/detail")
def tdi123_detail():
    """Per-pair detail for the TDI Cycle 123 chart overlay.

    Returns the raw candles + full TDI series + swing markers + pattern points
    the frontend needs to draw 1/2/3 markers and the divergence line, for
    whichever timeframe the caller asks for via ?timeframe=H1|M15 (default H1).

    Pattern/EMA detection runs on the FULL DEFAULT_BACKFILL history of the
    requested entry timeframe (so EMA-800 is a real converged average, not the
    calc_ema() flat-line fallback), but the chart only ever displays the most
    recent TDI123_CHART_DISPLAY_BARS candles — so every per-bar array (and the
    p1/p2/p3 pattern indices) is sliced down to that display window before
    being sent to the frontend.
    """
    symbol = request.args.get("symbol", "").upper().replace("_", "/")
    if not symbol:
        return jsonify({"error": "symbol required"}), 400
    if "/" not in symbol and len(symbol) == 6:
        symbol = f"{symbol[:3]}/{symbol[3:]}"

    timeframe = request.args.get("timeframe", "H1").upper()
    if timeframe not in ("H1", "M15"):
        timeframe = "H1"

    h1_bars, h1_stale = fetcher.get_candles(symbol, "1h", limit=DEFAULT_BACKFILL)
    h4_bars, h4_stale = fetcher.get_candles(symbol, "4h", limit=200)
    d1_bars, d1_stale = fetcher.get_candles(symbol, "1day", limit=60)
    m15_bars, m15_stale = ([], False)
    if timeframe == "M15":
        m15_bars, m15_stale = fetcher.get_candles(symbol, "15min", limit=DEFAULT_BACKFILL)

    full = tdi_cycle_123.analyze_pair(symbol, h1_bars, h4_candles=h4_bars,
                                       d1_candles=d1_bars, m15_candles=m15_bars or None)

    if timeframe == "M15":
        row = full.get("m15") or {"symbol": symbol, "setup": "NO-TRADE", "grade": "NO-TRADE",
                                   "timeframe": "M15", "score": 0}
        entry_bars = m15_bars
        stale = bool(m15_stale or h1_stale)
    else:
        row = full
        entry_bars = h1_bars
        stale = bool(h1_stale or h4_stale or d1_stale)

    # Build TDI + baseline series for chart overlay (full history, for accuracy)
    from btmm_core import _rsi, _sma
    closes = [b["close"] for b in entry_bars]
    rsi_series = _rsi(closes, 13) if len(closes) >= 14 else [50.0] * len(closes)
    fast_arr = _sma(rsi_series, 2)
    slow_arr = _sma(rsi_series, 7)
    baseline = tdi_cycle_123._baseline_series(rsi_series, 34)

    # EMAs for the price pane (full history, so EMA-800 actually converges).
    # Convergence thresholds (seed influence < 1%) match tdi_cycle_123._ema_targets
    # and BTMM's own ema200Warm/ema800Warm standard elsewhere in index.html —
    # below these, calc_ema() is either flat-lined at current price (below its
    # period) or too seed-biased to draw as if it were a real average.
    from btmm_core import calc_ema
    ema50 = calc_ema(closes, 50) if len(closes) >= 50 else [None] * len(closes)
    ema200 = calc_ema(closes, 200) if len(closes) >= 300 else [None] * len(closes)
    ema800 = calc_ema(closes, 800) if len(closes) >= 2400 else [None] * len(closes)

    # Slice everything down to the display window. Guard against a pattern
    # swing landing before the window (shouldn't happen — p1/p2/p3 are always
    # among the most recent swings — but widen the window rather than emit an
    # out-of-range index if it ever does).
    display_n = TDI123_CHART_DISPLAY_BARS
    pattern = (row.get("pattern") or {})
    swing_idxs = [pattern[k]["idx"] for k in ("p1", "p2", "p3") if k in pattern]
    if swing_idxs and entry_bars:
        min_swing_idx = min(swing_idxs)
        display_n = max(display_n, len(entry_bars) - min_swing_idx + 5)
    display_n = min(display_n, len(entry_bars)) if entry_bars else 0
    offset = len(entry_bars) - display_n if entry_bars else 0

    if offset > 0 and pattern:
        row = dict(row)
        row["pattern"] = dict(pattern)
        for k in ("p1", "p2", "p3"):
            if k in pattern:
                pt = dict(pattern[k])
                pt["idx"] = pt["idx"] - offset
                row["pattern"][k] = pt

    def _tail(arr):
        return arr[offset:] if offset > 0 else arr

    return jsonify({
        "symbol": symbol,
        "timeframe": timeframe,
        "stale": stale,
        "row": row,
        "candles": _tail(entry_bars),
        "ema50": _tail(ema50),
        "ema200": _tail(ema200),
        "ema800": _tail(ema800),
        "tdi": {
            "rsi": _tail(rsi_series),
            "fast": _tail(fast_arr),
            "slow": _tail(slow_arr),
            "baseline": _tail(baseline),
        },
    })


# ── Engulfing endpoint (replaced BTMM 123 on 2026-10-13) ────────────────────
# Trend-following engulfing candles: H1 entries on the H4 trend and H4 entries
# on the daily trend, for every dashboard pair plus oil. Computed from
# the candle cache only (no live provider fetch), so the tab loads instantly.
_ENGULF_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_ENGULF_TTL_SECS = 60


@app.get("/engulfing")
def engulfing():
    import time as _t

    now = _t.time()
    if _ENGULF_CACHE["payload"] is not None and (now - _ENGULF_CACHE["ts"]) < _ENGULF_TTL_SECS:
        return jsonify(_ENGULF_CACHE["payload"])
    candles_by_pair = engulfing_strategy.read_bundle(
        lambda sym, interval, limit: cache.read_candles(sym, interval, limit=limit))
    result = engulfing_strategy.analyze_universe(candles_by_pair)
    result["cached_at"] = int(now)
    _ENGULF_CACHE["payload"] = result
    _ENGULF_CACHE["ts"] = now
    return jsonify(result)


_ID50_CACHE: dict[str, object] = {"ts": 0.0, "payload": None}
_ID50_TTL_SECS = 180


@app.get("/id50")
def id50():
    """BTMM ID50 scanner across the universe."""
    import time as _t

    now = _t.time()
    if _ID50_CACHE["payload"] is not None and (now - _ID50_CACHE["ts"]) < _ID50_TTL_SECS:
        return jsonify(_ID50_CACHE["payload"])

    universe = btmm_id50.BTMM_ID50_UNIVERSE
    now_ts = int(now)

    candles_by_pair: dict[str, dict] = {}
    stale_set: set[str] = set()
    for sym in universe:
        candles_by_pair[sym] = {
            "m15": cache.read_candles(sym, "15min", limit=DEFAULT_BACKFILL),
            "1h": cache.read_candles(sym, "1h", limit=DEFAULT_BACKFILL),
        }
        m15_last = cache.max_ts(sym, "15min")
        if m15_last is None or now_ts > m15_last + 2 * INTERVAL_SECS["15min"] + 60:
            stale_set.add(sym)

    result = btmm_id50.analyze_universe(candles_by_pair)
    result["stale_pairs"] = sorted(stale_set)
    result["cached_at"] = int(now)
    _ID50_CACHE["payload"] = result
    _ID50_CACHE["ts"] = now
    return jsonify(result)


@app.get("/id50/detail")
def id50_detail():
    """Per-pair detail for the ID50 chart overlay: raw M15 candles + e13/e50/
    e200 + cross/peak markers re-indexed to the detail window."""
    symbol = request.args.get("symbol", "").upper().replace("_", "/")
    if not symbol:
        return jsonify({"error": "symbol required"}), 400
    if "/" not in symbol and len(symbol) == 6:
        symbol = f"{symbol[:3]}/{symbol[3:]}"

    m15_bars, m15_stale = fetcher.get_candles(symbol, "15min", limit=DEFAULT_BACKFILL)
    h1_bars, h1_stale = fetcher.get_candles(symbol, "1h", limit=DEFAULT_BACKFILL)

    row = btmm_id50.analyze_pair(symbol, m15_bars or [],
                                 h1_candles=h1_bars or None)
    entry_bars = m15_bars or []
    stale = bool(m15_stale or h1_stale)

    from btmm_core import calc_ema
    closes = [b["close"] for b in entry_bars]
    ema13 = calc_ema(closes, 13) if len(closes) >= 13 else [None] * len(closes)
    ema50 = calc_ema(closes, 50) if len(closes) >= 50 else [None] * len(closes)
    ema200 = calc_ema(closes, 200) if len(closes) >= 200 else [None] * len(closes)

    display_n = min(TDI123_CHART_DISPLAY_BARS, len(entry_bars)) if entry_bars else 0
    offset = len(entry_bars) - display_n if entry_bars else 0

    markers: dict = {}
    if entry_bars and offset < len(entry_bars):
        cross = row.get("cross") or {}
        if cross.get("idx") is not None:
            markers["cross_idx"] = max(0, cross["idx"] - offset)
        mv = row.get("move_away") or {}
        if mv.get("peak_idx") is not None:
            markers["peak_idx"] = max(0, mv["peak_idx"] - offset)
        if row.get("anchor") is not None:
            markers["anchor"] = row.get("anchor")
        if mv.get("peak") is not None:
            markers["peak"] = mv.get("peak")
        if row.get("e50") is not None:
            markers["e50"] = row.get("e50")

    def _tail(arr):
        return arr[offset:] if offset > 0 else arr

    return jsonify({
        "symbol": symbol,
        "timeframe": "M15",
        "stale": stale,
        "row": row,
        "candles": _tail(entry_bars),
        "ema13": _tail(ema13),
        "ema50": _tail(ema50),
        "ema200": _tail(ema200),
        "markers": markers,
    })


ANALYZE_STRATEGIES = ("BTMM", "TDI123", "ENGULFING")


@app.get("/analyze")
def analyze_on_demand():
    """On-demand single-pair analysis for one strategy (Discord bot / ad-hoc
    checks). Unlike the universe-scan routes above, this bypasses the
    Discord-alert gates entirely (grade/session/news filters) -- callers want
    the live read on the pair right now, tradeable or not.
    """
    symbol = request.args.get("pair", "").upper().replace("_", "/")
    if "/" not in symbol and len(symbol) == 6:
        symbol = f"{symbol[:3]}/{symbol[3:]}"
    strategy = request.args.get("strategy", "").upper()

    if symbol not in PRIORITY_PAIRS:
        return jsonify({
            "error": f"'{symbol}' is not a tracked pair",
            "tracked_pairs": PRIORITY_PAIRS,
        }), 400
    if strategy not in ANALYZE_STRATEGIES:
        return jsonify({"error": f"strategy must be one of {ANALYZE_STRATEGIES}"}), 400

    if strategy == "BTMM":
        bars, stale = fetcher.get_candles(symbol, DEFAULT_INTERVAL, DEFAULT_BACKFILL)
        result = btmm_core.analyze(bars, symbol=symbol)
    elif strategy == "TDI123":
        h1, s1 = fetcher.get_candles(symbol, "1h", DEFAULT_BACKFILL)
        h4, s2 = fetcher.get_candles(symbol, "4h", 200)
        d1, s3 = fetcher.get_candles(symbol, "1day", 60)
        m15, s4 = fetcher.get_candles(symbol, "15min", DEFAULT_BACKFILL)
        stale = any((s1, s2, s3, s4))
        result = tdi_cycle_123.analyze_pair(symbol, h1, h4_candles=h4, d1_candles=d1, m15_candles=m15)
    else:  # ENGULFING
        h1, s1 = fetcher.get_candles(symbol, "1h", engulfing_strategy.H1_LIMIT)
        h4, s2 = fetcher.get_candles(symbol, "4h", engulfing_strategy.H4_LIMIT)
        d1, s3 = fetcher.get_candles(symbol, "1day", engulfing_strategy.D1_LIMIT)
        stale = any((s1, s2, s3))
        result = engulfing_strategy.analyze_pair(symbol, h1, h4_candles=h4, d1_candles=d1)

    return jsonify({
        "pair": symbol,
        "strategy": strategy,
        "stale": stale,
        "result": result,
    })


@app.get("/alerts/config")
def alerts_config():
    return jsonify({
        "webhook_set": bool(alerts.WEBHOOK_URL),
        "rate_limit_secs": alerts.RATE_LIMIT_SECS,
        "tracked_pairs": len(PRIORITY_PAIRS),
    })


@app.post("/alerts/test")
def alerts_test():
    """Send a test embed to Discord to verify the webhook works."""
    if not alerts.WEBHOOK_URL:
        return jsonify({"error": "DISCORD_WEBHOOK_URL not set in .env"}), 400
    ok = alerts._post_discord({
        "title": "✅ BTMM Dashboard — Test Alert",
        "description": "Discord webhook is connected. Alerts are live.",
        "color": 0x00E676,
        "footer": {"text": "BTMM Dashboard alert system"},
    })
    return jsonify({"sent": ok})


@app.post("/journal/trade")
def journal_open():
    body = request.get_json(silent=True) or {}
    required = ("pair", "direction", "entry", "sl", "tp1")
    missing = [f for f in required if f not in body]
    if missing:
        return jsonify({"error": f"missing fields: {missing}"}), 400
    try:
        trade_id = cache.open_trade(
            pair=body["pair"].upper(),
            direction=body["direction"],
            entry=float(body["entry"]),
            sl=float(body["sl"]),
            tp1=float(body["tp1"]),
            tp2=float(body["tp2"]) if body.get("tp2") else None,
            setup=body.get("setup"),
            signal=body.get("signal"),
            signal_score=float(body["signal_score"]) if body.get("signal_score") else None,
            gates_json=json.dumps(body["gates"]) if body.get("gates") else None,
            notes=body.get("notes"),
        )
        return jsonify({"id": trade_id, "status": "open"}), 201
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.patch("/journal/trade/<int:trade_id>")
def journal_close(trade_id: int):
    body = request.get_json(silent=True) or {}
    if "exit_price" not in body or "result" not in body:
        return jsonify({"error": "exit_price and result required"}), 400
    if body["result"] not in ("win", "loss", "be"):
        return jsonify({"error": "result must be win|loss|be"}), 400
    ok = cache.close_trade(
        trade_id=trade_id,
        exit_price=float(body["exit_price"]),
        result=body["result"],
        pl_pips=float(body["pl_pips"]) if body.get("pl_pips") is not None else None,
        pl_dollars=float(body["pl_dollars"]) if body.get("pl_dollars") is not None else None,
        notes=body.get("notes"),
    )
    if not ok:
        return jsonify({"error": "trade not found"}), 404
    return jsonify({"id": trade_id, "status": body["result"]})


@app.get("/journal/trades")
def journal_list():
    try:
        limit = int(request.args.get("limit", 50))
    except ValueError:
        limit = 50
    trades = cache.get_trades(
        limit=limit,
        pair=request.args.get("pair"),
        setup=request.args.get("setup"),
    )
    return jsonify({"count": len(trades), "trades": trades})


@app.get("/journal/stats")
def journal_stats():
    stats = cache.get_journal_stats(
        setup=request.args.get("setup"),
        pair=request.args.get("pair"),
    )
    return jsonify(stats)


@app.post("/backtest")
def run_backtest():
    body = request.get_json(silent=True) or {}
    pair  = (body.get("pair") or "EUR/USD").upper()
    start = body.get("start")
    end   = body.get("end")
    strategy = body.get("strategy", "btmm")
    if not start or not end:
        return jsonify({"error": "start and end timestamps required"}), 400
    try:
        if strategy == "vwap_mr":
            result = vwap_mean_reversion_backtest.run(
                pair=pair,
                start_ts=int(start),
                end_ts=int(end),
                min_grade=body.get("min_grade", "B"),
                exit_mode=body.get("exit_mode", "tp1"),
            )
        else:
            result = bt.run(
                pair=pair,
                start_ts=int(start),
                end_ts=int(end),
                setups=body.get("setups", ["safety"]),
                min_gates=int(body.get("min_gates", 5)),
            )
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    return jsonify(result)


@app.post("/refresh")
def refresh():
    only = request.args.get("symbol")
    symbols = [only] if only else PRIORITY_PAIRS
    results = []
    for sym in symbols:
        try:
            _, stale = fetcher.get_candles(sym, DEFAULT_INTERVAL)
            results.append({"symbol": sym, "stale": stale})
        except Exception as e:
            results.append({"symbol": sym, "error": str(e)})
    return jsonify({"refreshed": len(results), "results": results})


def _ensure_exclusive_port(host: str, port: int) -> None:
    """Fail fast and loudly if another process already owns this port.

    Werkzeug's dev server (what flask-socketio's threading async_mode runs on)
    sets SO_REUSEADDR on its listening socket, and Windows' SO_REUSEADDR
    semantics are looser than POSIX's -- a second, unrelated process can
    successfully bind the same port instead of getting a clean "address
    already in use" error. That's exactly how this service ended up running
    as two silent, independent copies before (each with its own APScheduler,
    so every scheduled job and every Discord alert fired twice, and the
    guardian scripts' own comments already documented this failure mode).

    This probe uses SO_EXCLUSIVEADDRUSE (Windows) to make a genuine conflict
    raise immediately and audibly, rather than letting a duplicate process
    start up and quietly coexist. Bound and released immediately so it
    doesn't hold the port itself -- flask-socketio's own bind follows right
    after this call, in main(), before cache.init_db()/scheduler.start() so a
    duplicate never gets far enough to double up scheduled jobs either.
    """
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if sys.platform == "win32":
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    try:
        probe.bind((host, port))
    except OSError as e:
        log.error(
            "port %d is already in use by another process -- refusing to start "
            "a duplicate app.py instance (this is what previously caused doubled "
            "scheduled jobs and doubled Discord alerts): %s", port, e,
        )
        raise SystemExit(1)
    finally:
        probe.close()


def main():
    _ensure_exclusive_port(SERVICE_HOST, SERVICE_PORT)
    # Dumps every stack to hang_dump.log if the interpreter ever freezes
    # (the Python-thread self-check freezes with it).
    hang_watchdog.start(SERVICE_ROOT / "hang_dump.log")
    cache.init_db()
    log.info("DB initialised at %s", cache.DB_PATH if False else "candles.db")
    try:
        forexfactory.get_events()
    except Exception as e:
        log.warning("news prefetch failed: %s", e)
    # A thread that dies with an uncaught exception is otherwise invisible
    # (pythonw has no console): record it in service.log.
    def _log_thread_crash(args):
        log.error("uncaught exception in thread %s", getattr(args.thread, "name", "?"),
                  exc_info=(args.exc_type, args.exc_value, args.exc_traceback))
    threading.excepthook = _log_thread_crash

    scheduler.set_refresh_listener(emit_refresh_complete)
    scheduler.start()
    log.info("listening on http://%s:%d (with WebSocket)", SERVICE_HOST, SERVICE_PORT)
    sio.run(app, host=SERVICE_HOST, port=SERVICE_PORT, debug=False, use_reloader=False, allow_unsafe_werkzeug=True)


if __name__ == "__main__":
    main()
