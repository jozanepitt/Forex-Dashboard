"""Shared utilities for CRT (Candle Range Theory) strategies.

Provides NY-aligned H4 bucket synthesis, ATR calculation, SMT divergence,
DOL (Draw on Liquidity) detection, Order Block detection, and intraday profiles.
Used by the 1AM, 5AM and 9AM CRT strategies.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")

ATR_PERIOD = 20
EXPANSION_MULT = 1.5
CONSOLIDATION_MULT = 0.8


# ──────────────────────────────────────────────────────────────────────────────
# H4 synthesis from M15
# ──────────────────────────────────────────────────────────────────────────────

def ny_dt(ts_utc: int) -> datetime:
    return datetime.fromtimestamp(ts_utc, tz=timezone.utc).astimezone(NY)


def bucket_start_ny(dt_ny: datetime) -> datetime:
    """H4 bucket start in NY time, aligned at hours {1, 5, 9, 13, 17, 21}."""
    h = dt_ny.hour
    if h == 0:
        start = dt_ny.replace(hour=21, minute=0, second=0, microsecond=0) - timedelta(days=1)
    else:
        h0 = ((h - 1) // 4) * 4 + 1
        start = dt_ny.replace(hour=h0, minute=0, second=0, microsecond=0)
    return start


SAST = ZoneInfo("Africa/Johannesburg")
NY_H4_OPEN_HOURS = (17, 21, 1, 5, 9, 13)


def ny_h4_candle_bounds(day_ny: datetime, open_hour: int) -> dict:
    """Exact start/end of one NY-aligned forex H4 candle.

    `day_ny` is any datetime on the New York calendar day that *contains* the
    candle open (for the 5PM/9PM candles that is the evening of `day_ny`; for
    1AM/5AM/9AM/1PM it is the morning/afternoon of `day_ny`). Conversion uses
    America/New_York (DST-aware) and Africa/Johannesburg (fixed UTC+2).
    """
    if open_hour not in NY_H4_OPEN_HOURS:
        raise ValueError(f"open_hour must be one of {NY_H4_OPEN_HOURS}, got {open_hour}")
    start = day_ny.astimezone(NY).replace(hour=open_hour, minute=0, second=0, microsecond=0)
    end = start + timedelta(hours=4)
    start_utc = start.astimezone(timezone.utc)
    end_utc = end.astimezone(timezone.utc)
    return {
        "open_hour_ny": open_hour,
        "start_ny": start,
        "end_ny": end,
        "start_utc": start_utc,
        "end_utc": end_utc,
        "start_sast": start.astimezone(SAST),
        "end_sast": end.astimezone(SAST),
        "start_utc_ts": int(start_utc.timestamp()),
        "end_utc_ts": int(end_utc.timestamp()),
    }


def build_h4_buckets(m15_candles: list[dict]) -> dict[datetime, dict]:
    """Group M15 candles into NY-aligned H4 buckets.

    Returns dict keyed by bucket-start NY datetime → {open, high, low, close, m15s}.
    """
    buckets: dict[datetime, dict] = {}
    for c in m15_candles:
        ts = c.get("ts_utc")
        if ts is None:
            continue
        dt = ny_dt(int(ts))
        start = bucket_start_ny(dt)
        b = buckets.get(start)
        if b is None:
            buckets[start] = {
                "start_ny": start,
                "open":  c["open"],
                "high":  c["high"],
                "low":   c["low"],
                "close": c["close"],
                "m15s":  [c],
            }
        else:
            if c["high"] > b["high"]: b["high"] = c["high"]
            if c["low"]  < b["low"]:  b["low"]  = c["low"]
            b["close"] = c["close"]
            b["m15s"].append(c)
    for b in buckets.values():
        b["m15s"].sort(key=lambda x: x["ts_utc"])
    return buckets


# ──────────────────────────────────────────────────────────────────────────────
# ATR
# ──────────────────────────────────────────────────────────────────────────────

def atr_h4(buckets_by_start: dict[datetime, dict], reference_start: datetime, period: int = ATR_PERIOD) -> Optional[float]:
    """Simple ATR over `period` H4 buckets strictly before `reference_start`."""
    prior = [b for s, b in buckets_by_start.items() if s < reference_start]
    prior.sort(key=lambda b: b["start_ny"])
    prior = prior[-period:]
    if len(prior) < max(5, period // 2):
        return None
    ranges = [(b["high"] - b["low"]) for b in prior]
    return sum(ranges) / len(ranges)


# ──────────────────────────────────────────────────────────────────────────────
# DOL (Draw on Liquidity)
# ──────────────────────────────────────────────────────────────────────────────

def _find_swing_highs_lows(buckets_by_start: dict[datetime, dict], reference_start: datetime, lookback: int = 30) -> dict:
    """Identify swing highs/lows and liquidity pools from H4 buckets."""
    prior = sorted(
        [(s, b) for s, b in buckets_by_start.items() if s < reference_start],
        key=lambda x: x[0],
    )
    prior = prior[-lookback:]
    if len(prior) < 5:
        return {"swing_highs": [], "swing_lows": [], "equal_highs": [], "equal_lows": []}

    swing_highs = []
    swing_lows = []
    for i in range(2, len(prior) - 2):
        _, b = prior[i]
        _, bl = prior[i - 1]
        _, br = prior[i + 1]
        _, bll = prior[i - 2]
        _, brr = prior[i + 2]
        if b["high"] > bl["high"] and b["high"] > br["high"] and b["high"] > bll["high"] and b["high"] > brr["high"]:
            swing_highs.append({"price": b["high"], "ts": prior[i][0], "raided": False})
        if b["low"] < bl["low"] and b["low"] < br["low"] and b["low"] < bll["low"] and b["low"] < brr["low"]:
            swing_lows.append({"price": b["low"], "ts": prior[i][0], "raided": False})

    # Check for equal highs/lows (liquidity pools) — within 0.1× ATR tolerance
    atr = atr_h4(buckets_by_start, reference_start)
    tolerance = (atr or 0.0005) * 0.1
    equal_highs = []
    equal_lows = []
    for i in range(len(swing_highs)):
        for j in range(i + 1, len(swing_highs)):
            if abs(swing_highs[i]["price"] - swing_highs[j]["price"]) < tolerance:
                equal_highs.append(max(swing_highs[i]["price"], swing_highs[j]["price"]))
                break
    for i in range(len(swing_lows)):
        for j in range(i + 1, len(swing_lows)):
            if abs(swing_lows[i]["price"] - swing_lows[j]["price"]) < tolerance:
                equal_lows.append(min(swing_lows[i]["price"], swing_lows[j]["price"]))
                break

    return {
        "swing_highs": swing_highs,
        "swing_lows": swing_lows,
        "equal_highs": equal_highs,
        "equal_lows": equal_lows,
    }


def detect_dol(
    buckets_by_start: dict[datetime, dict],
    reference_start: datetime,
    current_price: float,
    session_high: Optional[float] = None,
    session_low: Optional[float] = None,
) -> dict:
    """Detect Draw on Liquidity — nearest unraided liquidity pool.

    Returns: {bias, target_price, dol_type, confidence}
    """
    swings = _find_swing_highs_lows(buckets_by_start, reference_start)

    # Mark raided levels — any swing that has already been taken by recent price action
    recent = sorted(
        [(s, b) for s, b in buckets_by_start.items() if s >= reference_start - timedelta(hours=8) and s < reference_start],
        key=lambda x: x[0],
    )
    recent_high = max((b["high"] for _, b in recent), default=current_price)
    recent_low = min((b["low"] for _, b in recent), default=current_price)

    unraided_highs = []
    for sh in swings["swing_highs"]:
        if sh["price"] > recent_high and sh["price"] > current_price:
            unraided_highs.append(sh["price"])
    for eh in swings["equal_highs"]:
        if eh > recent_high and eh > current_price:
            unraided_highs.append(eh)

    unraided_lows = []
    for sl in swings["swing_lows"]:
        if sl["price"] < recent_low and sl["price"] < current_price:
            unraided_lows.append(sl["price"])
    for el in swings["equal_lows"]:
        if el < recent_low and el < current_price:
            unraided_lows.append(el)

    # Also consider previous session highs/lows as DOL targets
    if session_high is not None and session_high > current_price:
        unraided_highs.append(session_high)
    if session_low is not None and session_low < current_price:
        unraided_lows.append(session_low)

    # Nearest unraided pool determines bias
    nearest_high = min(unraided_highs, default=None)
    nearest_low = max(unraided_lows, default=None)

    if nearest_high is None and nearest_low is None:
        return {"bias": "NEUTRAL", "target": None, "dol_type": "none", "confidence": "low"}

    dist_high = (nearest_high - current_price) if nearest_high else float("inf")
    dist_low = (current_price - nearest_low) if nearest_low else float("inf")

    if dist_high <= dist_low:
        dol_type = "equal_highs" if nearest_high in swings.get("equal_highs", []) else "swing_high"
        confidence = "high" if nearest_high in swings.get("equal_highs", []) else "medium"
        return {"bias": "BULLISH", "target": nearest_high, "dol_type": dol_type, "confidence": confidence}
    else:
        dol_type = "equal_lows" if nearest_low in swings.get("equal_lows", []) else "swing_low"
        confidence = "high" if nearest_low in swings.get("equal_lows", []) else "medium"
        return {"bias": "BEARISH", "target": nearest_low, "dol_type": dol_type, "confidence": confidence}


# ──────────────────────────────────────────────────────────────────────────────
# SMT (Smart Money Technique) Divergence
# ──────────────────────────────────────────────────────────────────────────────

def detect_smt(
    self_1am: Optional[dict],
    self_asia: Optional[dict],
    partner_1am: Optional[dict],
    partner_asia: Optional[dict],
) -> str:
    """Geometric SMT divergence: one pair sweeps prior Asia high/low while the other fails."""
    if not (self_1am and self_asia and partner_1am and partner_asia):
        return "NONE"
    self_swept_high = self_1am["high"] > self_asia["high"]
    partner_swept_high = partner_1am["high"] > partner_asia["high"]
    self_swept_low = self_1am["low"] < self_asia["low"]
    partner_swept_low = partner_1am["low"] < partner_asia["low"]
    if self_swept_high != partner_swept_high:
        # A high sweep signals a bearish reversal regardless of which pair swept.
        return "BEARISH-DIVERGENCE" if self_swept_high else "BEARISH-DIVERGENCE-PARTNER"
    elif self_swept_low != partner_swept_low:
        # A low sweep signals a bullish reversal regardless of which pair swept.
        return "BULLISH-DIVERGENCE" if self_swept_low else "BULLISH-DIVERGENCE-PARTNER"
    return "NONE"


def _smt_between(self_curr: Optional[dict], self_prev: Optional[dict],
                  part_curr: Optional[dict], part_prev: Optional[dict]) -> Optional[str]:
    """Return SMT label between two session buckets, or None if no data/divergence."""
    if not (self_curr and self_prev and part_curr and part_prev):
        return None
    s_swept_high = self_curr["high"] > self_prev["high"]
    p_swept_high = part_curr["high"] > part_prev["high"]
    s_swept_low  = self_curr["low"]  < self_prev["low"]
    p_swept_low  = part_curr["low"]  < part_prev["low"]
    if s_swept_high != p_swept_high:
        return "BEARISH-DIVERGENCE" if s_swept_high else "BEARISH-DIVERGENCE-PARTNER"
    if s_swept_low != p_swept_low:
        return "BULLISH-DIVERGENCE" if s_swept_low else "BULLISH-DIVERGENCE-PARTNER"
    return None


def detect_smt_multi_session(
    self_sessions: dict,
    partner_sessions: dict,
) -> dict:
    """Multi-session SMT for 5AM CRT (per MADO 5AM CRT PDF pages 14–16).

    Compares three session pairs and returns the strongest divergence found:
      1. London (1AM bucket) vs London Lunch (5AM bucket)
      2. London Lunch (5AM bucket) vs NY (9AM bucket)
      3. London (1AM bucket) vs NY (9AM bucket)

    `self_sessions` / `partner_sessions` keyed by {"london", "london_lunch", "ny"}.
    Self-led divergences are preferred over partner-led; first-found wins among ties.
    """
    comparisons = [
        ("London→Lunch", self_sessions.get("london_lunch"), self_sessions.get("london"),
                          partner_sessions.get("london_lunch"), partner_sessions.get("london")),
        ("Lunch→NY",      self_sessions.get("ny"),           self_sessions.get("london_lunch"),
                          partner_sessions.get("ny"),       partner_sessions.get("london_lunch")),
        ("London→NY",     self_sessions.get("ny"),           self_sessions.get("london"),
                          partner_sessions.get("ny"),       partner_sessions.get("london")),
    ]
    findings = []
    for label, sc, sp, pc, pp in comparisons:
        smt = _smt_between(sc, sp, pc, pp)
        if smt:
            findings.append((label, smt))

    # Prefer self-led over partner-led
    for label, smt in findings:
        if not smt.endswith("-PARTNER"):
            return {"smt": smt, "session_pair": label}
    if findings:
        label, smt = findings[0]
        return {"smt": smt, "session_pair": label}
    return {"smt": "NONE", "session_pair": None}


# ──────────────────────────────────────────────────────────────────────────────
# Candle Classification
# ──────────────────────────────────────────────────────────────────────────────

def classify_candle(bucket: dict, prior_bucket: Optional[dict], atr: Optional[float]) -> str:
    """Return 'consolidation' | 'manipulation' | 'expansion' | 'neutral'."""
    if not bucket:
        return "missing"
    rng = bucket["high"] - bucket["low"]
    body = abs(bucket["close"] - bucket["open"])

    swept_inside_close = False
    if prior_bucket:
        swept_high = bucket["high"] > prior_bucket["high"]
        swept_low = bucket["low"] < prior_bucket["low"]
        closes_inside = (prior_bucket["low"] <= bucket["close"] <= prior_bucket["high"])
        swept_inside_close = (swept_high or swept_low) and closes_inside

    if atr is None or atr <= 0:
        if rng == 0:
            return "consolidation"
        if swept_inside_close:
            return "manipulation"
        if body / rng >= 0.6:
            return "expansion"
        if body / rng <= 0.25:
            return "consolidation"
        return "neutral"

    if rng >= EXPANSION_MULT * atr and body / max(rng, 1e-12) >= 0.5:
        return "expansion"
    if swept_inside_close:
        return "manipulation"
    if rng <= CONSOLIDATION_MULT * atr:
        return "consolidation"
    return "neutral"


# ──────────────────────────────────────────────────────────────────────────────
# OHLC Pattern
# ──────────────────────────────────────────────────────────────────────────────

def ohlc_pattern(bucket: dict) -> str:
    """Determine OHLC vs OLHC from M15 sub-candles.

    OHLC = high before low (bearish reversal → sell).
    OLHC = low before high (bullish reversal → buy).
    """
    m15s = bucket.get("m15s") or []
    if not m15s:
        return "unknown"
    high = bucket["high"]
    low = bucket["low"]
    ts_high = ts_low = None
    for c in m15s:
        if c["high"] >= high and ts_high is None:
            ts_high = c["ts_utc"]
        if c["low"] <= low and ts_low is None:
            ts_low = c["ts_utc"]
    if ts_high is None or ts_low is None:
        return "unknown"
    if ts_high == ts_low:
        return "unknown"
    return "OHLC" if ts_high < ts_low else "OLHC"


# ──────────────────────────────────────────────────────────────────────────────
# Order Block Detection (M15)
# ──────────────────────────────────────────────────────────────────────────────

def detect_order_blocks(m15_candles: list[dict], atr: Optional[float] = None, max_obs: int = 3) -> list[dict]:
    """Find M15 Order Blocks — last opposing candle before a displacement move.

    Displacement = move > 1.5× average M15 range.
    Returns list of {type, high, low, ts_utc} sorted by recency (newest first).
    """
    if not m15_candles or len(m15_candles) < 5:
        return []

    # Average M15 range for displacement threshold
    ranges = [c["high"] - c["low"] for c in m15_candles[-40:] if c["high"] - c["low"] > 0]
    if not ranges:
        return []
    avg_range = sum(ranges) / len(ranges)
    disp_threshold = avg_range * 1.5

    obs = []
    for i in range(2, len(m15_candles)):
        curr = m15_candles[i]
        prev = m15_candles[i - 1]

        # Bullish displacement: current candle body significantly up
        curr_body = curr["close"] - curr["open"]
        if curr_body > disp_threshold:
            # Bullish OB = last down-close candle before this move
            if prev["close"] < prev["open"]:
                obs.append({
                    "type": "bullish",
                    "high": prev["high"],
                    "low": prev["low"],
                    "mid": (prev["high"] + prev["low"]) / 2,
                    "ts_utc": prev["ts_utc"],
                })
        # Bearish displacement: current candle body significantly down
        elif -curr_body > disp_threshold:
            if prev["close"] > prev["open"]:
                obs.append({
                    "type": "bearish",
                    "high": prev["high"],
                    "low": prev["low"],
                    "mid": (prev["high"] + prev["low"]) / 2,
                    "ts_utc": prev["ts_utc"],
                })

    # Return most recent OBs
    obs.reverse()
    return obs[:max_obs]


# ──────────────────────────────────────────────────────────────────────────────
# Intraday Profile Detection (per MADO @Im-speculator PDFs)
# ──────────────────────────────────────────────────────────────────────────────

def detect_intraday_profile_1am(
    buckets: dict[datetime, dict],
    anchor_1am: datetime,
    crt_high: Optional[float],
    crt_low: Optional[float],
) -> dict:
    """1AM CRT intraday profile detection (per MADO 1AM CRT PDF pages 6–8).

    Two profiles for the 1AM candle:
      1. Normal Protraction — 9PM is consolidation, 1AM does the manipulation+expansion
         (1AM forms the HoD or LoD; London/NY then reverses).
      2. Delayed Protraction — 9PM is manipulation (sweeps Asia range), 1AM continues
         the same direction with deeper extension before reversal.

    Distinguishes them via the 9PM bucket character:
      * 9PM body-to-range ratio < 0.4 and inside Asia range → consolidation → Normal
      * 9PM body-to-range ratio ≥ 0.4 AND 1AM continues same direction → Delayed
    """
    b_1am  = buckets.get(anchor_1am)
    b_asia = buckets.get(anchor_1am - timedelta(hours=4))   # 9PM bucket

    if not b_1am:
        return {"profile": "unknown", "label": "Insufficient data"}

    one_dir = ("bullish" if b_1am["close"] > b_1am["open"]
               else "bearish" if b_1am["close"] < b_1am["open"]
               else "doji")
    one_swept_high = crt_high is not None and b_1am["high"] > crt_high
    one_swept_low  = crt_low  is not None and b_1am["low"]  < crt_low
    one_swept      = one_swept_high or one_swept_low

    # 9PM character — is it a manipulation candle (extended, with body)?
    asia_is_manipulation = False
    asia_dir = None
    if b_asia:
        asia_range = b_asia["high"] - b_asia["low"]
        asia_body  = abs(b_asia["close"] - b_asia["open"])
        if asia_range > 0:
            asia_is_manipulation = (asia_body / asia_range) >= 0.4
        asia_dir = "bullish" if b_asia["close"] > b_asia["open"] else "bearish"

    # DELAYED: 9PM manipulation, 1AM continues same direction with sweep
    if asia_is_manipulation and asia_dir == one_dir and one_swept:
        return {
            "profile":   "delayed_protraction",
            "label":     "Delayed Protraction (9PM manip → 1AM deeper extension)",
            "direction": one_dir,
        }

    # NORMAL: 1AM sweeps CRT range with body (manipulation + expansion in same candle)
    if one_swept and one_dir != "doji":
        return {
            "profile":   "normal_protraction",
            "label":     "Normal Protraction (1AM forms HoD/LoD)",
            "direction": one_dir,
        }

    if one_dir != "doji":
        return {
            "profile":   "pending",
            "label":     f"1AM {one_dir}, no CRT sweep yet",
            "direction": one_dir,
        }
    return {"profile": "pending", "label": "1AM doji, profile pending"}


def detect_intraday_profile_5am(
    buckets: dict[datetime, dict],
    anchor_5am: datetime,
    crt_range_high: Optional[float],
    crt_range_low: Optional[float],
) -> dict:
    """5AM CRT intraday profile detection (per MADO 5AM CRT PDF pages 5–11).

    Three profiles for the 5AM candle:
      1. London Lunch Low/High of the Day — the low (or high) of the entire day
         forms during the first half of the 5AM bucket (5–7 AM EST = London Lunch),
         then reverses for NY (e.g. low at lunch, rally into NY).
      2. NY Continuation — the NY H4 bucket (9 AM EST) continues 5AM direction.
      3. NY Reversal — the NY H4 bucket reverses 5AM direction.

    Detection:
      * Look at M15 sub-candles of 5AM bucket; first half = London Lunch portion
        (5–7 AM EST), second half = NY Open portion (7–9 AM EST).
      * If extreme (low for bullish 5AM, high for bearish 5AM) is in the lunch half
        AND 5AM closes opposite-of-extreme direction → London Lunch extreme of day.
      * Otherwise classify via the 9 AM EST H4 bucket.
    """
    b_5am = buckets.get(anchor_5am)
    b_ny  = buckets.get(anchor_5am + timedelta(hours=4))   # 9AM bucket (NY morning)

    if not b_5am:
        return {"profile": "unknown", "label": "Insufficient data"}

    five_dir = ("bullish" if b_5am["close"] > b_5am["open"]
                else "bearish" if b_5am["close"] < b_5am["open"]
                else "doji")
    m15s = b_5am.get("m15s") or []

    # Split 5AM M15 sub-candles: first half = London Lunch (5–7 AM EST),
    # second half = NY Open lead-in (7–9 AM EST).
    if len(m15s) >= 4:
        half = len(m15s) // 2
        lunch_lows  = [c["low"]  for c in m15s[:half]]
        lunch_highs = [c["high"] for c in m15s[:half]]
        lunch_low   = min(lunch_lows)  if lunch_lows  else None
        lunch_high  = max(lunch_highs) if lunch_highs else None

        # Bullish 5AM whose low is the bucket low AND was made in lunch half
        if five_dir == "bullish" and lunch_low is not None and lunch_low == b_5am["low"]:
            return {
                "profile":   "london_lunch_low",
                "label":     "London Lunch Low of the Day",
                "direction": "bullish",
            }
        # Bearish 5AM whose high is the bucket high AND was made in lunch half
        if five_dir == "bearish" and lunch_high is not None and lunch_high == b_5am["high"]:
            return {
                "profile":   "london_lunch_high",
                "label":     "London Lunch High of the Day",
                "direction": "bearish",
            }

    # Classify continuation vs reversal via the 9 AM EST H4 bucket (NY morning)
    if b_ny:
        ny_dir = ("bullish" if b_ny["close"] > b_ny["open"]
                  else "bearish" if b_ny["close"] < b_ny["open"]
                  else "doji")
        if ny_dir != "doji" and five_dir != "doji":
            if ny_dir == five_dir:
                return {"profile": "ny_continuation", "label": "NY Continuation", "direction": ny_dir}
            return {"profile": "ny_reversal", "label": "NY Reversal", "direction": ny_dir}

    return {"profile": "pending", "label": "5AM formed, awaiting NY confirmation"}


def detect_intraday_profile_9am(
    buckets: dict[datetime, dict],
    anchor_9am: datetime,
    crt_range_high: Optional[float],
    crt_range_low: Optional[float],
) -> dict:
    """9AM CRT intraday profile (CRTLAB 4H CRT + MADO 9AM CRT thread).

    NY reversal — 1AM and 5AM expanded the same way, HTF draw is treated as
    met when the 9AM candle sweeps the combined 1AM/5AM range and closes back
    inside, reversing that expansion.

    NY continuation — London (1AM) made the high or low of the day, 5AM
    ranged inside that, and 9AM takes the 5AM high or low and continues.
    """
    b_1am = buckets.get(anchor_9am - timedelta(hours=8))
    b_5am = buckets.get(anchor_9am - timedelta(hours=4))
    b_9am = buckets.get(anchor_9am)

    if not b_9am:
        return {"profile": "unknown", "label": "Insufficient data"}

    nine_dir = ("bullish" if b_9am["close"] > b_9am["open"]
                else "bearish" if b_9am["close"] < b_9am["open"]
                else "doji")
    swept_high = crt_range_high is not None and b_9am["high"] > crt_range_high
    swept_low = crt_range_low is not None and b_9am["low"] < crt_range_low
    closed_inside = (
        crt_range_low is not None and crt_range_high is not None
        and crt_range_low <= b_9am["close"] <= crt_range_high
    )

    def _dir(b):
        if not b:
            return None
        if b["close"] > b["open"]:
            return "bullish"
        if b["close"] < b["open"]:
            return "bearish"
        return "doji"

    dir_1am = _dir(b_1am)
    dir_5am = _dir(b_5am)

    # NY reversal: 1AM and 5AM drove one way, 9AM sweeps the far side and closes back in.
    if dir_1am and dir_5am and dir_1am == dir_5am and dir_1am != "doji" and closed_inside:
        if dir_1am == "bullish" and swept_high and nine_dir == "bearish":
            return {
                "profile": "ny_reversal",
                "label": "NY Reversal (1AM+5AM expanded up, 9AM sweeps high and reverses)",
                "direction": "bearish",
            }
        if dir_1am == "bearish" and swept_low and nine_dir == "bullish":
            return {
                "profile": "ny_reversal",
                "label": "NY Reversal (1AM+5AM expanded down, 9AM sweeps low and reverses)",
                "direction": "bullish",
            }

    # NY continuation: 5AM ranged, 9AM takes 5AM high/low and continues London's direction.
    if b_1am and b_5am:
        five_ranged = (b_5am["high"] <= b_1am["high"] and b_5am["low"] >= b_1am["low"])
        london_made_hod = b_1am["high"] >= b_5am["high"]
        london_made_lod = b_1am["low"] <= b_5am["low"]
        took_5am_high = b_9am["high"] > b_5am["high"]
        took_5am_low = b_9am["low"] < b_5am["low"]
        if five_ranged and london_made_lod and took_5am_low and nine_dir == "bullish":
            return {
                "profile": "ny_continuation",
                "label": "NY Continuation (London low of day, 5AM ranged, 9AM takes 5AM low and continues)",
                "direction": "bullish",
            }
        if five_ranged and london_made_hod and took_5am_high and nine_dir == "bearish":
            return {
                "profile": "ny_continuation",
                "label": "NY Continuation (London high of day, 5AM ranged, 9AM takes 5AM high and continues)",
                "direction": "bearish",
            }

    if nine_dir != "doji":
        return {
            "profile": "pending",
            "label": f"9AM {nine_dir}, profile pending",
            "direction": nine_dir,
        }
    return {"profile": "pending", "label": "9AM doji, profile pending"}


# Backwards-compat alias — older callers (audit scripts) may still import this.
def detect_intraday_profile(
    buckets: dict[datetime, dict],
    session_anchor: datetime,
    crt_high: Optional[float],
    crt_low: Optional[float],
) -> dict:
    return detect_intraday_profile_1am(buckets, session_anchor, crt_high, crt_low)


# ──────────────────────────────────────────────────────────────────────────────
# Key Time Status
# ──────────────────────────────────────────────────────────────────────────────

def key_time_status_split(now_ny: datetime, crt_anchor: datetime, windows: list[dict]) -> dict:
    """Multi-window key time status.

    `windows` = [{"name": "London Open", "start_h": 1, "end_h": 2}, ...]
    where start_h/end_h are offsets from crt_anchor in hours.
    """
    sast = ZoneInfo("Africa/Johannesburg")
    active_window = None
    all_windows = []

    for w in windows:
        w_start = crt_anchor + timedelta(hours=w["start_h"])
        w_end = crt_anchor + timedelta(hours=w["end_h"])
        sast_start = w_start.astimezone(sast).strftime("%H:%M")
        sast_end = w_end.astimezone(sast).strftime("%H:%M")
        status = "MISSED"
        if now_ny < w_start:
            status = "WAITING"
        elif w_start <= now_ny < w_end:
            status = "ACTIVE"
            active_window = w["name"]
        all_windows.append({
            "name": w["name"],
            "status": status,
            "sast": f"{sast_start}–{sast_end} SAST",
        })

    # Overall status
    if active_window:
        overall = "ACTIVE"
    elif any(w["status"] == "WAITING" for w in all_windows):
        overall = "WAITING"
    else:
        overall = "MISSED"

    first_start = crt_anchor + timedelta(hours=windows[0]["start_h"])
    last_end = crt_anchor + timedelta(hours=windows[-1]["end_h"])
    sast_str = f"{first_start.astimezone(sast).strftime('%H:%M')}–{last_end.astimezone(sast).strftime('%H:%M')} SAST"

    return {
        "status": overall,
        "active_window": active_window,
        "windows": all_windows,
        "sast_display": sast_str,
    }


# ──────────────────────────────────────────────────────────────────────────────
# Bucket Helpers
# ──────────────────────────────────────────────────────────────────────────────

def bucket_brief(b: Optional[dict], cls: str) -> Optional[dict]:
    if not b:
        return None
    return {
        "open": b["open"], "high": b["high"], "low": b["low"], "close": b["close"],
        "type": cls,
    }
