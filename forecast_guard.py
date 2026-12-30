#!/usr/bin/env python3
"""Read-only forecast-drift guard for Roo's active Kalshi weather positions / resting orders.

Every cycle (default 5 min) it re-reads watch_config.json, pulls the public market
details for each watched ticker, fetches fresh GFS MOS, NWS, Open-Meteo ensemble and
multi-model guidance (via scout_scanner's helpers), computes each source's safety
margin versus the strike for our held side, and wakes Arya through the signed
webhook ONLY when a fresh forecast threatens an active strike.

STRICTLY READ-ONLY on Kalshi: GET /markets/{ticker}, plus GET /portfolio/positions and
GET /portfolio/orders so every open weather position is watched. Never places or cancels orders.
"""
import argparse
import json
import os
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import math
import re

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, SCRIPT_DIR)
import scout_scanner as ss  # public, read-only forecast helpers
import wpc_fronts as wf  # WPC coded surface fronts + National Forecast Chart fronts

BASE_DIR = ss.BASE_DIR
STATE_DIR = ss.STATE_DIR
WATCH_CONFIG = os.path.join(BASE_DIR, "watch_config.json")
STATE_PATH = os.path.join(STATE_DIR, "forecast_guard_state.json")
LOG_JSONL = os.path.join(STATE_DIR, "forecast_guard.jsonl")
ALERTS_PATH = os.path.join(STATE_DIR, "forecast_guard_alerts.json")
BASELINE_PATH = os.path.join(STATE_DIR, "forecast_guard_baseline.json")
LOG_PATH = os.path.join(STATE_DIR, "forecast_guard.log")
SECRET_PATH = ss.SECRET_PATH
WEBHOOK_URL = ss.webhook_url()

CONSENSUS_THREAT_MARGIN = 1.0   # avg margin <= 1.0F
DRIFT_ADVERSE_F = 2.0          # adverse consensus move >= 2.0F ...
DRIFT_MARGIN_MAX = 2.0         # ... AND avg margin <= 2.0F
CLOSED_STATUSES = {"closed", "settled", "finalized", "determined", "inactive"}


def now_iso():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def log(msg):
    line = f"[{now_iso()}] {msg}"
    print(line, flush=True)


def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1)
    os.replace(tmp, path)


def r2(x):
    return None if x is None else round(x, 2)


WEATHER_PREFIXES = ("KXRAIN", "KXLOW", "KXHIGH", "KXSNOW", "KXTEMP")


def _is_weather(ticker):
    return str(ticker or "").upper().startswith(WEATHER_PREFIXES)


def _portfolio_pages(k, path, params, key):
    rows = []
    cursor = ""
    for _ in range(5):
        q = dict(params)
        if cursor:
            q["cursor"] = cursor
        r = k.get(path, params=q)
        if r.status_code != 200:
            raise RuntimeError(f"{path} HTTP {r.status_code}")
        body = r.json()
        rows.extend(body.get(key) or [])
        cursor = body.get("cursor") or ""
        if not cursor:
            break
    return rows


def live_weather_exposure():
    """Read-only: open weather positions and resting weather orders from Kalshi.
    Returns {ticker: 'YES'|'NO'} or None if the portfolio could not be read."""
    try:
        import kalshi as k
        positions = _portfolio_pages(k, "/portfolio/positions", {"limit": 200}, "market_positions")
        orders = _portfolio_pages(k, "/portfolio/orders", {"status": "resting", "limit": 200}, "orders")
    except Exception as e:
        log(f"portfolio read failed ({type(e).__name__}); using watch list only")
        return None
    held = {}
    for p in positions:
        tk = p.get("ticker")
        if not _is_weather(tk):
            continue
        fp = float(p.get("position_fp") or 0)
        if fp > 0:
            held[tk] = "YES"
        elif fp < 0:
            held[tk] = "NO"
    resting = {}
    for o in orders:
        tk = o.get("ticker")
        if not _is_weather(tk) or tk in held:
            continue
        bs = str(o.get("book_side") or "").lower()
        if bs == "bid":
            resting[tk] = "YES"
        elif bs == "ask":
            resting[tk] = "NO"
    found = dict(resting)
    found.update(held)
    return found


_portfolio_read_ok = True

def watched_tickers():
    global _portfolio_read_ok
    cfg = load_json(ss.watch_config_path(), {})
    watches = cfg.get("watches", {}) if isinstance(cfg, dict) else {}
    out = {}
    for tk, rule in watches.items():
        rule = rule if isinstance(rule, dict) else {}
        side = str(rule.get("side") or "NO").upper()
        out[tk] = side if side in ("YES", "NO") else "NO"
    live = live_weather_exposure()
    _portfolio_read_ok = live is not None
    if live is None:
        return out
    # Every open weather position or resting weather order is watched, even if the
    # watch list missed it. Live held side wins over a stale watch-list side.
    for tk in list(out):
        if _is_weather(tk) and tk not in live:
            del out[tk]
    out.update(live)
    return out


def market_details(ticker):
    return ss.http_get_json(f"{ss.KALSHI}/markets/{ticker}").get("market", {})


def kind_of(ticker, series):
    if series == "KXRAIN" or series.startswith("KXRAIN-"):
        return "rain"
    if series.startswith("KXLOW"):
        return "low"
    return "high"


def temp_margin(strike_type, floor_s, cap_s, side, value):
    """Signed safety margin in F using the integer strike, per spec examples.
    greater F: YES wins if T >= F+1, NO wins if T <= F.
    less C:    YES wins if T <= C-1, NO wins if T >= C."""
    if value is None:
        return None
    if strike_type == "greater":
        yes_margin = value - floor_s
    elif strike_type == "less":
        yes_margin = cap_s - value
    else:
        return None
    return yes_margin if side == "YES" else -yes_margin


def check_ticker(ticker, side, stations, baselines):
    rec = {"ticker": ticker, "held_side": side}
    try:
        m = market_details(ticker)
    except Exception as e:
        rec.update(status="error", error=f"market fetch: {e}")
        return rec
    status = (m.get("status") or "").lower()
    rec["market_status"] = status
    if status in CLOSED_STATUSES or m.get("result"):
        rec.update(status="skipped_closed")
        return rec

    series = ticker.split("-")[0]
    kind = kind_of(ticker, series)
    ev = m.get("event_ticker", "")
    d = ss.ticker_date(ev)
    if kind == "rain":
        city = ticker.split("-")[-1]
        station = ss.cli_station_from_rules(m.get("rules_primary")) or ss.RAIN_CITY_STATION.get(city)
    else:
        station = ss.cli_station_from_rules(m.get("rules_primary")) or ss.SERIES_STATION.get(series)
    strike_type = m.get("strike_type")
    floor_s, cap_s = ss.fnum(m.get("floor_strike")), ss.fnum(m.get("cap_strike"))
    yb, ya = ss.fnum(m.get("yes_bid_dollars")), ss.fnum(m.get("yes_ask_dollars"))
    nb, na = ss.fnum(m.get("no_bid_dollars")), ss.fnum(m.get("no_ask_dollars"))
    rec.update({
        "kind": kind, "station": station, "settlement_date": d.isoformat() if d else None,
        "strike_type": strike_type, "floor_strike": floor_s, "cap_strike": cap_s,
        "strike_label": m.get("yes_sub_title"),
        "quotes": {"yes_bid": yb, "yes_ask": ya, "no_bid": nb, "no_ask": na,
                   "held_side_bid": nb if side == "NO" else yb,
                   "held_side_ask": na if side == "NO" else ya},
    })
    if not station or not d:
        rec.update(status="error", error="unknown station or date")
        return rec
    info = ss.station_info(station, stations)
    if not info:
        rec.update(status="error", error="station metadata unavailable")
        return rec

    target = d.isoformat()
    errors = []
    data = {}
    for name, fn in (("ens", lambda: ss.fetch_ensemble(info, target)),
                     ("mm", lambda: ss.fetch_multimodel(info, target)),
                     ("mos", lambda: ss.mos_for_date(ss.fetch_mos(station), d, info["tz"])),
                     ("nws", lambda: ss.fetch_nws(info, d))):
        try:
            data[name] = fn()
        except Exception as e:
            data[name] = None
            errors.append(f"{name}: {e}")
    if errors:
        rec["forecast_errors"] = errors
    mos, nws, ens, mm = (data.get(k) or {} for k in ("mos", "nws", "ens", "mm"))
    reasons = []
    if nws.get("min_source"):
        rec["nws_min_source"] = nws["min_source"]
    hourly_fc = None
    if wf.low_needs_cold(kind, strike_type, side) and climate_day_of(datetime.now(timezone.utc), info["tz"]) == d:
        hourly_fc, h_srcs, h_errs = fetch_hourly_reference(info, d)
        rec["hourly_fc_sources"] = h_srcs
        if h_errs:
            rec["hourly_fc_errors"] = h_errs

    if kind in ("high", "low"):
        var = "max" if kind == "high" else "min"
        em = ens.get(var) or []
        mv = list((mm.get(var) or {}).values())
        sources = {
            "gfs_mos": mos.get(var),
            "nws": nws.get(var),
            "ensemble_mean": (sum(em) / len(em)) if em else None,
            "multimodel_mean": (sum(mv) / len(mv)) if mv else None,
        }
        margins = {k: temp_margin(strike_type, floor_s, cap_s, side, v) for k, v in sources.items()}
        avail = {k: v for k, v in margins.items() if v is not None}
        vals = [sources[k] for k in avail]
        if not avail:
            rec.update(status="error", error="no forecasts available", sources=sources)
            try:
                obs = build_live_obs(station, info["tz"], d, hourly_fc=hourly_fc)
                lr = evaluate_live_obs(rec, obs)
                obs["live_threat_reasons"] = lr
                rec["live_obs"] = obs
                if lr:
                    rec.update(threat=True, threat_reasons=lr, status="threat")
            except Exception as e:
                rec["live_obs"] = {"station": station, "error": f"{type(e).__name__}: {e}"}
            return rec
        avg_margin = sum(avail.values()) / len(avail)
        consensus = sum(vals) / len(vals)
        b = baselines.get(ticker)
        if not b or b.get("side") != side:
            b = {"side": side, "initial_consensus": consensus, "initial_avg_margin": avg_margin,
                 "initial_at": now_iso(), "prev_consensus": consensus}
            baselines[ticker] = b
        prev = b.get("prev_consensus", consensus)
        # adverse = consensus moving toward the losing side (margin shrinking)
        m_prev = temp_margin(strike_type, floor_s, cap_s, side, prev)
        adverse_vs_prev = m_prev - avg_margin
        m_init = temp_margin(strike_type, floor_s, cap_s, side, b["initial_consensus"])
        drift_vs_initial = avg_margin - m_init  # negative = worse since first check

        if avg_margin <= CONSENSUS_THREAT_MARGIN:
            reasons.append(f"consensus_margin<={CONSENSUS_THREAT_MARGIN}F (avg {avg_margin:.2f}F)")
        for k in ("gfs_mos", "nws"):
            if margins.get(k) is not None and margins[k] <= 0:
                reasons.append(f"{k}_crossed_strike (margin {margins[k]:.2f}F)")
        if adverse_vs_prev >= DRIFT_ADVERSE_F and avg_margin <= DRIFT_MARGIN_MAX:
            reasons.append(f"adverse_drift {adverse_vs_prev:.2f}F vs previous, avg margin {avg_margin:.2f}F")
        b["prev_consensus"] = consensus
        b["prev_avg_margin"] = avg_margin
        b["prev_at"] = now_iso()
        rec.update({
            "sources_f": {k: r2(v) for k, v in sources.items()},
            "margins_f": {k: r2(v) for k, v in margins.items()},
            "avg_margin_f": r2(avg_margin),
            "consensus_forecast_f": r2(consensus),
            "baseline": {"initial_consensus_f": r2(b["initial_consensus"]),
                         "initial_avg_margin_f": r2(b["initial_avg_margin"]),
                         "initial_at": b["initial_at"],
                         "previous_consensus_f": r2(prev)},
            "drift_vs_initial_margin_f": r2(drift_vs_initial),
            "adverse_move_vs_previous_f": r2(adverse_vs_prev),
        })
    else:
        em = ens.get("precip") or []
        ens_p = ss.rain_prob_yes_from_members(em) if em else None
        hrrr_p = ss.hrrr_rain_prob_yes((mm.get("precip") or {}).get("ncep_hrrr_conus"))
        probs = {"gfs_mos": mos.get("pop"), "nws": nws.get("pop"), "ensemble": ens_p, "hrrr": hrrr_p}
        yes = side == "YES"
        side_p = {k: (None if v is None else (v if yes else 1 - v)) for k, v in probs.items()}
        model_vals = [side_p[k] for k in ("gfs_mos", "ensemble", "hrrr") if side_p.get(k) is not None]
        model_consensus = sum(model_vals) / len(model_vals) if model_vals else None
        rec["rain_consensus_adverse"] = bool(
            side_p.get("nws") is not None and side_p["nws"] < 0.5
            and model_consensus is not None and model_consensus < 0.5)
        if side_p.get("nws") is not None and side_p["nws"] < 0.5:
            reasons.append(f"nws_pop_losing_side (P(our side) {side_p['nws']:.2f})")
        if model_consensus is not None and model_consensus < 0.5:
            reasons.append(f"model_consensus_losing_side (P(our side) {model_consensus:.2f})")
        margins_pp = [v - 0.5 for v in side_p.values() if v is not None]
        avg_margin = (sum(margins_pp) / len(margins_pp) * 100) if margins_pp else None
        rec.update({"sources_prob_yes": {k: r2(v) for k, v in probs.items()},
                    "p_our_side": {k: r2(v) for k, v in side_p.items()},
                    "avg_margin_f": r2(avg_margin), "margin_units": "probability points vs 50%"})

    # live ASOS/METAR observation check (never raises; obs hiccups must not break the guard)
    try:
        obs = build_live_obs(station, info["tz"], d, hourly_fc=hourly_fc)
        live_reasons = evaluate_live_obs(rec, obs)
    except Exception as e:
        obs, live_reasons = {"station": station, "error": f"{type(e).__name__}: {e}", "live_flag": "obs_unavailable"}, []
    obs["live_threat_reasons"] = live_reasons
    rec["live_obs"] = obs
    reasons.extend(live_reasons)
    # Early-warning exit (Kable 2026-12-27): obs within 1.0F of the adverse strike AND forecast adverse.
    ew = early_warning_exit_reason(rec)
    if ew:
        reasons.append(ew)
        rec["early_warning_exit"] = True
    # Obs-only early exit (Kable 2026-12-28): obs within 1.5F of the adverse strike AND trending toward it.
    ot = obs_near_trending_exit_reason(rec)
    if ot:
        reasons.append(ot)
        rec["obs_trend_exit"] = True
    # WPC front source: a warm front expected on the settlement day is a warning for a low-temp hold
    # that needs the minimum to fall (skipped once the observed minimum already reached the winning side)
    if wf.low_needs_cold(kind, strike_type, side):
        try:
            fp = wf.front_passage(info["lat"], info["lon"], info["tz"], d)
            rec["front"] = wf.summarize(fp)
            if fp.get("warm") and (obs.get("overnight") or {}).get("status") != "winning_side_reached":
                reasons.append("warm_front_expected_on_settlement_day (WPC fronts; arrival timing in front field) [warning]")
        except Exception as e:
            rec["front"] = {"available": False, "reason": f"{type(e).__name__}: {e}"}

    threat = bool(reasons)
    rec.update(threat=threat, threat_reasons=reasons, status="threat" if threat else "safe")
    return rec



# ---------------------------------------------------------------- live ASOS / METAR observations
OBS_UA = "roo-kalshi-forecast-guard/1.0 (read-only weather observations)"
LIVE_NEAR_F = 2.5          # current temp within 2.5F of the adverse crossing level
LIVE_TREND_NEAR_F = 3.5    # ... or within 3.5F AND moving toward it >= 1.5F/hr
LIVE_TREND_MIN_FPH = 1.5
RAIN_MIN_IN = 0.01
RAIN_MIN_MM = 0.25
PRECIP_CODES = {"RA", "DZ", "SN", "SG", "IC", "PL", "GR", "GS", "UP", "SH"}

# --- overnight cold-risk checks for low-temp holds that need the day's minimum to FALL to the line
# (low+greater+NO, low+less+YES). Local STANDARD-time hours [2, 10) = pre-dawn cooling window.
OVERNIGHT_START_H = 2
OVERNIGHT_END_H = 10
WARM_BIAS_F = 2.0              # obs >= 2.0F warmer than the hourly forecast ...
WARM_BIAS_HOURS = 2            # ... in each of the last 2 consecutive local hours (and latest reading too)
OVERNIGHT_MAX_OBS_AGE_MIN = 90
LOWCLOUD_CEILING_FT = 1000     # BKN/OVC/VV at or below 1000 ft counts as a low ceiling
LOWCLOUD_MAX_ABOVE_F = 6.0     # fog/low-cloud warning only while the station is within 6F of the winning line
# cooling-pace check: project the observed pace of the temperature toward the winning low
COOL_PACE_START_H = 1          # local standard hour
COOL_PACE_END_H = 10
COOL_PACE_TARGET_H = 8         # project the observed pace out to 8 AM local standard
COOL_PACE_LOOKBACK_H = 3.0
WARM_PACE_START_H = 10
WARM_PACE_END_H = 16
WARM_PACE_TARGET_H = 16
OM_HOURLY_MODELS = "gfs_seamless,ecmwf_ifs025,icon_seamless,gem_seamless,ncep_nbm_conus,ncep_hrrr_conus"


def c_to_f(c):
    return None if c is None else c * 9.0 / 5.0 + 32.0


def _parse_ts(s):
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except Exception:
        return None


def _qv(p, key):
    v = p.get(key)
    if isinstance(v, dict):
        return v.get("value"), (v.get("unitCode") or "")
    return None, ""


def climate_day_of(ts_utc, tzname):
    """NWS climate day = local STANDARD time midnight-midnight (01:00-01:00 during DST)."""
    loc = ts_utc.astimezone(ZoneInfo(tzname))
    std_off = loc.replace(month=1, day=15).utcoffset()
    return (ts_utc + std_off).date()


def climate_day_start_utc(day, tzname):
    tz = ZoneInfo(tzname)
    std_off = datetime(day.year, 1, 15, tzinfo=tz).utcoffset()
    return datetime(day.year, day.month, day.day, tzinfo=timezone.utc) - std_off


def fetch_observations(station, start_utc):
    """Fetch station observations since start_utc (falls back to ?limit=12). Never raises."""
    errs = []
    base = f"https://api.weather.gov/stations/{station}/observations"
    urls = [f"{base}?start={start_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}&limit=500", f"{base}?limit=12"]
    for url in urls:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": OBS_UA, "Accept": "application/geo+json"})
            with urllib.request.urlopen(req, timeout=15) as r:
                data = json.load(r)
            feats = data.get("features") or []
            return feats, url, errs
        except Exception as e:
            errs.append(f"{url.split('?')[1]}: {type(e).__name__}: {e}")
    return None, None, errs


_T_RE = re.compile(r"^T([01])(\d{3})([01])(\d{3})$")
_SIX_RE = re.compile(r"^([12])([01])(\d{3})$")
_P_RE = re.compile(r"^P(\d{4})$")
_6_RE = re.compile(r"^6(\d{4})$")
_WX_RE = re.compile(r"^([-+]|VC)?((?:MI|BC|PR|DR|BL|SH|TS|FZ)?(?:RA|DZ|SN|SG|IC|PL|GR|GS|UP)+)$")


def parse_metar(raw):
    out = {"precise_temp_c": None, "six_hr_max_c": None, "six_hr_min_c": None,
           "precip_in": None, "wx_codes": []}
    if not raw:
        return out
    body, _, rmk = raw.partition(" RMK ")
    toks = body.split()
    # present weather sits between visibility and sky/temp group
    for t in toks[2:]:
        if t in ("RMK",) or re.match(r"^M?\d{2}/", t) or t.startswith("A2") or t.startswith("A3"):
            break
        m = _WX_RE.match(t)
        if m:
            out["wx_codes"].append(t)
    for t in rmk.split():
        m = _T_RE.match(t)
        if m:
            v = int(m.group(2)) / 10.0
            out["precise_temp_c"] = -v if m.group(1) == "1" else v
            continue
        m = _SIX_RE.match(t)
        if m:
            v = int(m.group(3)) / 10.0
            v = -v if m.group(2) == "1" else v
            out["six_hr_max_c" if m.group(1) == "1" else "six_hr_min_c"] = v
            out.setdefault("six_hr_groups", []).append(t)
            continue
        m = _P_RE.match(t) or _6_RE.match(t)
        if m and m.group(1) != "////":
            amt = 0.005 if m.group(1) == "0000" else int(m.group(1)) / 100.0
            out["precip_in"] = max(out["precip_in"] or 0.0, amt)
    return out


def build_live_obs(station, tzname, settle_date, now_utc=None, hourly_fc=None):
    """Summarize live observations. Never raises."""
    now_utc = now_utc or datetime.now(timezone.utc)
    obs = {"station": station, "source": "api.weather.gov observations", "error": None}
    try:
        today_climate = climate_day_of(now_utc, tzname)
        day_start = climate_day_start_utc(today_climate, tzname)
        # go back 7h so a 6h max/min group reported early in the climate day is visible
        feats, url, errs = fetch_observations(station, day_start - timedelta(hours=7))
        obs["fetch_url"] = url
        if feats is None:
            obs["error"] = "; ".join(errs) or "observations unavailable"
            return obs
        if errs:
            obs["fetch_warnings"] = errs
        rows = []
        for f in feats:
            p = (f or {}).get("properties") or {}
            ts = _parse_ts(p.get("timestamp"))
            if ts is None:
                continue
            raw = p.get("rawMessage") or ""
            mt = parse_metar(raw)
            tc, _ = _qv(p, "temperature")
            if mt["precise_temp_c"] is not None:
                tc = mt["precise_temp_c"]
            pw = [w.get("rawString") for w in (p.get("presentWeather") or []) if isinstance(w, dict) and w.get("rawString")]
            precip = {}
            for k in ("precipitationLastHour", "precipitationLast3Hours", "precipitationLast6Hours"):
                v, unit = _qv(p, k)
                if v is not None:
                    precip[k] = {"value": v, "unit": unit}
            rows.append({"ts": ts, "temp_c": tc, "raw": raw, "metar": mt, "pw": pw, "precip": precip,
                         "climate_day": climate_day_of(ts, tzname),
                         "is_metar": bool(raw)})
        rows.sort(key=lambda r: r["ts"])
        if not rows:
            obs["error"] = "no observations returned"
            return obs
        tz = ZoneInfo(tzname)
        latest = next((r for r in reversed(rows) if r["temp_c"] is not None), rows[-1])
        obs["latest_temp_f"] = r2(c_to_f(latest["temp_c"]))
        obs["latest_obs_time"] = latest["ts"].astimezone(tz).isoformat(timespec="minutes")
        obs["latest_obs_age_min"] = round((now_utc - latest["ts"]).total_seconds() / 60.0, 1)
        lm = next((r for r in reversed(rows) if r["raw"]), None)
        if lm:
            obs["latest_metar"] = lm["raw"]
            obs["latest_metar_time"] = lm["ts"].astimezone(tz).isoformat(timespec="minutes")
        # 1h trend from obs 40-90 min before latest
        trend = None
        if latest["temp_c"] is not None:
            cands = [r for r in rows if r["temp_c"] is not None and
                     40 <= (latest["ts"] - r["ts"]).total_seconds() / 60.0 <= 90]
            if cands:
                ref = min(cands, key=lambda r: abs((latest["ts"] - r["ts"]).total_seconds() - 3600))
                hrs = (latest["ts"] - ref["ts"]).total_seconds() / 3600.0
                trend = (c_to_f(latest["temp_c"]) - c_to_f(ref["temp_c"])) / hrs
        obs["trend_f_per_hr"] = r2(trend)
        obs["station_climate_day_today"] = today_climate.isoformat()
        obs["settlement_date"] = settle_date.isoformat()
        is_today = settle_date == today_climate
        obs["settlement_is_today"] = is_today

        day_rows = [r for r in rows if r["climate_day"] == settle_date]
        temps = [(c_to_f(r["temp_c"]), r) for r in day_rows if r["temp_c"] is not None]
        mn = min(temps, key=lambda x: x[0]) if temps else None
        mx = max(temps, key=lambda x: x[0]) if temps else None
        six = []
        for r in rows:
            m = r["metar"]
            if not r["raw"] or (m["six_hr_max_c"] is None and m["six_hr_min_c"] is None):
                continue
            w_end = r["ts"]
            w_start = w_end - timedelta(hours=6)
            # attribute the 6h window to the climate day holding its midpoint
            win_day = climate_day_of(w_start + timedelta(hours=3), tzname)
            if win_day != settle_date:
                continue
            six.append({"metar_time": r["ts"].astimezone(tz).isoformat(timespec="minutes"),
                        "groups": m.get("six_hr_groups"),
                        "max_f": r2(c_to_f(m["six_hr_max_c"])), "min_f": r2(c_to_f(m["six_hr_min_c"]))})
        if not is_today:
            tr = [c_to_f(r["temp_c"]) for r in rows if r["climate_day"] == today_climate and r["temp_c"] is not None]
            obs["today_obs_min_f"] = r2(min(tr)) if tr else None
            obs["today_obs_max_f"] = r2(max(tr)) if tr else None
            obs["note"] = "settlement date is not the station's current climate day; live threat checks not applied"
        obs["overnight"] = summarize_overnight(day_rows, tzname, settle_date, hourly_fc, now_utc, all_rows=rows)
        obs["obs_count_settlement_day"] = len(day_rows)
        obs["six_hr_groups_settlement_day"] = six
        min_c = [("obs", mn[0], mn[1]["ts"])] if mn else []
        max_c = [("obs", mx[0], mx[1]["ts"])] if mx else []
        for s in six:
            t = _parse_ts(s["metar_time"])
            if s["min_f"] is not None:
                min_c.append(("metar6h", s["min_f"], t))
            if s["max_f"] is not None:
                max_c.append(("metar6h", s["max_f"], t))
        if min_c:
            src, v, t = min(min_c, key=lambda x: x[1])
            obs["obs_min_f"] = r2(v)
            obs["obs_min_source"] = src + ("" if src == "obs" else " " + "/".join(
                g for s in six for g in (s["groups"] or []) if g.startswith("2") and s["min_f"] == r2(v)))
            obs["obs_min_time"] = t.astimezone(tz).isoformat(timespec="minutes") if t else None
        else:
            obs["obs_min_f"] = None
        if max_c:
            src, v, t = max(max_c, key=lambda x: x[1])
            obs["obs_max_f"] = r2(v)
            obs["obs_max_source"] = src + ("" if src == "obs" else " " + "/".join(
                g for s in six for g in (s["groups"] or []) if g.startswith("1") and s["max_f"] == r2(v)))
            obs["obs_max_time"] = t.astimezone(tz).isoformat(timespec="minutes") if t else None
        else:
            obs["obs_max_f"] = None
        # precipitation on settlement day
        precip_in = 0.0
        precip_evidence = []
        wx = []
        for r in day_rows:
            for k, pv in r["precip"].items():
                unit = pv["unit"]
                val = pv["value"]
                inches = val / 25.4 if "mm" in unit else (val * 39.3701 if unit.endswith(":m") or unit == "m" else val)
                if inches >= RAIN_MIN_IN:
                    precip_evidence.append(f"{k}={val}{unit}")
                precip_in = max(precip_in, inches)
            if r["metar"]["precip_in"] is not None:
                precip_in = max(precip_in, r["metar"]["precip_in"])
                if r["metar"]["precip_in"] >= RAIN_MIN_IN:
                    precip_evidence.append(f"METAR precip group {r['metar']['precip_in']}in @ {r['ts'].astimezone(tz).strftime('%H:%M')}")
            codes = list(r["metar"]["wx_codes"]) + [c for c in r["pw"] if c not in r["metar"]["wx_codes"]]
            for c in codes:
                wx.append(c)
                if _WX_RE.match(c.replace("VC", "")) and not c.startswith("VC"):
                    precip_evidence.append(f"METAR wx {c} @ {r['ts'].astimezone(tz).strftime('%H:%M')}")
        obs["precip_max_in_settlement_day"] = round(precip_in, 3)
        obs["precip_observed_settlement_day"] = bool(precip_evidence)
        obs["precip_evidence"] = sorted(set(precip_evidence))[:10]
        obs["recent_obs"] = [{"ts": rr["ts"].isoformat(), "temp_f": r2(c_to_f(rr["temp_c"])),
                             "precise": rr["metar"].get("precise_temp_c") is not None}
                            for rr in rows if rr["temp_c"] is not None][-72:]
        obs["wx_codes_settlement_day"] = sorted(set(wx))
        return obs
    except Exception as e:
        obs["error"] = f"{type(e).__name__}: {e}"
        return obs


def local_std_hour(ts_utc, tzname):
    """Hour of day (0-23) in local STANDARD time (matches the climate day)."""
    loc = ts_utc.astimezone(ZoneInfo(tzname))
    return (ts_utc + loc.replace(month=1, day=15).utcoffset()).hour


def fetch_open_meteo_hourly(info, target):
    """{'YYYY-MM-DDTHH:00Z': F} multi-model mean hourly temperature_2m (UTC hours)."""
    q = urllib.parse.urlencode({
        "latitude": f"{info['lat']:.4f}", "longitude": f"{info['lon']:.4f}", "hourly": "temperature_2m",
        "temperature_unit": "fahrenheit", "timezone": "GMT", "models": OM_HOURLY_MODELS,
        "start_date": (target - timedelta(days=1)).isoformat(), "end_date": (target + timedelta(days=1)).isoformat(),
    })
    h = ss.http_get_json("https://api.open-meteo.com/v1/forecast?" + q)["hourly"]
    cols = [v for k, v in h.items() if k.startswith("temperature_2m")]
    out = {}
    for i, t in enumerate(h["time"]):
        vals = [c[i] for c in cols if i < len(c) and c[i] is not None]
        if vals:
            out[t + "Z"] = sum(vals) / len(vals)
    return out


def fetch_hourly_reference(info, target):
    """Hourly forecast reference = mean of NWS gridpoint hourly + Open-Meteo multi-model hourly."""
    series, srcs, errs = [], [], []
    for name, fn in (("nws_hourly", lambda: ss.fetch_nws_hourly_temps(info, target)),
                     ("open_meteo_multimodel", lambda: fetch_open_meteo_hourly(info, target))):
        try:
            s = fn()
            if s:
                series.append(s)
                srcs.append(name)
        except Exception as e:
            errs.append(f"{name}: {type(e).__name__}: {e}")
    keys = set().union(*series) if series else set()
    ref = {k: sum(s[k] for s in series if k in s) / sum(1 for s in series if k in s) for k in keys}
    return ref, srcs, errs


def _fc_at(hourly_fc, ts_utc):
    h0 = ts_utc.replace(minute=0, second=0, microsecond=0)
    a = hourly_fc.get(h0.strftime("%Y-%m-%dT%H:00Z"))
    b = hourly_fc.get((h0 + timedelta(hours=1)).strftime("%Y-%m-%dT%H:00Z"))
    if a is not None and b is not None:
        return a + (b - a) * (ts_utc - h0).total_seconds() / 3600.0
    return a if a is not None else b


_SKY_RE = re.compile(r"^(BKN|OVC|VV)(\d{3})$")


def parse_low_vis(raw):
    """Categories {'fog','mist','low_ceiling'} present in a METAR body (remarks ignored)."""
    cats = set()
    for t in (raw or "").partition(" RMK ")[0].split()[2:]:
        u = t.lstrip("+-")
        if u.startswith("VC"):
            continue
        if "FG" in u:
            cats.add("fog")
        elif u == "BR":
            cats.add("mist")
        m = _SKY_RE.match(t)
        if m and int(m.group(2)) * 100 <= LOWCLOUD_CEILING_FT:
            cats.add("low_ceiling")
    return cats


def _mean_obs_f(rows, a, b):
    vals = [c_to_f(r["temp_c"]) for r in rows if r.get("temp_c") is not None and a <= r["ts"] <= b]
    return (sum(vals) / len(vals)) if vals else None


def temperature_pace(rows, now_utc, lookback_h=COOL_PACE_LOOKBACK_H):
    """Observed temperature change in F per hour over the last lookback_h hours. Negative = cooling."""
    temps = [r for r in rows if r.get("temp_c") is not None and r["ts"] <= now_utc]
    if not temps:
        return None, None
    latest = temps[-1]["ts"]
    now_m = _mean_obs_f(temps, latest - timedelta(minutes=30), latest)
    target = latest - timedelta(hours=lookback_h)
    refs = [r for r in temps if abs((r["ts"] - target).total_seconds()) <= 3600]
    if now_m is None or not refs:
        return now_m, None
    ref = min(refs, key=lambda r: abs((r["ts"] - target).total_seconds()))
    ref_m = _mean_obs_f(temps, ref["ts"] - timedelta(minutes=30), ref["ts"] + timedelta(minutes=30))
    span = (latest - ref["ts"]).total_seconds() / 3600.0
    if ref_m is None or span < 1.5:
        return now_m, None
    return now_m, (now_m - ref_m) / span


def summarize_overnight(day_rows, tzname, settle_date, hourly_fc, now_utc, all_rows=None):
    """Overnight-window facts for the cold-risk checks (warm bias vs hourly forecast, low vis/ceiling)."""
    out = {"window_local_std_hours": [OVERNIGHT_START_H, OVERNIGHT_END_H]}
    win = [r for r in day_rows if OVERNIGHT_START_H <= local_std_hour(r["ts"], tzname) < OVERNIGHT_END_H]
    out["window_obs_count"] = len(win)
    if hourly_fc:
        d0, d1 = ss.climate_day_bounds_utc(settle_date, tzname)
        day_vals = [v for k, v in hourly_fc.items()
                    if d0 <= datetime.strptime(k, "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc) < d1]
        out["hourly_fc_day_min_f"] = r2(min(day_vals)) if day_vals else None
        buckets, last = {}, None
        for r in win:
            if r["temp_c"] is None:
                continue
            ts = r["ts"].astimezone(timezone.utc)
            fc = _fc_at(hourly_fc, ts)
            if fc is None:
                continue
            b = c_to_f(r["temp_c"]) - fc
            buckets.setdefault(local_std_hour(ts, tzname), []).append(b)
            last = (ts, b)
        out["bias_by_hour_f"] = {f"{h:02d}": r2(sum(v) / len(v)) for h, v in sorted(buckets.items())}
        out["warm_bias_persistent"] = False
        if last and buckets:
            hmax = max(buckets)
            means = [sum(buckets[h]) / len(buckets[h]) for h in range(hmax - WARM_BIAS_HOURS + 1, hmax + 1) if h in buckets]
            fresh = (now_utc - last[0]).total_seconds() / 60.0 <= OVERNIGHT_MAX_OBS_AGE_MIN
            out["latest_bias_f"] = r2(last[1])
            if len(means) == WARM_BIAS_HOURS:
                out["warm_bias_f"] = r2(sum(means) / len(means))
                out["warm_bias_persistent"] = bool(fresh and last[1] >= WARM_BIAS_F and all(m >= WARM_BIAS_F for m in means))
    metars = [r for r in win if r["raw"]]
    if metars:
        lm = metars[-1]
        out["low_vis_cats"] = sorted(parse_low_vis(lm["raw"]))
        out["low_vis_metar_time"] = lm["ts"].astimezone(ZoneInfo(tzname)).isoformat(timespec="minutes")
        out["low_vis_fresh"] = (now_utc - lm["ts"]).total_seconds() / 60.0 <= OVERNIGHT_MAX_OBS_AGE_MIN
    pace_rows = all_rows if all_rows is not None else day_rows
    now_m, pace = temperature_pace(pace_rows, now_utc)
    prev_m, prev_pace = temperature_pace(pace_rows, now_utc - timedelta(hours=1))
    out["local_std_hour"] = local_std_hour(now_utc, tzname)
    out["pace_now_f"] = r2(now_m)
    out["pace_f_per_hr"] = r2(pace)
    out["prev_pace_now_f"] = r2(prev_m)
    out["prev_pace_f_per_hr"] = r2(prev_pace)
    return out


def evaluate_overnight_cold_risk(rec, obs):
    """Threat reasons for a low-temp hold that needs the day's minimum to fall to the line.
    Never fires once the observed minimum has already reached the winning side."""
    kind, side, st = rec.get("kind"), rec.get("held_side"), rec.get("strike_type")
    if not wf.low_needs_cold(kind, st, side):
        return []
    win_level = rec.get("floor_strike") if st == "greater" else (None if rec.get("cap_strike") is None else rec["cap_strike"] - 1)
    on = obs.setdefault("overnight", {})
    on["win_level_f"] = win_level
    ext = obs.get("obs_min_f")
    if win_level is None or ext is None:
        on["status"] = "no_obs_min"
        return []
    if int(math.floor(ext + 0.5)) <= win_level:
        on["status"] = "winning_side_reached"
        return []
    on["status"] = "losing_side"
    cur, age = obs.get("latest_temp_f"), obs.get("latest_obs_age_min")
    if cur is None or age is None or age > OVERNIGHT_MAX_OBS_AGE_MIN:
        on["status"] = "stale_obs"
        return []
    reasons = []
    bias = on.get("warm_bias_f")
    if on.get("warm_bias_persistent") and bias is not None:
        base = rec.get("consensus_forecast_f")
        if base is None:
            base = on.get("hourly_fc_day_min_f")
        proj = None if base is None else base + bias
        on["projected_min_f"] = r2(proj)
        # only if carrying the warm bias forward would flip the settlement (rounded min above the line)
        if proj is None or proj >= win_level + 0.5:
            reasons.append(f"live_obs_warm_vs_forecast (overnight obs running +{int(bias)}F above hourly forecast; "
                           f"observed min {ext:.0f}F still above winning line {win_level:g}F)")
    cats = on.get("low_vis_cats") or []
    if cats and on.get("low_vis_fresh") and (cur - win_level) <= LOWCLOUD_MAX_ABOVE_F:
        reasons.append("live_obs_low_cloud_fog_warning (" + "/".join(cats) + " in latest METAR during overnight cooling; "
                       f"station still above winning line {win_level:g}F) [warning]")
    pace_reason = slow_cooling_reason(on, cur, win_level)
    if pace_reason:
        reasons.append(pace_reason)
    return reasons


def _projected_low(now_f, pace, hour, target_h=COOL_PACE_TARGET_H):
    if now_f is None or pace is None or hour is None:
        return None
    left = max(0.0, target_h - hour)
    return now_f + min(pace, 0.0) * left


def high_needs_warm(kind, strike_type, side):
    """High-temp market whose held side wins only if the day's maximum is high."""
    return kind == "high" and ((strike_type == "greater" and side == "YES") or (strike_type == "less" and side == "NO"))


def slow_warming_reason(rec, obs):
    """Warn when the observed warming pace would leave the day's high on the losing side."""
    if not high_needs_warm(rec.get("kind"), rec.get("strike_type"), rec.get("held_side")):
        return None
    on = obs.setdefault("overnight", {})
    hour = on.get("local_std_hour")
    if hour is None or not (WARM_PACE_START_H <= hour < WARM_PACE_END_H):
        return None
    st = rec.get("strike_type")
    win_level = (rec.get("floor_strike") + 1) if st == "greater" and rec.get("floor_strike") is not None else rec.get("cap_strike")
    ext = obs.get("obs_max_f")
    cur, age = obs.get("latest_temp_f"), obs.get("latest_obs_age_min")
    if win_level is None or ext is None or cur is None or age is None or age > OVERNIGHT_MAX_OBS_AGE_MIN:
        return None
    if int(math.floor(ext + 0.5)) >= win_level:
        return None
    now_f = on.get("pace_now_f")
    pace = on.get("pace_f_per_hr")
    if now_f is None or pace is None:
        return None
    left = max(0.0, WARM_PACE_TARGET_H - hour)
    proj = now_f + max(pace, 0.0) * left
    prev_now, prev_pace = on.get("prev_pace_now_f"), on.get("prev_pace_f_per_hr")
    if prev_now is None or prev_pace is None:
        return None
    prev_left = max(0.0, WARM_PACE_TARGET_H - (hour - 1))
    prev_proj = prev_now + max(prev_pace, 0.0) * prev_left
    on["pace_projected_max_f"] = r2(proj)
    if proj < win_level - 0.5 and prev_proj < win_level - 0.5:
        return (f"live_obs_slow_warming (temperature pace {pace:+.1f}F/hr projects a high of {proj:.0f}F, "
                f"still short of winning line {win_level:g}F) [warning]")
    return None


def slow_cooling_reason(on, cur, win_level):
    """Warn when the observed cooling pace would leave the day's low on the losing side."""
    hour = on.get("local_std_hour")
    if hour is None or not (COOL_PACE_START_H <= hour < COOL_PACE_END_H):
        return None
    now_f = on.get("pace_now_f")
    pace = on.get("pace_f_per_hr")
    proj = _projected_low(now_f if now_f is not None else cur, pace, hour)
    prev_hour = None if hour is None else hour - 1
    prev_proj = _projected_low(on.get("prev_pace_now_f"), on.get("prev_pace_f_per_hr"), prev_hour if prev_hour is not None and prev_hour >= 0 else None)
    on["pace_projected_min_f"] = r2(proj)
    on["prev_pace_projected_min_f"] = r2(prev_proj)
    if proj is None or prev_proj is None:
        return None
    # both the latest projection and the one an hour earlier must miss the winning low
    if proj >= win_level + 0.5 and prev_proj >= win_level + 0.5:
        return (f"live_obs_slow_cooling (temperature pace {pace:+.1f}F/hr projects a low of {proj:.0f}F, "
                f"still above winning line {win_level:g}F) [warning]")
    return None


EARLY_EXIT_OBS_NEAR_F = 1.0   # live obs within 1.0F of the adverse strike (Kable 2026-12-27)


def forecast_consensus_adverse(rec):
    """True when the forecast consensus for the held side is adverse, using the guard's own
    existing threat thresholds: avg consensus margin <= 1.0F, GFS MOS or NWS margin <= 0
    (crossed the strike), or adverse drift >= 2.0F vs the previous check with avg margin <= 2.0F.
    A healthy consensus (e.g. avg margin 4-5F) is never adverse."""
    if rec.get("kind") not in ("high", "low"):
        return False
    avg = rec.get("avg_margin_f")
    if avg is not None and avg <= CONSENSUS_THREAT_MARGIN + 1e-9:
        return True
    margins = rec.get("margins_f") or {}
    for k in ("gfs_mos", "nws"):
        m = margins.get(k)
        if m is not None and m <= 0:
            return True
    drift = rec.get("adverse_move_vs_previous_f")
    if drift is not None and avg is not None and drift >= DRIFT_ADVERSE_F - 1e-9 and avg <= DRIFT_MARGIN_MAX + 1e-9:
        return True
    return False


def early_warning_exit_reason(rec):
    """Early-warning exit signal: live obs within <= 1.0F of the adverse strike AND the forecast
    consensus is adverse. Returns a reason string (exit-class, like live_obs_crossed_strike) or None.
    Temperature positions on the settlement day only; never fires once already crossed."""
    if rec.get("kind") not in ("high", "low"):
        return None
    obs = rec.get("live_obs") or {}
    if obs.get("error") or not obs.get("settlement_is_today"):
        return None
    if any("live_obs_crossed_strike" in str(x) for x in (obs.get("live_threat_reasons") or [])):
        return None
    m = obs.get("live_obs_margin_f")
    if m is None or m > EARLY_EXIT_OBS_NEAR_F + 1e-9 or m <= 0:
        return None
    if not forecast_consensus_adverse(rec):
        return None
    return (f"early_exit_live_obs_near_and_forecast_adverse (live obs margin {m:.2f}F <= "
            f"{EARLY_EXIT_OBS_NEAR_F:.1f}F and forecast consensus adverse, avg margin {rec.get('avg_margin_f')}F)")


OBS_TREND_EXIT_NEAR_F = 1.5     # obs-only early exit: live obs within 1.5F of the adverse strike (Kable 2026-12-28)
OBS_TREND_REF_MIN_MIN = 30      # trend reference: obs 30-60 min before the latest
OBS_TREND_REF_MAX_MIN = 60
OBS_TREND_MIN_MOVE_F = 0.05     # minimum move toward the strike to count as trending
OBS_TREND_PRECISE_MATCH_F = 0.9  # coarse whole-degC 5-min obs within 0.9F of a nearby precise METAR = same reading
OBS_TREND_PRECISE_WINDOW_MIN = 15


def _obs_trend_series(obs):
    """Recent obs [{'ts','temp_f','src'}], preferring precise METAR temps (T-group) over coarse
    whole-degree-C 5-minute obs: a coarse obs within 15 min of a precise METAR and within 0.9F of
    it is replaced by that METAR's precise value."""
    rows = []
    for r in obs.get("recent_obs") or []:
        ts = _parse_ts(r.get("ts"))
        if ts is None or r.get("temp_f") is None:
            continue
        rows.append({"ts": ts, "temp_f": float(r["temp_f"]), "precise": bool(r.get("precise"))})
    rows.sort(key=lambda x: x["ts"])
    precise = [r for r in rows if r["precise"]]
    out = []
    for r in rows:
        tf, src = r["temp_f"], ("precise_metar" if r["precise"] else "coarse")
        if not r["precise"] and precise:
            near = [p for p in precise
                    if abs((p["ts"] - r["ts"]).total_seconds()) <= OBS_TREND_PRECISE_WINDOW_MIN * 60]
            if near:
                p = min(near, key=lambda p: abs((p["ts"] - r["ts"]).total_seconds()))
                if abs(p["temp_f"] - tf) <= OBS_TREND_PRECISE_MATCH_F + 1e-9:
                    tf, src = p["temp_f"], "precise_metar"
        out.append({"ts": r["ts"], "temp_f": tf, "src": src})
    return out


def obs_near_trending_exit_reason(rec):
    """Obs-only early exit (Kable 2026-12-28): held KXHIGH*/KXLOWT* temperature position on its
    settlement day, live station obs within <= 1.5F of the adverse strike (same adverse level as
    crossed-strike) AND still trending toward that strike. Forecast consensus NOT required.
    Returns an exit-class reason string (same handling as early_exit_live_obs_near_and_forecast_adverse)
    or None. Never fires once the strike is already crossed."""
    tk = str(rec.get("ticker") or "")
    if not (tk.startswith("KXHIGH") or tk.startswith("KXLOWT")):
        return None
    if rec.get("kind") not in ("high", "low"):
        return None
    obs = rec.get("live_obs") or {}
    if obs.get("error") or not obs.get("settlement_is_today"):
        return None
    live_reasons = obs.get("live_threat_reasons") or []
    if any("live_obs_crossed_strike" in str(x) for x in live_reasons):
        return None
    lvl = adverse_cross_level(rec.get("kind"), rec.get("strike_type"), rec.get("floor_strike"),
                              rec.get("cap_strike"), rec.get("held_side"))
    if lvl is None:
        return None
    level, direction = lvl
    series = _obs_trend_series(obs)
    if len(series) < 2:
        return None
    latest = series[-1]
    cur = latest["temp_f"]
    m = (cur - level) if direction == "down" else (level - cur)
    obs["obs_trend_exit_check"] = {"latest_f": r2(cur), "latest_src": latest["src"],
                                  "adverse_level_f": level, "margin_f": r2(m)}
    if m <= 0 or m > OBS_TREND_EXIT_NEAR_F + 1e-9:
        return None
    refs = [r for r in series[:-1]
            if OBS_TREND_REF_MIN_MIN <= (latest["ts"] - r["ts"]).total_seconds() / 60.0 <= OBS_TREND_REF_MAX_MIN]
    trending, detail = False, []
    if refs:
        ref = min(refs, key=lambda r: abs((latest["ts"] - r["ts"]).total_seconds() / 60.0 - 45))
        delta = cur - ref["temp_f"]
        toward = delta if direction == "up" else -delta
        detail.append(f"{delta:+.2f}F vs {ref['temp_f']:.2f}F {(latest['ts'] - ref['ts']).total_seconds() / 60.0:.0f}min earlier")
        if toward >= OBS_TREND_MIN_MOVE_F:
            trending = True
    last3 = series[-3:]
    if len(last3) == 3:
        delta3 = last3[-1]["temp_f"] - last3[0]["temp_f"]
        toward3 = delta3 if direction == "up" else -delta3
        detail.append(f"last3 {delta3:+.2f}F")
        if toward3 >= OBS_TREND_MIN_MOVE_F:
            trending = True
    obs["obs_trend_exit_check"]["trend"] = "; ".join(detail) or "no trend reference"
    if not trending:
        return None
    return (f"early_exit_live_obs_near_trending_adverse (live obs {cur:.2f}F [{latest['src']}] margin {m:.2f}F <= "
            f"{OBS_TREND_EXIT_NEAR_F:.1f}F of adverse level {level:g}F and trending toward it: "
            + "; ".join(detail) + ")")


def adverse_cross_level(kind, strike_type, floor_s, cap_s, side):
    """Temperature (F) at which the extreme locks a LOSS for held side, plus direction.
    Returns (level, direction) where direction 'down' = extreme falling through level loses,
    'up' = extreme rising through level loses. None if a loss cannot be locked intraday."""
    if kind == "low":
        if strike_type == "less" and cap_s is not None:      # YES: min <= C-1 ; NO: min >= C
            return (cap_s - 1, "down") if side == "NO" else None
        if strike_type == "greater" and floor_s is not None:  # YES: min >= F+1 ; NO: min <= F
            return (floor_s, "down") if side == "YES" else None
    if kind == "high":
        if strike_type == "greater" and floor_s is not None:  # YES: max >= F+1 ; NO: max <= F
            return (floor_s + 1, "up") if side == "NO" else None
        if strike_type == "less" and cap_s is not None:      # YES: max <= C-1 ; NO: max >= C
            return (cap_s, "up") if side == "YES" else None
    return None


def evaluate_live_obs(rec, obs):
    """Return list of live-obs threat reasons (only for settlement_date == station climate today)."""
    reasons = []
    if obs.get("error") or not obs.get("settlement_is_today"):
        obs["live_flag"] = "obs_unavailable" if obs.get("error") else "not_settlement_day"
        return reasons
    kind, side = rec.get("kind"), rec.get("held_side")
    if kind == "rain":
        if side == "NO" and obs.get("precip_observed_settlement_day"):
            reasons.append("live_obs_crossed_strike (precip observed on settlement day: "
                           + ", ".join(obs.get("precip_evidence") or []) + ")")
        obs["live_obs_margin_f"] = None
    else:
        lvl = adverse_cross_level(kind, rec.get("strike_type"), rec.get("floor_strike"),
                                  rec.get("cap_strike"), side)
        if lvl is None:
            # held side can only lose if the extreme never reaches its winning zone; report an
            # informational margin (extreme so far vs strike) but never raise a live threat here
            obs["live_flag"] = "no_intraday_lock_risk_for_held_side"
            ext = obs.get("obs_min_f") if kind == "low" else obs.get("obs_max_f")
            obs["live_obs_margin_f"] = r2(temp_margin(rec.get("strike_type"), rec.get("floor_strike"),
                                                     rec.get("cap_strike"), side, ext))
            obs["live_obs_margin_note"] = "informational: observed extreme so far vs strike for held side"
            reasons.extend(evaluate_overnight_cold_risk(rec, obs))
            hr = slow_warming_reason(rec, obs)
            if hr:
                reasons.append(hr)
            if reasons:
                obs["live_flag"] = "overnight_warm_or_fog_warning"
            return reasons
        level, direction = lvl
        obs["adverse_cross_level_f"] = level
        ext = obs.get("obs_min_f") if kind == "low" else obs.get("obs_max_f")
        cur = obs.get("latest_temp_f")
        trend = obs.get("trend_f_per_hr")

        # margin: positive = still safe for held side; <= 0 means the adverse level is reached
        def mg(v):
            if v is None:
                return None
            return (v - level) if direction == "down" else (level - v)
        ext_m, cur_m = mg(ext), mg(cur)
        obs["live_obs_margin_f"] = r2(min([m for m in (ext_m, cur_m) if m is not None], default=None)) \
            if (ext_m is not None or cur_m is not None) else None
        obs["extreme_margin_f"] = r2(ext_m)
        obs["current_margin_f"] = r2(cur_m)
        ext_name = "obs_min_f" if kind == "low" else "obs_max_f"
        # NWS CLI settles on whole-degree F: compare the extreme rounded to an integer
        ext_i = None if ext is None else int(math.floor(ext + 0.5))
        obs["extreme_rounded_f"] = ext_i
        crossed_ext = ext_i is not None and ((ext_i <= level) if direction == "down" else (ext_i >= level))
        crossed_cur = cur is not None and ((cur <= level) if direction == "down" else (cur >= level))
        if crossed_ext:
            reasons.append(f"live_obs_crossed_strike ({ext_name} {ext:.1f}F rounds to {ext_i}F vs adverse level {level:g}F"
                           + (f", source {obs.get('obs_min_source' if kind == 'low' else 'obs_max_source')}" ) + ")")
        elif crossed_cur:
            reasons.append(f"live_obs_crossed_strike (current temp {cur:.1f}F vs adverse level {level:g}F)")
        elif cur_m is not None:
            toward = None
            if trend is not None:
                toward = -trend if direction == "down" else trend
            if cur_m <= LIVE_NEAR_F:
                reasons.append(f"live_obs_near_strike (current temp {cur:.1f}F is {cur_m:.1f}F from adverse level {level:g}F)")
            elif cur_m <= LIVE_TREND_NEAR_F and toward is not None and toward >= LIVE_TREND_MIN_FPH:
                reasons.append(f"live_obs_near_strike (current temp {cur:.1f}F is {cur_m:.1f}F from adverse level "
                               f"{level:g}F, moving toward it {toward:.1f}F/hr)")
    obs["live_flag"] = ("crossed" if any("crossed" in r for r in reasons) else "near") if reasons else "ok"
    return reasons


def compact_threat(rec):
    """Webhook-only trim (2026-12-22): essential threat fields."""
    strike = rec.get("strike_label")
    if not strike:
        strike = rec.get("floor_strike") if rec.get("floor_strike") is not None else rec.get("cap_strike")
    fc = rec.get("consensus_forecast_f")
    if fc is None and rec.get("p_our_side"):
        fc = {k: v for k, v in rec["p_our_side"].items() if v is not None}
    return {
        "ticker": rec.get("ticker"),
        "side": rec.get("held_side"),
        "strike": strike,
        "forecast": fc,
        "cushion_f": rec.get("avg_margin_f"),
        "reason": "; ".join(str(x) for x in (rec.get("threat_reasons") or [])),
        "front": rec.get("front") if any("front" in str(x) for x in (rec.get("threat_reasons") or [])) else None,
    }


EXIT_RETRY_SECONDS = 30 * 60
LIVE_EXIT_CONDITIONS = {
    "live_obs_crossed_strike",
    "early_exit_live_obs_near_and_forecast_adverse",
    "early_exit_live_obs_near_trending_adverse",
}


def alert_conditions(rec):
    """Normalized escalation conditions only; ignore reason text, forecasts and timestamps."""
    names = {str(x).strip().split(" ", 1)[0].lower() for x in (rec.get("threat_reasons") or [])}
    out = names & LIVE_EXIT_CONDITIONS
    if rec.get("kind") == "rain" and rec.get("rain_consensus_adverse"):
        out.add("rain_nws_and_model_consensus_adverse")
    return out


def valid_alert(entry):
    if not isinstance(entry, dict):
        return False
    ts = entry.get("ts")
    conds = entry.get("conditions")
    return (isinstance(ts, (int, float)) and not isinstance(ts, bool) and math.isfinite(ts)
            and isinstance(conds, list) and all(isinstance(c, str) for c in conds)
            and isinstance(entry.get("confirmed_loss"), bool)
            and isinstance(entry.get("waiting_for_bid"), bool))


def load_alert_state():
    try:
        with open(ALERTS_PATH) as f:
            state = json.load(f)
        if not isinstance(state, dict):
            raise ValueError("alert state is not an object")
    except FileNotFoundError:
        log("alert state missing; current threats will be sent")
        return {}
    except Exception as e:
        log(f"alert state unreadable ({type(e).__name__}); current threats will be sent")
        return {}
    return state


def migrate_legacy_alert(entry, side, previous):
    """Keep previously delivered alerts from the old ticker-only format."""
    if not isinstance(entry, dict) or not isinstance(entry.get("reasons"), list):
        return None
    if not isinstance(previous, dict) or previous.get("held_side") != side:
        return None
    names = {str(x).strip().split(" ", 1)[0].lower() for x in entry["reasons"]}
    migrated = {
        "kind": previous.get("kind"),
        "threat_reasons": entry["reasons"],
        "rain_consensus_adverse": {"nws_pop_losing_side", "model_consensus_losing_side"} <= names,
    }
    conds = alert_conditions(migrated)
    confirmed = "live_obs_crossed_strike" in conds
    quotes = previous.get("quotes")
    bid = quotes.get("held_side_bid") if isinstance(quotes, dict) else None
    out = {"ts": entry.get("ts"), "conditions": sorted(conds), "confirmed_loss": confirmed,
           "waiting_for_bid": bool(confirmed and not (isinstance(bid, (int, float)) and bid > 0))}
    return out if valid_alert(out) else None


def send_webhook(payload):
    status, _ok = ss.send_signed_webhook(payload)
    return status


def run_check(no_webhook=False):
    ss.ensure_state_dir()
    t0 = time.time()
    watched = watched_tickers()  # re-read every cycle
    stations = ss.load_station_cache()
    baselines = load_json(BASELINE_PATH, {})
    results = {}
    for tk, side in watched.items():
        try:
            results[tk] = check_ticker(tk, side, stations, baselines)
        except Exception as e:
            results[tk] = {"ticker": tk, "held_side": side, "status": "error", "error": f"{type(e).__name__}: {e}"}
    # drop baselines for tickers no longer watched
    for tk in list(baselines):
        if tk not in watched:
            baselines.pop(tk, None)
    save_json(BASELINE_PATH, baselines)
    try:
        cache_path = ss.STATION_CACHE
        tmp = f"{cache_path}.{os.getpid()}.tmp"  # PID-scoped so scout_scanner can't race us
        with open(tmp, "w") as fh:
            json.dump(stations, fh, indent=1)
        os.replace(tmp, cache_path)
    except Exception:
        pass

    nowts = time.time()
    stored = load_alert_state()
    alerts = {}
    legacy = [tk for tk in stored if "|" not in str(tk)]
    previous_summary = load_json(STATE_PATH, {}) if legacy else {}
    previous_tickers = previous_summary.get("tickers", {}) if isinstance(previous_summary, dict) else {}
    if not isinstance(previous_tickers, dict):
        previous_tickers = {}
    for key, entry in stored.items():
        tk, sep, side = str(key).rpartition("|")
        if not sep:
            tk, side = side, ""
        if not sep:
            side = watched.get(tk)
            entry = migrate_legacy_alert(entry, side, previous_tickers.get(tk))
            key = f"{tk}|{side}"
            if entry is None:
                continue
        rec = results.get(tk) or {}
        if rec.get("status") == "skipped_closed":
            continue
        if tk not in watched:
            if not _portfolio_read_ok and valid_alert(entry):
                alerts.setdefault(key, entry)
            continue
        if watched.get(tk) != side:
            continue
        if valid_alert(entry) and entry["ts"] <= nowts + 60:
            if sep or key not in alerts:
                alerts[key] = entry

    to_alert = []
    pending = {}
    for tk, rec in results.items():
        side = rec.get("held_side", watched.get(tk))
        key = f"{tk}|{side}"
        prev = alerts.get(key)
        conditions = alert_conditions(rec)
        confirmed = "live_obs_crossed_strike" in conditions or bool(prev and prev["confirmed_loss"])
        bid = (rec.get("quotes") or {}).get("held_side_bid")
        has_bid = isinstance(bid, (int, float)) and bid > 0
        is_threat = rec.get("status") == "threat"
        remembered_bid = (prev is not None and prev["confirmed_loss"] and prev["waiting_for_bid"]
                          and has_bid and rec.get("status") != "skipped_closed")
        if not is_threat and not remembered_bid:
            continue
        reason = None
        if prev is None:
            reason = "first_alert_or_missing_state"
        elif conditions - set(prev["conditions"]):
            reason = "new_exit_condition"
        elif confirmed and prev["waiting_for_bid"] and has_bid:
            reason = "bid_appeared"
        elif (conditions & LIVE_EXIT_CONDITIONS) and has_bid and nowts - prev["ts"] >= EXIT_RETRY_SECONDS:
            reason = "exit_retry"
        if reason:
            waiting = bool(confirmed and not has_bid)
            known = set(prev["conditions"]) if prev else set()
            pending[key] = {
                "ticker": tk, "side": side, "ts": nowts,
                "conditions": sorted(known | conditions),
                "confirmed_loss": bool(confirmed),
                "waiting_for_bid": waiting,
                "alert_trigger": reason,
            }
            to_alert.append(rec)
            log(f"alert pending: {key} trigger={reason}")
        else:
            log(f"alert suppressed: {key} no new alert condition")

    webhook = {"attempted": False, "status": None, "dry_run": bool(no_webhook)}
    if to_alert and not no_webhook:
        payload = {
            "event_type": "forecast_threat",
            "last_scan_ct": ss.last_scan_ct(),
            "threats": [compact_threat(rec) for rec in to_alert],
        }
        webhook["attempted"] = True
        st = send_webhook(payload)
        webhook["status"] = st
        if st == "skipped (GROK_WEBHOOK_SECRET unset)":
            webhook["attempted"] = False
        if isinstance(st, int) and 200 <= st < 300:
            alerts.update(pending)
    elif to_alert:
        webhook["status"] = "skipped (--no-webhook)"
    save_json(ALERTS_PATH, alerts)
    log(f"alert state saved: entries={len(alerts)}")

    summary = {
        "ts": now_iso(), "read_only": True, "watched_count": len(watched),
        "watched": watched, "tickers": results,
        "threats": [tk for tk, r in results.items() if r.get("status") == "threat"],
        "alerts_fired": [r["ticker"] for r in to_alert],
        "webhook": webhook, "elapsed_s": round(time.time() - t0, 1),
    }
    save_json(STATE_PATH, summary)
    with open(LOG_JSONL, "a") as f:
        f.write(json.dumps(summary) + "\n")
    parts = [f"{tk}:{r.get('status')}" + (f"(avg margin {r['avg_margin_f']}F)" if r.get("avg_margin_f") is not None else "")
             for tk, r in results.items()]
    log(f"check done: watched={len(watched)} {' '.join(parts)} threats={len(summary['threats'])} "
        f"webhook={webhook['status']} {summary['elapsed_s']}s")
    return summary


def main():
    ap = argparse.ArgumentParser(description="Read-only Kalshi forecast-drift guard")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--no-webhook", "--dry-run", dest="no_webhook", action="store_true",
                    help="do not send webhook alerts (state JSON is still written)")
    ap.add_argument("--interval", type=int, default=300, help="seconds between checks (default 300 = 5 min)")
    args = ap.parse_args()
    log(f"forecast_guard start (read-only) once={args.once} no_webhook={args.no_webhook} interval={args.interval}s pid={os.getpid()}")
    if args.once:
        run_check(no_webhook=args.no_webhook)
        return
    while True:
        start = time.time()
        try:
            run_check(no_webhook=args.no_webhook)
        except Exception as e:
            log(f"ERROR check failed: {type(e).__name__}: {e}")
            traceback.print_exc()
        time.sleep(max(30, args.interval - (time.time() - start)))


if __name__ == "__main__":
    main()
