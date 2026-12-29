#!/usr/bin/env python3
"""Read-only Kalshi weather Scout scanner.

Scans tomorrow-settlement US weather THRESHOLD markets (high/low temp, daily rain)
from Kalshi's PUBLIC market endpoints, blends the market mid with GFS MOS, the
Open-Meteo GFS/ECMWF ensembles and the NWS gridpoint forecast, and logs setups
whose net edge (after fees) is >= 6c and that do not fade GFS MOS.

STRICTLY READ-ONLY:
  * Only HTTP GET requests to public Kalshi endpoints (/markets, /events, /series).
  * Never imports kalshi.py, never reads KALSHI_API_KEY_ID / KALSHI_PRIVATE_KEY,
    never calls /portfolio/* or any order endpoint, never places/cancels orders.
  * The only outbound POST is the signed alert webhook, and only when a setup
    passes every filter (and --no-webhook is not set).
"""
import candidate_ranking as crank
import wpc_fronts as wf  # WPC coded surface fronts + National Forecast Chart fronts
import argparse
import concurrent.futures
import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LEGACY_BASE_DIR = "/workspace/kalshi-scan"


def resolve_base_dir():
    """Repo-relative by default; keep the historical local path as a fallback."""
    env = (os.environ.get("KALSHI_SCAN_DIR") or "").strip()
    if env:
        return os.path.abspath(env)
    if os.path.isfile(os.path.join(SCRIPT_DIR, "watch_config.json")) or os.path.isdir(os.path.join(SCRIPT_DIR, ".git")):
        return SCRIPT_DIR
    if os.path.isdir(LEGACY_BASE_DIR):
        return LEGACY_BASE_DIR
    return SCRIPT_DIR


BASE_DIR = resolve_base_dir()
STATE_DIR = os.path.join(BASE_DIR, ".state")
LOG_JSONL = os.path.join(STATE_DIR, "scout_scans.jsonl")
STATE_PATH = os.path.join(STATE_DIR, "scout_state.json")
ALERTS_PATH = os.path.join(STATE_DIR, "scout_alerts_sent.json")
STATION_CACHE = os.path.join(STATE_DIR, "scout_station_cache.json")
FORECAST_CACHE = os.path.join(STATE_DIR, "scout_forecast_cache.json")
LOCK_PATH = os.path.join(STATE_DIR, ".scout_scanner.lock")
SECRET_PATH = os.path.join(BASE_DIR, ".scanner_webhook_secret")
WEBHOOK_URL = (os.environ.get("GROK_WEBHOOK_URL") or "").strip()

KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
KALSHI_ALLOWED_PREFIXES = ("/markets", "/events", "/series")  # public, read-only

# Fast local loop (added 2026-12-21): fetch independent public endpoints concurrently
# and reuse station forecasts (ensemble / multimodel / MOS / NWS) for up to this long.
# Kalshi prices and order books are always fetched fresh on every scan.
FETCH_WORKERS = 8
FORECAST_TTL_S = 45 * 60

try:
    from rejection_log import log_rejection
except Exception:  # journal is optional; never break the scanner
    def log_rejection(*a, **k):
        return False

CT = ZoneInfo("America/Chicago")
UA = "roo-kalshi-scout-scanner/1.0 (read-only research)"

MIN_NET_EDGE = 0.06
MAX_SPREAD = 0.10
MIN_HOURS_TO_CLOSE = 2.0
MARKET_PRIOR_WEIGHT = 0.40
REALERT_SECONDS = 4 * 3600
REALERT_EDGE_IMPROVE = 0.03
TEMP_SIGMA_F = 2.5          # day-ahead error of a single guidance value
TEMP_SIGMA_ENS_FLOOR = 1.5  # floor on ensemble-derived sigma

# US series -> settlement station (ICAO). Foreign (Celsius) series are skipped.
SERIES_STATION = {
    # highs
    "KXHIGHAUS": "KAUS", "KXHIGHCHI": "KMDW", "KXHIGHDEN": "KDEN", "KXHIGHLAX": "KLAX",
    "KXHIGHMIA": "KMIA", "KXHIGHNY": "KNYC", "KXHIGHPHIL": "KPHL", "KXHIGHTATL": "KATL",
    "KXHIGHTBOS": "KBOS", "KXHIGHTDAL": "KDFW", "KXHIGHTDC": "KDCA", "KXHIGHTEWR": "KEWR",
    "KXHIGHTHOU": "KHOU", "KXHIGHTLV": "KLAS", "KXHIGHTMIN": "KMSP", "KXHIGHTNOLA": "KMSY",
    "KXHIGHTOKC": "KOKC", "KXHIGHTORL": "KMCO", "KXHIGHTPHX": "KPHX", "KXHIGHTSAN": "KSAN",
    "KXHIGHTSATX": "KSAT", "KXHIGHTSDF": "KSDF", "KXHIGHTSEA": "KSEA", "KXHIGHTSFO": "KSFO",
    "KXHIGHTTTN": "KTTN", "KXHIGHTMEM": "KMEM",
    # lows
    "KXLOWTAUS": "KAUS", "KXLOWTCHI": "KMDW", "KXLOWTDEN": "KDEN", "KXLOWTLAX": "KLAX",
    "KXLOWTMIA": "KMIA", "KXLOWTNYC": "KNYC", "KXLOWTPHIL": "KPHL", "KXLOWTATL": "KATL",
    "KXLOWTBOS": "KBOS", "KXLOWTDAL": "KDFW", "KXLOWTDC": "KDCA", "KXLOWTEWR": "KEWR",
    "KXLOWTHOU": "KHOU", "KXLOWTLV": "KLAS", "KXLOWTMIN": "KMSP", "KXLOWTNOLA": "KMSY",
    "KXLOWTOKC": "KOKC", "KXLOWTORL": "KMCO", "KXLOWTPHX": "KPHX", "KXLOWTSAN": "KSAN",
    "KXLOWTSATX": "KSAT", "KXLOWTSDF": "KSDF", "KXLOWTSEA": "KSEA", "KXLOWTSFO": "KSFO",
    "KXLOWTTTN": "KTTN", "KXLOWTMEM": "KMEM",
}
# Daily rain market city codes (KXRAIN-YYMONDD-<CITY>) -> station. Overridden by the
# CLI station named in the market rules when it maps cleanly.
RAIN_CITY_STATION = {
    "NYC": "KNYC", "CHI": "KORD", "MIA": "KMIA", "AUS": "KAUS", "DEN": "KDEN", "LAX": "KLAX",
    "PHIL": "KPHL", "SFO": "KSFO", "SEA": "KSEA", "BOS": "KBOS", "DC": "KDCA", "DAL": "KDFW",
    "HOU": "KHOU", "LV": "KLAS", "ATL": "KATL", "MIN": "KMSP", "OKC": "KOKC", "NOLA": "KMSY",
    "PHX": "KPHX", "SAN": "KSAN", "SATX": "KSAT", "SDF": "KSDF", "EWR": "KEWR", "TTN": "KTTN",
    "ORL": "KMCO", "TPA": "KTPA", "PIT": "KPIT", "CLE": "KCLE", "CMH": "KCMH", "DTW": "KDTW",
    "IND": "KIND", "MKE": "KMKE", "STL": "KSTL", "ABQ": "KABQ", "LEX": "KLEX", "PVD": "KPVD",
    "WPB": "KDJT", "CLL": "KCLL", "SGF": "KSGF",
}
CLI_TO_ICAO = {"CLIMDW": "KMDW", "CLIORD": "KORD"}

MONTHS = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}


def now_iso():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def last_scan_ct():
    """Human-readable Central time of the last completed scan (added 2026-12-21)."""
    return datetime.now(CT).strftime("%Y-%m-%d %H:%M CT")


def log(msg):
    print(f"[{now_iso()}] {msg}", flush=True)


def ensure_state_dir():
    os.makedirs(STATE_DIR, exist_ok=True)


def webhook_url():
    return (os.environ.get("GROK_WEBHOOK_URL") or "").strip()


def load_webhook_secret():
    """Prefer GROK_WEBHOOK_SECRET; fall back to a local untracked secret file."""
    env = (os.environ.get("GROK_WEBHOOK_SECRET") or "").strip()
    if env:
        return env
    for path in (SECRET_PATH, os.path.join(LEGACY_BASE_DIR, ".scanner_webhook_secret")):
        try:
            with open(path) as fh:
                secret = fh.read().strip()
            if secret:
                return secret
        except Exception:
            continue
    return None


def send_signed_webhook(payload):
    """POST a signed JSON payload. Returns (status, ok). Never raises."""
    if not webhook_url():
        log("webhook skipped: GROK_WEBHOOK_URL is unset")
        return "skipped (GROK_WEBHOOK_URL unset)", False
    secret = load_webhook_secret()
    if not secret:
        log("webhook skipped: GROK_WEBHOOK_SECRET is unset")
        return "skipped (GROK_WEBHOOK_SECRET unset)", False
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    t = str(int(time.time()))
    sig = hmac.new(secret.encode(), f"{t}.{body}".encode("utf-8"), hashlib.sha256).hexdigest()
    req = urllib.request.Request(webhook_url(), data=body.encode("utf-8"), method="POST", headers={
        "Content-Type": "application/json",
        "X-Scanner-Signature": f"t={t},v1={sig}",
        "User-Agent": UA,
    })
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, 200 <= r.status < 300
    except urllib.error.HTTPError as e:
        return e.code, False
    except Exception as e:
        return f"error: {type(e).__name__}", False


def http_get_json(url, headers=None, timeout=30, retries=2):
    if url.startswith(KALSHI):
        path = url[len(KALSHI):]
        if not path.startswith(KALSHI_ALLOWED_PREFIXES) or "/portfolio" in path:
            raise RuntimeError("blocked non-public Kalshi path")
    h = {"User-Agent": UA, "Accept": "application/json"}
    if headers:
        h.update(headers)
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=h, method="GET")
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
        except Exception as e:  # network hiccup
            last = e
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    raise last


def fnum(x):
    try:
        if x is None or x == "":
            return None
        return float(x)
    except Exception:
        return None


def norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def parse_iso(s):
    if not s:
        return None
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def ticker_date(ev_ticker):
    m = re.search(r"-(\d{2})([A-Z]{3})(\d{2})$", ev_ticker or "")
    if not m:
        return None
    try:
        return date(2000 + int(m.group(1)), MONTHS[m.group(2)], int(m.group(3)))
    except Exception:
        return None


WATCH_CONFIG = os.path.join(BASE_DIR, "watch_config.json")


def watch_config_path():
    if os.path.isfile(WATCH_CONFIG):
        return WATCH_CONFIG
    legacy = os.path.join(LEGACY_BASE_DIR, "watch_config.json")
    if os.path.isfile(legacy):
        return legacy
    return WATCH_CONFIG


def load_held_tickers():
    """Tickers currently held/watched in watch_config.json (monitored by forecast_guard/live_watcher).

    Returns an empty set if the file is missing, empty, or unreadable, so the
    scanner never crashes on a bad config.
    """
    try:
        with open(watch_config_path()) as f:
            cfg = json.load(f)
    except Exception:
        return set()
    if not isinstance(cfg, dict):
        return set()
    watches = cfg.get("watches")
    if isinstance(watches, dict):
        return {str(t) for t in watches}
    if isinstance(watches, list):
        out = set()
        for w in watches:
            if isinstance(w, str):
                out.add(w)
            elif isinstance(w, dict) and w.get("ticker"):
                out.add(str(w["ticker"]))
        return out
    return set()


# ---------------------------------------------------------------- stations
def load_station_cache():
    try:
        with open(STATION_CACHE) as f:
            return json.load(f)
    except Exception:
        return {}


def station_info(icao, cache):
    if icao in cache:
        return cache[icao]
    try:
        p = http_get_json(f"https://api.weather.gov/stations/{icao}")
        lon, lat = p["geometry"]["coordinates"][:2]
        tz = p["properties"].get("timeZone") or "America/Chicago"
        pt = http_get_json(f"https://api.weather.gov/points/{lat:.4f},{lon:.4f}")["properties"]
        cache[icao] = {"lat": lat, "lon": lon, "tz": tz, "grid": pt["forecastGridData"]}
        return cache[icao]
    except Exception as e:
        log(f"station lookup failed for {icao}: {e}")
        return None


# ---------------------------------------------------------------- forecasts
def fetch_ensemble(info, target):
    """Open-Meteo GFS (GEFS) + ECMWF ensemble daily values for the target local date."""
    q = urllib.parse.urlencode({
        "latitude": f"{info['lat']:.4f}", "longitude": f"{info['lon']:.4f}",
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "temperature_unit": "fahrenheit", "precipitation_unit": "inch",
        "timezone": info["tz"], "forecast_days": 4,
        "models": "gfs_seamless,ecmwf_ifs025",
    })
    d = http_get_json("https://ensemble-api.open-meteo.com/v1/ensemble?" + q)["daily"]
    if target not in d["time"]:
        return None
    i = d["time"].index(target)
    out = {"max": [], "min": [], "precip": []}
    for k, vals in d.items():
        if k == "time" or vals is None or vals[i] is None:
            continue
        v = vals[i]
        if k.startswith("temperature_2m_max"):
            out["max"].append(v)
        elif k.startswith("temperature_2m_min"):
            out["min"].append(v)
        elif k.startswith("precipitation_sum"):
            out["precip"].append(v)
    return out


def fetch_multimodel(info, target):
    q = urllib.parse.urlencode({
        "latitude": f"{info['lat']:.4f}", "longitude": f"{info['lon']:.4f}",
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "temperature_unit": "fahrenheit", "precipitation_unit": "inch",
        "timezone": info["tz"], "forecast_days": 4,
        "models": "gfs_seamless,ecmwf_ifs025,icon_seamless,gem_seamless,ncep_nbm_conus,ncep_hrrr_conus",
    })
    d = http_get_json("https://api.open-meteo.com/v1/forecast?" + q)["daily"]
    if target not in d["time"]:
        return None
    i = d["time"].index(target)
    out = {"max": {}, "min": {}, "precip": {}}
    for k, vals in d.items():
        if k == "time" or vals is None or vals[i] is None:
            continue
        for var, pref in (("max", "temperature_2m_max_"), ("min", "temperature_2m_min_"),
                          ("precip", "precipitation_sum_")):
            if k.startswith(pref):
                out[var][k[len(pref):]] = vals[i]
    return out


# Circuit breaker for the IEM GFS-MOS host (added 2026-12-21): when
# mesonet.agron.iastate.edu is unreachable (e.g. TLS EOF / hangs), retrying it for
# every station made a scan take 25+ min and hit the cloud job timeout. After the
# first failed MOS fetch, skip MOS for the rest of this scan; MOS is then treated
# as missing, exactly as when a single station's MOS fetch fails.
_MOS_HOST_DOWN = False


def fetch_mos(icao):
    global _MOS_HOST_DOWN
    if _MOS_HOST_DOWN:
        raise RuntimeError("IEM MOS host unreachable earlier this scan; skipped")
    try:
        d = http_get_json("https://mesonet.agron.iastate.edu/api/1/mos.json?" +
                          urllib.parse.urlencode({"station": icao, "model": "GFS"}),
                          timeout=10, retries=1)
    except Exception:
        _MOS_HOST_DOWN = True
        raise
    return d.get("data") or []


def mos_for_date(rows, target, tzname):
    """GFS MOS: n_x at 00Z = daytime max of the previous local day; n_x at 12Z =
    overnight min ending that morning. p12 = 12h PoP ending at ftime."""
    res = {"max": None, "min": None, "pop": None, "runtime": None}
    pops = []
    ZoneInfo(tzname)  # validates the tz name (raises on bad input)
    for r in rows:
        ft = r.get("ftime")
        if not ft:
            continue
        fdt = datetime.strptime(ft, "%Y-%m-%d %H:%M")
        res["runtime"] = r.get("runtime")
        if r.get("n_x") is not None:
            if fdt.hour == 0 and (fdt.date() - timedelta(days=1)) == target:
                res["max"] = float(r["n_x"])
            elif fdt.hour == 12 and fdt.date() == target:
                res["min"] = float(r["n_x"])
        if r.get("p12") is not None:
            # local-standard-time day ~ 06/07Z to next 06/07Z; use the two 12h
            # periods ending 12Z..24h later whose end falls in (D 06Z, D+1 12Z]
            end_utc = fdt.replace(tzinfo=timezone.utc)
            start = datetime(target.year, target.month, target.day, 7, tzinfo=timezone.utc)
            if start < end_utc <= start + timedelta(hours=24):
                pops.append(float(r["p12"]) / 100.0)
    if pops:
        p_none = 1.0
        for p in pops:
            p_none *= (1.0 - p)
        res["pop"] = 1.0 - p_none
    return res


def _interval(valid_time):
    start_s, dur = valid_time.split("/")
    start = datetime.fromisoformat(start_s)
    m = re.match(r"P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?)?", dur)
    delta = timedelta(days=int(m.group(1) or 0), hours=int(m.group(2) or 0), minutes=int(m.group(3) or 0))
    return start, start + delta


NWS_HOURLY_MIN_COVERAGE_H = 20.0  # need >= 20 of the 24 climate-day hours in the NWS hourly temperature grid


def climate_day_bounds_utc(target, tzname):
    """UTC bounds of the NWS climate day: local STANDARD-time midnight to midnight."""
    std_off = datetime(target.year, 1, 15, tzinfo=ZoneInfo(tzname)).utcoffset()
    start = datetime(target.year, target.month, target.day, tzinfo=timezone.utc) - std_off
    return start, start + timedelta(days=1)


def nws_hourly_in_climate_day(props, target, tzname):
    """[(start_utc, end_utc, temp_F)] pieces of the NWS gridpoint hourly temperature clipped to the climate day."""
    d0, d1 = climate_day_bounds_utc(target, tzname)
    block = props.get("temperature") or {}
    celsius = "degF" not in str(block.get("uom") or "")
    pieces = []
    for v in block.get("values") or []:
        if v.get("value") is None:
            continue
        s, e = _interval(v["validTime"])
        cs, ce = max(s, d0), min(e, d1)
        if ce > cs:
            pieces.append((cs, ce, v["value"] * 9 / 5 + 32 if celsius else v["value"]))
    return pieces


def fetch_nws_hourly_temps(info, target):
    """{'YYYY-MM-DDTHH:00Z': F} NWS gridpoint hourly temperatures inside the climate day."""
    p = http_get_json(info["grid"])["properties"]
    out = {}
    for cs, ce, val in nws_hourly_in_climate_day(p, target, info["tz"]):
        h = cs.replace(minute=0, second=0, microsecond=0)
        while h < ce:
            out[h.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:00Z")] = val
            h += timedelta(hours=1)
    return out


def fetch_nws(info, target):
    p = http_get_json(info["grid"])["properties"]
    tz = ZoneInfo(info["tz"])
    out = {"max": None, "min": None, "pop": None, "qpf_in": None}

    def local_date(dt):
        return dt.astimezone(tz).date()

    for v in p.get("maxTemperature", {}).get("values", []):
        s, _ = _interval(v["validTime"])
        if v["value"] is not None and local_date(s) == target:
            out["max"] = v["value"] * 9 / 5 + 32
    # Climate-day alignment: the day's NWS minimum comes from the hourly gridpoint temperatures that
    # fall inside local-standard-time midnight-to-midnight, NOT from the overnight minTemperature
    # product (its validTime starts the previous evening, e.g. 7 PM -> 9 AM).
    pieces = nws_hourly_in_climate_day(p, target, info["tz"])
    covered_h = sum((pe - ps).total_seconds() for ps, pe, _t in pieces) / 3600.0
    if pieces and covered_h >= NWS_HOURLY_MIN_COVERAGE_H:
        out["min"] = min(t for _s, _e, t in pieces)
        out["min_source"] = "nws_hourly_climate_day"
        out["min_hours_covered"] = round(covered_h, 1)
    else:
        # Fallback (hourly grid missing or too short): legacy overnight minTemperature period.
        for v in p.get("minTemperature", {}).get("values", []):
            s, e = _interval(v["validTime"])
            # overnight low period ends on the morning of the target date
            if v["value"] is not None and local_date(e - timedelta(minutes=1)) == target:
                out["min"] = v["value"] * 9 / 5 + 32
        out["min_source"] = ("fallback_nws_minTemperature_overnight_period (hourly temperature "
                             + (f"covered only {covered_h:.0f}h of the climate day)" if pieces else "unavailable)"))
    day_start = datetime(target.year, target.month, target.day, tzinfo=tz)
    day_end = day_start + timedelta(days=1)
    pops = []
    for v in p.get("probabilityOfPrecipitation", {}).get("values", []):
        s, e = _interval(v["validTime"])
        if v["value"] is None:
            continue
        ov = (min(e, day_end) - max(s, day_start)).total_seconds()
        if ov > 0:
            pops.append((v["value"] / 100.0, ov / 3600.0))
    if pops:
        # approximate daily PoP: duration-weighted max-ish -> use 1 - prod(1-p) damped
        pn = 1.0
        for pr, hrs in pops:
            pn *= (1.0 - pr) ** min(1.0, hrs / 6.0)
        out["pop"] = 1.0 - pn
    q = 0.0
    anyq = False
    for v in p.get("quantitativePrecipitation", {}).get("values", []):
        s, e = _interval(v["validTime"])
        if v["value"] is None:
            continue
        ov = (min(e, day_end) - max(s, day_start)).total_seconds()
        if ov > 0:
            q += v["value"] * ov / (e - s).total_seconds()
            anyq = True
    if anyq:
        out["qpf_in"] = q / 25.4
    return out


# ---------------------------------------------------------------- probability
def temp_prob_yes(strike_type, floor_s, cap_s, samples, sigma=None):
    """P(YES) for integer-degree settlement. samples: list of forecast temps (F).

    Each guidance value carries day-ahead error sigma (default 2.5F). Ensemble
    spread is NOT used as sigma: it only reflects initial-condition spread and
    understates total error, which produced overconfident tail probabilities."""
    if not samples:
        return None
    if sigma is None:
        sigma = TEMP_SIGMA_F
    ps = []
    for x in samples:
        if strike_type == "greater":  # YES if T > floor  (integer T >= floor+1)
            b = math.floor(floor_s) + 0.5
            ps.append(1.0 - norm_cdf((b - x) / sigma))
        elif strike_type == "less":   # YES if T < cap    (integer T <= cap-1)
            b = math.ceil(cap_s) - 0.5
            ps.append(norm_cdf((b - x) / sigma))
        else:
            return None
    return sum(ps) / len(ps)


def rain_prob_yes_from_members(members):
    if not members:
        return None
    wet = sum(1 for x in members if x >= 0.01)
    # Laplace smoothing so 0/all members doesn't give 0/1
    return (wet + 1.0) / (len(members) + 2.0)


def hrrr_rain_prob_yes(precip_in):
    """P(measurable rain) from one HRRR daily precipitation forecast in inches."""
    if precip_in is None:
        return None
    if precip_in >= 0.10:
        return 0.80
    if precip_in >= 0.01:
        return 0.65
    return 0.25


def strike_boundary(strike_type, floor_s, cap_s):
    """Continuity-corrected boundary: YES if temp is above it ('greater') / below it ('less')."""
    if strike_type == "greater":
        return math.floor(floor_s) + 0.5
    if strike_type == "less":
        return math.ceil(cap_s) - 0.5
    return None


HIGH_PROB = 0.65
HIGH_CLEARANCE_F = 2.0
HIGH_MAX_SPREAD_F = 2.5
RAIN_COINFLIP_BAND = 0.05   # rain probs within 45-55% are treated as borderline coin-flips
# Loss-review hard rules (2026-12-19):
#  1) T-threshold weather strikes only; ALL bracket entries (-B / between strikes) are banned
#     (narrow_bracket_b_strike), Roo 2026-12-20 8:02 PM CT.
#  2) NO entries must be strictly below 70c (no_entry_ge_70c).
#  3) KXLOWT* overnight radiative-cooling risk: setups with consensus cushion < 2F
#     (or cushion unavailable) are rejected (lowt_cushion_lt_2f), Roo 2026-12-20 11:50 AM CT.
#  4) Forecast cushion hard floor 2F on ALL temperature markets (KXLOWT AND KXHIGH), BOTH
#     YES and NO sides: cushion < 2.0F or missing/unavailable is rejected
#     (weather_cushion_lt_2f). 2-4F is the preferred sweet spot (flagged + ranked first);
#     > 4F stays allowed. Roo 2026-12-20 8:02 PM CT.
NO_ENTRY_MAX_PRICE = 0.70          # NO entry price must be < 0.70
LOWT_MAX_ENTRY_PRICE = 0.50        # KXLOWT entry price must be strictly < 0.50 (max 49c), YES and NO (Kable 2026-12-28 strong-only; was 0.55)
LOWT_MIN_CUSHION_F = 5.0           # KXLOWT: min consensus margin (F) required vs strike (raised 3.5F -> 5.0F, Kable 2026-12-28 strong-only) (aligned with local approved 2F threshold, Roo 2026-12-19 11:19 PM CT)
RADIATIVE_COOLING_NOTE = ("Overnight radiative cooling risk: clear-sky airport stations can briefly "
                         "dip 3-5F below every model before dawn (see KXLOWTAUS-26DEC19-T29). "
                         f"Require >= {LOWT_MIN_CUSHION_F:.0f}F consensus cushion on KXLOWT setups.")
WEATHER_MIN_CUSHION_F = 2.0        # hard floor on KXLOWT + KXHIGH, YES and NO (missing cushion = reject)
WEATHER_SWEET_SPOT_MIN_F = 2.0     # preferred sweet spot 2-4F (inclusive); > 4F allowed, not preferred
WEATHER_SWEET_SPOT_MAX_F = 4.0
WEATHER_ACTIVE_RULES = {
    "cushion_hard_floor_f": WEATHER_MIN_CUSHION_F,
    "cushion_floor_scope": "KXLOWT and KXHIGH temperature markets, YES and NO sides; missing cushion rejected",
    "brackets": "banned entirely (-B / between strikes); T-threshold weather markets only",
    "preferred_sweet_spot_f": [WEATHER_SWEET_SPOT_MIN_F, WEATHER_SWEET_SPOT_MAX_F],
    "above_sweet_spot": "> 4F allowed (preferred sweet spot is ranking/flag only, not a restriction)",
}


def weather_cushion_guard(ticker, kind, consensus):
    """Hard 2F forecast-cushion floor for temperature markets (KXLOWT and KXHIGH), both sides.
    Rejects cushion < 2.0F or missing/unavailable. Flags the 2-4F preferred sweet spot;
    cushion > 4F is allowed but not flagged preferred. Rain markets are not covered."""
    tk = ticker or ""
    is_temp = kind in ("high", "low") or tk.startswith("KXLOWT") or tk.startswith("KXHIGH")
    if not is_temp:
        return {"weather_cushion_guard_applies": False, "weather_cushion_floor_reject": False,
                "weather_cushion_sweet_spot": False}
    margin = (consensus or {}).get("min_margin_f")
    try:
        margin = None if margin is None else float(margin)
    except (TypeError, ValueError):
        margin = None
    if margin is not None and margin != margin:  # NaN
        margin = None
    reject = margin is None or margin < WEATHER_MIN_CUSHION_F
    sweet = (not reject) and WEATHER_SWEET_SPOT_MIN_F <= margin <= WEATHER_SWEET_SPOT_MAX_F
    out = {"weather_cushion_guard_applies": True, "weather_cushion_f": margin,
           "weather_cushion_min_f": WEATHER_MIN_CUSHION_F,
           "weather_cushion_floor_reject": bool(reject),
           "weather_cushion_sweet_spot": bool(sweet),
           "weather_cushion_band": ("missing" if margin is None else "<2F" if reject else
                                    "2-4F_preferred" if sweet else ">4F_allowed")}
    return out


SIZE_HINTS = {"high": "up to 0.25x Kelly (high conviction)",
              "normal": "0.10x-0.15x Kelly (standard)"}


def is_bracket_strike(ticker, strike_type=None):
    """True for narrow -B bracket strikes (e.g. KXHIGHAUS-26DEC18-B68.5).
    Only the final ticker segment is inspected so rain city codes like KXRAIN-...-BOS
    are not mistaken for brackets."""
    seg = (ticker or "").split("-")[-1]
    return bool(re.match(r"^B\d", seg)) or strike_type == "between"


def radiative_cooling_check(ticker, kind, consensus):
    """Overnight radiative-cooling risk flag for KXLOWT* (low-temperature) markets.
    Returns a dict (always present) with radiative_cooling_risk True/False. For KXLOWT,
    uses consensus min_margin_f and flags low_cushion when it is < LOWT_MIN_CUSHION_F."""
    is_low = (ticker or "").startswith("KXLOWT") or kind == "low"
    out = {"radiative_cooling_risk": bool(is_low)}
    if not is_low:
        return out
    margin = (consensus or {}).get("min_margin_f")
    try:
        margin = None if margin is None else float(margin)
    except (TypeError, ValueError):
        margin = None
    low_cushion = margin is None or margin < LOWT_MIN_CUSHION_F
    out.update({
        "radiative_cooling_note": RADIATIVE_COOLING_NOTE,
        "radiative_cooling_min_cushion_f": LOWT_MIN_CUSHION_F,
        "radiative_cooling_cushion_f": margin,
        "radiative_cooling_low_cushion": bool(low_cushion),
    })
    if low_cushion:
        out["radiative_cooling_warning"] = (
            f"LOW CUSHION: consensus margin {margin if margin is not None else 'n/a'}F "
            f"< {LOWT_MIN_CUSHION_F:.0f}F required for overnight KXLOWT risk")
    return out


def front_caution_for(c, f, kind, side):
    """Soft WPC cold/warm-front caution for temperature markets. Adds fields only; never rejects."""
    if kind not in ("high", "low"):
        return {}
    try:
        info = (f or {}).get("info") or {}
        if info.get("lat") is None or info.get("tz") is None:
            return {}
        p = wf.front_passage(info["lat"], info["lon"], info["tz"], date.fromisoformat(c["date"]))
        out = {}
        if p.get("available") and p.get("events"):
            out["front_events"] = [f"{e['type']} {e['est_local']} ({e['nearest_km']}km)" for e in p["events"]]
        out.update(wf.temp_front_caution(kind, c["strike_type"], side, p))
        return out
    except Exception:
        return {}


def consensus_check(kind, side, strike_type, floor_s, cap_s, points, probs):
    """Strict model-consensus + conviction tiering.

    points: {source: forecast temp F} (temperature markets)
    probs:  {source: P(YES)}
    Returns dict(ok, reason, conviction, detail...)."""
    out = {"sources_checked": {}, "disagreeing": [], "conviction": None}
    yes = side == "YES"
    if kind in ("high", "low"):
        b = strike_boundary(strike_type, floor_s, cap_s)
        vals = {k: v for k, v in points.items() if v is not None}
        if len(vals) < 2:
            out.update(ok=False, reason="insufficient_sources")
            return out
        margins, side_probs, clear_ok = [], [], True
        for k, v in vals.items():
            # winning side of strike by point forecast (rounded settlement)
            src_yes = (v > b) if strike_type == "greater" else (v < b)
            margin = (v - b) if yes else (b - v)
            if strike_type == "less":
                margin = -margin
            p_yes = probs.get(k)
            p_side = None if p_yes is None else (p_yes if yes else 1 - p_yes)
            agrees = (src_yes == yes) and (p_side is None or p_side > 0.5)
            out["sources_checked"][k] = {"value": round(v, 1), "margin_f": round(margin, 1),
                                         "p_side": None if p_side is None else round(p_side, 3),
                                         "agrees": agrees}
            if not agrees:
                out["disagreeing"].append(k)
            margins.append(margin)
            side_probs.append(p_side)
            if not ((p_side is not None and p_side >= HIGH_PROB) or margin >= HIGH_CLEARANCE_F):
                clear_ok = False
        spread = max(vals.values()) - min(vals.values())
        out["model_spread_f"] = round(spread, 2)
        out["min_margin_f"] = round(min(margins), 2)
        if out["disagreeing"]:
            out.update(ok=False, reason="split_models")
            return out
        high = len(vals) >= 2 and clear_ok and spread <= HIGH_MAX_SPREAD_F
        out.update(ok=True, reason=None, conviction="high" if high else "normal")
        return out
    # rain
    ps = {k: v for k, v in probs.items() if v is not None}
    if "nws" not in ps or not ({"ensemble", "multimodel", "gfs_mos"} & set(ps)):
        out.update(ok=False, reason="insufficient_sources")
        return out
    min_conf = 1.0
    for k, p in ps.items():
        p_side = p if yes else 1 - p
        borderline = abs(p - 0.5) < RAIN_COINFLIP_BAND
        agrees = p_side > 0.5 and not borderline
        out["sources_checked"][k] = {"p_yes": round(p, 3), "p_side": round(p_side, 3),
                                     "borderline": borderline, "agrees": agrees}
        if not agrees:
            out["disagreeing"].append(k)
        min_conf = min(min_conf, p_side)
    if out["disagreeing"]:
        out.update(ok=False, reason="split_models")
        return out
    high = len(ps) >= 2 and min_conf >= HIGH_PROB
    out.update(ok=True, reason=None, conviction="high" if high else "normal")
    return out


# ---------------------------------------------------------------- kalshi
def kalshi_markets(series):
    out, cursor = [], None
    for _ in range(10):
        q = {"series_ticker": series, "status": "open", "limit": 1000}
        if cursor:
            q["cursor"] = cursor
        d = http_get_json(f"{KALSHI}/markets?" + urllib.parse.urlencode(q))
        out.extend(d.get("markets", []))
        cursor = d.get("cursor")
        if not cursor:
            break
    return out


def kalshi_series_fee(series):
    try:
        s = http_get_json(f"{KALSHI}/series/{series}").get("series", {})
        return s.get("fee_type"), fnum(s.get("fee_multiplier"))
    except Exception:
        return None, None


def maker_fee_per_contract(fee_type, mult, price):
    # quadratic mult-1 series: 0% maker fee on post_only resting orders.
    if fee_type == "quadratic" and (mult is None or mult == 1):
        return 0.0
    m = mult if mult is not None else 1.0
    return math.ceil(0.0175 * m * price * (1 - price) * 100) / 100.0


def taker_fee_per_contract(mult, price):
    m = mult if mult is not None else 1.0
    return math.ceil(0.07 * m * price * (1 - price) * 100) / 100.0


WEATHER_EXIT_QTY = 10          # contracts
WEATHER_EXIT_MAX_SLIP_C = 0.03  # within 3c of top-of-book


def fetch_weather_orderbook(ticker):
    """Public, read-only GET /markets/{ticker}/orderbook."""
    path = f"/markets/{ticker}/orderbook"
    assert path.startswith(KALSHI_ALLOWED_PREFIXES)
    return http_get_json(f"{KALSHI}{path}")


def check_weather_exit_depth(orderbook, side, qty=WEATHER_EXIT_QTY, max_slip=WEATHER_EXIT_MAX_SLIP_C):
    """Verify opposing depth to EXIT a weather position of `qty` contracts.
    Kalshi binary books list resting bids per side: yes_dollars = YES bids, no_dollars = NO bids.
    Exiting a YES position sells into YES bids; exiting NO sells into NO bids.
    ok if >= qty contracts rest within max_slip (3c) of that side's best bid."""
    ob = (orderbook or {}).get("orderbook_fp") or (orderbook or {}).get("orderbook") or (orderbook or {})
    key = "yes_dollars" if str(side).upper() == "YES" else "no_dollars"
    levels = []
    for lv in ob.get(key) or []:
        try:
            p, q = float(lv[0]), float(lv[1])
            if p > 0 and q > 0:
                levels.append((p, q))
        except Exception:
            continue
    levels.sort(key=lambda x: -x[0])  # best (highest) bid first
    res = {"side": str(side).upper(), "qty": qty, "max_slip_cents": round(max_slip * 100, 2),
           "opposing_book": key, "best_bid": None, "depth_within_limit": 0.0, "vwap_exit_price": None,
           "est_exit_slippage_cents": None, "exit_ok": False, "reason": None}
    if not levels:
        res["reason"] = "empty_opposing_book"
        return res
    best = levels[0][0]
    res["best_bid"] = best
    within = sum(q for p, q in levels if p >= best - max_slip - 1e-9)
    res["depth_within_limit"] = round(within, 2)
    rem, filled, notional = float(qty), 0.0, 0.0
    for p, q in levels:
        take = min(q, rem)
        notional += take * p
        filled += take
        rem -= take
        if rem <= 1e-9:
            break
    if filled > 0:
        vwap = notional / filled
        res["vwap_exit_price"] = round(vwap, 4)
        res["est_exit_slippage_cents"] = round(max(best - vwap, 0) * 100, 3)
    if within + 1e-9 >= qty:
        res.update(exit_ok=True, reason="ok")
    elif filled + 1e-9 < qty:
        res["reason"] = f"insufficient_exit_depth: {within:.2f} within 3c, only {filled:.2f} of {qty} on book"
    else:
        res["reason"] = f"exit_depth_lt_{qty}: {within:.2f} contracts within 3c of best bid {best:.2f}"
    return res


def cli_station_from_rules(rules):
    m = re.search(r"\bCLI([A-Z0-9]{3})\b", rules or "")
    if not m:
        return None
    cli = "CLI" + m.group(1)
    return CLI_TO_ICAO.get(cli, "K" + m.group(1))


# ---------------------------------------------------------------- scan
def compact_setup(q):
    """Webhook-only trim (2026-12-22): essential pre-filtered fields per qualifying setup."""
    cushion = q.get("weather_cushion_f")
    if cushion is None:
        cushion = q.get("radiative_cooling_cushion_f")
    out = {k: q.get(k) for k in ("ticker", "side", "entry_price", "yes_bid", "yes_ask", "fair",
                                "net_edge", "station", "settlement_date", "title", "fee_type")}
    if cushion is not None:
        out["cushion_f"] = cushion
    agr = q.get("agreement")
    if isinstance(agr, dict) and agr.get("sources_checked"):
        out["agree"] = f"{agr.get('agreeing_sources')}/{agr.get('sources_checked')}"
    return out


def run_scan(no_webhook=False):
    ensure_state_dir()
    t0 = time.time()
    now = datetime.now(timezone.utc)
    today_ct = datetime.now(CT).date()
    target = today_ct + timedelta(days=1)
    errors = []
    stations = load_station_cache()

    # 1) discover markets
    series_list = sorted(SERIES_STATION) + ["KXRAIN"]
    raw = []
    fees = {}
    def _discover(s):
        return kalshi_markets(s), kalshi_series_fee(s)

    with concurrent.futures.ThreadPoolExecutor(max_workers=FETCH_WORKERS) as ex:
        futs = {s: ex.submit(_discover, s) for s in series_list}
        for s in series_list:  # keep original series order
            try:
                mk, fee = futs[s].result()
                raw.extend(mk)
                fees[s] = fee
            except Exception as e:
                errors.append(f"kalshi {s}: {e}")
    markets_seen = len(raw)

    skipped = {}

    def skip(reason):
        skipped[reason] = skipped.get(reason, 0) + 1

    candidates = []
    for m in raw:
        tk = m.get("ticker", "")
        series, ev = tk.split("-")[0], m.get("event_ticker", "")
        parts = tk.split("-")
        if series == "KXRAIN":
            kind = "rain"
        elif series in SERIES_STATION:
            kind = "low" if series.startswith("KXLOW") else "high"
        else:
            skip("unknown_series")
            continue
        if len(parts) < 3:
            skip("range_bucket")
            continue
        if kind != "rain" and (is_bracket_strike(tk, m.get("strike_type")) or "-B" in tk[len(series):]):
            skip("narrow_bracket_b_strike")
            log_rejection("scout_scanner", tk, None, None, "narrow_bracket_b_strike",
                          {"strike_type": m.get("strike_type"), "rule": "T-threshold weather strikes only"})
            continue
        if m.get("strike_type") == "between":
            skip("range_bucket")
            continue
        if kind != "rain" and not parts[-1].startswith("T"):
            skip("not_threshold")
            continue
        d = ticker_date(ev)
        if d is None:
            skip("no_date")
            continue
        if d <= today_ct:
            skip("same_day_or_past")
            continue
        if d != target:
            skip("not_tomorrow")
            continue
        ct = parse_iso(m.get("close_time"))
        if ct is None or (ct - now).total_seconds() < MIN_HOURS_TO_CLOSE * 3600:
            skip("closes_within_2h")
            continue
        yb, ya = fnum(m.get("yes_bid_dollars")), fnum(m.get("yes_ask_dollars"))
        vol = fnum(m.get("volume_fp")) or 0.0
        if yb is None or ya is None or yb <= 0.0 or ya >= 1.0 or ya <= 0.0:
            skip("no_two_sided_quote")
            continue
        spread = round(ya - yb, 4)
        if spread < 0 or spread > MAX_SPREAD + 1e-9:
            skip("spread_gt_10c")
            log_rejection("scout_scanner", tk, None, round((yb + ya) / 2, 4), "spread_gt_10c",
                          {"yes_bid": yb, "yes_ask": ya, "spread": spread})
            continue
        if vol <= 0:
            skip("zero_volume")
            continue
        if kind == "rain":
            st = cli_station_from_rules(m.get("rules_primary")) or RAIN_CITY_STATION.get(parts[-1])
        else:
            st = cli_station_from_rules(m.get("rules_primary")) or SERIES_STATION[series]
        if not st:
            skip("unknown_station")
            continue
        candidates.append({
            "ticker": tk, "series": series, "kind": kind, "station": st, "date": d.isoformat(),
            "strike_type": m.get("strike_type"), "floor": fnum(m.get("floor_strike")),
            "cap": fnum(m.get("cap_strike")), "title": m.get("yes_sub_title") or m.get("title"),
            "yes_bid": yb, "yes_ask": ya, "spread": spread, "volume": vol,
            "close_time": m.get("close_time"),
        })

    # 2) forecasts per station (cached up to FORECAST_TTL_S; uncached stations fetched concurrently)
    fc = {}
    try:
        with open(FORECAST_CACHE) as fh:
            fcache = json.load(fh)
    except Exception:
        fcache = {}
    if not isinstance(fcache, dict) or fcache.get("target") != target.isoformat():
        fcache = {"target": target.isoformat(), "stations": {}}  # new settlement day: drop old forecasts
    cst = fcache.setdefault("stations", {})
    nowf = time.time()
    station_list = sorted({c["station"] for c in candidates})
    todo = []
    for st in station_list:
        ent = cst.get(st)
        if isinstance(ent, dict) and 0 <= nowf - float(ent.get("ts", 0)) < FORECAST_TTL_S \
                and isinstance(ent.get("f"), dict) and ent.get("mm_models") == "hrrr":
            info = station_info(st, stations)
            f = dict(ent["f"])
            f["info"] = info or f.get("info")
            fc[st] = f
            for e in ent.get("errors") or []:
                errors.append(e)
        else:
            todo.append(st)

    def _fetch_parts(st):
        """Fetch ens / multimodel / NWS for one station (MOS handled separately)."""
        info = station_info(st, stations)
        if not info:
            return st, None, [], {}
        f, errs, oks = {"info": info}, [], {}
        for name, fn in (("ens", lambda: fetch_ensemble(info, target.isoformat())),
                         ("mm", lambda: fetch_multimodel(info, target.isoformat())),
                         ("nws", lambda: fetch_nws(info, target))):
            try:
                f[name] = fn()
                oks[name] = True
            except Exception as e:
                f[name] = None
                oks[name] = False
                errs.append(f"{st} {name}: {e}")
        return st, f, errs, oks

    parts = {}
    if todo:
        with concurrent.futures.ThreadPoolExecutor(max_workers=FETCH_WORKERS) as ex:
            for st, f, errs, oks in ex.map(_fetch_parts, todo):
                parts[st] = (f, errs, oks)
    for st in todo:  # MOS stays sequential so the IEM circuit breaker behaves as before
        f, errs, oks = parts[st]
        if f is None:
            errors.append(f"station {st}: no metadata")
            continue
        try:
            f["mos"] = mos_for_date(fetch_mos(st), target, f["info"]["tz"])
            oks["mos"] = True
        except Exception as e:
            f["mos"] = None
            oks["mos"] = False
            errs.append(f"{st} mos: {e}")
        errors.extend(errs)
        fc[st] = f
        prev = cst.get(st) if isinstance(cst.get(st), dict) else None
        if prev and isinstance(prev.get("f"), dict):
            # a source that failed this time keeps its last good value instead of dropping out
            for name in ("ens", "mm", "mos", "nws"):
                if not oks.get(name) and prev["f"].get(name) is not None:
                    f[name] = prev["f"][name]
        if any(f.get(n) is not None for n in ("ens", "mm", "mos", "nws")):
            cst[st] = {"ts": time.time(), "mm_models": "hrrr", "f": {k: f.get(k) for k in ("info", "ens", "mm", "mos", "nws")},
                       "errors": errs}
    for st in list(cst):  # prune entries older than a day
        try:
            if time.time() - float(cst[st].get("ts", 0)) > 86400:
                del cst[st]
        except Exception:
            del cst[st]
    try:
        tmp = f"{FORECAST_CACHE}.{os.getpid()}.tmp"
        with open(tmp, "w") as fh:
            json.dump(fcache, fh)
        os.replace(tmp, FORECAST_CACHE)
    except Exception:
        pass
    try:
        tmp = f"{STATION_CACHE}.{os.getpid()}.tmp"  # PID-scoped so forecast_guard can't race us
        with open(tmp, "w") as fh:
            json.dump(stations, fh, indent=1)
        os.replace(tmp, STATION_CACHE)
    except Exception:
        pass

    # 3) evaluate
    evaluated, qualifying = [], []
    reject_counts = {}

    def rej(r):
        reject_counts[r] = reject_counts.get(r, 0) + 1

    for c in candidates:
        f = fc.get(c["station"])
        if not f:
            rej("no_station_forecast")
            continue
        kind = c["kind"]
        mos = f.get("mos") or {}
        nws = f.get("nws") or {}
        ens = f.get("ens") or {}
        mm = f.get("mm") or {}
        src = {}
        mos_p = None
        if kind in ("high", "low"):
            var = "max" if kind == "high" else "min"
            ens_members = ens.get(var) or []
            if ens_members:
                src["ensemble"] = temp_prob_yes(c["strike_type"], c["floor"], c["cap"], ens_members)
            mm_vals = list((mm.get(var) or {}).values())
            if mm_vals:
                src["multimodel"] = temp_prob_yes(c["strike_type"], c["floor"], c["cap"], mm_vals)
            if nws.get(var) is not None:
                src["nws"] = temp_prob_yes(c["strike_type"], c["floor"], c["cap"], [nws[var]], TEMP_SIGMA_F)
            if mos.get(var) is not None:
                mos_p = temp_prob_yes(c["strike_type"], c["floor"], c["cap"], [mos[var]], TEMP_SIGMA_F)
                src["gfs_mos"] = mos_p
            guidance = {"mos_" + var: mos.get(var), "nws_" + var: nws.get(var),
                        "ens_mean_" + var: round(sum(ens_members) / len(ens_members), 1) if ens_members else None,
                        "ens_members": len(ens_members)}
        else:
            ens_members = ens.get("precip") or []
            if ens_members:
                src["ensemble"] = rain_prob_yes_from_members(ens_members)
            hrrr_p = hrrr_rain_prob_yes((mm.get("precip") or {}).get("ncep_hrrr_conus"))
            if hrrr_p is not None:
                src["hrrr"] = hrrr_p
            if nws.get("pop") is not None:
                src["nws"] = nws["pop"]
            if mos.get("pop") is not None:
                mos_p = mos["pop"]
                src["gfs_mos"] = mos_p
            guidance = {"mos_pop": mos.get("pop"), "nws_pop": nws.get("pop"),
                        "nws_qpf_in": nws.get("qpf_in"),
                        "ens_wet_frac": round(sum(1 for x in ens_members if x >= 0.01) / len(ens_members), 3) if ens_members else None,
                        "ens_members": len(ens_members)}
        if kind in ("high", "low"):
            cons_points = {"gfs_mos": mos.get(var), "nws": nws.get(var),
                           "ensemble_mean": (sum(ens_members) / len(ens_members)) if ens_members else None,
                           "multimodel_mean": (sum(mm_vals) / len(mm_vals)) if mm_vals else None}
            cons_probs = {"gfs_mos": src.get("gfs_mos"), "nws": src.get("nws"),
                          "ensemble_mean": src.get("ensemble"), "multimodel_mean": src.get("multimodel")}
        else:
            cons_points = {}
            cons_probs = {"nws": src.get("nws"), "ensemble": src.get("ensemble"), "gfs_mos": src.get("gfs_mos"), "hrrr": src.get("hrrr")}
        src = {k: v for k, v in src.items() if v is not None}
        if not src:
            rej("no_forecast_available")
            continue
        # model blend: GFS MOS weighted double when present (playbook: blend MOS + multi-model)
        weights = {"gfs_mos": 2.0, "ensemble": 2.0, "multimodel": 1.0, "nws": 1.0, "hrrr": 1.0}
        wsum = sum(weights[k] for k in src)
        model_p = sum(weights[k] * v for k, v in src.items()) / wsum
        mid = (c["yes_bid"] + c["yes_ask"]) / 2.0
        fair_yes = MARKET_PRIOR_WEIGHT * mid + (1 - MARKET_PRIOR_WEIGHT) * model_p

        fee_type, mult = fees.get(c["series"], (None, None))
        sides = []
        # passive post_only entry at the current best bid for that side
        no_bid = round(1.0 - c["yes_ask"], 4)
        for side, price, fair_side, mos_side in (
            ("YES", c["yes_bid"], fair_yes, mos_p),
            ("NO", no_bid, 1.0 - fair_yes, None if mos_p is None else 1.0 - mos_p),
        ):
            fee = maker_fee_per_contract(fee_type, mult, price)
            net = fair_side - price - fee
            s = {"side": side, "entry": price, "fair": round(fair_side, 4),
                 "fee": fee, "net_edge": round(net, 4)}
            reasons = []
            gross = fair_side - price
            s["gross_edge"] = round(gross, 4)
            if net < MIN_NET_EDGE:
                reasons.append("edge_lt_6c")
                if gross >= MIN_NET_EDGE and fee > 0:
                    reasons.append("fee_erodes_edge")
            # reject trades that fade GFS MOS: MOS probability for our side < 50%
            if mos_side is not None and mos_side < 0.5:
                reasons.append("fades_gfs_mos")
            # model itself must agree with the side too
            model_side = model_p if side == "YES" else 1 - model_p
            if model_side < 0.5:
                reasons.append("model_disagrees")
            cons = consensus_check(kind, side, c["strike_type"], c["floor"], c["cap"], cons_points, cons_probs)
            if not cons["ok"]:
                reasons.append(cons["reason"])
            s["consensus"] = cons
            s["conviction"] = cons.get("conviction")
            # hard rule: NO entries strictly below 70c
            if side == "NO" and price is not None and price >= NO_ENTRY_MAX_PRICE - 1e-9:
                reasons.append("no_entry_ge_70c")
            # hard rule (Kable 2026-12-28): KXLOWT entries strictly below 50c, YES and NO
            if str(c["ticker"]).startswith("KXLOWT") and price is not None and price >= LOWT_MAX_ENTRY_PRICE - 1e-9:
                reasons.append("lowt_entry_ge_55c")
            # hard rule (Roo 2026-12-20 11:50 AM CT): reject overnight KXLOWT setups
            # whose consensus cushion is < 2F or unavailable, on both YES and NO sides.
            # Warning fields are kept for output; the rejection decides qualification.
            rc = radiative_cooling_check(c["ticker"], kind, cons)
            s.update(rc)
            if rc.get("radiative_cooling_low_cushion"):
                reasons.append("lowt_cushion_lt_2f")
            # hard rule (Roo 2026-12-20 8:02 PM CT): 2F cushion floor on KXLOWT AND KXHIGH,
            # YES and NO; cushion < 2F or missing is rejected. 2-4F flagged preferred sweet spot.
            wg = weather_cushion_guard(c["ticker"], kind, cons)
            s.update(wg)
            if wg.get("weather_cushion_floor_reject") and "lowt_cushion_lt_2f" not in reasons:
                reasons.append("weather_cushion_lt_2f")
            # WPC front caution: soft warning fields only, never added to reasons (no rejection)
            s.update(front_caution_for(c, f, kind, side))
            s["reject"] = reasons
            sides.append(s)
        best = max(sides, key=lambda s: s["net_edge"])
        rec = dict(c)
        rec.update({
            "mid": round(mid, 4), "model_p_yes": round(model_p, 4), "fair_yes": round(fair_yes, 4),
            "sources": {k: round(v, 4) for k, v in src.items()}, "guidance": guidance,
            "mos_available": mos_p is not None, "fee_type": fee_type, "fee_multiplier": mult,
            "sides": sides, "best_side": best["side"], "best_net_edge": best["net_edge"],
        })
        evaluated.append(rec)
        # journal side-level rejections for edge / fee filters
        for s_ in sides:
            for rr in s_["reject"]:
                if rr in ("edge_lt_6c", "fee_erodes_edge", "no_entry_ge_70c", "lowt_entry_ge_55c", "lowt_cushion_lt_2f", "weather_cushion_lt_2f"):
                    log_rejection("scout_scanner", c["ticker"], s_["side"], s_["entry"], rr,
                                  {"net_edge": s_["net_edge"], "gross_edge": s_.get("gross_edge"),
                                   "fee": s_["fee"], "min_net_edge": MIN_NET_EDGE,
                                   "lowt_cushion_f": s_.get("radiative_cooling_cushion_f"),
                                   "lowt_min_cushion_f": LOWT_MIN_CUSHION_F,
                                   "weather_cushion_f": s_.get("weather_cushion_f"),
                                   "weather_cushion_min_f": WEATHER_MIN_CUSHION_F})
        if not best["reject"]:
            try:
                wd = check_weather_exit_depth(fetch_weather_orderbook(c["ticker"]), best["side"])
            except Exception as e:
                wd = {"exit_ok": False, "reason": f"orderbook_unavailable: {type(e).__name__}"}
            rec["exit_depth"] = wd
            if not wd.get("exit_ok"):
                best["reject"].append("exit_depth")
                log_rejection("scout_scanner", c["ticker"], best["side"], best["entry"], "exit_depth",
                              {"detail": wd.get("reason"), "depth_within_limit": wd.get("depth_within_limit"),
                               "best_bid": wd.get("best_bid"), "net_edge": best["net_edge"]})
        if not best["reject"]:
            qualifying.append({
                "ticker": c["ticker"], "side": best["side"], "kind": kind, "station": c["station"],
                "title": c["title"], "entry_price": best["entry"], "yes_bid": c["yes_bid"],
                "yes_ask": c["yes_ask"], "fair": best["fair"], "net_edge": best["net_edge"],
                "model_p_yes": rec["model_p_yes"], "mid": rec["mid"], "sources": rec["sources"],
                "guidance": guidance, "fee_type": fee_type, "fee_multiplier": mult, "settlement_date": c["date"],
                "close_time": c["close_time"], "suggested_order": "post_only limit (maker)",
                "conviction": best["conviction"], "size_hint": SIZE_HINTS.get(best["conviction"]),
                "consensus": best["consensus"],
                "agreement": crank.weather_agreement(best["consensus"], best["conviction"]),
                "exit_depth": rec.get("exit_depth"),
                **radiative_cooling_check(c["ticker"], kind, best["consensus"]),
                **weather_cushion_guard(c["ticker"], kind, best["consensus"]),
                **{k: v for k, v in best.items() if k.startswith("front_")},
            })
        for s in sides:
            for r in s["reject"]:
                rej(f"{s['side']}:{r}")
    # Rank by how many forecast sources agree, then conviction, then net edge.
    # Ranking changes order only; it does not reject any candidate.
    # Preferred sweet spot (2-4F cushion) ranks ahead; >4F stays allowed, just ranked after.
    qualifying.sort(key=lambda q: (0 if q.get("weather_cushion_sweet_spot") else 1,)
                    + tuple(crank.weather_rank_key(q.get("agreement"), q["net_edge"])))
    crank.number_ranks(qualifying)

    # 4) dedupe alerts
    try:
        with open(ALERTS_PATH) as fh:
            sent = json.load(fh)
    except Exception:
        sent = {}
    to_alert = []
    nowts = time.time()
    MAX_WEATHER_SLOTS = None  # Weather slot cap lifted per Roo (Dec 20, 2026)
    held = load_held_tickers()
    held_skipped = []
    cap_skipped = []
    for q in qualifying:
        if q["ticker"] in held:
            held_skipped.append(f"{q['ticker']}|{q['side']}")
            log(f"skip entry alert: {q['ticker']} is already held/watched in watch_config.json")
            continue
        if MAX_WEATHER_SLOTS is not None and len(held) >= MAX_WEATHER_SLOTS:
            cap_skipped.append(f"{q['ticker']}|{q['side']}")
            log(f"reject entry alert: {q['ticker']} ({q['side']}) blocked by weather hard cap ({len(held)}/{MAX_WEATHER_SLOTS} active locations)")
            log_rejection("scout_scanner", q["ticker"], q["side"], q["entry_price"], "weather_slot_cap",
                          {"held_count": len(held), "cap": MAX_WEATHER_SLOTS, "net_edge": q["net_edge"]})
            continue
        key = f"{q['ticker']}|{q['side']}"
        prev = sent.get(key)
        if prev and nowts - prev.get("ts", 0) < REALERT_SECONDS and \
                q["net_edge"] < prev.get("net_edge", 0) + REALERT_EDGE_IMPROVE - 1e-9:
            continue
        to_alert.append(q)

    webhook = {"attempted": False, "status": None, "dry_run": bool(no_webhook)}
    if to_alert and not no_webhook:
        payload = {
            "last_scan_ct": last_scan_ct(),
            "source": "kalshi-scout-scanner",
            "settlement_date": target.isoformat(),
            "setups": [compact_setup(q) for q in to_alert],
        }
        webhook["attempted"] = True
        status, ok = send_signed_webhook(payload)
        webhook["status"] = status
        if str(status).startswith("skipped (GROK_WEBHOOK_"):
            webhook["attempted"] = False
        if ok:
            for q in to_alert:
                sent[f"{q['ticker']}|{q['side']}"] = {"ts": nowts, "net_edge": q["net_edge"], "at": now_iso()}
            with open(ALERTS_PATH + ".tmp", "w") as fh:
                json.dump(sent, fh, indent=1)
            os.replace(ALERTS_PATH + ".tmp", ALERTS_PATH)
    elif to_alert and no_webhook:
        webhook["status"] = "skipped (--no-webhook)"

    def _top_agreement(r):
        side = next((s for s in r["sides"] if s["side"] == r["best_side"]), {})
        return crank.weather_agreement(side.get("consensus"), side.get("conviction"))
    top = sorted(evaluated, key=lambda r: crank.weather_rank_key(_top_agreement(r), r["best_net_edge"]))[:10]
    _last_ct = last_scan_ct()
    print("Last scan: " + _last_ct, flush=True)
    if _ONCE:
        _keys = ("ticker", "side", "entry_price", "yes_bid", "yes_ask", "fair", "net_edge", "station")
        print("qualifying %d | new_alerts %d | held_skipped %d | errors %d" % (
            len(qualifying), len(to_alert), len(held_skipped), len(errors)), flush=True)
        for q in qualifying:
            _c = compact_setup(q)
            print("  " + " ".join("%s=%s" % (k, _c[k]) for k in _keys if _c.get(k) is not None)
                  + (" cushion_f=%s" % _c["cushion_f"] if "cushion_f" in _c else ""), flush=True)
    summary = {
        "last_scan_ct": _last_ct,
        "ts": now_iso(),
        "read_only": True,
        "target_settlement_date": target.isoformat(),
        "series_checked": len(series_list),
        "markets_seen": markets_seen,
        "candidates_after_filters": len(candidates),
        "evaluated": len(evaluated),
        "stations": len(fc),
        "skipped": skipped,
        "side_rejections": reject_counts,
        "qualifying_count": len(qualifying),
        "qualifying": qualifying,
        "new_alerts": [f"{q['ticker']}|{q['side']}" for q in to_alert],
        "held_skipped": held_skipped,
        "webhook": webhook,
        "errors": errors[:20],
        "elapsed_s": round(time.time() - t0, 1),
    }
    with open(LOG_JSONL, "a") as fh:
        fh.write(json.dumps(summary) + "\n")
    state = dict(summary)
    state["top_candidates"] = [{
        "ticker": r["ticker"], "title": r["title"], "best_side": r["best_side"],
        "best_net_edge": r["best_net_edge"], "yes_bid": r["yes_bid"], "yes_ask": r["yes_ask"],
        "mid": r["mid"], "model_p_yes": r["model_p_yes"], "fair_yes": r["fair_yes"],
        "sources": r["sources"], "guidance": r["guidance"],
        "reject": {s["side"]: s["reject"] for s in r["sides"]},
        "conviction": {s["side"]: s.get("conviction") for s in r["sides"]},
        "agreement": _top_agreement(r),
        "rank": i,
    } for i, r in enumerate(top, 1)]
    state["status"] = "ok" if not errors else "ok_with_errors"
    with open(STATE_PATH + ".tmp", "w") as fh:
        json.dump(state, fh, indent=1)
    os.replace(STATE_PATH + ".tmp", STATE_PATH)
    log(f"scan done: seen={markets_seen} candidates={len(candidates)} evaluated={len(evaluated)} "
        f"qualifying={len(qualifying)} split_models={reject_counts.get('YES:split_models', 0) + reject_counts.get('NO:split_models', 0)} "
        f"new_alerts={len(to_alert)} webhook={webhook['status']} "
        f"errors={len(errors)} {summary['elapsed_s']}s")
    return summary


_ONCE = False


def main():
    global _ONCE
    ap = argparse.ArgumentParser(description="Read-only Kalshi weather scout scanner")
    ap.add_argument("--once", action="store_true", help="run one scan and exit")
    ap.add_argument("--no-webhook", "--dry-run", dest="no_webhook", action="store_true",
                    help="dry run: never fire the webhook")
    ap.add_argument("--interval", type=int, default=1800, help="seconds between scans (default 1800)")
    args = ap.parse_args()
    _ONCE = bool(args.once)
    # Locks (fast local loop, 2026-12-21):
    #  * loop lock: held for the lifetime of a daemon loop, so only one loop runs.
    #  * scan lock: held only while a scan is running, so a manual --once run (or the
    #    loop) waits for an in-progress scan instead of writing state/dedupe files concurrently.
    global _LOCK_FH, _LOOP_LOCK_FH
    if not args.once:
        _LOOP_LOCK_FH = open(LOCK_PATH + ".loop", "a+")
        try:
            fcntl.flock(_LOOP_LOCK_FH, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            log("another scout_scanner loop is already running; exiting")
            return
    _LOCK_FH = open(LOCK_PATH, "a+")

    def _scan_locked():
        deadline = time.time() + 240
        waited = False
        while True:
            try:
                fcntl.flock(_LOCK_FH, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if not waited:
                    log("another scout_scanner scan holds the lock; waiting up to 240s")
                    waited = True
                if time.time() > deadline:
                    log("scan lock still held; skipping this scan")
                    return
                time.sleep(2)
        try:
            run_scan(no_webhook=args.no_webhook)
        finally:
            fcntl.flock(_LOCK_FH, fcntl.LOCK_UN)

    ensure_state_dir()
    try:
        with open(STATE_PATH) as _fh:
            _prev = json.load(_fh).get("last_scan_ct")
    except Exception:
        _prev = None
    if _prev:
        print("Last scan: " + _prev, flush=True)  # first output line: previous completed scan
    log(f"scout_scanner start (read-only) once={args.once} no_webhook={args.no_webhook} interval={args.interval}s pid={os.getpid()}")
    if args.once:
        _scan_locked()
        return
    while True:
        start = time.time()
        try:
            _scan_locked()
        except Exception as e:
            log(f"ERROR scan failed: {type(e).__name__}: {e}")
            traceback.print_exc()
        time.sleep(max(60, args.interval - (time.time() - start)))


if __name__ == "__main__":
    main()
