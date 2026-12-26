#!/usr/bin/env python3
"""ASOS strike-cross lock-snipe SHADOW logger. Log-only. 100% read-only.

Public GET only:
  - Kalshi public markets + orderbook (no auth, no order endpoints)
  - IEM ASOS/METAR (report types 1, 3, 4), including 5-min HFMETAR

Never imports kalshi.py and never places, cancels, or amends orders.
Daily KXHIGH* / KXLOWT* only (the backtested lock-snipe set).
"""
import csv
import fcntl
import io
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

KS = os.path.dirname(os.path.abspath(__file__))
LEDGER = os.path.join(KS, "asos_lock_shadow_trades.jsonl")
NEARMISS = os.path.join(KS, "asos_lock_shadow_nearmisses.jsonl")
SUMMARY = os.path.join(KS, "asos_lock_shadow_summary.json")
LOG_PATH = os.path.join(KS, "asos_lock_shadow.log")
LOCK_PATH = os.path.join(KS, ".asos_lock_shadow.lock")
STATE_PATH = os.path.join(KS, "asos_lock_shadow_state.json")

KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
IEM = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
UA = "asos-lock-shadow-readonly"
POLL_S = 120
GRADE_EVERY_S = 15 * 60
LOG_MAX_BYTES = 1_000_000
ASK_LO, ASK_HI = 80.0, 95.0
NEAR_LO, NEAR_HI = 96.0, 99.0  # near-miss band: confirmed lock, ask just above ASK_HI
BUFFER_F = 1.0

CT = ZoneInfo("America/Chicago")
MON = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}

# Backtested daily series -> IEM station id (no leading K) and timezone.
# Source: /workspace/research/fast_weather_backtests_20261224/asos_lag_backtest.py
SERIES_STATION = {
    "KXHIGHNY": "NYC", "KXLOWTNYC": "NYC",
    "KXHIGHCHI": "MDW", "KXLOWTCHI": "MDW",
    "KXHIGHMIA": "MIA", "KXLOWTMIA": "MIA",
    "KXHIGHLAX": "LAX", "KXLOWTLAX": "LAX",
    "KXHIGHAUS": "AUS", "KXLOWTAUS": "AUS",
    "KXHIGHDEN": "DEN", "KXLOWTDEN": "DEN",
    "KXHIGHPHIL": "PHL", "KXLOWTPHIL": "PHL",
    "KXHIGHTSFO": "SFO", "KXHIGHTBOS": "BOS",
    "KXHIGHTDC": "DCA", "KXHIGHTHOU": "HOU",
    "KXHIGHTATL": "ATL", "KXHIGHTLV": "LAS",
}
TZ = {
    "NYC": "America/New_York", "MDW": "America/Chicago", "MIA": "America/New_York",
    "LAX": "America/Los_Angeles", "AUS": "America/Chicago", "DEN": "America/Denver",
    "PHL": "America/New_York", "SFO": "America/Los_Angeles", "BOS": "America/New_York",
    "DCA": "America/New_York", "HOU": "America/Chicago", "ATL": "America/New_York",
    "LAS": "America/Los_Angeles",
}


def now_utc():
    return datetime.now(timezone.utc)


def iso_ct(ts=None):
    t = ts or now_utc()
    return t.astimezone(CT).isoformat(timespec="seconds")


def iso_utc(ts=None):
    t = ts or now_utc()
    return t.astimezone(timezone.utc).isoformat(timespec="seconds")


def log(msg):
    line = f"[{iso_ct()}] {msg}"
    try:
        if os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) > LOG_MAX_BYTES:
            with open(LOG_PATH, "rb") as f:
                f.seek(-LOG_MAX_BYTES // 2, os.SEEK_END)
                tail = f.read()
            nl = tail.find(b"\n")
            if nl >= 0:
                tail = tail[nl + 1:]
            with open(LOG_PATH, "wb") as f:
                f.write(b"[trimmed]\n" + tail)
        with open(LOG_PATH, "a") as f:
            f.write(line + "\n")
    except OSError:
        pass
    print(line, flush=True)


def http_get(url, timeout=30, tries=4):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 429 or e.code >= 500:
                time.sleep(1.0 + i * 1.5)
                continue
            raise
        except Exception as e:  # noqa: BLE001 - network faults are retried, then raised
            last = e
            time.sleep(1.0 + i)
    raise RuntimeError(f"GET failed {url}: {last}")


def http_json(url):
    return json.loads(http_get(url).decode())


def climate_day_of(ts_utc, tzname):
    """NWS climate day = local STANDARD time midnight-midnight."""
    loc = ts_utc.astimezone(ZoneInfo(tzname))
    std_off = loc.replace(month=1, day=15).utcoffset()
    return (ts_utc + std_off).date()


def climate_day_start_utc(day, tzname):
    tz = ZoneInfo(tzname)
    std_off = datetime(day.year, 1, 15, tzinfo=tz).utcoffset()
    return datetime(day.year, day.month, day.day, tzinfo=timezone.utc) - std_off


def parse_temp(tmpf, metar):
    if tmpf not in ("M", "", None):
        try:
            return float(tmpf)
        except ValueError:
            pass
    m = re.search(r"\bT(\d)(\d{3})(\d)(\d{3})\b", metar or "")
    if m:
        c = int(m.group(2)) / 10.0 * (-1 if m.group(1) == "1" else 1)
        return c * 9.0 / 5.0 + 32.0
    return None


def event_date(event_ticker):
    try:
        x = event_ticker.split("-")[1]
        return datetime(2000 + int(x[:2]), MON[x[2:5]], int(x[5:7])).date()
    except (IndexError, KeyError, ValueError):
        return None


def fetch_obs(stations, start_utc, end_utc):
    """Return {station: [(ts_utc, temp_f, valid_str), ...]} sorted."""
    # IEM end is exclusive by day; request through tomorrow UTC to include latest.
    end_day = (end_utc + timedelta(days=1)).date()
    start_day = start_utc.date()
    params = [
        ("data", "tmpf"), ("data", "metar"),
        ("year1", str(start_day.year)), ("month1", str(start_day.month)), ("day1", str(start_day.day)),
        ("year2", str(end_day.year)), ("month2", str(end_day.month)), ("day2", str(end_day.day)),
        ("tz", "UTC"), ("format", "onlycomma"), ("latlon", "no"),
        ("missing", "M"), ("trace", "T"), ("direct", "no"),
        ("report_type", "1"), ("report_type", "3"), ("report_type", "4"),
    ]
    for st in stations:
        params.append(("station", st))
    url = IEM + "?" + urllib.parse.urlencode(params)
    text = http_get(url, timeout=60).decode(errors="replace")
    out = {st: [] for st in stations}
    reader = csv.DictReader(io.StringIO(text))
    for r in reader:
        st = (r.get("station") or "").strip()
        if st not in out:
            continue
        t = parse_temp(r.get("tmpf"), r.get("metar"))
        if t is None:
            continue
        try:
            ts = datetime.strptime(r["valid"], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
        except (KeyError, ValueError):
            continue
        out[st].append((ts, t, r["valid"]))
    for st in out:
        ded = {}
        for ts, t, valid in out[st]:
            ded[ts] = (t, valid)
        out[st] = [(ts, ded[ts][0], ded[ts][1]) for ts in sorted(ded)]
    return out


def fetch_series_markets(series):
    out, cur = [], ""
    for _ in range(8):
        url = f"{KALSHI}/markets?series_ticker={series}&status=open&limit=200"
        if cur:
            url += "&cursor=" + urllib.parse.quote(cur)
        d = http_json(url)
        ms = d.get("markets") or []
        out.extend(ms)
        cur = d.get("cursor") or ""
        if not cur or not ms:
            break
    return out


def dollars_to_cents(v):
    if v is None or v == "":
        return None
    try:
        return round(float(v) * 100.0, 2)
    except (TypeError, ValueError):
        return None


def orderbook_quotes(ticker):
    """Best bid/ask in cents for YES and NO, plus size at the ask. Public GET."""
    d = http_json(f"{KALSHI}/markets/{urllib.parse.quote(ticker)}/orderbook")
    book = d.get("orderbook_fp") or d.get("orderbook") or {}
    yes = book.get("yes_dollars") or book.get("yes") or []
    no = book.get("no_dollars") or book.get("no") or []

    def best_bid(levels):
        best_p, best_sz = None, None
        for lvl in levels:
            if not lvl:
                continue
            p = float(lvl[0])
            # legacy books are integer cents
            if p > 1.0:
                p = p / 100.0
            sz = float(lvl[1]) if len(lvl) > 1 else None
            if best_p is None or p > best_p:
                best_p, best_sz = p, sz
        return best_p, best_sz

    yes_bid, yes_bid_sz = best_bid(yes)
    no_bid, no_bid_sz = best_bid(no)
    yes_ask = None if no_bid is None else round((1.0 - no_bid) * 100.0, 2)
    no_ask = None if yes_bid is None else round((1.0 - yes_bid) * 100.0, 2)
    return {
        "yes_bid_c": None if yes_bid is None else round(yes_bid * 100.0, 2),
        "no_bid_c": None if no_bid is None else round(no_bid * 100.0, 2),
        "yes_ask_c": yes_ask,
        "no_ask_c": no_ask,
        "yes_ask_size": no_bid_sz,
        "no_ask_size": yes_bid_sz,
    }


def taker_fee_c(price_c):
    p = max(0.0, min(1.0, price_c / 100.0))
    return math.ceil(0.07 * p * (1.0 - p) * 100.0 - 1e-9)


def locked_side(market, is_low, extreme_f):
    """Return (side, lock_level_f, buffer_f) if the running extreme locks a side
    with at least BUFFER_F past the determining boundary, else None.

    Semantics from Kalshi floor_strike / cap_strike / strike_type:
      greater: YES if value > floor_strike  (integer >= floor+1)
      less:    YES if value < cap_strike    (integer <= cap-1)
      between: YES if floor_strike <= value <= cap_strike

    Highs only rise, so a high can lock:
      greater -> YES once obs_max >= floor_strike + 1.0
      less    -> NO  once obs_max >= cap_strike + 1.0   (past the cap by the buffer)
      between -> NO  once obs_max >= cap_strike + 1.0
    Lows only fall, so a low can lock:
      less    -> YES once obs_min <= cap_strike - 1.0
      greater -> NO  once obs_min <= floor_strike - 1.0
      between -> NO  once obs_min <= floor_strike - 1.0

    The +1.0F on greater-high / less-low is the strike-cross itself (YES starts
    one degree past the named strike). The +1.0F on the other cases is the
    ASOS-vs-CLI buffer past the strike that ends the contract.
    """
    st = market.get("strike_type")
    floor = market.get("floor_strike")
    cap = market.get("cap_strike")
    if extreme_f is None:
        return None
    if not is_low:
        if st == "greater" and floor is not None:
            level = float(floor) + 1.0
            if extreme_f >= level:
                return "yes", level, round(extreme_f - level, 2)
        elif st == "less" and cap is not None:
            level = float(cap) + BUFFER_F
            if extreme_f >= level:
                return "no", level, round(extreme_f - level, 2)
        elif st == "between" and cap is not None:
            level = float(cap) + 1.0
            if extreme_f >= level:
                return "no", level, round(extreme_f - level, 2)
    else:
        if st == "less" and cap is not None:
            level = float(cap) - 1.0
            if extreme_f <= level:
                return "yes", level, round(level - extreme_f, 2)
        elif st == "greater" and floor is not None:
            level = float(floor) - BUFFER_F
            if extreme_f <= level:
                return "no", level, round(level - extreme_f, 2)
        elif st == "between" and floor is not None:
            level = float(floor) - 1.0
            if extreme_f <= level:
                return "no", level, round(level - extreme_f, 2)
    return None


def load_ledger():
    rows = []
    if not os.path.exists(LEDGER):
        return rows
    with open(LEDGER) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return rows


def append_ledger(rec):
    with open(LEDGER, "a") as f:
        f.write(json.dumps(rec, separators=(",", ":")) + "\n")


def load_nearmisses():
    rows = []
    if not os.path.exists(NEARMISS):
        return rows
    with open(NEARMISS) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return rows


def append_nearmiss(rec):
    with open(NEARMISS, "a") as f:
        f.write(json.dumps(rec, separators=(",", ":")) + "\n")


def ask_bucket(ask):
    """Classify a confirmed lock's live ask for the per-scan breakdown."""
    if ask is None or ask >= 100.0:
        return "ask_none_or_100"
    if ASK_LO <= ask <= ASK_HI:
        return "in_band_80_95"
    if NEAR_LO <= ask <= NEAR_HI:
        return "ask_96_99"
    if ask < ASK_LO:
        return "ask_below_80"
    return "ask_other"


def rewrite_ledger(rows):
    tmp = LEDGER + ".tmp"
    with open(tmp, "w") as f:
        for r in rows:
            f.write(json.dumps(r, separators=(",", ":")) + "\n")
    os.replace(tmp, LEDGER)


def write_summary(rows, breakdown=None, near_new=0):
    settled = [r for r in rows if r.get("status") == "settled"]
    open_rows = [r for r in rows if r.get("status") == "open"]
    wins = [r for r in settled if r.get("win")]
    losses = [r for r in settled if r.get("win") is False]
    gross = sum(float(r.get("gross_c") or 0) for r in settled)
    net = sum(float(r.get("net_c") or 0) for r in settled)
    summary = {
        "updated_ct": iso_ct(),
        "updated_utc": iso_utc(),
        "mode": "shadow_log_only",
        "trading_access": False,
        "total_logged": len(rows),
        "open": len(open_rows),
        "settled": len(settled),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": round(len(wins) / len(settled), 4) if settled else None,
        "gross_cents": round(gross, 2),
        "net_cents_after_taker_fee": round(net, 2),
        "ledger": rows,
    }
    near_rows = load_nearmisses()
    summary["near_miss_96_99_logged"] = len(near_rows)
    summary["near_miss_96_99_new_last_scan"] = near_new
    summary["last_scan_locks_breakdown"] = breakdown if breakdown is not None else {}
    summary["recent_near_misses"] = near_rows[-15:]
    tmp = SUMMARY + ".tmp"
    with open(tmp, "w") as f:
        json.dump(summary, f, indent=1)
    os.replace(tmp, SUMMARY)
    return summary


def grade(rows):
    changed = False
    for r in rows:
        if r.get("status") != "open":
            continue
        ticker = r.get("ticker")
        if not ticker:
            continue
        try:
            d = http_json(f"{KALSHI}/markets/{urllib.parse.quote(ticker)}")
        except Exception as e:  # noqa: BLE001
            log(f"grade error {ticker}: {type(e).__name__}: {e}")
            continue
        m = d.get("market") or d
        result = (m.get("result") or "").lower()
        if result not in ("yes", "no"):
            continue
        side = r.get("side")
        win = result == side
        entry = float(r.get("entry_ask_c"))
        exit_c = 100.0 if win else 0.0
        fee = float(r.get("est_taker_fee_c") or 0)
        r["status"] = "settled"
        r["result"] = result
        r["win"] = win
        r["gross_c"] = round(exit_c - entry, 2)
        r["net_c"] = round(exit_c - entry - fee, 2)
        r["settled_ct"] = iso_ct()
        r["expiration_value"] = m.get("expiration_value")
        changed = True
        log(f"graded {ticker} {side} result={result} win={win} net_c={r['net_c']}")
    if changed:
        rewrite_ledger(rows)
    return rows


def running_extreme(obs_rows, start, end, is_low):
    best = None
    best_ts = None
    best_valid = None
    n = 0
    for ts, t, valid in obs_rows:
        if ts < start or ts >= end:
            continue
        n += 1
        if best is None or (t < best if is_low else t > best):
            best, best_ts, best_valid = t, ts, valid
    return best, best_ts, best_valid, n


def scan_once(grade_now=True):
    now = now_utc()
    stations = sorted(set(SERIES_STATION.values()))
    # earliest climate-day start among stations, minus 1h
    starts = []
    climate = {}
    for st in stations:
        day = climate_day_of(now, TZ[st])
        climate[st] = day
        starts.append(climate_day_start_utc(day, TZ[st]))
    obs_start = min(starts) - timedelta(hours=1)
    errors = []
    try:
        obs = fetch_obs(stations, obs_start, now)
    except Exception as e:  # noqa: BLE001
        log(f"obs fetch error: {type(e).__name__}: {e}")
        obs = {st: [] for st in stations}
        errors.append("obs")

    extremes = {}
    for st in stations:
        start = climate_day_start_utc(climate[st], TZ[st])
        end = start + timedelta(days=1)
        hi, hi_ts, hi_valid, n = running_extreme(obs.get(st, []), start, end, False)
        lo, lo_ts, lo_valid, _ = running_extreme(obs.get(st, []), start, end, True)
        extremes[st] = {
            "day": climate[st].isoformat(),
            "n_obs": n,
            "max_f": hi, "max_ts": hi_ts, "max_valid": hi_valid,
            "min_f": lo, "min_ts": lo_ts, "min_valid": lo_valid,
        }

    markets_checked = 0
    same_day = 0
    locks = 0
    logged = 0
    series_ok = 0
    ledger = load_ledger()
    seen = {(r.get("ticker"), r.get("side")) for r in ledger}
    nearmisses = load_nearmisses()
    near_seen = {(r.get("ticker"), r.get("side")) for r in nearmisses}
    near_new = 0
    breakdown = {k: 0 for k in (
        "in_band_80_95", "ask_96_99", "ask_below_80", "ask_none_or_100", "ask_other", "book_error")}

    for series, st in SERIES_STATION.items():
        try:
            ms = fetch_series_markets(series)
            series_ok += 1
        except Exception as e:  # noqa: BLE001
            errors.append(series)
            log(f"markets error {series}: {type(e).__name__}: {e}")
            continue
        is_low = series.startswith("KXLOW")
        day = climate[st]
        ex = extremes[st]
        extreme = ex["min_f"] if is_low else ex["max_f"]
        ext_ts = ex["min_ts"] if is_low else ex["max_ts"]
        for m in ms:
            markets_checked += 1
            if (m.get("status") or "") not in ("active", "open"):
                continue
            ed = event_date(m.get("event_ticker") or "")
            if ed != day:
                continue
            same_day += 1
            lock = locked_side(m, is_low, extreme)
            if not lock:
                continue
            side, level, buffer_f = lock
            locks += 1
            ticker = m.get("ticker")
            try:
                q = orderbook_quotes(ticker)
            except Exception as e:  # noqa: BLE001
                errors.append(ticker)
                breakdown["book_error"] += 1
                log(f"orderbook error {ticker}: {type(e).__name__}: {e}")
                continue
            if side == "yes":
                ask = q["yes_ask_c"]
                bid = q["yes_bid_c"]
                ask_size = q["yes_ask_size"]
            else:
                ask = q["no_ask_c"]
                bid = q["no_bid_c"]
                ask_size = q["no_ask_size"]
            # fall back to market snapshot if book side is empty
            if ask is None:
                ask = dollars_to_cents(m.get("yes_ask_dollars") if side == "yes" else m.get("no_ask_dollars"))
            if bid is None:
                bid = dollars_to_cents(m.get("yes_bid_dollars") if side == "yes" else m.get("no_bid_dollars"))
            bucket = ask_bucket(ask)
            breakdown[bucket] += 1
            if bucket == "ask_96_99" and (ticker, side) not in near_seen:
                nrec = {
                    "ts_ct": iso_ct(),
                    "ts_utc": iso_utc(),
                    "ticker": ticker,
                    "station": "K" + st,
                    "series": series,
                    "side": side,
                    "ask_c": ask,
                    "ask_size": ask_size,
                    "obs_extreme_f": None if extreme is None else round(float(extreme), 2),
                    "lock_level_f": level,
                    "buffer_f": buffer_f,
                    "reason": "ask_96_99",
                }
                append_nearmiss(nrec)
                nearmisses.append(nrec)
                near_seen.add((ticker, side))
                near_new += 1
                log(f"NEARMISS {ticker} {side} ask={ask}c obs={nrec['obs_extreme_f']}F buffer={buffer_f}")
            if (ticker, side) in seen:
                continue
            if ask is None or not (ASK_LO <= ask <= ASK_HI):
                continue
            rec = {
                "ts_ct": iso_ct(),
                "ts_utc": iso_utc(),
                "ticker": ticker,
                "event_ticker": m.get("event_ticker"),
                "series": series,
                "station": "K" + st,
                "climate_day": day.isoformat(),
                "strike_type": m.get("strike_type"),
                "floor_strike": m.get("floor_strike"),
                "cap_strike": m.get("cap_strike"),
                "yes_sub_title": m.get("yes_sub_title"),
                "lock_level_f": level,
                "obs_temp_f": None if extreme is None else round(float(extreme), 2),
                "obs_time_utc": None if ext_ts is None else ext_ts.isoformat(timespec="seconds"),
                "buffer_f": buffer_f,
                "side": side,
                "entry_ask_c": ask,
                "entry_bid_c": bid,
                "ask_size": ask_size,
                "est_taker_fee_c": taker_fee_c(ask),
                "status": "open",
                "shadow": True,
            }
            append_ledger(rec)
            ledger.append(rec)
            seen.add((ticker, side))
            logged += 1
            log(f"SHADOW {ticker} {side} ask={ask}c obs={rec['obs_temp_f']}F buffer={buffer_f}")

    if grade_now:
        ledger = grade(load_ledger())
    else:
        ledger = load_ledger()
    summary = write_summary(ledger, breakdown=breakdown, near_new=near_new)

    station_bits = []
    for st in stations:
        ex = extremes[st]
        station_bits.append(
            f"{st}:{ex['day']} n={ex['n_obs']} max={ex['max_f']} min={ex['min_f']}"
        )
    log(
        f"scan stations={len(stations)} series_ok={series_ok}/{len(SERIES_STATION)} "
        f"markets={markets_checked} same_day_active={same_day} locks={locks} "
        f"new_shadow={logged} ledger={summary['total_logged']} open={summary['open']} "
        f"settled={summary['settled']} errors={len(errors)} "
        f"near_miss_96_99_new={near_new} near_miss_96_99_logged={summary['near_miss_96_99_logged']} "
        f"locks_breakdown=" + ",".join(f"{k}:{v}" for k, v in breakdown.items())
    )
    log("obs " + " | ".join(station_bits))
    return {
        "stations": len(stations),
        "series_ok": series_ok,
        "markets_checked": markets_checked,
        "same_day_active": same_day,
        "locks": locks,
        "new_shadow": logged,
        "near_miss_96_99_new": near_new,
        "locks_breakdown": breakdown,
        "errors": errors,
        "extremes": {st: {k: (v.isoformat() if isinstance(v, datetime) else v)
                          for k, v in extremes[st].items()} for st in stations},
        "summary": {k: summary[k] for k in (
            "total_logged", "open", "settled", "wins", "losses", "win_rate",
            "gross_cents", "net_cents_after_taker_fee")},
    }


def load_state():
    try:
        with open(STATE_PATH) as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}


def save_state(st):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f)
    os.replace(tmp, STATE_PATH)


def _arg_num(flag, default):
    if flag not in sys.argv:
        return default
    i = sys.argv.index(flag)
    if i + 1 >= len(sys.argv):
        raise SystemExit(f"{flag} needs a number")
    return float(sys.argv[i + 1])


def main():
    once = "--once" in sys.argv
    loop_seconds = _arg_num("--loop-seconds", None)
    interval = _arg_num("--interval", POLL_S)
    lock_f = open(LOCK_PATH, "a+")
    try:
        fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("another asos_lock_shadow is already running; exiting")
        return 0
    mode = " (--once)" if once else (f" (--loop-seconds {loop_seconds:g} --interval {interval:g})" if loop_seconds else "")
    log("asos_lock_shadow started read-only shadow" + mode)
    started = time.time()
    scans = 0
    while True:
        try:
            state = load_state()
            last_grade = float(state.get("last_grade_ts") or 0)
            grade_now = once or loop_seconds is not None or (time.time() - last_grade >= GRADE_EVERY_S)
            scan_once(grade_now=grade_now)
            scans += 1
            if grade_now:
                state["last_grade_ts"] = time.time()
                save_state(state)
        except Exception as e:  # noqa: BLE001 - keep the loop alive
            log(f"loop error: {type(e).__name__}: {e}")
        if once:
            return 0
        if loop_seconds is not None:
            # Finish before the next 5-minute cloud trigger. Sleep only if another
            # scan can start before the loop budget is used up.
            if scans >= 4 or time.time() + interval >= started + loop_seconds:
                log(f"loop done scans={scans} elapsed_s={time.time() - started:.0f}")
                return 0
            time.sleep(interval)
            continue
        time.sleep(interval)


if __name__ == "__main__":
    sys.exit(main())
