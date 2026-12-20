#!/usr/bin/env python3
"""sports_scanner.py - STRICTLY READ-ONLY Kalshi sports market scanner.

Part of Roo's 6-slot structure (2 Weather + 2 Invest Perps + 2 Sports). The two Sports
slots are configured as fast in-and-out momentum-style trades ("quick jumpers"):
hourly volatility floor >= 0.80% and tighter volatility-scaled TP/SL suggestions.

Safety:
  * Only HTTP GET on PUBLIC endpoints (Kalshi public REST, ESPN public JSON,
    Polymarket public gamma API). No private keys are loaded, no auth headers.
  * Never places, cancels, or modifies orders. Never fires webhooks.
  * Writes only its own files: sports_state.json (atomic, PID-scoped temp) and
    rejected_setups.jsonl via rejection_log.log_rejection(source="sports_scanner").
  * Logs to stdout (launch with >> sports_scanner.log 2>&1).

Usage:
  python3 sports_scanner.py --once
  python3 sports_scanner.py --interval 1800
"""
import candidate_ranking as crank
import argparse
import gzip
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

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)
try:
    from rejection_log import log_rejection
except Exception:  # pragma: no cover
    def log_rejection(*a, **k):
        return False

STATE_DIR = os.path.join(BASE_DIR, ".state")
STATE_PATH = os.path.join(STATE_DIR, "sports_state.json")
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
ESPN = "https://site.api.espn.com/apis/site/v2/sports"
PM = "https://gamma-api.polymarket.com"
UA = "Mozilla/5.0 (compatible; roo-readonly-sports-scanner/1.0)"
CT = ZoneInfo("America/Chicago")
ET = ZoneInfo("America/New_York")

# Single-game / match-winner series -> external league mapping.
# espn: (sport path, extra query); pm_tag: Polymarket gamma tag; soccer: 3-way.
SERIES = {
    "KXNFLGAME":        {"league": "NFL",   "espn": ("football/nfl", ""), "pm_tag": "nfl", "soccer": False},
    "KXNBAGAME":        {"league": "NBA",   "espn": ("basketball/nba", ""), "pm_tag": "nba", "soccer": False},
    "KXNHLGAME":        {"league": "NHL",   "espn": ("hockey/nhl", ""), "pm_tag": "nhl", "soccer": False},
    "KXNCAAFGAME":      {"league": "NCAAF", "espn": ("football/college-football", "&groups=80"), "pm_tag": "cfb", "soccer": False},
    "KXNCAAMBGAME":     {"league": "NCAAM", "espn": ("basketball/mens-college-basketball", "&groups=50"), "pm_tag": "cbb", "soccer": False},
    "KXNCAAWBGAME":     {"league": "NCAAW", "espn": ("basketball/womens-college-basketball", "&groups=50"), "pm_tag": None, "soccer": False},
    "KXEPLGAME":        {"league": "EPL",   "espn": ("soccer/eng.1", ""), "pm_tag": "epl", "soccer": True},
    "KXLALIGAGAME":     {"league": "LaLiga", "espn": ("soccer/esp.1", ""), "pm_tag": "la-liga", "soccer": True},
    "KXSERIEAGAME":     {"league": "SerieA", "espn": ("soccer/ita.1", ""), "pm_tag": "serie-a", "soccer": True},
    "KXBUNDESLIGAGAME": {"league": "Bundesliga", "espn": ("soccer/ger.1", ""), "pm_tag": "bundesliga", "soccer": True},
    "KXLIGUE1GAME":     {"league": "Ligue1", "espn": ("soccer/fra.1", ""), "pm_tag": "ligue-1", "soccer": True},
    "KXMLSGAME":        {"league": "MLS",   "espn": ("soccer/usa.1", ""), "pm_tag": "mls", "soccer": True},
}

# ---- filters (playbook + Roo's quick-jumper sports slots)
MIN_EDGE_MAKER = 0.05        # net edge after round-trip maker fees
MIN_EDGE_TAKER_WORST = 0.04  # worst-case taker entry edge floor
MAX_SPREAD = 0.05
EXIT_QTY = 10
EXIT_MAX_SLIP = 0.03
MIN_HOURS_TO_START = 2.0
MAX_DAYS_AHEAD = 4.0
MIN_HOURLY_VOL_PCT = 0.80    # quick-jumper hourly volatility floor
MIN_EVENT_VOLUME = 500.0     # skip tiny books
MAX_SOURCE_DISAGREE = 0.06   # external sources must agree within 6c
KELLY_FRACTION = 0.25
MAX_SLOT_FRACTION = 0.15     # cap per sports slot at 15% of Predictions cash
DEFAULT_BANKROLL = 66.28     # last reported Predictions cash (9:25 PM CT); override with --bankroll
HORIZON_H = 2.0              # quick in-and-out horizon for bracket scaling

MONTHS = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}

STOP = {"fc", "afc", "cf", "the", "club", "sc", "de", "city", "town", "united", "and"}


def now_iso():
    return datetime.now(CT).isoformat(timespec="seconds")


def log(msg):
    print(f"[{now_iso()}] {msg}", flush=True)


def fnum(x):
    try:
        if x is None or x == "":
            return None
        v = float(x)
        return v if math.isfinite(v) else None
    except Exception:
        return None


def parse_iso(s):
    if not s:
        return None
    try:
        s = str(s).strip().replace("Z", "+00:00")
        if " " in s and "T" not in s:
            s = s.replace(" ", "T", 1)
        if re.search(r"[+-]\d\d$", s):
            s += ":00"
        d = datetime.fromisoformat(s)
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def http_get_json(url, timeout=25, retries=2):
    if url.startswith(KALSHI):
        path = url[len(KALSHI):]
        if not path.startswith(("/markets", "/series", "/events")) or "/portfolio" in path:
            raise RuntimeError("blocked non-public Kalshi path")
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": UA, "Accept": "application/json", "Accept-Encoding": "gzip"}, method="GET")
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
        except Exception as e:
            last = e
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    raise last


def atomic_write_json(path, obj):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w") as fh:
        json.dump(obj, fh, indent=1, default=str)
    os.replace(tmp, path)


def print_scan_summary(state):
    """Concise stdout summary for GitHub Actions and local --once runs."""
    qualifying = state.get("qualifying") or []
    log("sports scan summary (read-only, no webhook): "
        f"markets={state.get('markets_seen')} events={state.get('events_seen')} "
        f"evaluated={state.get('outcomes_evaluated')} "
        f"ext_fair={state.get('outcomes_with_external_fair')} "
        f"qualifying={state.get('qualifying_count')} "
        f"errors={len(state.get('errors') or [])} "
        f"{state.get('elapsed_sec')}s")
    if qualifying:
        for q in qualifying:
            log(f"  qualifying {q.get('ticker')} {q.get('outcome')} "
                f"edge={q.get('net_edge_maker')} vol={((q.get('volatility') or {}).get('vol_hourly_pct'))}")
    else:
        log("  no qualifying sports setups")


def r4(x):
    return None if x is None else round(float(x), 4)


# ---------------------------------------------------------------- Kalshi public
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
    s = http_get_json(f"{KALSHI}/series/{series}").get("series", {})
    return s.get("fee_type"), fnum(s.get("fee_multiplier")), s.get("title")


def maker_fee(fee_type, mult, p):
    """Maker fee per contract (series-dependent). Sports majors: quadratic_with_maker_fees."""
    if p is None:
        return None
    m = mult if mult is not None else 1.0
    if fee_type == "quadratic_with_maker_fees":
        return 0.0175 * m * p * (1 - p)
    if fee_type == "quadratic":
        return 0.0
    # unknown fee type: assume maker fees apply (conservative)
    return 0.0175 * m * p * (1 - p)


def taker_fee(mult, p):
    if p is None:
        return None
    m = mult if mult is not None else 1.0
    return 0.07 * m * p * (1 - p)


def orderbook(ticker):
    return http_get_json(f"{KALSHI}/markets/{ticker}/orderbook")


def exit_depth(ob, qty=EXIT_QTY, max_slip=EXIT_MAX_SLIP):
    """Depth of YES bids (what a YES holder sells into) within 3c of best YES bid."""
    book = (ob or {}).get("orderbook_fp") or (ob or {}).get("orderbook") or {}
    levels = []
    for lv in book.get("yes_dollars") or []:
        try:
            p, q = float(lv[0]), float(lv[1])
            if p > 0 and q > 0:
                levels.append((p, q))
        except Exception:
            pass
    levels.sort(key=lambda x: -x[0])
    if not levels:
        return {"best_bid": None, "depth_within_3c": 0.0, "exit_ok": False, "reason": "empty_yes_bids"}
    best = levels[0][0]
    within = sum(q for p, q in levels if p >= best - max_slip - 1e-9)
    return {"best_bid": best, "depth_within_3c": round(within, 2), "exit_ok": within + 1e-9 >= qty,
            "reason": "ok" if within + 1e-9 >= qty else f"exit_depth_lt_{qty}"}


def hourly_candles(series, ticker, hours=48):
    end = int(time.time())
    start = end - hours * 3600
    d = http_get_json(f"{KALSHI}/series/{series}/markets/{ticker}/candlesticks?"
                      + urllib.parse.urlencode({"start_ts": start, "end_ts": end, "period_interval": 60}))
    mids = []
    for c in d.get("candlesticks", []):
        b = fnum((c.get("yes_bid") or {}).get("close_dollars"))
        a = fnum((c.get("yes_ask") or {}).get("close_dollars"))
        if b is not None and a is not None and 0 < b <= a < 1:
            mids.append((c.get("end_period_ts"), (a + b) / 2.0))
        else:
            p = fnum((c.get("price") or {}).get("close_dollars"))
            if p is not None and 0 < p < 1:
                mids.append((c.get("end_period_ts"), p))
    return mids


def vol_metrics(mids):
    """Hourly volatility of YES mid. Headline = max(realized 24h RMS, EWMA lambda=0.94),
    same convention as the perps fast-mover slot. Also reports hourly move in cents."""
    px = [p for _, p in mids]
    if len(px) < 7:
        return {"n_hours": len(px), "vol_hourly_pct": None, "reason": "insufficient_candles"}
    rets = [math.log(px[i] / px[i - 1]) for i in range(1, len(px)) if px[i] > 0 and px[i - 1] > 0]
    diffs_c = [abs(px[i] - px[i - 1]) * 100 for i in range(1, len(px))]
    r24 = rets[-24:]
    realized = math.sqrt(sum(x * x for x in r24) / len(r24)) if r24 else 0.0
    var = sum(x * x for x in rets[:min(24, len(rets))]) / max(1, min(24, len(rets)))
    for x in rets:
        var = 0.94 * var + 0.06 * x * x
    ewma = math.sqrt(max(var, 0.0))
    head = max(realized, ewma)
    last = px[-1]
    chg6 = (px[-1] - px[-7]) / px[-7] * 100 if len(px) >= 7 else None
    chg24 = (px[-1] - px[-25]) / px[-25] * 100 if len(px) >= 25 else (px[-1] - px[0]) / px[0] * 100
    return {
        "n_hours": len(px),
        "realized_vol_24h_hourly_pct": round(realized * 100, 4),
        "ewma_vol_hourly_pct": round(ewma * 100, 4),
        "vol_hourly_pct": round(head * 100, 4),
        "vol_hourly_cents": round(head * last * 100, 3),
        "avg_abs_hourly_move_cents_24h": round(sum(diffs_c[-24:]) / len(diffs_c[-24:]), 3),
        "chg_6h_pct": round(chg6, 3) if chg6 is not None else None,
        "chg_window_pct": round(chg24, 3),
        "last_mid": round(last, 4),
    }


def suggest_bracket(entry, vol_hourly_pct, fee_type, mult):
    """Tighter volatility-scaled quick-jumper bracket for a YES (long contract) entry.
    SL distance = 1.5 * sigma_hourly * sqrt(HORIZON_H) (relative), floored at 3c / 4%,
    capped at 12%. TP = 1.5x SL distance, floored so TP clears round-trip maker fees + 2c."""
    if not entry or not vol_hourly_pct:
        return None
    sig = vol_hourly_pct / 100.0
    sl_rel = 1.5 * sig * math.sqrt(HORIZON_H)
    sl_dist = max(entry * sl_rel, 0.03, entry * 0.04)
    sl_dist = min(sl_dist, entry * 0.12 if entry * 0.12 > 0.03 else 0.03, 0.12)
    tp_dist = 1.5 * sl_dist
    tp = min(0.99, entry + tp_dist)
    sl = max(0.01, entry - sl_dist)
    tp = math.floor(tp * 100 + 1e-9) / 100.0
    sl = math.ceil(sl * 100 - 1e-9) / 100.0
    rt_fee = (maker_fee(fee_type, mult, entry) or 0) + (maker_fee(fee_type, mult, tp) or 0)
    min_tp = math.ceil((entry + rt_fee + 0.02) * 100 - 1e-9) / 100.0
    if tp < min_tp:
        tp = min(0.99, min_tp)
    return {
        "entry_post_only": r4(entry),
        "take_profit_gtc_post_only": r4(tp),
        "stop_loss_watch": r4(sl),
        "tp_gain_cents": round((tp - entry) * 100, 2),
        "sl_loss_cents": round((entry - sl) * 100, 2),
        "roundtrip_maker_fee_cents": round(rt_fee * 100, 3),
        "net_tp_after_fees_cents": round((tp - entry - rt_fee) * 100, 2),
        "reward_risk": round((tp - entry) / (entry - sl), 2) if entry > sl else None,
        "horizon_h": HORIZON_H,
        "note": "suggestion only; scanner is read-only and places nothing",
    }


def quarter_kelly(p, cost, bankroll):
    if p is None or cost is None or cost <= 0 or cost >= 1:
        return {"kelly_full": None, "contracts": 0}
    f = (p - cost) / (1 - cost)
    if f <= 0:
        return {"kelly_full": round(f, 4), "quarter_kelly_fraction": 0.0, "contracts": 0, "stake_usd": 0.0}
    qf = min(KELLY_FRACTION * f, MAX_SLOT_FRACTION)
    stake = qf * bankroll
    n = int(stake // cost)
    return {"kelly_full": round(f, 4), "quarter_kelly_fraction": round(KELLY_FRACTION * f, 4),
            "capped_fraction": round(qf, 4), "contracts": n, "stake_usd": round(n * cost, 2),
            "bankroll_usd": bankroll}


# ---------------------------------------------------------------- name matching
def norm_tokens(s):
    s = (s or "").lower().replace("&", " and ").replace("st.", "state")
    s = re.sub(r"[^a-z0-9 ]", " ", s)
    return [t for t in s.split() if t and t not in STOP]


def team_match(kalshi_name, comp_team):
    """Does a Kalshi yes_sub_title refer to this ESPN/Polymarket team?"""
    kt = norm_tokens(kalshi_name)
    if not kt:
        return 0
    names = [comp_team.get(k) for k in ("displayName", "shortDisplayName", "location", "name", "abbreviation")]
    best = 0
    cand_sets = [set(norm_tokens(n)) for n in names if n]
    all_tokens = set().union(*cand_sets) if cand_sets else set()
    kset = set(kt)
    if kset <= all_tokens:
        best = 3 if len(kset) >= 1 else 0
        # prefer exact short-name equality
        for cs in cand_sets:
            if cs == kset:
                best = 4
    elif len(kset & all_tokens) >= 1 and len(kset) > 1:
        best = 1
    # abbreviation equality
    ab = (comp_team.get("abbreviation") or "").lower()
    if ab and kalshi_name and kalshi_name.lower() == ab:
        best = max(best, 3)
    return best


def ticker_date(event_ticker):
    m = re.search(r"-(\d{2})([A-Z]{3})(\d{2})", event_ticker or "")
    if not m:
        return None
    try:
        return datetime(2000 + int(m.group(1)), MONTHS[m.group(2)], int(m.group(3))).date()
    except Exception:
        return None


# ---------------------------------------------------------------- external feeds
def american_to_prob(o):
    o = fnum(o)
    if o is None or o == 0:
        return None
    return 100.0 / (o + 100.0) if o > 0 else (-o) / (-o + 100.0)


def espn_games(series, days, status):
    cfg = SERIES[series]
    path, extra = cfg["espn"]
    games = []
    today_et = datetime.now(ET).date()
    for i in range(days + 1):
        d = today_et + timedelta(days=i)
        url = f"{ESPN}/{path}/scoreboard?dates={d.strftime('%Y%m%d')}{extra}"
        try:
            data = http_get_json(url)
            status["espn_scoreboard_ok"] = status.get("espn_scoreboard_ok", 0) + 1
        except Exception as e:
            status.setdefault("errors", []).append(f"espn {series} {d}: {e}")
            continue
        for e in data.get("events", []):
            c = (e.get("competitions") or [{}])[0]
            comps = c.get("competitors") or []
            home = next((x for x in comps if x.get("homeAway") == "home"), None)
            away = next((x for x in comps if x.get("homeAway") == "away"), None)
            if not home or not away:
                continue
            g = {
                "id": e.get("id"), "name": e.get("name"), "start": parse_iso(e.get("date")),
                "status": ((c.get("status") or {}).get("type") or {}).get("name"),
                "home": home.get("team") or {}, "away": away.get("team") or {},
                "dk": None, "dk_raw": None,
            }
            for o in [x for x in (c.get("odds") or []) if isinstance(x, dict)]:
                ml = o.get("moneyline") or {}
                def close(side):
                    v = ml.get(side) or {}
                    return ((v.get("close") or {}).get("odds")) or ((v.get("open") or {}).get("odds"))
                ph, pa = american_to_prob(close("home")), american_to_prob(close("away"))
                pd = american_to_prob(close("draw")) if cfg["soccer"] else None
                if ph and pa and (pd or not cfg["soccer"]):
                    tot = ph + pa + (pd or 0)
                    g["dk"] = {"home": ph / tot, "away": pa / tot, "draw": (pd / tot) if pd else None}
                    g["dk_raw"] = {"home": close("home"), "away": close("away"),
                                   "draw": close("draw") if cfg["soccer"] else None,
                                   "provider": (o.get("provider") or {}).get("name"), "overround": round(tot, 4)}
                    break
            games.append(g)
    return games


def espn_summary_info(series, event_id):
    """ESPN public summary: Matchup Predictor (model) + pickcenter DraftKings moneylines (fallback)."""
    path, _ = SERIES[series]["espn"]
    cfg = SERIES[series]
    out = {"predictor": None, "dk": None, "dk_raw": None}
    try:
        s = http_get_json(f"{ESPN}/{path}/summary?event={event_id}")
    except Exception:
        return out
    pr = s.get("predictor") or {}
    h = fnum((pr.get("homeTeam") or {}).get("gameProjection"))
    a = fnum((pr.get("awayTeam") or {}).get("gameProjection"))
    if h is not None and a is not None and not cfg["soccer"]:
        out["predictor"] = {"home": h / 100.0, "away": a / 100.0}
    for o in [x for x in (s.get("pickcenter") or []) if isinstance(x, dict)]:
        def ml(side):
            v = o.get(side) or {}
            if v.get("moneyLine") is not None:
                return v.get("moneyLine")
            m = (o.get("moneyline") or {}).get(side) or {}
            return ((m.get("close") or {}).get("odds")) or ((m.get("open") or {}).get("odds"))
        rh = ml("homeTeamOdds") if ml("homeTeamOdds") is not None else ml("home")
        ra = ml("awayTeamOdds") if ml("awayTeamOdds") is not None else ml("away")
        rd = (o.get("drawOdds") or {}).get("moneyLine") if cfg["soccer"] else None
        ph, pa, pd = american_to_prob(rh), american_to_prob(ra), american_to_prob(rd) if cfg["soccer"] else None
        if ph and pa and (pd or not cfg["soccer"]):
            tot = ph + pa + (pd or 0)
            out["dk"] = {"home": ph / tot, "away": pa / tot, "draw": (pd / tot) if pd else None}
            out["dk_raw"] = {"home": rh, "away": ra, "draw": rd, "provider": (o.get("provider") or {}).get("name"),
                             "overround": round(tot, 4), "via": "espn_summary_pickcenter"}
            break
    return out


def pm_games(series, status):
    tag = SERIES[series].get("pm_tag")
    if not tag:
        return []
    since = (datetime.now(timezone.utc) - timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M:%SZ")
    out = []
    for off in (0, 100, 200):
        q = {"limit": 100, "active": "true", "closed": "false", "tag_slug": tag,
             "order": "startTime", "ascending": "true", "start_time_min": since, "offset": off}
        try:
            data = http_get_json(f"{PM}/events?" + urllib.parse.urlencode(q))
            status["polymarket_ok"] = status.get("polymarket_ok", 0) + 1
        except Exception as e:
            status.setdefault("errors", []).append(f"polymarket {series}: {e}")
            break
        if not isinstance(data, list) or not data:
            break
        for e in data:
            if " - " in (e.get("title") or ""):
                continue  # props / more-markets sub-events
            mls = [m for m in e.get("markets", []) if m.get("sportsMarketType") == "moneyline"]
            if not mls:
                continue
            start = parse_iso(e.get("startTime"))
            probs = {}
            if SERIES[series]["soccer"]:
                for m in mls:
                    try:
                        outs = json.loads(m.get("outcomes") or "[]")
                        pr = json.loads(m.get("outcomePrices") or "[]")
                        yes = float(pr[outs.index("Yes")]) if "Yes" in outs else None
                    except Exception:
                        yes = None
                    b, a = fnum(m.get("bestBid")), fnum(m.get("bestAsk"))
                    mid = (a + b) / 2 if (a is not None and b is not None) else yes
                    if mid is None:
                        continue
                    gt = m.get("groupItemTitle") or m.get("question") or ""
                    key = "draw" if gt.lower().startswith("draw") else gt
                    probs[key] = mid
                if len(probs) != 3 or "draw" not in probs:
                    continue
                tot = sum(probs.values())
                if tot <= 0:
                    continue
                probs = {k: v / tot for k, v in probs.items()}
                out.append({"title": e.get("title"), "start": start, "soccer_probs": probs,
                            "teams": [k for k in probs if k != "draw"]})
            else:
                m = mls[0]
                try:
                    outs = json.loads(m.get("outcomes") or "[]")
                    pr = [float(x) for x in json.loads(m.get("outcomePrices") or "[]")]
                except Exception:
                    continue
                if len(outs) != 2 or len(pr) != 2:
                    continue
                b, a = fnum(m.get("bestBid")), fnum(m.get("bestAsk"))
                if a is not None and b is not None and a - b <= 0.05:
                    p0 = (a + b) / 2
                    pr = [p0, 1 - p0]
                tot = sum(pr)
                if tot <= 0 or max(pr) >= 0.995 or min(pr) <= 0.005:
                    continue  # resolved/degenerate
                out.append({"title": e.get("title"), "start": start,
                            "probs": {outs[0]: pr[0] / tot, outs[1]: pr[1] / tot}})
        if len(data) < 100:
            break
    return out


def alias_score(kalshi_name, pm_name, espn_team=None):
    """Score how well a Polymarket outcome name refers to the Kalshi outcome.
    Polymarket often uses nicknames ('Bears', 'Trail Blazers'), so also compare
    against the matched ESPN team's names."""
    best = team_match(kalshi_name, {"displayName": pm_name, "shortDisplayName": pm_name})
    if espn_team:
        pt = set(norm_tokens(pm_name))
        if pt:
            for k in ("displayName", "shortDisplayName", "name", "location", "abbreviation"):
                et = set(norm_tokens(espn_team.get(k)))
                if et and (pt <= et or et <= pt):
                    best = max(best, 3)
    return best


def pm_prob_for(pm_list, soccer, team_name_kalshi, opp_name_kalshi, is_tie, start, espn_team=None, espn_opp=None,
                espn_teams_tie=None):
    """Find Polymarket probability for the Kalshi outcome."""
    for g in pm_list:
        if start and g.get("start") and abs((g["start"] - start).total_seconds()) > 20 * 3600:
            continue
        if soccer:
            teams = g["teams"]
            if is_tie:
                t0, t1 = espn_teams_tie or (None, None)
                hits = 0
                for kn, et in ((team_name_kalshi, t0), (opp_name_kalshi, t1)):
                    if any(alias_score(kn, t, et) >= 3 for t in teams):
                        hits += 1
                if hits == 2:
                    return g["soccer_probs"]["draw"], g["title"]
                continue
            for t in teams:
                if alias_score(team_name_kalshi, t, espn_team) >= 3:
                    others = [x for x in teams if x != t]
                    if others and alias_score(opp_name_kalshi, others[0], espn_opp) >= 2:
                        return g["soccer_probs"][t], g["title"]
        else:
            probs = g["probs"]
            names = list(probs)
            for n in names:
                o = [x for x in names if x != n][0]
                if alias_score(team_name_kalshi, n, espn_team) >= 3 and alias_score(opp_name_kalshi, o, espn_opp) >= 2:
                    return probs[n], g["title"]
    return None, None


# ---------------------------------------------------------------- scan
def run_scan(bankroll):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    errors = []
    feed_status = {"errors": errors}
    series_info = {}
    all_rows = []
    qualifying = []
    near_misses = []
    evaluated_rows = []
    skipped = {}
    markets_seen = 0
    events_seen = 0
    matched_external = 0

    def skip(reason):
        skipped[reason] = skipped.get(reason, 0) + 1

    for series, cfg in SERIES.items():
        try:
            fee_type, mult, title = kalshi_series_fee(series)
        except Exception as e:
            errors.append(f"series {series}: {e}")
            fee_type, mult, title = None, None, None
        try:
            ms = kalshi_markets(series)
        except Exception as e:
            errors.append(f"markets {series}: {e}")
            continue
        markets_seen += len(ms)
        series_info[series] = {
            "league": cfg["league"], "title": title, "fee_type": fee_type, "fee_multiplier": mult,
            "maker_fee_formula": ("0.0175*mult*P*(1-P)" if fee_type == "quadratic_with_maker_fees" else
                                  "0 (quadratic, no maker fee)" if fee_type == "quadratic" else "unknown->assume maker fee"),
            "taker_fee_formula": "0.07*mult*P*(1-P)",
            "maker_fee_at_50c": r4(maker_fee(fee_type, mult, 0.5)),
            "taker_fee_at_50c": r4(taker_fee(mult, 0.5)),
            "open_markets": len(ms),
        }
        if not ms:
            continue
        espn = espn_games(series, int(MAX_DAYS_AHEAD) + 1, feed_status)
        pm = pm_games(series, feed_status)
        events = {}
        for m in ms:
            events.setdefault(m.get("event_ticker"), []).append(m)
        events_seen += len(events)

        for ev, mlist in events.items():
            tdate = ticker_date(ev)
            legs = []
            for m in mlist:
                suffix = m["ticker"].split("-")[-1]
                legs.append({"m": m, "suffix": suffix, "name": m.get("yes_sub_title") or suffix,
                             "is_tie": suffix.upper() in ("TIE", "DRAW")})
            teams = [l for l in legs if not l["is_tie"]]
            if len(teams) != 2:
                skip("not_two_team_event")
                continue
            # match ESPN game by date (ET) + both team names
            gmatch = None
            for g in espn:
                if not g["start"]:
                    continue
                gd = g["start"].astimezone(ET).date()
                if tdate and abs((gd - tdate).days) > 1:
                    continue
                a, b = teams[0]["name"], teams[1]["name"]
                s_direct = min(team_match(a, g["home"]), team_match(b, g["away"]))
                s_swap = min(team_match(a, g["away"]), team_match(b, g["home"]))
                if max(s_direct, s_swap) >= 3:
                    gmatch = (g, s_direct >= s_swap)
                    break
            start = gmatch[0]["start"] if gmatch else None
            occ = parse_iso(mlist[0].get("occurrence_datetime"))
            start_src = "espn"
            if start is None and occ is not None:
                # occurrence_datetime is ~3h after kickoff on Kalshi game markets; conservative fallback
                start = occ - timedelta(hours=3)
                start_src = "kalshi_occurrence_minus_3h_estimate"
            hours_to_start = (start - now).total_seconds() / 3600 if start else None
            live = bool(gmatch and gmatch[0]["status"] not in (None, "STATUS_SCHEDULED"))
            summary = None
            ev_vol = sum(fnum(x["m"].get("volume_fp")) or 0 for x in legs)

            for leg in legs:
                m = leg["m"]
                t = m["ticker"]
                yb, ya = fnum(m.get("yes_bid_dollars")), fnum(m.get("yes_ask_dollars"))
                base = {
                    "ticker": t, "event_ticker": ev, "series": series, "league": cfg["league"],
                    "outcome": leg["name"], "yes_bid": yb, "yes_ask": ya,
                    "spread": r4(ya - yb) if (ya is not None and yb is not None) else None,
                    "volume": r4(fnum(m.get("volume_fp")) or 0), "event_volume": r4(ev_vol),
                    "fee_type": fee_type, "fee_multiplier": mult,
                    "start_time_utc": start.isoformat() if start else None,
                    "start_time_ct": start.astimezone(CT).strftime("%a %b %d %I:%M %p CT") if start else None,
                    "start_source": start_src,
                    "hours_to_start": round(hours_to_start, 2) if hours_to_start is not None else None,
                    "espn_game": gmatch[0]["name"] if gmatch else None,
                    "espn_status": gmatch[0]["status"] if gmatch else None,
                }
                if yb is None or ya is None or yb <= 0 or ya >= 1 or ya <= yb:
                    skip("no_two_sided_quote")
                    base["skip"] = "no_two_sided_quote"
                    all_rows.append(base)
                    continue
                base["maker_fee_at_bid"] = r4(maker_fee(fee_type, mult, yb))
                base["taker_fee_at_ask"] = r4(taker_fee(mult, ya))
                base["roundtrip_maker_fee_at_bid"] = r4(2 * (maker_fee(fee_type, mult, yb) or 0))
                if live or (hours_to_start is not None and hours_to_start < MIN_HOURS_TO_START):
                    skip("started_or_within_2h")
                    base["skip"] = "started_or_within_2h"
                    all_rows.append(base)
                    continue
                if hours_to_start is not None and hours_to_start > MAX_DAYS_AHEAD * 24:
                    skip("more_than_4d_out")
                    base["skip"] = "more_than_4d_out"
                    all_rows.append(base)
                    continue
                if ev_vol < MIN_EVENT_VOLUME:
                    skip("tiny_book_event_volume")
                    base["skip"] = "tiny_book_event_volume"
                    all_rows.append(base)
                    continue

                # ---- external fair value (YES of this outcome)
                srcs = {}
                espn_team = espn_opp = None
                tie_espn = None
                if gmatch:
                    g, direct = gmatch
                    if summary is None:
                        summary = espn_summary_info(series, g["id"])
                        if not g.get("dk") and summary.get("dk"):
                            g["dk"] = summary["dk"]
                            g["dk_raw"] = summary["dk_raw"]
                    # map Kalshi team legs to ESPN home/away
                    def is_home(nm):
                        return team_match(nm, g["home"]) >= team_match(nm, g["away"])
                    tie_espn = (g["home"], g["away"])
                    if leg["is_tie"]:
                        if g.get("dk") and g["dk"].get("draw") is not None:
                            srcs["espn_draftkings_devig"] = g["dk"]["draw"]
                    else:
                        side_home = is_home(leg["name"])
                        key = "home" if side_home else "away"
                        espn_team = g["home"] if side_home else g["away"]
                        espn_opp = g["away"] if side_home else g["home"]
                        if g.get("dk"):
                            srcs["espn_draftkings_devig"] = g["dk"][key]
                        pred = summary.get("predictor")
                        if pred and not cfg["soccer"]:
                            srcs["espn_matchup_predictor"] = pred[key]
                    if g.get("dk_raw"):
                        base["draftkings_moneylines"] = g["dk_raw"]
                opp = [x for x in teams if x is not leg]
                opp_name = opp[0]["name"] if opp else ""
                if gmatch and opp and not leg["is_tie"] and espn_opp is None:
                    pass
                if cfg["soccer"] and leg["is_tie"]:
                    if gmatch and tie_espn is None:
                        tie_espn = (gmatch[0]["home"], gmatch[0]["away"])
                    # tie: pass both Kalshi team names with their ESPN teams
                    t0n, t1n = teams[0]["name"], teams[1]["name"]
                    te = None
                    if tie_espn:
                        h, a = tie_espn
                        te = (h, a) if team_match(t0n, h) >= team_match(t0n, a) else (a, h)
                    p_pm, pm_title = pm_prob_for(pm, True, t0n, t1n, True, start, espn_teams_tie=te)
                else:
                    if opp and gmatch and espn_opp is None:
                        g = gmatch[0]
                        espn_opp = g["home"] if team_match(opp_name, g["home"]) >= team_match(opp_name, g["away"]) else g["away"]
                    p_pm, pm_title = pm_prob_for(pm, cfg["soccer"], leg["name"], opp_name, False, start,
                                                 espn_team=espn_team, espn_opp=espn_opp)
                if p_pm is not None:
                    srcs["polymarket_mid"] = p_pm
                    base["polymarket_event"] = pm_title
                base["external_sources"] = {k: r4(v) for k, v in srcs.items()}

                # consensus: market-based sources (DK devig, Polymarket) are primary;
                # ESPN predictor (model) only confirms / is fallback when no market source.
                market_srcs = {k: v for k, v in srcs.items() if k in ("espn_draftkings_devig", "polymarket_mid")}
                fair = None
                fair_basis = None
                disagree = None
                if market_srcs:
                    vals = list(market_srcs.values())
                    disagree = max(vals) - min(vals)
                    fair = sum(vals) / len(vals)
                    fair_basis = "+".join(sorted(market_srcs))
                elif "espn_matchup_predictor" in srcs:
                    fair = srcs["espn_matchup_predictor"]
                    fair_basis = "espn_matchup_predictor_only"
                if fair is not None:
                    matched_external += 1
                base["fair_yes"] = r4(fair)
                base["fair_basis"] = fair_basis
                base["source_disagreement"] = r4(disagree)

                # ---- volatility (quick-jumper)
                try:
                    vm = vol_metrics(hourly_candles(series, t))
                except Exception as e:
                    vm = {"vol_hourly_pct": None, "reason": f"candles_error: {e}"}
                base["volatility"] = vm

                # ---- exit depth
                try:
                    ed = exit_depth(orderbook(t))
                except Exception as e:
                    ed = {"exit_ok": False, "reason": f"orderbook_error: {e}", "depth_within_3c": None}
                base["exit_depth"] = ed

                spread = ya - yb
                reasons = []
                if fair is None:
                    reasons.append("no_external_match")
                else:
                    mf_in = maker_fee(fee_type, mult, yb) or 0
                    # exit at fair-ish TP approximated by maker exit fee at fair
                    mf_out = maker_fee(fee_type, mult, min(max(fair, 0.01), 0.99)) or 0
                    rt_maker = mf_in + mf_out
                    net_maker = fair - yb - rt_maker
                    tf = taker_fee(mult, ya) or 0
                    net_taker = fair - ya - tf - mf_out
                    base.update({
                        "maker_entry_price": yb,
                        "entry_maker_fee": r4(mf_in),
                        "exit_maker_fee_at_fair": r4(mf_out),
                        "roundtrip_maker_fee": r4(rt_maker),
                        "net_edge_maker": r4(net_maker),
                        "gross_edge_vs_bid": r4(fair - yb),
                        "taker_fee_at_ask": r4(tf),
                        "worst_case_taker_net_edge": r4(net_taker),
                    })
                    if fair_basis == "espn_matchup_predictor_only":
                        reasons.append("only_model_predictor_no_market_consensus")
                    if disagree is not None and disagree > MAX_SOURCE_DISAGREE:
                        reasons.append("external_sources_disagree")
                    if net_maker < MIN_EDGE_MAKER:
                        reasons.append("maker_net_edge_lt_5c")
                    if net_taker < MIN_EDGE_TAKER_WORST:
                        reasons.append("worst_case_taker_edge_lt_4c")
                    kelly_cost = yb + mf_in
                    base["sizing_quarter_kelly"] = quarter_kelly(fair, kelly_cost, bankroll)
                if spread > MAX_SPREAD + 1e-9:
                    reasons.append("spread_gt_5c")
                if not ed.get("exit_ok"):
                    reasons.append("exit_depth_fail")
                vh = vm.get("vol_hourly_pct")
                if vh is None:
                    reasons.append("volatility_unavailable")
                elif vh < MIN_HOURLY_VOL_PCT:
                    reasons.append("hourly_vol_lt_0.80pct")
                base["suggested_bracket"] = suggest_bracket(yb, vh, fee_type, mult)
                base["reject_reasons"] = reasons
                all_rows.append(base)
                evaluated_rows.append(base)
                if not reasons:
                    q = dict(base)
                    q["side"] = "YES"
                    q["qualifies"] = True
                    qualifying.append(q)
                else:
                    if fair is not None and base.get("net_edge_maker") is not None:
                        near_misses.append(base)
                    for rr in reasons:
                        if rr in ("no_external_match",):
                            continue
                        log_rejection("sports_scanner", t, "YES", yb, rr, {
                            "fair_yes": base.get("fair_yes"), "net_edge_maker": base.get("net_edge_maker"),
                            "spread": base.get("spread"), "vol_hourly_pct": vh,
                            "exit_depth": ed.get("depth_within_3c"), "league": cfg["league"]})

    # Rank by agreement among external price sources, then lower disagreement, then edge.
    # Ranking changes order only; it does not reject any candidate.
    for r in qualifying:
        r["agreement"] = crank.sports_agreement(r)
    qualifying.sort(key=crank.sports_rank_key)
    crank.number_ranks(qualifying)
    # one setup per event (avoid correlated legs of the same game)
    seen_ev, dedup = set(), []
    for q in qualifying:
        if q["event_ticker"] in seen_ev:
            continue
        seen_ev.add(q["event_ticker"])
        dedup.append(q)
    qualifying = dedup[:2] if len(dedup) > 2 else dedup  # 2 sports slots

    upcoming = [r for r in all_rows if not r.get("skip") or r.get("skip") == "no_two_sided_quote"]
    upcoming = [r for r in upcoming if r.get("hours_to_start") is None or r["hours_to_start"] >= MIN_HOURS_TO_START]
    liquid = sorted(upcoming, key=lambda r: -(r.get("event_volume") or 0))[:20]
    watch_keys = ["ticker", "league", "outcome", "yes_bid", "yes_ask", "spread", "volume", "event_volume",
                  "fee_type", "fee_multiplier", "maker_fee_at_bid", "taker_fee_at_ask", "roundtrip_maker_fee_at_bid",
                  "start_time_ct", "hours_to_start", "espn_game", "espn_status", "external_sources", "fair_yes",
                  "fair_basis", "net_edge_maker", "worst_case_taker_net_edge", "volatility", "exit_depth",
                  "suggested_bracket", "reject_reasons", "skip", "agreement"]
    liquid_watchlist = [{k: r.get(k) for k in watch_keys if k in r} for r in liquid]
    nm_keys = watch_keys + ["sizing_quarter_kelly", "source_disagreement", "polymarket_event", "draftkings_moneylines"]
    consensus_rows = [r for r in evaluated_rows if r.get("fair_basis") and r["fair_basis"] != "espn_matchup_predictor_only"]
    for r in consensus_rows:
        r["agreement"] = crank.sports_agreement(r)
    consensus_rows.sort(key=crank.sports_rank_key)
    near = [{k: r.get(k) for k in nm_keys if k in r} for r in consensus_rows[:15]]
    pred_rows = [r for r in evaluated_rows if r.get("fair_basis") == "espn_matchup_predictor_only"]
    pred_rows.sort(key=lambda r: -(r.get("net_edge_maker") if r.get("net_edge_maker") is not None else -9))
    pred_only = [{k: r.get(k) for k in nm_keys if k in r} for r in pred_rows[:10]]
    basis_counts = {}
    league_counts = {}
    for r in evaluated_rows:
        b = r.get("fair_basis") or "none"
        basis_counts[b] = basis_counts.get(b, 0) + 1
        lc = league_counts.setdefault(r["league"], {"evaluated": 0, "market_consensus": 0, "predictor_only": 0, "no_external": 0})
        lc["evaluated"] += 1
        lc["market_consensus" if b not in ("none", "espn_matchup_predictor_only") else ("predictor_only" if b == "espn_matchup_predictor_only" else "no_external")] += 1
    reject_counts = {}
    for r in evaluated_rows:
        for rr in r.get("reject_reasons") or []:
            reject_counts[rr] = reject_counts.get(rr, 0) + 1
    evaluated_compact = [{k: r.get(k) for k in nm_keys if k in r} for r in
                         sorted(evaluated_rows, key=lambda r: (r["league"], -(r.get("event_volume") or 0)))]

    vol_pass = sum(1 for r in all_rows if (r.get("volatility") or {}).get("vol_hourly_pct") is not None
                   and r["volatility"]["vol_hourly_pct"] >= MIN_HOURLY_VOL_PCT)
    vol_eval = sum(1 for r in all_rows if (r.get("volatility") or {}).get("vol_hourly_pct") is not None)
    state = {
        "ts": now_iso(),
        "read_only": True,
        "orders_placed": 0,
        "webhooks_fired": 0,
        "auto_entry": "disabled until Roo confirms the sports playbook",
        "slot_structure": {"weather": 2, "invest_perps": 2, "sports": 2, "max_concurrent": 6,
                           "sports_style": "fast in-and-out momentum ('quick jumpers')"},
        "criteria": {
            "min_net_edge_after_roundtrip_maker_fees": MIN_EDGE_MAKER,
            "min_worst_case_taker_edge": MIN_EDGE_TAKER_WORST,
            "max_spread": MAX_SPREAD,
            "exit_depth": f">= {EXIT_QTY} contracts within 3c of best YES bid",
            "min_hours_to_start": MIN_HOURS_TO_START,
            "max_days_ahead": MAX_DAYS_AHEAD,
            "min_hourly_vol_pct": MIN_HOURLY_VOL_PCT,
            "min_event_volume": MIN_EVENT_VOLUME,
            "sizing": "1/4 Kelly capped at 15% of Predictions cash",
            "bankroll_usd": bankroll,
            "external_fair": "avg of vig-free ESPN DraftKings moneyline and Polymarket mid; sources must agree within 6c; ESPN predictor only as confirmation/fallback (never qualifies alone)",
        },
        "feeds": {
            "kalshi": "public REST api.elections.kalshi.com/trade-api/v2 (markets, series, orderbook, candlesticks)",
            "espn_scoreboard_calls_ok": feed_status.get("espn_scoreboard_ok", 0),
            "polymarket_calls_ok": feed_status.get("polymarket_ok", 0),
        },
        "series": series_info,
        "markets_seen": markets_seen,
        "events_seen": events_seen,
        "outcomes_evaluated": sum(1 for r in all_rows if "reject_reasons" in r),
        "outcomes_with_external_fair": matched_external,
        "volatility_evaluated": vol_eval,
        "volatility_passes_0_80pct": vol_pass,
        "skipped": skipped,
        "qualifying_count": len(qualifying),
        "qualifying": qualifying,
        "fair_basis_counts": basis_counts,
        "league_counts": league_counts,
        "reject_reason_counts": reject_counts,
        "top_market_consensus_candidates": near,
        "predictor_only_candidates_not_eligible": pred_only,
        "evaluated_outcomes": evaluated_compact,
        "liquid_watchlist": liquid_watchlist,
        "errors": errors,
        "elapsed_sec": round(time.time() - t0, 1),
    }
    atomic_write_json(STATE_PATH, state)
    log(f"scan done: markets={markets_seen} events={events_seen} evaluated={state['outcomes_evaluated']} "
        f"ext_fair={matched_external} vol_pass={vol_pass}/{vol_eval} qualifying={len(qualifying)} "
        f"errors={len(errors)} {state['elapsed_sec']}s")
    return state


def main():
    ap = argparse.ArgumentParser(description="Read-only Kalshi sports scanner")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--no-webhook", "--dry-run", dest="no_webhook", action="store_true",
                    help="accepted for CLI compatibility; sports scanner never fires webhooks")
    ap.add_argument("--interval", type=int, default=1800)
    ap.add_argument("--bankroll", type=float, default=DEFAULT_BANKROLL)
    a = ap.parse_args()
    log(f"sports_scanner start (STRICTLY read-only, no orders, no webhooks) once={a.once} "
        f"no_webhook={a.no_webhook} interval={a.interval}s pid={os.getpid()}")
    while True:
        try:
            state = run_scan(a.bankroll)
            print_scan_summary(state)
        except Exception as e:
            log(f"scan error: {type(e).__name__}: {e}")
            if a.once:
                raise
        if a.once:
            break
        time.sleep(max(60, a.interval))


if __name__ == "__main__":
    main()
