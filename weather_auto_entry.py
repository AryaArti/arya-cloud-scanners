#!/usr/bin/env python3
"""Zero-token Kalshi weather auto-entry (cloud port of the local daemon, 2026-12-22).

Runs in GitHub Actions right after scout_scanner.py (weather-and-forecast.yml). Paths are
repo-relative and overridable via env: SCOUT_PATH, WATCH_CONFIG_PATH, CALIBRATION_PATH,
WEATHER_AUTO_ENTRY_PAUSE_PATH. Needs KALSHI_API_KEY_ID / KALSHI_PRIVATE_KEY in env.

Reads scout_state.json (written by scout_scanner.py), and for each qualifying setup that
passes every hard rule, places a post-only GTC maker entry and registers the take-profit
(entry + 5c for wide temperature or early-open entries, otherwise + 3c, auto_park_tp)
in watch_config.json so live_watcher parks the exit.

Hard rules enforced here (Kable's weather rules):
  * no "-B" bracket markets; only -T threshold temp markets (KXLOWT/KXHIGH) or KXRAIN
  * KXLOWT/KXHIGH need >= 2.0F forecast cushion (missing -> reject); KXRAIN exempt
  * live market must be active; maker price = at/1c inside the live side bid, strictly < ask
  * maker price must be in (1c, 70c); net edge at maker price vs fair >= 5c
  * skip tickers with any non-zero position or resting order
  * only Exchange 0 cash is used (shard 2 is crypto); keep cushion max($0.50, 15% of cash)
  * quarter-Kelly sizing, whole contracts, min 1 if affordable
  * WEATHER_AUTO_ENTRY_PAUSED file pauses all placing
Never prints secrets. Only order endpoint used: POST /portfolio/events/orders (entries only).
"""
import argparse
import json
import math
import os
import sys
import time
import uuid
from datetime import datetime

KS = os.path.dirname(os.path.abspath(__file__))
SCOUT_PATH = os.environ.get("SCOUT_PATH", os.path.join(KS, ".state", "scout_state.json"))
WATCH_PATH = os.environ.get("WATCH_CONFIG_PATH", os.path.join(KS, "watch_config.json"))
CALIB_PATH = os.environ.get("CALIBRATION_PATH", os.path.join(KS, "trade_calibration.jsonl"))
PAUSE_PATH = os.environ.get("WEATHER_AUTO_ENTRY_PAUSE_PATH", os.path.join(KS, "WEATHER_AUTO_ENTRY_PAUSED"))

MIN_CUSHION_F = 2.0
MAX_PX = 0.70
MIN_NET_EDGE = 0.05
TP_DELTA = 0.03

LOWT_MIN_CUSHION_F = 5.0   # KXLOWT needs >= 5.0F forecast cushion (Kable 2026-12-28 strong-only; was 3.5F); KXHIGH stays >= 2.0F
LOWT_MAX_PX = 0.50         # KXLOWT maker entry must be strictly < 50c (max 49c) (Kable 2026-12-28 strong-only; was 55c)
TP_DELTA_WIDE = 0.05       # wide-margin weather setups: TP entry + 5c (Kable 2026-12-27)
WIDE_TEMP_CUSHION_F = 4.0  # temperature cushion >= 4.0F counts as wide margin
WIDE_RAIN_EDGE = 0.15      # KXRAIN net edge >= 15c counts as strong consensus
WIDE_RAIN_PROB_MARGIN = 0.20  # KXRAIN consensus P(our side) - 50% >= 20 points counts as strong consensus


def candidate_cushion_f(c):
    cushion = c.get("weather_cushion_f")
    if cushion is None:
        cushion = c.get("radiative_cooling_cushion_f")
    if cushion is None:
        cushion = c.get("cushion_f")
    if cushion is None and isinstance(c.get("consensus"), dict):
        cushion = c["consensus"].get("min_margin_f")
    return fnum(cushion)


def rain_consensus_prob_margin(c):
    """Average model P(our side) - 0.50 across the scout consensus sources, or None."""
    cons = c.get("consensus")
    src = cons.get("sources_checked") if isinstance(cons, dict) else None
    if not isinstance(src, dict):
        return None
    vals = [fnum(v.get("p_side")) for v in src.values() if isinstance(v, dict)]
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return sum(vals) / len(vals) - 0.5


def early_open_tp(c):
    """Existing early-open 8:30/9:00 AM newest-market +5c rule: never downgrade it to +3c."""
    if c.get("early_open") or c.get("early_newest_market"):
        return True
    rule = str(c.get("tp_rule") or "").replace(" ", "").lower()
    return rule in ("entry+5c", "entry+5")


def tp_delta_for(c):
    """Take-profit offset for a NEW weather entry: +5c on wide-margin setups, else +3c."""
    if early_open_tp(c):
        return TP_DELTA_WIDE
    t = str(c.get("ticker") or "")
    if t.startswith(TEMP_PREFIXES):
        cush = candidate_cushion_f(c)
        if cush is not None and cush >= WIDE_TEMP_CUSHION_F - 1e-9:
            return TP_DELTA_WIDE
        return TP_DELTA
    # KXRAIN: always +3c (Kable 2026-12-27 reverted the wide-margin +5c rain bump;
    # backtest: 2 wide-margin rain wins missed +5c by 1-2c and reversed into full losses).
    # Early-open +5c tags are still honored above.
    return TP_DELTA
KELLY_FRAC = 0.25
CASH_FLOOR = 0.50
CASH_FLOOR_PCT = 0.15
TEMP_PREFIXES = ("KXLOWT", "KXHIGH")


def log(msg):
    print(f"[{datetime.now().astimezone().isoformat(timespec='seconds')}] {msg}", flush=True)


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def parse_ts(s):
    try:
        return datetime.fromisoformat(s)
    except (TypeError, ValueError):
        return None


def load_json(path):
    with open(path) as f:
        return json.load(f)


def write_json_atomic(path, obj):
    tmp = path + ".tmp-wae"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2)
    os.replace(tmp, path)


# ------------------------------------------------------------------ filters
def static_reject(c):
    """Filters that need no live data. Returns reason string or None."""
    t = str(c.get("ticker") or "")
    side = str(c.get("side") or "").lower()
    if not t:
        return "no_ticker"
    if "-B" in t:
        return "bracket_market_banned"
    if side not in ("yes", "no"):
        return "bad_side"
    if t.startswith("KXRAIN"):
        return None
    if t.startswith(TEMP_PREFIXES):
        if "-T" not in t:
            return "not_threshold_market"
        cushion = c.get("weather_cushion_f")
        if cushion is None:
            cushion = c.get("radiative_cooling_cushion_f")
        if cushion is None:
            cushion = c.get("cushion_f")
        cushion = fnum(cushion)
        if cushion is None:
            return "cushion_missing"
        min_cushion = LOWT_MIN_CUSHION_F if t.startswith("KXLOWT") else MIN_CUSHION_F
        if cushion < min_cushion - 1e-9:
            return f"cushion_lt_{min_cushion:g}f({cushion})"
        return None
    return "not_weather_market_type"


def maker_price(bid, ask):
    """At or 1c inside the live bid, strictly below the ask."""
    if bid is None or ask is None or bid <= 0:
        return None
    bid_c, ask_c = round(bid * 100), round(ask * 100)
    if ask_c - bid_c >= 2:
        px_c = min(bid_c + 1, ask_c - 1)
    else:
        px_c = bid_c
    return px_c / 100.0


def maker_fee(c, px):
    if str(c.get("fee_type") or "").lower() == "quadratic" and fnum(c.get("fee_multiplier")) in (None, 1.0):
        return 0.0
    return math.ceil(0.0175 * px * (1 - px) * 100) / 100.0


# ------------------------------------------------------------------ live data
def live_cash_shard0(k):
    r = k.get("/portfolio/balance")
    if r.status_code != 200:
        raise RuntimeError(f"balance http {r.status_code}")
    for row in r.json().get("balance_breakdown") or []:
        if int(row.get("exchange_index", -1)) == 0:
            return fnum(row.get("balance")) or 0.0
    raise RuntimeError("no exchange_index 0 in balance_breakdown")


def live_positions(k):
    held, cursor = set(), None
    while True:
        params = {"limit": 1000, "count_filter": "position"}
        if cursor:
            params["cursor"] = cursor
        r = k.get("/portfolio/positions", params)
        if r.status_code != 200:
            raise RuntimeError(f"positions http {r.status_code}")
        d = r.json()
        for m in d.get("market_positions") or []:
            if abs(fnum(m.get("position_fp") if m.get("position_fp") is not None else m.get("position")) or 0) > 0:
                held.add(m.get("ticker"))
        cursor = d.get("cursor")
        if not cursor:
            return held


def live_resting(k):
    orders, cursor = [], None
    while True:
        params = {"status": "resting", "limit": 1000}
        if cursor:
            params["cursor"] = cursor
        r = k.get("/portfolio/orders", params)
        if r.status_code != 200:
            raise RuntimeError(f"orders http {r.status_code}")
        d = r.json()
        orders.extend(d.get("orders") or [])
        cursor = d.get("cursor")
        if not cursor:
            return orders


def entry_commitment(orders, held):
    """Conservative cash already tied up by resting ENTRY orders (tickers with no position)."""
    tot = 0.0
    for o in orders:
        if o.get("ticker") in held:
            continue
        rem = fnum(o.get("remaining_count_fp")) or 0.0
        px = fnum(o.get("yes_price_dollars" if o.get("outcome_side") == "yes" else "no_price_dollars")) or 0.0
        tot += rem * px
    return tot


def place_entry(k, ticker, side, count, px_side):
    import requests
    yes_px = px_side if side == "yes" else round(1 - px_side, 4)
    ep = k.PREFIX + "/portfolio/events/orders"
    payload = {
        "ticker": ticker,
        "client_order_id": str(uuid.uuid4()),
        "side": "bid" if side == "yes" else "ask",
        "count": str(int(count)),
        "price": f"{yes_px:.4f}",
        "time_in_force": "good_till_canceled",
        "self_trade_prevention_type": "taker_at_cross",
        "post_only": True,
        "cancel_order_on_pause": False,
    }
    h = k.headers("POST", ep)
    h["Content-Type"] = "application/json"
    r = requests.post(k.BASE + ep, headers=h, json=payload, timeout=20)
    return r.status_code, r.text


def register_watch(ticker, side, px, note, tp_delta=None, candidate=None):
    cfg = load_json(WATCH_PATH) if os.path.exists(WATCH_PATH) else {"watches": {}}
    # Re-entry: always replace any older rule for this ticker (never keep a stale entry/tp).
    rule = {"side": side, "entry": px, "tp": None, "auto_park_tp": True, "note": note}
    if candidate is not None:
        c = dict(candidate)
        c["ticker"] = ticker
        selected = tp_delta_for(c)
        if tp_delta is None or abs(float(tp_delta) - TP_DELTA) < 1e-9:
            tp_delta = selected
        if str(ticker).startswith(TEMP_PREFIXES):
            cush = candidate_cushion_f(c)
            if cush is not None and math.isfinite(cush):
                rule["weather_cushion_f"] = cush  # forecast cushion at entry; never refreshed later
        if early_open_tp(c):
            rule["early_open"] = True
    if tp_delta is None:
        tp_delta = TP_DELTA
    rule["tp"] = round(px + tp_delta, 2)
    cfg.setdefault("watches", {})[ticker] = rule
    # Drop a stale dormant copy too, or live_watcher re-activates the old entry/tp over this one.
    dormant = cfg.get("dormant_watches")
    if isinstance(dormant, dict) and dormant.pop(ticker, None) is not None and not dormant:
        cfg.pop("dormant_watches", None)
    write_json_atomic(WATCH_PATH, cfg)


def append_calibration(c, side, qty, px, fair, edge):
    if not os.path.exists(CALIB_PATH):
        return
    rec = {"ts": datetime.now().astimezone().isoformat(timespec="seconds"), "ticker": c["ticker"],
           "side": side.upper(), "price": px, "qty": qty, "fair": fair, "net_edge": round(edge, 4),
           "action": "entry_resting", "source": "weather_auto_entry"}
    if str(c.get("ticker") or "").startswith(TEMP_PREFIXES):
        rec["weather_cushion_f"] = candidate_cushion_f(c)
    rec["tp_delta"] = tp_delta_for(c)
    with open(CALIB_PATH, "a") as f:
        f.write(json.dumps(rec) + "\n")



def _entry_orders(orders, ticker):
    """Resting buy/entry orders on ticker. Closing sells are ignored."""
    out = []
    for o in orders:
        if o.get("ticker") != ticker:
            continue
        action = str(o.get("action") or "").lower()
        if action == "sell":
            continue
        out.append(o)
    out.sort(key=lambda o: str(o.get("created_time") or ""))
    return out


def ticker_has_exposure(k, ticker):
    """Fresh read: True if ticker is held or has any resting order."""
    if ticker in live_positions(k):
        return True
    return any(o.get("ticker") == ticker for o in live_resting(k))


def cancel_own_duplicate(k, ticker, resp_text):
    """If another resting entry on ticker is older than ours, cancel ours."""
    import requests
    try:
        mine = json.loads(resp_text or "{}")
        order = mine.get("order") if isinstance(mine.get("order"), dict) else mine
        my_id = order.get("order_id")
    except Exception:  # noqa: BLE001
        my_id = None
    if not my_id:
        return False
    entries = _entry_orders(live_resting(k), ticker)
    if len(entries) < 2:
        return False
    oldest = entries[0].get("order_id")
    if oldest == my_id:
        return False
    ep = k.PREFIX + "/portfolio/events/orders/" + str(my_id)
    h = k.headers("DELETE", ep)
    r = requests.delete(k.BASE + ep, headers=h, timeout=20)
    log(f"duplicate entry on {ticker}: canceled our later entry {my_id} http={r.status_code}")
    return r.status_code in (200, 201, 204)


# ------------------------------------------------------------------ cycle
def run_cycle(args):
    if not os.path.exists(SCOUT_PATH):
        log("skip: scout_state.json missing")
        return 0
    try:
        st = load_json(SCOUT_PATH)
    except Exception as e:  # noqa: BLE001
        log(f"skip: scout_state.json unreadable ({type(e).__name__})")
        return 0
    # "ok_with_errors" = the scout finished but a few series/stations hit transient HTTP errors
    # (e.g. 429). Qualifying setups are still re-verified live below, so partial scans are usable.
    if st.get("status") not in ("ok", "ok_with_errors"):
        log(f"skip: scout status={st.get('status')!r}")
        return 0
    if st.get("status") == "ok_with_errors":
        log(f"note: scout finished with {len(st.get('errors') or [])} transient error(s); using its qualifying list")
    ts = parse_ts(st.get("ts"))
    if ts is None:
        log("skip: scout ts unparseable")
        return 0
    age_min = (datetime.now(ts.tzinfo) - ts).total_seconds() / 60.0
    if age_min > args.max_scout_age_min:
        log(f"skip: scout stale ({age_min:.1f}m > {args.max_scout_age_min}m)")
        return 0
    cands = st.get("qualifying") or []
    log(f"scout ok age={age_min:.1f}m qualifying={len(cands)}")
    if not cands:
        return 0

    paused = os.path.exists(PAUSE_PATH)
    if paused:
        log("paused (WEATHER_AUTO_ENTRY_PAUSED exists): no orders will be placed")

    # static filters first (no API calls needed to reject)
    todo = []
    for c in cands:
        why = static_reject(c)
        if why:
            log(f"reject {c.get('ticker')}: {why}")
        else:
            todo.append(c)
    if not todo:
        return 0

    sys.path.insert(0, KS)
    import kalshi as k

    held = live_positions(k)
    resting = live_resting(k)
    resting_t = {o.get("ticker") for o in resting}
    cash0 = live_cash_shard0(k)
    committed = entry_commitment(resting, held)
    cushion = max(CASH_FLOOR, CASH_FLOOR_PCT * cash0)
    spendable = cash0 - committed - cushion
    log(f"exchange0 cash=${cash0:.2f} resting_entry_commit=${committed:.2f} cushion=${cushion:.2f} spendable=${spendable:.2f}")

    todo2 = []
    for c in todo:
        t = c["ticker"]
        if t in held:
            log(f"skip {t}: already held")
        elif t in resting_t:
            log(f"skip {t}: resting order exists")
        else:
            todo2.append(c)
    placed = 0
    for i, c in enumerate(todo2):
        t, side = c["ticker"], str(c["side"]).lower()
        r = k.get(f"/markets/{t}")
        if r.status_code != 200:
            log(f"reject {t}: market http {r.status_code}")
            continue
        m = r.json().get("market", {})
        if m.get("status") != "active":
            log(f"reject {t}: market status={m.get('status')}")
            continue
        bid = fnum(m.get(f"{side}_bid_dollars"))
        ask = fnum(m.get(f"{side}_ask_dollars"))
        px = maker_price(bid, ask)
        if px is None:
            log(f"reject {t}: no live {side} bid/ask (bid={bid} ask={ask})")
            continue
        if px >= MAX_PX - 1e-9 or px <= 0.01 + 1e-9:
            log(f"reject {t}: maker px {px:.2f} outside (0.01,0.70)")
            continue
        if t.startswith("KXLOWT") and px >= LOWT_MAX_PX - 1e-9:
            log(f"reject {t}: KXLOWT maker px {px:.2f} >= {LOWT_MAX_PX:.2f}")
            continue
        fair = fnum(c.get("fair"))
        if fair is None:
            log(f"reject {t}: fair missing")
            continue
        edge = fair - px - maker_fee(c, px)
        if edge < MIN_NET_EDGE - 1e-9:
            log(f"reject {t}: net edge {edge:.3f} < 0.05 at px {px:.2f}")
            continue
        if spendable < px:
            log(f"skip {t}: spendable ${spendable:.2f} < 1 contract at {px:.2f}")
            continue
        kelly = KELLY_FRAC * max(0.0, (fair - px) / (1 - px))
        n = math.floor(kelly * cash0 / px)
        remaining_setups = len(todo2) - i
        cap_cost = spendable * (0.5 if remaining_setups > 1 else 1.0)
        n = min(n, math.floor(cap_cost / px))
        n = max(n, 1)
        n = min(n, math.floor(spendable / px))
        if n < 1:
            log(f"skip {t}: cannot afford 1 contract")
            continue
        desc = f"{t} {side.upper()} x{n} @ {px:.2f} (bid={bid} ask={ask} fair={fair} edge={edge:.3f} kelly={kelly:.3f})"
        if ticker_has_exposure(k, t):
            log(f"skip {t}: position or resting order appeared before entry")
            continue
        tp_delta = tp_delta_for(c)
        if paused:
            log(f"paused, would place: {desc}")
            continue
        if args.dry_run:
            log(f"DRY-RUN would place: {desc} tp={px + tp_delta:.2f} (+{round(tp_delta * 100)}c)")
            continue
        code, text = place_entry(k, t, side, n, px)
        if code in (200, 201):
            try:
                if cancel_own_duplicate(k, t, text):
                    continue
            except Exception as e:  # noqa: BLE001
                log(f"WARN duplicate-entry check failed for {t}: {type(e).__name__}")
            log(f"PLACED {desc} tp={px + tp_delta:.2f} (+{round(tp_delta * 100)}c) http={code}")
            placed += 1
            spendable -= n * px
            try:
                register_watch(t, side, px, f"auto-entry {side.upper()} maker {round(px * 100)}c, fair {fair:.2f}, edge {edge * 100:.0f}c; TP entry+{round(tp_delta * 100)}c", tp_delta, candidate=c)
                append_calibration(c, side, n, px, fair, edge)
            except Exception as e:  # noqa: BLE001
                log(f"WARN post-order bookkeeping failed for {t}: {type(e).__name__}: {e}")
        else:
            log(f"order FAILED {desc} http={code} resp={text[:200]}")
    return placed


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--interval", type=int, default=120)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-scout-age-min", type=float, default=25)
    args = ap.parse_args()
    log(f"weather_auto_entry started pid={os.getpid()} once={args.once} interval={args.interval}s dry_run={args.dry_run}")
    while True:
        try:
            run_cycle(args)
        except Exception as e:  # noqa: BLE001
            log(f"cycle error: {type(e).__name__}: {str(e)[:200]}")
            if args.once:
                return 1
        if args.once:
            return 0
        time.sleep(max(10, args.interval))


if __name__ == "__main__":
    sys.exit(main())
