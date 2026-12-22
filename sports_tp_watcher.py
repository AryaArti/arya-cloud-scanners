#!/usr/bin/env python3
"""Lightweight single-instance local watcher that auto-parks post_only GTC
take-profit sells at entry + 10c on any uncovered Kalshi sports/esports
prediction position. Uses an fcntl lockfile + local cooldown state so
Kalshi read-replica lag can NEVER cause duplicate orders.
"""
import fcntl
import json
import os
import sys
import time
from datetime import datetime

# Cloud-safe paths: repo-relative, overridable via env (GitHub Actions runner).
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.environ.get("KALSHI_STATE_DIR", BASE_DIR)
os.makedirs(STATE_DIR, exist_ok=True)
sys.path.insert(0, BASE_DIR)
import kalshi
import live_watcher

TP_OFFSET = 0.10  # +10 cents
POLL_SEC = 10
COOLDOWN_SEC = 60  # Never park twice for the same ticker within 60s
WEATHER_PREFIXES = ("KXHIGH", "KXLOWT", "KXRAIN", "KXSNOW", "KXTEMP")
LOG_PATH = os.path.join(STATE_DIR, "sports_tp_watcher.log")
STATE_PATH = os.path.join(STATE_DIR, "sports_tp_state.json")
LOCK_PATH = os.path.join(STATE_DIR, "sports_tp_watcher.lock")

def last_scan_ct():
    """Human-readable Central time of the last completed poll cycle (added 2026-12-21)."""
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("America/Chicago")).strftime("%Y-%m-%d %H:%M CT")


def mark_last_scan(state):
    """Write last_scan_ct at the top of sports_tp_state.json (heartbeat; no order logic)."""
    stamp = last_scan_ct()
    ordered = {"last_scan_ct": stamp}
    for k, v in state.items():
        if k != "last_scan_ct":
            ordered[k] = v
    state.clear()
    state.update(ordered)
    save_state(state)
    return stamp


def log(msg):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG_PATH, "a") as f:
            f.write(line + "\n")
    except Exception:
        pass

def load_state():
    try:
        with open(STATE_PATH) as f:
            return json.load(f)
    except Exception:
        return {}

def save_state(st):
    try:
        tmp = STATE_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(st, f)
        os.replace(tmp, STATE_PATH)
    except Exception:
        pass

SETTLED_KEY = "_settled"  # tickers whose market is settled/closed/inactive: never retried
SETTLED_STATUSES = {"closed", "settled", "finalized", "determined", "inactive"}


def is_inactive_response(code, text):
    t = (text or "").lower()
    return code in (400, 404, 409, 422) and ("market_inactive" in t or "market inactive" in t
                                             or "market_closed" in t or "market closed" in t)


def is_weather(ticker):
    return any(ticker.startswith(p) for p in WEATHER_PREFIXES)

def calc_avg_entry_yes(ticker, held_side):
    try:
        fills = kalshi.get("/portfolio/fills", params={"ticker": ticker, "limit": 50}).json().get("fills", [])
        tot_qty = 0.0
        tot_cost = 0.0
        for f in fills:
            action = f.get("action")
            side = f.get("side")
            q = float(f.get("count_fp") or 0)
            ypx = float(f.get("yes_price_dollars") or 0)
            if held_side == "yes" and action == "buy" and side == "yes":
                tot_qty += q
                tot_cost += q * ypx
            elif held_side == "no" and action == "buy" and side == "no":
                tot_qty += q
                tot_cost += q * ypx
        if tot_qty > 0:
            return tot_cost / tot_qty
    except Exception as e:
        log(f"{ticker}: fills lookup error: {e}")
    return None

def run_once(state):
    now = time.time()
    pos_resp = kalshi.get("/portfolio/positions", params={"limit": 100})
    if pos_resp.status_code != 200:
        log(f"positions HTTP {pos_resp.status_code}")
        return
    positions = pos_resp.json().get("market_positions", [])
    open_pos = [p for p in positions if abs(float(p.get("position_fp") or 0)) > 0 and not is_weather(p["ticker"])]
    if not open_pos:
        return

    ord_resp = kalshi.get("/portfolio/orders", params={"status": "resting", "limit": 100})
    if ord_resp.status_code != 200:
        log(f"orders HTTP {ord_resp.status_code}")
        return
    resting = ord_resp.json().get("orders", [])

    close_yes_by_t = {}
    close_no_by_t = {}
    for o in resting:
        t = o["ticker"]
        rem = float(o.get("remaining_count_fp") or 0)
        act, side, bside = o.get("action"), o.get("side"), o.get("book_side")
        if bside == "ask" or (act == "sell" and side == "yes") or (act == "buy" and side == "no"):
            close_yes_by_t[t] = close_yes_by_t.get(t, 0.0) + rem
        if bside == "bid" or (act == "buy" and side == "yes") or (act == "sell" and side == "no"):
            close_no_by_t[t] = close_no_by_t.get(t, 0.0) + rem

    changed = False
    settled = state.get(SETTLED_KEY)
    if not isinstance(settled, dict):
        settled = {}
        state[SETTLED_KEY] = settled
    for p in open_pos:
        t = p["ticker"]
        if t in settled:
            continue  # settled/closed market: stop retrying permanently
        raw_qty = float(p.get("position_fp") or 0)
        held_side = "yes" if raw_qty > 0 else "no"
        qty = int(round(abs(raw_qty)))
        if qty <= 0:
            continue

        covered = close_yes_by_t.get(t, 0.0) if held_side == "yes" else close_no_by_t.get(t, 0.0)
        resting_covered = covered
        # Cooldown guard against read-replica lag
        rec = state.get(t)
        if rec and rec.get("side") == held_side and (now - rec.get("ts", 0)) < COOLDOWN_SEC:
            covered = max(covered, rec.get("covered_target", 0))

        uncovered = qty - int(round(covered))
        if uncovered <= 0:
            log(f"{t}: {qty} {held_side.upper()} held, resting TP covers {resting_covered:g}; fully covered, no order")
            continue

        avg_yes = calc_avg_entry_yes(t, held_side)
        if avg_yes is None:
            exp = float(p.get("market_exposure_dollars") or 0)
            avg_side = exp / qty if qty > 0 else 0.50
            avg_yes = avg_side if held_side == "yes" else (1.0 - avg_side)

        mr = kalshi.get(f"/markets/{t}")
        if mr.status_code == 404:
            settled[t] = {"ts": datetime.now().isoformat(timespec="seconds"), "reason": "market HTTP 404"}
            changed = True
            log(f"{t}: market HTTP 404 (settled/closed); will not retry")
            continue
        m = mr.json().get("market", {}) if mr.status_code == 200 else {}
        if str(m.get("status") or "").lower() in SETTLED_STATUSES:
            settled[t] = {"ts": datetime.now().isoformat(timespec="seconds"), "reason": "status=%s" % m.get("status")}
            changed = True
            log(f"{t}: market status {m.get('status')}; will not retry")
            continue
        yes_bid = float(m.get("yes_bid_dollars") or 0)
        yes_ask = float(m.get("yes_ask_dollars") or 1)

        if held_side == "yes":
            tp_yes = round(min(0.99, avg_yes + TP_OFFSET), 2)
            if yes_bid >= tp_yes:
                tp_yes = round(min(0.99, yes_bid + 0.01), 2)
        else:
            tp_yes = round(max(0.01, avg_yes - TP_OFFSET), 2)
            if yes_ask <= tp_yes:
                tp_yes = round(max(0.01, yes_ask - 0.01), 2)

        code, txt = live_watcher.place_close_order(t, held_side, uncovered, tp_yes, post_only=True)
        log(f"PARK {t} side={held_side} qty={uncovered} entry_yes={avg_yes:.2f} tp_yes={tp_yes:.2f} -> HTTP {code} {txt[:140]}")
        if code in (200, 201):
            state[t] = {"side": held_side, "covered_target": int(round(covered)) + uncovered, "ts": now}
            changed = True
        elif is_inactive_response(code, txt):
            settled[t] = {"ts": datetime.now().isoformat(timespec="seconds"), "reason": "TP park rejected: market inactive"}
            changed = True
            log(f"{t}: market inactive; marked settled, will not retry")

    if changed:
        save_state(state)

def main():
    if "--once" in sys.argv[1:]:
        # Single pass for GitHub Actions: no daemon lock, no loop.
        state = load_state()
        run_once(state)
        log("Last scan: " + mark_last_scan(state))
        return
    lock_f = open(LOCK_PATH, "w")
    try:
        fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("Another instance is already running; exiting.")
        sys.exit(0)
    log("sports_tp_watcher started (single-instance, cooldown=60s, offset=+10c, poll=10s)")
    state = load_state()
    _last_logged_stamp = None
    while True:
        try:
            run_once(state)
            _stamp = mark_last_scan(state)  # heartbeat after every completed poll cycle
            if _stamp != _last_logged_stamp:
                _last_logged_stamp = _stamp
                log("Last scan: " + _stamp)  # status line, at most once per minute
        except Exception as e:
            log(f"loop error: {e}")
        time.sleep(POLL_SEC)

if __name__ == "__main__":
    main()
