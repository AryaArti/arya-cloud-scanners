#!/usr/bin/env python3
"""Lightweight background Kalshi live price watcher & auto-exiter.
Runs continuously on the box without consuming Grok Bot routine usage.
Reads /workspace/kalshi-scan/watch_config.json on every cycle so new trades
can be added or updated without restarting the daemon.
"""
import json
import math
import os
import re
import sys
import time
import uuid
import argparse
from datetime import datetime

# Cloud-safe paths: repo-relative, overridable via env (GitHub Actions runner).
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.environ.get("KALSHI_STATE_DIR", BASE_DIR)
os.makedirs(STATE_DIR, exist_ok=True)
sys.path.insert(0, BASE_DIR)
import requests
from kalshi import BASE, PREFIX, headers, get

CONFIG_PATH = os.environ.get("KALSHI_WATCH_CONFIG", os.path.join(BASE_DIR, "watch_config.json"))
STATE_PATH = os.path.join(STATE_DIR, "watcher_state.json")
LOG_PATH = os.path.join(STATE_DIR, "watcher.log")
EVENTS_PATH = os.path.join(STATE_DIR, "watcher_events.jsonl")


def now_iso():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def last_scan_ct():
    """Human-readable Central time of the last completed poll cycle (added 2026-12-21)."""
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("America/Chicago")).strftime("%Y-%m-%d %H:%M CT")


def log(msg):
    line = f"[{now_iso()}] {msg}"
    print(line, flush=True)
    with open(LOG_PATH, "a") as f:
        f.write(line + "\n")


def record_event(evt):
    evt["ts"] = now_iso()
    with open(EVENTS_PATH, "a") as f:
        f.write(json.dumps(evt) + "\n")


def load_config():
    if not os.path.exists(CONFIG_PATH):
        return {"poll_seconds_active": 15, "poll_seconds_idle": 60, "watches": {}}
    with open(CONFIG_PATH) as f:
        return json.load(f)


def save_config(cfg):
    tmp = CONFIG_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(cfg, f, indent=2)
    os.replace(tmp, CONFIG_PATH)


def save_state(state):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, STATE_PATH)


POSITION_LAG_FILL_WINDOW_S = 120  # a closing fill newer than this + positions disagreeing with fills = stale positions
DEFAULT_WEATHER_TP_OFFSET = 0.03

WIDE_WEATHER_TP_OFFSET = 0.05   # wide-margin weather setups: TP entry + 5c (Kable 2026-12-27)
WIDE_TEMP_CUSHION_F = 4.0
WIDE_RAIN_EDGE = 0.15
WIDE_RAIN_PROB_MARGIN = 0.20


def _lw_fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def dynamic_weather_tp_offset(ticker, rule):
    """TP offset from the forecast cushion recorded at entry: +5c on wide-margin temperature
    setups (>= 4.0F) and early-open newest-market entries; otherwise +3c (including KXRAIN)."""
    rule = rule or {}
    note = str(rule.get("note") or "").lower().replace(" ", "")
    tp_rule = str(rule.get("tp_rule") or "").lower().replace(" ", "")
    if "entry+5c" in note or rule.get("early_open") or rule.get("early_newest_market") \
            or tp_rule in ("entry+5c", "entry+5"):
        return WIDE_WEATHER_TP_OFFSET
    t = str(ticker or "")
    if t.startswith(("KXLOWT", "KXHIGH")):
        values = [rule.get(k) for k in ("weather_cushion_f", "cushion_f", "radiative_cooling_cushion_f")]
        if isinstance(rule.get("consensus"), dict):
            values.append(rule["consensus"].get("min_margin_f"))
        # Older manual entries recorded the entry cushion only in the note.
        m = re.search(r"\bcushion\s*[:=]?\s*(-?\d+(?:\.\d+)?)\s*(?:°\s*)?f\b",
                      str(rule.get("note") or ""), re.IGNORECASE)
        if m:
            values.append(m.group(1))
        for v in values:
            cush = _lw_fnum(v)
            if cush is not None and math.isfinite(cush):
                return WIDE_WEATHER_TP_OFFSET if cush >= WIDE_TEMP_CUSHION_F - 1e-9 else DEFAULT_WEATHER_TP_OFFSET
        return DEFAULT_WEATHER_TP_OFFSET
    # KXRAIN: always +3c unless tagged early-open +5c above (Kable 2026-12-27 revert).
    return DEFAULT_WEATHER_TP_OFFSET


def effective_weather_tp(ticker, rule, tp):
    """Upgrade a default +3c (or missing) weather TP when the entry qualifies for +5c.
    Preserve custom targets, rain defaults, and confirmed-loss positions."""
    if not str(ticker or "").startswith(("KXLOWT", "KXHIGH", "KXRAIN")):
        return tp
    if rule.get("confirmed_loss") or rule.get("tp_locked"):
        return tp
    entry = _lw_fnum(rule.get("entry"))
    if entry is None:
        entry = _lw_fnum(rule.get("entry_price"))
    if entry is None or not math.isfinite(entry) or entry <= 0:
        return tp
    off = dynamic_weather_tp_offset(ticker, rule)
    target = round(min(0.99, entry + off), 2)
    if tp is None:
        return target
    current = _lw_fnum(tp)
    if current is not None and off == WIDE_WEATHER_TP_OFFSET and \
            abs(current - round(entry + DEFAULT_WEATHER_TP_OFFSET, 2)) < 0.001:
        return target
    return tp


def live_position(ticker):
    """Fresh read of one ticker's position.
    Returns ('yes'|'no'|'flat', qty, avg_entry_of_held_side_or_None), or None if the read failed."""
    r = get("/portfolio/positions", params={"ticker": ticker})
    if r.status_code != 200:
        return None
    for p in r.json().get("market_positions", []):
        if p.get("ticker") != ticker:
            continue
        fp = float(p.get("position_fp") or 0)
        if fp == 0:
            return ("flat", 0, None)
        qty = int(round(abs(fp)))
        exp = float(p.get("market_exposure_dollars") or 0)
        return ("no" if fp < 0 else "yes", qty, (exp / qty) if qty else None)
    return ("flat", 0, None)


def fills_view(ticker):
    """From fills: (net_yes_position, newest_closing_fill_age_by_side) or None on failure.
    A bid fill adds YES (closes NO); an ask fill removes YES (closes YES)."""
    net = 0.0
    newest = {"yes": None, "no": None}  # newest fill timestamp (epoch s) that closes that held side
    cursor = ""
    for _ in range(5):
        params = {"ticker": ticker, "limit": 200}
        if cursor:
            params["cursor"] = cursor
        r = get("/portfolio/fills", params=params)
        if r.status_code != 200:
            return None
        body = r.json()
        for f in body.get("fills", []):
            q = float(f.get("count_fp") or 0)
            bs = (f.get("book_side") or "").lower()
            ts = f.get("ts")
            ts = float(ts) if ts is not None else None
            if bs == "bid":
                net += q
                k = "no"
            elif bs == "ask":
                net -= q
                k = "yes"
            else:
                return None
            if ts is not None and (newest[k] is None or ts > newest[k]):
                newest[k] = ts
        cursor = body.get("cursor") or ""
        if not cursor:
            break
    return net, newest


def exit_guard(ticker, held_side, count, post_only):
    """Re-read live state right before an exit. Returns (count_to_post, reason).
    count_to_post == 0 means do NOT post (reason says why)."""
    lp = live_position(ticker)
    if lp is None:
        return 0, "position_read_failed"
    side, qty, _entry = lp
    if side == "flat":
        return 0, "position_flat"
    if side != held_side:
        return 0, f"held_side_changed_live_{side}"
    fv = fills_view(ticker)
    if fv is None:
        return 0, "fills_unavailable"
    net, newest = fv
    live_net = qty if side == "yes" else -qty
    if abs(net - live_net) > 0.01:
        t_close = newest.get(side)
        if t_close is not None and (time.time() - t_close) < POSITION_LAG_FILL_WINDOW_S:
            return 0, "positions_stale_after_closing_fill"
    allowed = qty
    if post_only:
        orders = get_resting_orders(ticker)
        if orders is None:
            return 0, "resting_orders_unavailable"
        allowed = qty - int(round(covered_quantity(orders, side)))
    n = min(int(count), allowed)
    if n < 1:
        return 0, "already_covered"
    return n, "ok"


def place_close_order(ticker, held_side, count, limit_yes_price, post_only=False):
    """Close a position via V2 orders endpoint.
    If held_side == 'no', closing means side='bid' (buying YES) at limit_yes_price.
    If held_side == 'yes', closing means side='ask' (selling YES / buying NO) at limit_yes_price.
    Never posts blind: re-reads the live position first and refuses if it is flat, the held side
    changed, or positions look stale right after a closing fill. Count is clamped to what is
    actually held (and uncovered, for resting exits). Immediate (IOC) exits also set reduce_only;
    Kalshi rejects reduce_only on good_till_canceled orders, so resting post_only exits rely on the guard.
    Returns (0, 'SKIPPED: reason') when it declines to post.
    """
    n, why = exit_guard(ticker, held_side, count, post_only)
    if n < 1:
        log(f"EXIT SKIPPED {ticker} ({held_side.upper()} x{count} @ yes {limit_yes_price:.2f}): {why}")
        record_event({"event": "exit_skipped", "ticker": ticker, "held_side": held_side,
                      "count": int(count), "reason": why})
        return 0, f"SKIPPED: {why}"
    count = n
    ep = PREFIX + "/portfolio/events/orders"
    payload = {
        "ticker": ticker,
        "client_order_id": str(uuid.uuid4()),
        "side": "bid" if held_side == "no" else "ask",
        "count": str(int(count)),
        "price": f"{limit_yes_price:.4f}",
        "time_in_force": "good_till_canceled" if post_only else "immediate_or_cancel",
        "self_trade_prevention_type": "taker_at_cross",
        "post_only": bool(post_only),
        "cancel_order_on_pause": False,
    }
    if not post_only:
        payload["reduce_only"] = True
    h = headers("POST", ep)
    h["Content-Type"] = "application/json"
    r = requests.post(BASE + ep, headers=h, json=payload, timeout=20)
    return r.status_code, r.text


SETTLED_PATH = os.path.join(STATE_DIR, "watcher_settled.json")
SETTLED_STATUSES = {"closed", "settled", "finalized", "determined", "inactive"}
DORMANT_SETTLE_CHECK_S = 600  # flat (dormant) markets: check market status at most every 10 min
_dormant_checked = {}


def load_settled():
    try:
        with open(SETTLED_PATH) as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def mark_settled(settled, ticker, reason):
    if ticker not in settled:
        settled[ticker] = {"ts": now_iso(), "reason": reason}
        tmp = SETTLED_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(settled, f, indent=2)
        os.replace(tmp, SETTLED_PATH)
        log(f"{ticker}: market settled/closed ({reason}); removed from watch, will not retry")
        record_event({"event": "market_settled", "ticker": ticker, "reason": reason})


def market_status_settled(ticker):
    """True if the market is closed/settled/finalized, False if open, None if unknown."""
    try:
        r = get(f"/markets/{ticker}")
    except Exception:
        return None
    if r.status_code == 404:
        return True
    if r.status_code != 200:
        return None
    st = str(r.json().get("market", {}).get("status") or "").lower()
    return st in SETTLED_STATUSES


def is_inactive_response(code, text):
    t = (text or "").lower()
    return code in (400, 404, 409, 422) and ("market_inactive" in t or "market inactive" in t
                                             or "market_closed" in t or "market closed" in t)


PARK_COOLDOWN_S = 60
EXIT_SKIP_COOLDOWN_S = 10
_park_cooldown_until = {}
_mismatch_logged = {}


def rule_side_mismatch(rule, held_side):
    rs = str(rule.get("side") or "").lower()
    return rs in ("yes", "no") and rs != held_side


def get_resting_orders(ticker):
    """Live resting orders for one ticker. Returns list, or None on failure."""
    r = get("/portfolio/orders", params={"status": "resting", "ticker": ticker})
    if r.status_code != 200:
        log(f"{ticker}: resting orders HTTP {r.status_code}; skipping TP park this cycle")
        return None
    return [o for o in r.json().get("orders", []) if o.get("ticker") == ticker]


def is_closing_order(o, held_side):
    """Does resting order o close our held side?
    Hold NO: closing = buy YES (action=buy, side=yes) or sell NO (action=sell, side=no).
    Hold YES: closing = sell YES (action=sell, side=yes) or buy NO (action=buy, side=no).
    book_side is a fallback only when action is missing ('bid' closes NO, 'ask' closes YES)."""
    action = (o.get("action") or "").lower()
    side = (o.get("side") or "").lower()
    book = (o.get("book_side") or "").lower()
    if held_side == "no":
        return (action == "buy" and side == "yes") or (action == "sell" and side == "no") or \
               (not action and book == "bid")
    return (action == "sell" and side == "yes") or (action == "buy" and side == "no") or \
           (not action and book == "ask")


def covered_quantity(orders, held_side):
    tot = 0.0
    for o in orders:
        if is_closing_order(o, held_side):
            try:
                tot += float(o.get("remaining_count_fp") or 0)
            except (TypeError, ValueError):
                pass
    return tot


def park_tp_order(ticker, held_side, count, tp_price):
    """Park a GTC post_only exit for count contracts at held-side price tp_price."""
    yes_price = (1.0 - tp_price) if held_side == "no" else tp_price
    return place_close_order(ticker, held_side, count, round(yes_price, 4), post_only=True)


def maybe_park_tp(ticker, rule, fp, held_side, qty, mstate):
    """Ensure the open position is covered by resting post_only TP exit orders."""
    if not rule.get("auto_park_tp", False):
        return
    tp = rule.get("resting_tp")
    if tp is None:
        tp = rule.get("tp")
    if tp is not None or (fp != 0 and rule.get("entry") is not None):
        tp = effective_weather_tp(ticker, rule, tp)
    if tp is None or fp == 0:
        return
    tp = float(tp)
    now = time.time()
    if now < _park_cooldown_until.get(ticker, 0):
        mstate["tp_park"] = "cooldown"
        return
    orders = get_resting_orders(ticker)
    if orders is None:
        mstate["tp_park"] = "orders_unavailable"
        return
    covered = covered_quantity(orders, held_side)
    uncovered = int(qty) - int(round(covered))
    mstate["tp_target"] = tp
    mstate["tp_covered"] = covered
    mstate["tp_uncovered"] = uncovered
    if uncovered < 1:
        mstate["tp_park"] = "fully_covered" if uncovered == 0 else "over_covered"
        return
    if rule_side_mismatch(rule, held_side):
        # The rule describes the other side (e.g. YES rule, NO now held): never reuse its price.
        lp = live_position(ticker)
        entry = lp[2] if (lp and lp[0] == held_side) else None
        if not entry or entry <= 0:
            mstate["tp_park"] = "side_mismatch_no_live_entry"
            _park_cooldown_until[ticker] = now + PARK_COOLDOWN_S
            log(f"{ticker}: rule side {rule.get('side')} != held {held_side}; no live entry, not parking")
            return
        try:
            off = float(rule["tp"]) - float(rule["entry"]) if rule.get("entry") is not None and rule.get("tp") is not None else DEFAULT_WEATHER_TP_OFFSET
        except (TypeError, ValueError):
            off = DEFAULT_WEATHER_TP_OFFSET
        if not 0.0 < off <= 0.10:
            off = DEFAULT_WEATHER_TP_OFFSET
        tp = round(min(0.99, entry + off), 2)
        mstate["tp_target"] = tp
        mstate["tp_side_mismatch"] = f"rule={rule.get('side')} held={held_side} entry={entry:.2f}"
        if _mismatch_logged.get(ticker) != held_side:
            _mismatch_logged[ticker] = held_side
            log(f"{ticker}: rule side {rule.get('side')} != held {held_side}; using live entry {entry:.2f} -> TP {tp:.2f}")
    code, text = park_tp_order(ticker, held_side, uncovered, tp)
    if code == 0 and str(text).startswith("SKIPPED"):
        _park_cooldown_until[ticker] = now + EXIT_SKIP_COOLDOWN_S
        mstate["tp_park"] = "skipped_" + str(text)[9:].strip().replace(" ", "_")
        return
    if code in (200, 201):
        log(f"PARK TP {ticker}: posted {uncovered} {held_side.upper()} exit @ {tp:.2f} (covered {covered:g}/{qty}) -> HTTP {code}")
        record_event({"event": "park_tp", "ticker": ticker, "held_side": held_side, "count": uncovered,
                      "tp": tp, "covered_before": covered, "http_status": code, "response": text[:400]})
        mstate["tp_park"] = f"parked_{uncovered}"
    elif is_inactive_response(code, text):
        mstate["tp_park"] = "market_inactive"
        mstate["settled"] = True
    else:
        _park_cooldown_until[ticker] = now + PARK_COOLDOWN_S
        log(f"PARK TP {ticker}: placement of {uncovered} @ {tp:.2f} failed HTTP {code} {text[:200]}; cooling down {PARK_COOLDOWN_S}s")
        record_event({"event": "park_tp_failed", "ticker": ticker, "count": uncovered, "tp": tp,
                      "http_status": code, "response": text[:400]})
        mstate["tp_park"] = f"failed_http_{code}"


def run_cycle():
    cfg = load_config()
    watches = cfg.get("watches", {})
    if not watches and not cfg.get("dormant_watches"):
        _last_ct = last_scan_ct()
        log("Last scan: " + _last_ct)
        state = {
            "last_scan_ct": _last_ct,
            "ts": now_iso(),
            "status": "idle",
            "watched_count": 0,
            "markets": {},
        }
        save_state(state)
        return cfg.get("poll_seconds_idle", 60)

    pos_resp = get("/portfolio/positions")
    if pos_resp.status_code != 200:
        log(f"positions HTTP {pos_resp.status_code}: {pos_resp.text[:160]}")
        return 30

    pos_map = {}
    for p in pos_resp.json().get("market_positions", []):
        pos_map[p.get("ticker")] = float(p.get("position_fp", 0))

    markets_state = {}
    changed = False
    dormant = cfg.get("dormant_watches")
    if not isinstance(dormant, dict):
        dormant = {}
    settled = load_settled()

    # Drop anything already known settled (e.g. re-added by hand) without touching the API.
    for sect_name, sect in (("watches", watches), ("dormant_watches", dormant)):
        for t in [t for t in sect if t in settled]:
            del sect[t]
            changed = True
            log(f"{t}: known settled; removed from {sect_name}")

    resting_resp = get("/portfolio/orders", params={"status": "resting"})
    resting_tickers = set()
    resting_ok = resting_resp.status_code == 200
    if resting_ok:
        for o in resting_resp.json().get("orders", []):
            resting_tickers.add(o.get("ticker"))

    for ticker, rule in list(watches.items()):
        fp = pos_map.get(ticker, 0.0)
        if fp == 0.0:
            if ticker in resting_tickers:
                markets_state[ticker] = {"status": "resting_entry", "tp": rule.get("tp"), "sl": rule.get("sl")}
                continue
            if not resting_ok:
                continue  # resting orders unknown this cycle; don't change watch state
            # Flat (0 position, 0 resting): keep the TP rule as dormant so a re-entry on the
            # same market is covered within one cycle. Dormant entries are NOT in "watches",
            # so scout_scanner can still alert a fresh qualifying re-entry.
            log(f"{ticker}: position is 0 and no resting order; keeping TP rule as dormant (until market settles)")
            dormant[ticker] = watches.pop(ticker)
            changed = True
            continue  # dormant: kept out of state "markets" so status_feed doesn't show it as resting

        m_resp = get(f"/markets/{ticker}")
        if m_resp.status_code != 200:
            if m_resp.status_code == 404:
                mark_settled(settled, ticker, "market HTTP 404")
                del watches[ticker]
                changed = True
                continue
            log(f"{ticker}: market HTTP {m_resp.status_code}")
            continue
        m = m_resp.json().get("market", {})
        if str(m.get("status") or "").lower() in SETTLED_STATUSES:
            mark_settled(settled, ticker, f"status={m.get('status')}")
            del watches[ticker]
            changed = True
            continue
        no_bid = float(m.get("no_bid_dollars") or 0)
        no_ask = float(m.get("no_ask_dollars") or 0)
        yes_bid = float(m.get("yes_bid_dollars") or 0)
        yes_ask = float(m.get("yes_ask_dollars") or 0)

        held_side = "no" if fp < 0 else "yes"
        qty = int(abs(fp))
        mark_bid = no_bid if held_side == "no" else yes_bid

        markets_state[ticker] = {
            "held_side": held_side,
            "qty": qty,
            "bid": mark_bid,
            "no_bid": no_bid,
            "no_ask": no_ask,
            "yes_bid": yes_bid,
            "yes_ask": yes_ask,
            "tp": rule.get("tp"),
            "sl": rule.get("sl"),
        }

        try:
            maybe_park_tp(ticker, rule, fp, held_side, qty, markets_state[ticker])
        except Exception as e:
            log(f"{ticker}: park TP error {type(e).__name__}: {e}")
        if markets_state[ticker].get("settled"):
            mark_settled(settled, ticker, "TP park rejected: market inactive")
            del watches[ticker]
            changed = True
            continue

        tp = rule.get("tp")
        if tp is not None and not rule_side_mismatch(rule, held_side) and mark_bid > 0:
            tp = effective_weather_tp(ticker, rule, tp)
        sl = rule.get("sl")
        parked_mode = bool(rule.get("auto_park_tp", False)) and \
            (rule.get("resting_tp") is not None or rule.get("tp") is not None)
        trigger = None
        if tp is not None and mark_bid >= float(tp) and not parked_mode:
            trigger = "take_profit"
        elif sl is not None and mark_bid <= float(sl):
            trigger = "stop_loss"

        if trigger == "take_profit" and parked_mode:
            trigger = None
        if trigger and rule_side_mismatch(rule, held_side):
            trigger = None  # tp/sl prices belong to the other side; never act on them
        if trigger and rule.get("auto_exit", True):
            limit_yes = (1.0 - no_bid) if held_side == "no" else yes_bid
            post_only = bool(rule.get("post_only_tp", False)) if trigger == "take_profit" else False
            status_code, resp_text = place_close_order(
                ticker, held_side, qty, limit_yes, post_only=post_only
            )
            log(f"TRIGGER {trigger} on {ticker} ({qty} {held_side.upper()} @ bid {mark_bid:.2f}) -> HTTP {status_code} {resp_text[:200]}")
            record_event({
                "event": trigger,
                "ticker": ticker,
                "held_side": held_side,
                "qty": qty,
                "mark_bid": mark_bid,
                "http_status": status_code,
                "response": resp_text[:400],
            })
            if status_code in (200, 201) and not post_only:
                # keep the TP rule dormant in case of a later re-entry (dropped once settled)
                dormant[ticker] = watches.pop(ticker)
                changed = True

    # Dormant (flat) markets: re-activate as soon as a position or resting order reappears,
    # otherwise drop them once the market has settled/closed.
    now_t = time.time()
    reactivated = set()
    for ticker, rule in list(dormant.items()):
        fp = pos_map.get(ticker, 0.0)
        if fp != 0.0 or ticker in resting_tickers or not resting_ok:
            if fp == 0.0 and not resting_ok and ticker not in resting_tickers:
                continue  # can't tell yet; re-check next cycle
            stale = dormant.pop(ticker)
            # If weather_auto_entry already registered a fresh rule for this re-entry in
            # "watches", keep it; the dormant copy is the previous entry's stale entry/tp.
            fresh = watches.get(ticker)
            rule = fresh if isinstance(fresh, dict) else stale
            watches[ticker] = rule
            reactivated.add(ticker)
            changed = True
            if fp != 0.0:
                held_side = "no" if fp < 0 else "yes"
                qty = int(abs(fp))
                markets_state[ticker] = {"held_side": held_side, "qty": qty, "tp": rule.get("tp"),
                                         "sl": rule.get("sl"), "reactivated": True}
                log(f"{ticker}: re-entry detected ({qty} {held_side.upper()}); re-activated dormant TP rule")
                try:
                    maybe_park_tp(ticker, rule, fp, held_side, qty, markets_state[ticker])
                except Exception as e:
                    log(f"{ticker}: park TP error {type(e).__name__}: {e}")
                if markets_state[ticker].get("settled"):
                    mark_settled(settled, ticker, "TP park rejected: market inactive")
                    del watches[ticker]
            else:
                markets_state[ticker] = {"status": "resting_entry", "tp": rule.get("tp"), "sl": rule.get("sl"),
                                         "reactivated": True}
                log(f"{ticker}: resting order detected; re-activated dormant TP rule")
            continue
        if now_t - _dormant_checked.get(ticker, 0) >= DORMANT_SETTLE_CHECK_S:
            _dormant_checked[ticker] = now_t
            if market_status_settled(ticker):
                mark_settled(settled, ticker, "dormant market closed/settled")
                del dormant[ticker]
                changed = True
                continue

    if changed:
        # reload so concurrent edits (new trades added meanwhile) are not lost
        latest = load_config()
        lw = latest.get("watches") if isinstance(latest.get("watches"), dict) else {}
        ld = latest.get("dormant_watches") if isinstance(latest.get("dormant_watches"), dict) else {}
        for t, r_ in lw.items():
            if t not in watches and t not in dormant:
                watches[t] = r_  # added by someone else during this cycle
            elif t in reactivated and t not in ld and isinstance(r_, dict) and r_ != watches.get(t):
                watches[t] = r_  # re-entry rule registered by auto-entry during this cycle wins
        for t, r_ in ld.items():
            if t not in watches and t not in dormant and t not in settled:
                dormant[t] = r_
        for t in settled:
            watches.pop(t, None)
            dormant.pop(t, None)
        latest["watches"] = watches
        if dormant:
            latest["dormant_watches"] = dormant
        else:
            latest.pop("dormant_watches", None)
        save_config(latest)

    _last_ct = last_scan_ct()
    log("Last scan: " + _last_ct)
    save_state({
        "last_scan_ct": _last_ct,
        "ts": now_iso(),
        "status": "watching" if watches else "idle",
        "watched_count": len(watches),
        "dormant_count": len(dormant),
        "markets": markets_state,
    })
    # poll fast while anything is watched or dormant so re-entries are picked up in seconds
    return cfg.get("poll_seconds_active", 15) if (watches or dormant) else cfg.get("poll_seconds_idle", 60)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()

    log("Kalshi live_watcher started" + (" (--once)" if args.once else " (daemon)"))
    if args.once:
        run_cycle()
        return

    backoff = 15
    while True:
        try:
            sleep_s = run_cycle()
            backoff = 15
        except Exception as e:
            log(f"ERROR: {e}")
            sleep_s = min(backoff, 120)
            backoff *= 2
        time.sleep(sleep_s)


if __name__ == "__main__":
    main()
