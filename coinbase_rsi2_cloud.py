#!/usr/bin/env python3
"""Cloud wrapper for the Coinbase Connors RSI(2) equity scanner (GitHub Actions).

Runs the unchanged read-only scanner (coinbase_equity_scanner.py, 837 high-conviction
tickers, base Connors RSI(2): completed Close > 200-DMA, RSI(2) < 10, 3-source
cross-validation, no IBS) and POSTs a signed webhook ONLY when at least one NEW
ticker is QUALIFIED for the current trading day. Otherwise it exits 0 quietly.

Modes:
  --scheduled  (cron) scan only Mon-Fri 08:30-15:15 America/Chicago; otherwise exit 0.
  --once       (workflow_dispatch) full live scan anytime.
  --no-webhook compute and print, never POST (dry run).

Webhook: COINBASE_WEBHOOK_URL + COINBASE_WEBHOOK_SECRET, header
  X-Scanner-Signature: t=<unix>,v1=<hex HMAC-SHA256 of "<t>.<body>">
Dedupe state: .state-coinbase/coinbase_rsi2_alerts.json (GitHub Actions cache).
Public market data only; no keys; never places orders.
"""
import argparse
import hashlib
import hmac
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import coinbase_equity_scanner as ces  # noqa: E402

CT = ces.CT
STATE_DIR = os.environ.get("COINBASE_STATE_DIR") or os.path.join(HERE, ".state-coinbase")
ALERTS_PATH = os.path.join(STATE_DIR, "coinbase_rsi2_alerts.json")
GATE_START_MIN = 8 * 60 + 30
GATE_END_MIN = 15 * 60 + 15
UA = "arya-coinbase-rsi2-cloud"


def log(msg):
    print(msg, flush=True)


def in_window(now):
    mins = now.hour * 60 + now.minute
    return (now.weekday() < 5 and now.strftime("%Y-%m-%d") not in ces.NYSE_HOLIDAYS
            and GATE_START_MIN <= mins <= GATE_END_MIN)


def signal_day(now):
    """Trading day the completed-daily-bar signal belongs to: today during/after the
    regular session on a trading day, otherwise the most recent completed session."""
    from datetime import timedelta
    d = now
    mins = now.hour * 60 + now.minute
    trading_today = d.weekday() < 5 and d.strftime("%Y-%m-%d") not in ces.NYSE_HOLIDAYS
    if not (trading_today and mins >= GATE_START_MIN):
        d = d - timedelta(days=1)
        while d.weekday() >= 5 or d.strftime("%Y-%m-%d") in ces.NYSE_HOLIDAYS:
            d = d - timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def load_state():
    try:
        with open(ALERTS_PATH) as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def save_state(d):
    os.makedirs(STATE_DIR, exist_ok=True)
    with open(ALERTS_PATH + ".tmp", "w") as fh:
        json.dump(d, fh, indent=1, sort_keys=True)
    os.replace(ALERTS_PATH + ".tmp", ALERTS_PATH)


def send_signed_webhook(payload):
    url = (os.environ.get("COINBASE_WEBHOOK_URL") or "").strip()
    secret = (os.environ.get("COINBASE_WEBHOOK_SECRET") or "").strip()
    if not url or not secret:
        return "skipped (COINBASE_WEBHOOK_URL/SECRET unset)", False
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    t = str(int(time.time()))
    sig = hmac.new(secret.encode(), f"{t}.{body}".encode("utf-8"), hashlib.sha256).hexdigest()
    req = urllib.request.Request(url, data=body.encode("utf-8"), method="POST", headers={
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



# ---------------------------------------------------------------- news & catalyst gate (advisory)
CATALYST_PATH = os.path.join(HERE, "catalyst_guard_latest.json")
QUIET_START_MIN = 23 * 60   # no overnight notifications 11:00 PM - 8:00 AM CT
QUIET_END_MIN = 8 * 60


def in_quiet_hours(now):
    mins = now.hour * 60 + now.minute
    return mins >= QUIET_START_MIN or mins < QUIET_END_MIN


def load_guard(out):
    """Use the catalyst_guard attached by the scanner; compute it here if missing."""
    guard = out.get("catalyst_guard") if isinstance(out, dict) else None
    if isinstance(guard, dict) and "pre_trade" in guard:
        return guard
    try:
        import news_catalyst_gate as ncg
        q = (out or {}).get("qualified_tickers") or []
        guard = ncg.build_catalyst_guard(candidates=q)
        guard.pop("_actionable_rows", None)
        return guard
    except Exception as e:
        return {"error": "news gate unavailable: %s" % type(e).__name__, "mode": "advisory_alert_only",
                "blocking_enabled": False, "high_risk_alerts": [], "alert_banner": None}


def compact_guard(guard):
    try:
        import news_catalyst_gate as ncg
        c = ncg.compact_summary(guard) if guard and "pre_trade" in guard else None
    except Exception:
        c = None
    if c is None:
        c = {"mode": "advisory_alert_only", "blocking_enabled": False,
             "error": (guard or {}).get("error", "unavailable")}
    return c


def candidate_tags(guard):
    tags = {}
    for c in ((guard or {}).get("pre_trade") or {}).get("candidates") or []:
        tags[str(c.get("ticker")).upper()] = {"risk_level": c.get("risk_level"), "reasons": c.get("reasons") or [],
                                              "earnings_date": c.get("earnings_date"),
                                              "earnings_days_away": c.get("earnings_days_away"),
                                              "blocked": bool(c.get("blocked"))}
    return tags


def alert_key(a):
    return "%s|%s|%s" % (a.get("ticker"), a.get("scope"), " || ".join(sorted(a.get("reasons") or [])))


def save_guard(guard):
    try:
        with open(CATALYST_PATH + ".tmp", "w") as fh:
            json.dump(guard, fh, indent=1, default=str)
        os.replace(CATALYST_PATH + ".tmp", CATALYST_PATH)
    except Exception:
        pass


def held_only_guard():
    """Outside the scan window: held-position catalyst monitor only (no RSI(2) scan)."""
    try:
        import news_catalyst_gate as ncg
        guard = ncg.build_catalyst_guard(candidates=[])
        guard.pop("_actionable_rows", None)
        return guard
    except Exception as e:
        return {"error": "news gate unavailable: %s" % type(e).__name__, "mode": "advisory_alert_only",
                "blocking_enabled": False, "high_risk_alerts": [], "alert_banner": None}


def send_catalyst_alerts(guard, state, now, no_webhook, base_payload=None):
    """POST the signed webhook with a HIGH_RISK_ALERT banner for NEW catalyst alerts.
    Advisory only: never removes candidates. Returns (sent_ok, new_alert_keys)."""
    from datetime import timedelta
    alerts = (guard or {}).get("high_risk_alerts") or []
    seen = dict(state.get("catalyst_alerted") or {})
    fresh = [a for a in alerts if alert_key(a) not in seen]
    if not fresh and base_payload is None:
        return None, []
    if in_quiet_hours(now) and base_payload is None:
        log("catalyst alert: quiet hours 23:00-08:00 CT; not sending (will retry next run)")
        return None, []
    payload = dict(base_payload or {
        "last_scan_ct": now.strftime("%Y-%m-%d %H:%M CT"),
        "source": "coinbase-rsi2-cloud-scanner",
        "new_qualified": [],
    })
    payload["catalyst_guard"] = compact_guard(guard)
    show = fresh or alerts
    if show:
        payload["alert_banner"] = "HIGH_RISK_ALERT (news/catalyst gate, %s): " % (guard or {}).get("mode") + "; ".join(
            "%s [%s] %s" % (a["ticker"], a["scope"], " | ".join(a.get("reasons") or [])[:240]) for a in show)
        payload["catalyst_alerts"] = show
        payload["advisory_note"] = ("Alert only: no RSI(2) candidate is blocked by the news gate; "
                                    "trades proceed unless Kable manually stops them.")
    if no_webhook:
        log("catalyst webhook: skipped (--no-webhook dry run); payload preview: %s" % json.dumps(
            {k: payload.get(k) for k in ("alert_banner", "new_qualified")}, default=str)[:600])
        return None, []
    status, ok = send_signed_webhook(payload)
    log("catalyst webhook: status %s | banner %s" % (status, "yes" if show else "no"))
    if ok:
        ts = now.isoformat(timespec="seconds")
        for a in fresh:
            seen[alert_key(a)] = ts
        cutoff = (now - timedelta(days=7)).isoformat(timespec="seconds")
        state["catalyst_alerted"] = {k: v for k, v in seen.items() if str(v) >= cutoff}
    return ok, [alert_key(a) for a in fresh]

def main():
    ap = argparse.ArgumentParser()
    m = ap.add_mutually_exclusive_group()
    m.add_argument("--scheduled", action="store_true", help="cron run: enforce market-hours window")
    m.add_argument("--once", action="store_true", help="manual run: full live scan anytime")
    ap.add_argument("--no-webhook", action="store_true", help="dry run: never POST")
    a = ap.parse_args()

    now = datetime.now(CT)
    log(f"Last scan: {now.strftime('%Y-%m-%d %H:%M')} CT")
    if a.scheduled and not in_window(now):
        log("Outside Mon-Fri 08:30-15:15 CT scan window; scheduled run exits without scanning.")
        guard = held_only_guard()
        save_guard(guard)
        state = load_state()
        ok, _ = send_catalyst_alerts(guard, state, now, a.no_webhook)
        if ok and not a.no_webhook:
            save_state(state)
        log("held catalyst monitor: mode %s | held %d | high-risk alerts %d" % (
            guard.get("mode"), len(guard.get("held") or []), len(guard.get("high_risk_alerts") or [])))
        return 0

    out = ces.run_scan(SimpleNamespace(tickers=None, refresh_daily=False,
                                       cash=float(os.environ.get("COINBASE_CASH_USD", "19.86"))))
    ces.print_scan(out, False, compact=True)
    q = out.get("qualified_tickers") or []
    day = signal_day(now)
    half = "PM" if now.hour >= 12 else "AM"
    state = load_state()
    same_day = state.get("day") == day
    sent_meta = dict(state.get("sent_meta") or {}) if same_day else {}
    if same_day and not sent_meta and state.get("sent"):
        sent_meta = {t: {"half": half} for t in state.get("sent", [])}
    prev_qualified = set(state.get("last_qualified", [])) if same_day else set()

    def retrigger_reason(r):
        t = r.get("ticker")
        meta = sent_meta.get(t)
        if not meta:
            return "new"
        if t not in prev_qualified:
            return "re_qualified"
        if meta.get("half") != half:
            return "lunch_reset"
        prev_p = meta.get("price")
        cur_p = r.get("price") or r.get("daily_close")
        if prev_p and cur_p and (cur_p - prev_p) / prev_p <= -0.02:
            return "price_drop_2pct"
        prev_r = meta.get("rsi2")
        cur_r = r.get("rsi2")
        if prev_r is not None and cur_r is not None and (prev_r - cur_r) >= 3.0:
            return "deeper_rsi"
        return None

    new = []
    for r in q:
        reason = retrigger_reason(r)
        if reason:
            new.append((r, reason))
    log(f"signal day {day} ({half}): qualified {len(q)} | previously alerted {len(sent_meta)} | triggering {len(new)}")

    rc = 0
    guard = load_guard(out)
    save_guard(guard)
    tags = candidate_tags(guard)
    log("news catalyst gate: mode %s | blocking %s | candidates checked %d | flagged %d | held %d | high-risk alerts %d | %.2fs" % (
        guard.get("mode"), guard.get("blocking_enabled"),
        ((guard.get("pre_trade") or {}).get("candidates_checked") or 0),
        len(((guard.get("pre_trade") or {}).get("flagged_candidates")) or []),
        len(guard.get("held") or []), len(guard.get("high_risk_alerts") or []),
        guard.get("elapsed_sec") or 0.0))
    if guard.get("alert_banner"):
        log(guard["alert_banner"])
    fresh_alerts = [x for x in (guard.get("high_risk_alerts") or [])
                    if alert_key(x) not in (state.get("catalyst_alerted") or {})]
    if new and not a.no_webhook:
        keys = ("ticker", "price", "rsi2", "sma5", "sma200")
        payload = {
            "last_scan_ct": out.get("last_scan_ct"),
            "source": "coinbase-rsi2-cloud-scanner",
            "signal_day": day,
            "session_half": half,
            # Advisory gate: every QUALIFIED candidate stays in new_qualified; flagged ones carry news_gate tags.
            "new_qualified": [{**{k: r.get(k) for k in keys}, "trigger_reason": reason,
                               "news_gate": tags.get(str(r.get("ticker")).upper()) or r.get("news_gate")}
                              for r, reason in new],
        }
        payload["catalyst_guard"] = compact_guard(guard)
        if guard.get("alert_banner"):
            payload["alert_banner"] = guard["alert_banner"]
            payload["catalyst_alerts"] = guard.get("high_risk_alerts") or []
            payload["advisory_note"] = ("Alert only: no RSI(2) candidate is blocked by the news gate; "
                                        "trades proceed unless Kable manually stops them.")
        status, ok = send_signed_webhook(payload)
        log(f"webhook: status {status}")
        if ok:
            ts = now.isoformat(timespec="seconds")
            for r, _ in new:
                sent_meta[r.get("ticker")] = {
                    "half": half,
                    "price": r.get("price") or r.get("daily_close"),
                    "rsi2": r.get("rsi2"),
                    "ts": ts,
                }
            seen = dict(state.get("catalyst_alerted") or {})
            for x in guard.get("high_risk_alerts") or []:
                seen[alert_key(x)] = ts
            state["catalyst_alerted"] = seen
        else:
            rc = 1
    elif new:
        log("webhook: skipped (--no-webhook dry run); dedupe state not updated")
        send_catalyst_alerts(guard, state, now, True, base_payload={"new_qualified": [
            {"ticker": r.get("ticker"), "news_gate": tags.get(str(r.get("ticker")).upper())} for r, _ in new]})
    elif fresh_alerts:
        ok, _ = send_catalyst_alerts(guard, state, now, a.no_webhook)
        if ok is False:
            rc = 1
    else:
        log("webhook: none (no new/re-triggered QUALIFIED tickers, no new catalyst alerts)")

    if not a.no_webhook:
        save_state({"catalyst_alerted": state.get("catalyst_alerted") or {},
                    "day": day, "sent": sorted(sent_meta), "sent_meta": sent_meta,
                    "last_run_ct": now.isoformat(timespec="seconds"),
                    "last_qualified": [r.get("ticker") for r in q]})
    log(f"summary: universe {out.get('universe_size')} scanned {out.get('tickers_scanned')} "
        f"with_daily_data {out.get('tickers_with_daily_data')} qualified {len(q)} new {len(new)} "
        f"elapsed {out.get('elapsed_sec')}s")
    return rc


if __name__ == "__main__":
    sys.exit(main())
