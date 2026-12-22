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
        log("Outside Mon-Fri 08:30-15:15 CT scan window; scheduled run exits without scanning or webhook.")
        return 0

    out = ces.run_scan(SimpleNamespace(tickers=None, refresh_daily=False,
                                       cash=float(os.environ.get("COINBASE_CASH_USD", "19.86"))))
    ces.print_scan(out, False)
    q = out.get("qualified_tickers") or []
    day = signal_day(now)
    state = load_state()
    sent = set(state.get("sent", [])) if state.get("day") == day else set()
    new = [r for r in q if r.get("ticker") not in sent]
    log(f"signal day {day}: qualified {len(q)} | already alerted today {len(sent & {r.get('ticker') for r in q})} | new {len(new)}")
    for r in q:
        log(f"  QUALIFIED {r.get('ticker')} rsi2={r.get('rsi2')} close={r.get('daily_close')} sma200={r.get('sma200')}")

    rc = 0
    if new and not a.no_webhook:
        keys = ("ticker", "usd_product_id", "rsi2", "daily_close", "sma5", "sma200", "price",
                "sources_agreed", "entry_timing", "fractionable", "hc_rank")
        payload = {
            "last_scan_ct": out.get("last_scan_ct"),
            "source": "coinbase-rsi2-cloud-scanner",
            "read_only": True,
            "strategy": "CONNORS_RSI2_MEAN_REVERSION (Close > 200-DMA, RSI(2) < 10, >=2/3 sources agree; no IBS)",
            "note": "New QUALIFIED Coinbase equity setups. Scanner never places orders; Arya decides entries.",
            "signal_day": day,
            "session": (out.get("session") or {}).get("session"),
            "new_qualified": [{k: r.get(k) for k in keys} for r in new],
            "all_qualified_today": [r.get("ticker") for r in q],
        }
        status, ok = send_signed_webhook(payload)
        log(f"webhook: status {status}")
        if ok:
            sent |= {r.get("ticker") for r in new}
        else:
            rc = 1
    elif new:
        log("webhook: skipped (--no-webhook dry run); dedupe state not updated")
    else:
        log("webhook: none (no new QUALIFIED tickers)")

    if not a.no_webhook:
        save_state({"day": day, "sent": sorted(sent), "last_run_ct": now.isoformat(timespec="seconds"),
                    "last_qualified": [r.get("ticker") for r in q]})
    log(f"summary: universe {out.get('universe_size')} scanned {out.get('tickers_scanned')} "
        f"with_daily_data {out.get('tickers_with_daily_data')} qualified {len(q)} new {len(new)} "
        f"elapsed {out.get('elapsed_sec')}s")
    return rc


if __name__ == "__main__":
    sys.exit(main())
