#!/usr/bin/env python3
"""Push one cloud scanner's live status to Arya Trading Command Center.

GET  https://arya-command-center.apps.grok.bot/api/snapshot
POST https://arya-command-center.apps.grok.bot/api/snapshot
     Authorization: Bearer $SNAPSHOT_PUSH_TOKEN   (required on GET and POST)
     body: {"source": "cloud-scanner", "scanners": [...]}
     optional equities refresh: also send "equities"

POST replaces each top-level section it receives, so this helper always GETs
the current snapshot first, updates only the reporting scanner row (and, when
asked, current_price on listed equity tickers), then POSTs the merged arrays.

If SNAPSHOT_PUSH_TOKEN is unset the helper logs a skip and exits 0. Network
or HTTP failures are logged without the token and also exit 0 so a Command
Center outage never fails a scanner workflow.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

SNAPSHOT_URL = os.environ.get(
    "SNAPSHOT_URL",
    "https://arya-command-center.apps.grok.bot/api/snapshot",
)
SOURCE = "cloud-scanner"
TIMEOUT_S = 10
UA = "arya-cloud-scanner-push"
TOKEN_ENV = "SNAPSHOT_PUSH_TOKEN"

# Display names and cadences match GET /api/snapshot scanners[] rows.
SCANNERS = {
    "weather-scout": {
        "name": "Weather Scout",
        "cadence": "every 15m",
        "cadence_minutes": 15,
    },
    "take-profit-watcher": {
        "name": "Take-Profit Watcher",
        "cadence": "every 5m",
        "cadence_minutes": 5,
    },
    "forecast-guard": {
        "name": "Forecast Guard",
        "cadence": "every 5m",
        "cadence_minutes": 5,
    },
    "coinbase-rsi2": {
        "name": "Coinbase RSI2 Scan",
        "cadence": "every 15m",
        "cadence_minutes": 15,
        "notes": "market hours",
    },
    "cloud-watchdog": {
        "name": "Cloud Watchdog",
        "cadence": "every 60m",
        "cadence_minutes": 60,
    },
    "asos-lock-shadow": {
        "name": "ASOS Lock Shadow",
        "cadence": "every 5m",
        "cadence_minutes": 5,
        "notes": "log-only",
    },
}

ALIASES = {}
for _sid, _meta in SCANNERS.items():
    ALIASES[_sid] = _sid
    ALIASES[_sid.replace("-", " ")] = _sid
    ALIASES[_meta["name"].lower()] = _sid
    ALIASES[_meta["name"].lower().replace("-", " ")] = _sid
ALIASES["weather scout"] = "weather-scout"
ALIASES["take profit watcher"] = "take-profit-watcher"
ALIASES["tp watcher"] = "take-profit-watcher"
ALIASES["coinbase rsi2 scan"] = "coinbase-rsi2"
ALIASES["coinbase rsi2"] = "coinbase-rsi2"


def log(msg):
    print(msg, flush=True)


def utc_now_iso(now=None):
    dt = now or datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(dt.microsecond / 1000):03d}Z"


def resolve_scanner(raw):
    key = (raw or "").strip().lower()
    sid = ALIASES.get(key) or ALIASES.get(key.replace("_", "-"))
    if not sid:
        raise ValueError(f"unknown scanner {raw!r}")
    return sid, SCANNERS[sid]


def snapshot_body(payload):
    if not isinstance(payload, dict):
        return {}
    inner = payload.get("snapshot")
    if isinstance(inner, dict):
        return inner
    return payload


def merge_scanner_row(scanners, scanner_id, status, last_scan_at):
    """Return a new scanners list with only this cloud scanner row updated."""
    sid, meta = resolve_scanner(scanner_id)
    rows = copy.deepcopy(scanners) if isinstance(scanners, list) else []
    target_name = meta["name"]
    updated = False
    out = []
    for row in rows:
        if not isinstance(row, dict):
            out.append(row)
            continue
        name = str(row.get("name") or "")
        kind = str(row.get("kind") or "")
        if name == target_name and kind in ("", "cloud"):
            new_row = dict(row)
            new_row["name"] = target_name
            new_row["kind"] = "cloud"
            new_row["status"] = status
            new_row["last_scan_at"] = last_scan_at
            new_row["cadence"] = row.get("cadence") or meta["cadence"]
            if row.get("cadence_minutes") is None:
                new_row["cadence_minutes"] = meta["cadence_minutes"]
            if meta.get("notes") and not new_row.get("notes"):
                new_row["notes"] = meta["notes"]
            out.append(new_row)
            updated = True
        else:
            out.append(row)
    if not updated:
        new_row = {
            "kind": "cloud",
            "name": target_name,
            "status": status,
            "cadence": meta["cadence"],
            "last_scan_at": last_scan_at,
            "cadence_minutes": meta["cadence_minutes"],
        }
        if meta.get("notes"):
            new_row["notes"] = meta["notes"]
        out.append(new_row)
    return out


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def merge_equity_quotes(equities, quotes, checked_at):
    """Update current_price for listed tickers; keep qty, buy_price, pending flags."""
    if not isinstance(equities, dict):
        return equities
    merged = copy.deepcopy(equities)
    quotes = quotes or {}
    accounts = merged.get("accounts")
    if not isinstance(accounts, list):
        return merged
    any_price = False
    for account in accounts:
        if not isinstance(account, dict):
            continue
        positions = account.get("positions")
        if not isinstance(positions, list):
            continue
        account_touched = False
        for pos in positions:
            if not isinstance(pos, dict):
                continue
            ticker = str(pos.get("ticker") or "").strip().upper()
            price = quotes.get(ticker)
            if not ticker or not _is_number(price):
                continue
            pos["current_price"] = float(price)
            qty, buy = pos.get("qty"), pos.get("buy_price")
            if _is_number(qty) and _is_number(buy):
                pos["total_pnl"] = round((float(price) - float(buy)) * float(qty), 4)
                if pos.get("pending_live_push") is True:
                    pos["pending_live_push"] = False
            # qty / buy_price missing: leave pending_live_push and those fields as-is
            account_touched = True
            any_price = True
        if account_touched:
            account["checked_at"] = checked_at
    if any_price:
        merged["checked_at"] = checked_at
    return merged


def listed_equity_tickers(equities):
    tickers = []
    seen = set()
    if not isinstance(equities, dict):
        return tickers
    for account in equities.get("accounts") or []:
        if not isinstance(account, dict):
            continue
        for pos in account.get("positions") or []:
            if not isinstance(pos, dict):
                continue
            ticker = str(pos.get("ticker") or "").strip().upper()
            if ticker and ticker not in seen:
                seen.add(ticker)
                tickers.append(ticker)
    return tickers


def yahoo_last_price(ticker, timeout=TIMEOUT_S):
    """Public Yahoo Finance chart quote. No API key. Returns float or None."""
    last = None
    for host in ("query1", "query2"):
        url = (
            "https://%s.finance.yahoo.com/v8/finance/chart/%s"
            "?interval=1d&range=1d&includePrePost=false"
            % (host, urllib.parse.quote(ticker))
        )
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            result = ((data.get("chart") or {}).get("result") or [None])[0] or {}
            meta = result.get("meta") or {}
            price = meta.get("regularMarketPrice")
            if _is_number(price):
                return float(price)
            last = "no regularMarketPrice"
        except Exception as exc:
            last = type(exc).__name__
    log(f"quote skip {ticker}: {last}")
    return None


def fetch_quotes(tickers, fetcher=None):
    fetcher = fetcher or yahoo_last_price
    quotes = {}
    for ticker in tickers:
        try:
            price = fetcher(ticker)
        except Exception as exc:
            log(f"quote skip {ticker}: {type(exc).__name__}")
            continue
        if _is_number(price):
            quotes[ticker] = float(price)
    return quotes


def http_json(method, url, body=None, token=None, timeout=TIMEOUT_S):
    data = None if body is None else json.dumps(body, separators=(",", ":")).encode("utf-8")
    headers = {"User-Agent": UA, "Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            parsed = json.loads(raw) if raw else {}
            return resp.status, parsed
    except urllib.error.HTTPError as exc:
        raw = ""
        try:
            raw = exc.read().decode("utf-8", "replace")
        except Exception:
            raw = ""
        parsed = {}
        if raw:
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = {"error": "non-json"}
        return exc.code, parsed


def push_status(
    scanner_id,
    status,
    token=None,
    refresh_equities=False,
    getter=None,
    poster=None,
    quote_fetcher=None,
    now=None,
):
    """GET snapshot, merge one scanner row, POST. Never raises to the caller."""
    token = (token if token is not None else os.environ.get(TOKEN_ENV) or "").strip()
    if not token:
        log("SNAPSHOT_PUSH_TOKEN unset; skipping Command Center push")
        return {"ok": True, "skipped": True, "reason": "token_unset"}

    status = "ok" if str(status).strip().lower() == "ok" else "error"
    last_scan_at = utc_now_iso(now)
    getter = getter or (
        lambda: http_json("GET", SNAPSHOT_URL, token=token, timeout=TIMEOUT_S)
    )
    poster = poster or (
        lambda payload: http_json("POST", SNAPSHOT_URL, body=payload, token=token, timeout=TIMEOUT_S)
    )

    try:
        get_status, payload = getter()
        if get_status != 200 or not isinstance(payload, dict):
            log(f"Command Center GET failed: HTTP {get_status}")
            return {"ok": False, "skipped": False, "reason": "get_failed"}
        snap = snapshot_body(payload)
        scanners = merge_scanner_row(snap.get("scanners"), scanner_id, status, last_scan_at)
        body = {"source": SOURCE, "scanners": scanners}
        if refresh_equities:
            equities = snap.get("equities")
            tickers = listed_equity_tickers(equities)
            quotes = fetch_quotes(tickers, fetcher=quote_fetcher)
            if quotes:
                body["equities"] = merge_equity_quotes(equities, quotes, last_scan_at)
            else:
                log("equity quote refresh skipped: no prices fetched")
        post_status, post_payload = poster(body)
        if post_status < 200 or post_status >= 300:
            err = ""
            if isinstance(post_payload, dict):
                err = str(post_payload.get("error") or "")
            log(f"Command Center POST failed: HTTP {post_status}" + (f" {err}" if err else ""))
            return {"ok": False, "skipped": False, "reason": "post_failed"}
        _, meta = resolve_scanner(scanner_id)
        extra = " + equities" if "equities" in body else ""
        log(f"Command Center push ok: {meta['name']} status={status}{extra}")
        return {
            "ok": True,
            "skipped": False,
            "scanner": meta["name"],
            "status": status,
            "last_scan_at": last_scan_at,
            "refreshed_equities": "equities" in body,
        }
    except Exception as exc:
        log(f"Command Center push failed: {type(exc).__name__}")
        return {"ok": False, "skipped": False, "reason": "exception"}


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Push cloud scanner status to Command Center")
    ap.add_argument("--scanner", required=True, help="scanner id or Command Center display name")
    ap.add_argument("--status", required=True, choices=("ok", "error"))
    ap.add_argument(
        "--refresh-equities",
        action="store_true",
        help="also refresh current_price for tickers listed in snapshot equities",
    )
    return ap.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        resolve_scanner(args.scanner)
    except ValueError as exc:
        log(str(exc))
        return 0
    push_status(args.scanner, args.status, refresh_equities=args.refresh_equities)
    return 0


if __name__ == "__main__":
    sys.exit(main())
