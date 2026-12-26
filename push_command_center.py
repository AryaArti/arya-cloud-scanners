#!/usr/bin/env python3
"""Push one cloud scanner's live status to Arya Trading Command Center.

GET  https://arya-command-center.apps.grok.bot/api/snapshot
POST https://arya-command-center.apps.grok.bot/api/snapshot
     Authorization: Bearer $SNAPSHOT_PUSH_TOKEN   (required on GET and POST)
     body: {"source": "cloud-scanner", "scanners": [...]}
     optional equities refresh: also send "equities"
     optional Kalshi refresh: also send kalshi, arya_state, status_line, alerts

POST replaces each top-level section it receives, so this helper always GETs
the current snapshot first, updates the reporting scanner row (dropping stale
local daemon rows), and, when asked, refreshes equity quotes or live Kalshi
balances/positions. Then it POSTs the merged payload.

When GITHUB_EVENT_NAME is workflow_dispatch, the Cloudflare Timer scanner row
is stamped so the board stays fresh while the local computer sleeps.

If SNAPSHOT_PUSH_TOKEN is unset the helper logs a skip and exits 0. Network
or HTTP failures are logged without the token and also exit 0 so a Command
Center outage never fails a scanner workflow.

Kalshi access in this helper is read-only GETs (balance, positions, resting
orders, public market quotes). It never places or cancels orders.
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
from zoneinfo import ZoneInfo

SNAPSHOT_URL = os.environ.get(
    "SNAPSHOT_URL",
    "https://arya-command-center.apps.grok.bot/api/snapshot",
)
SOURCE = "cloud-scanner"
TIMEOUT_S = 10
UA = "arya-cloud-scanner-push"
TOKEN_ENV = "SNAPSHOT_PUSH_TOKEN"
CT = ZoneInfo("America/Chicago")
HERE = os.path.dirname(os.path.abspath(__file__))
WATCH_CONFIG_PATH = os.environ.get(
    "KALSHI_WATCH_CONFIG",
    os.path.join(HERE, "watch_config.json"),
)

CLOUDFLARE_TIMER = {
    "name": "Cloudflare Timer",
    "kind": "cloud",
    "cadence": "every 5m",
    "cadence_minutes": 5,
    "status": "ok",
}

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


def ct_display(now=None):
    dt = now or datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(CT).strftime("%Y-%m-%d %H:%M:%S CT")


def parse_iso(value):
    if not value or not isinstance(value, str):
        return None
    raw = value.strip()
    if not raw:
        return None
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def newer_iso(candidate, existing):
    """Keep existing timestamp when it is strictly newer than candidate."""
    cand_dt = parse_iso(candidate)
    exist_dt = parse_iso(existing) if existing else None
    if exist_dt is not None and (cand_dt is None or exist_dt > cand_dt):
        return existing
    return candidate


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


def github_event_name(explicit=None):
    if explicit is not None:
        return str(explicit)
    return os.environ.get("GITHUB_EVENT_NAME") or ""


def is_workflow_dispatch(event_name=None):
    return github_event_name(event_name) == "workflow_dispatch"


def merge_scanner_row(scanners, scanner_id, status, last_scan_at):
    """Return a new scanners list with only this cloud scanner row updated."""
    _sid, meta = resolve_scanner(scanner_id)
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


def drop_local_scanners(scanners):
    """Keep cloud scanner rows; drop stale kind=local daemon rows."""
    rows = scanners if isinstance(scanners, list) else []
    out = []
    for row in rows:
        if isinstance(row, dict) and str(row.get("kind") or "").lower() == "local":
            continue
        out.append(row)
    return out


def stamp_cloudflare_timer(scanners, last_scan_at):
    """Upsert the Cloudflare Timer row without moving last_scan_at backwards."""
    rows = copy.deepcopy(scanners) if isinstance(scanners, list) else []
    updated = False
    out = []
    for row in rows:
        if not isinstance(row, dict):
            out.append(row)
            continue
        name = str(row.get("name") or "")
        kind = str(row.get("kind") or "")
        if name == CLOUDFLARE_TIMER["name"] and kind in ("", "cloud"):
            new_row = dict(row)
            new_row["name"] = CLOUDFLARE_TIMER["name"]
            new_row["kind"] = "cloud"
            new_row["cadence"] = CLOUDFLARE_TIMER["cadence"]
            new_row["status"] = "ok"
            new_row["last_scan_at"] = newer_iso(last_scan_at, row.get("last_scan_at"))
            if new_row.get("cadence_minutes") is None:
                new_row["cadence_minutes"] = CLOUDFLARE_TIMER["cadence_minutes"]
            out.append(new_row)
            updated = True
        else:
            out.append(row)
    if not updated:
        out.append(
            {
                "kind": "cloud",
                "name": CLOUDFLARE_TIMER["name"],
                "status": "ok",
                "cadence": CLOUDFLARE_TIMER["cadence"],
                "cadence_minutes": CLOUDFLARE_TIMER["cadence_minutes"],
                "last_scan_at": last_scan_at,
            }
        )
    return out


CATALYST_GUARD_PATH = os.environ.get(
    "CATALYST_GUARD_PATH",
    os.path.join(HERE, "catalyst_guard_latest.json"),
)


def catalyst_notes(path=None):
    """Compact advisory news/catalyst summary for the Coinbase RSI2 Scan row notes."""
    try:
        with open(path or CATALYST_GUARD_PATH) as fh:
            g = json.load(fh)
    except Exception:
        return None
    if not isinstance(g, dict) or "held" not in g:
        return None
    held = g.get("held") or []
    flagged_held = [r for r in held if r.get("risk_level") in ("WATCH", "HIGH_RISK_ALERT")]
    pre = (g.get("pre_trade") or {}).get("flagged_candidates") or []
    parts = ["news gate %s" % ("blocking" if g.get("blocking_enabled") else "alert-only")]
    if flagged_held:
        parts.append("held flags: " + ", ".join("%s %s" % (r.get("ticker"), r.get("risk_level")) for r in flagged_held[:6]))
    else:
        parts.append("held %d clear" % len(held))
    if pre:
        parts.append("candidates flagged: " + ", ".join("%s %s" % (c.get("ticker"), c.get("risk_level")) for c in pre[:6]))
    hi = g.get("high_risk_alerts") or []
    if hi:
        parts.append("HIGH_RISK_ALERT: " + ", ".join(sorted({str(a.get("ticker")) for a in hi})))
    return "market hours | " + " | ".join(parts)


def prepare_cloud_scanners(scanners, scanner_id, status, last_scan_at, event_name=None):
    merged = merge_scanner_row(scanners, scanner_id, status, last_scan_at)
    if scanner_id == "coinbase-rsi2":
        note = catalyst_notes()
        if note:
            for row in merged:
                if isinstance(row, dict) and row.get("name") == SCANNERS["coinbase-rsi2"]["name"]:
                    row["notes"] = note[:300]
    merged = drop_local_scanners(merged)
    if is_workflow_dispatch(event_name):
        merged = stamp_cloudflare_timer(merged, last_scan_at)
    return merged


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _as_float(value):
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    if n != n:  # NaN
        return None
    return n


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
                pos["total_pnl"] = round((float(price) - float(buy)) * float(qty), 2)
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


def load_watch_rules(path=None):
    path = path or WATCH_CONFIG_PATH
    try:
        with open(path) as fh:
            cfg = json.load(fh)
    except Exception:
        return {}
    if not isinstance(cfg, dict):
        return {}
    watches = cfg.get("watches")
    rules = dict(watches) if isinstance(watches, dict) else {}
    for key, value in cfg.items():
        if key in ("watches", "dormant_watches", "poll_seconds_active", "poll_seconds_idle"):
            continue
        if isinstance(value, dict) and key not in rules:
            rules[key] = value
    return rules


def _rule_tp(rule, held_side):
    if not isinstance(rule, dict):
        return None
    rule_side = str(rule.get("side") or "").strip().lower()
    if rule_side in ("yes", "no") and held_side and rule_side != held_side:
        return None
    for key in ("tp", "tp_price", "resting_tp"):
        price = _as_float(rule.get(key))
        if price is not None:
            return price
    return None


def is_closing_order(order, held_side):
    action = str(order.get("action") or "").lower()
    side = str(order.get("side") or "").lower()
    book = str(order.get("book_side") or "").lower()
    if held_side == "no":
        return (action == "buy" and side == "yes") or (action == "sell" and side == "no") or (
            not action and book == "bid"
        )
    return (action == "sell" and side == "yes") or (action == "buy" and side == "no") or (
        not action and book == "ask"
    )


def order_held_price(order, held_side):
    if held_side == "no":
        price = _as_float(order.get("no_price_dollars"))
        if price is not None:
            return price
        yes = _as_float(order.get("yes_price_dollars"))
        return None if yes is None else round(1.0 - yes, 4)
    price = _as_float(order.get("yes_price_dollars"))
    if price is not None:
        return price
    no = _as_float(order.get("no_price_dollars"))
    return None if no is None else round(1.0 - no, 4)


def map_kalshi_order(order):
    if not isinstance(order, dict):
        return None
    market = str(order.get("ticker") or order.get("market") or "").strip()
    if not market:
        return None
    side = str(order.get("side") or order.get("outcome_side") or "").strip().lower() or None
    qty = _as_float(order.get("remaining_count_fp") or order.get("qty") or order.get("count"))
    price = None
    if side == "no":
        price = _as_float(order.get("no_price_dollars"))
    if price is None:
        price = _as_float(
            order.get("yes_price_dollars") or order.get("price") or order.get("limit_price")
        )
    action = str(order.get("action") or "").strip().lower() or None
    mapped = {"market": market}
    if side:
        mapped["side"] = side
    if qty is not None:
        mapped["qty"] = qty
    if price is not None:
        mapped["price"] = price
    if action:
        mapped["action"] = action
    return mapped


def mark_price_for_side(market, held_side):
    market = market or {}
    if held_side == "no":
        bid = _as_float(market.get("no_bid_dollars"))
        if bid is not None:
            return bid
        last = _as_float(market.get("last_price_dollars"))
        return None if last is None else round(1.0 - last, 4)
    bid = _as_float(market.get("yes_bid_dollars"))
    if bid is not None:
        return bid
    return _as_float(market.get("last_price_dollars"))


def map_kalshi_position(raw, market=None, orders=None, watch_rules=None):
    if not isinstance(raw, dict):
        return None
    ticker = str(raw.get("ticker") or raw.get("market") or "").strip()
    if not ticker:
        return None
    fp = _as_float(raw.get("position_fp") if raw.get("position_fp") is not None else raw.get("position"))
    if fp is None or fp == 0:
        return None
    held_side = "no" if fp < 0 else "yes"
    qty = abs(fp)
    exposure = _as_float(raw.get("market_exposure_dollars"))
    buy_price = None
    if exposure is not None and qty:
        buy_price = round(exposure / qty, 4)
    current_price = mark_price_for_side(market, held_side)
    total_pnl = None
    if buy_price is not None and current_price is not None:
        total_pnl = round((current_price - buy_price) * qty, 2)
    take_profit = _rule_tp((watch_rules or {}).get(ticker), held_side)
    if take_profit is None:
        for order in orders or []:
            if not isinstance(order, dict):
                continue
            if str(order.get("ticker") or "") != ticker:
                continue
            if is_closing_order(order, held_side):
                take_profit = order_held_price(order, held_side)
                if take_profit is not None:
                    break
    return {
        "market": ticker,
        "side": held_side,
        "qty": qty,
        "buy_price": buy_price,
        "current_price": current_price,
        "total_pnl": total_pnl,
        "take_profit": take_profit,
    }


def cash_from_balance(payload):
    payload = payload or {}
    dollars = _as_float(payload.get("balance_dollars"))
    if dollars is not None:
        return dollars
    cents = _as_float(payload.get("balance"))
    if cents is None:
        return None
    return round(cents / 100.0, 4)


def portfolio_from_balance(payload):
    payload = payload or {}
    dollars = _as_float(payload.get("portfolio_value_dollars"))
    if dollars is not None:
        return dollars
    cents = _as_float(payload.get("portfolio_value"))
    if cents is None:
        return None
    return round(cents / 100.0, 4)


def build_kalshi_section(balance, positions, orders, markets, checked_at, watch_rules=None):
    mapped_orders = []
    for order in orders or []:
        mapped = map_kalshi_order(order)
        if mapped:
            mapped_orders.append(mapped)
    mapped_positions = []
    for raw in positions or []:
        ticker = str((raw or {}).get("ticker") or "")
        mapped = map_kalshi_position(
            raw,
            market=(markets or {}).get(ticker),
            orders=orders,
            watch_rules=watch_rules,
        )
        if mapped:
            mapped_positions.append(mapped)
    cash = cash_from_balance(balance)
    portfolio_value = portfolio_from_balance(balance)
    return {
        "cash": cash,
        "portfolio": portfolio_value,
        "portfolio_value": portfolio_value,
        "resting_orders_count": len(mapped_orders),
        "checked_at": checked_at,
        "positions": mapped_positions,
        "resting_orders": mapped_orders,
    }


def _response_json(resp):
    if resp is None:
        raise RuntimeError("empty Kalshi response")
    code = getattr(resp, "status_code", None)
    if code != 200:
        raise RuntimeError(f"Kalshi HTTP {code}")
    body = resp.json() if hasattr(resp, "json") else resp
    if not isinstance(body, dict):
        raise RuntimeError("Kalshi response was not an object")
    return body


def kalshi_pages(getter, path, params, key, auth=True):
    rows = []
    cursor = ""
    for _ in range(20):
        query = dict(params or {})
        if cursor:
            query["cursor"] = cursor
        body = _response_json(getter(path, params=query, auth=auth))
        chunk = body.get(key) or []
        if isinstance(chunk, list):
            rows.extend(chunk)
        cursor = body.get("cursor") or ""
        if not cursor:
            break
    return rows


def default_kalshi_getter():
    import kalshi as k

    def getter(path, params=None, auth=True):
        return k.get(path, params=params, auth=auth)

    return getter


def fetch_kalshi_snapshot(getter=None, watch_rules=None, checked_at=None):
    """Read-only Kalshi GETs mapped onto the Command Center kalshi section."""
    getter = getter or default_kalshi_getter()
    watch_rules = load_watch_rules() if watch_rules is None else watch_rules
    checked_at = checked_at or utc_now_iso()
    balance = _response_json(getter("/portfolio/balance"))
    positions = kalshi_pages(
        getter,
        "/portfolio/positions",
        {"limit": 200, "count_filter": "position"},
        "market_positions",
    )
    orders = kalshi_pages(
        getter,
        "/portfolio/orders",
        {"status": "resting", "limit": 200},
        "orders",
    )
    markets = {}
    tickers = []
    seen = set()
    for raw in positions:
        ticker = str((raw or {}).get("ticker") or "").strip()
        fp = _as_float((raw or {}).get("position_fp"))
        if ticker and fp and ticker not in seen:
            seen.add(ticker)
            tickers.append(ticker)
    for ticker in tickers:
        try:
            body = _response_json(getter(f"/markets/{ticker}", auth=False))
            market = body.get("market") if isinstance(body.get("market"), dict) else body
            markets[ticker] = market
        except Exception as exc:
            log(f"market quote skip {ticker}: {type(exc).__name__}")
    return build_kalshi_section(balance, positions, orders, markets, checked_at, watch_rules)


def scanner_error_alerts(scanners, reporting_name, status, last_scan_at):
    alerts = []
    if status == "error":
        alerts.append(
            {
                "level": "error",
                "message": f"{reporting_name} reported error",
                "at": last_scan_at,
            }
        )
    for row in scanners or []:
        if not isinstance(row, dict):
            continue
        name = str(row.get("name") or "")
        if name == reporting_name:
            continue
        if str(row.get("status") or "") == "error":
            alerts.append(
                {
                    "level": "error",
                    "message": f"{name} is in error",
                    "at": row.get("last_scan_at") or last_scan_at,
                }
            )
    return alerts[:40]


def derive_arya_state(status, kalshi_section, alerts):
    if status == "error" or alerts:
        return "alert"
    positions = (kalshi_section or {}).get("positions") or []
    if positions:
        return "trading"
    return "watching"


def derive_status_line(kalshi_section, arya_state, display_time):
    kalshi_section = kalshi_section or {}
    n_pos = len(kalshi_section.get("positions") or [])
    n_ord = int(kalshi_section.get("resting_orders_count") or 0)
    cash = kalshi_section.get("cash")
    cash_txt = "cash n/a" if cash is None else f"cash ${float(cash):.2f}"
    if arya_state == "alert":
        prefix = "Cloud scanners need attention"
    elif arya_state == "trading":
        prefix = f"{n_pos} Kalshi position" + ("" if n_pos == 1 else "s")
    else:
        prefix = "Watching Kalshi from the cloud"
    line = f"{prefix} · {cash_txt} · {n_ord} resting · {display_time}"
    return line[:200]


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
    refresh_kalshi=False,
    getter=None,
    poster=None,
    quote_fetcher=None,
    kalshi_fetcher=None,
    now=None,
    event_name=None,
):
    """GET snapshot, merge one scanner row, POST. Never raises to the caller."""
    token = (token if token is not None else os.environ.get(TOKEN_ENV) or "").strip()
    if not token:
        log("SNAPSHOT_PUSH_TOKEN unset; skipping Command Center push")
        return {"ok": True, "skipped": True, "reason": "token_unset"}

    status = "ok" if str(status).strip().lower() == "ok" else "error"
    last_scan_at = utc_now_iso(now)
    display_time = ct_display(now)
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
        scanners = prepare_cloud_scanners(
            snap.get("scanners"), scanner_id, status, last_scan_at, event_name=event_name
        )
        body = {
            "source": SOURCE,
            "scanners": scanners,
            "updated_at": last_scan_at,
            "updated_at_display": display_time,
        }
        if "local_daemons" in snap:
            body["local_daemons"] = []
        if refresh_equities:
            equities = snap.get("equities")
            tickers = listed_equity_tickers(equities)
            quotes = fetch_quotes(tickers, fetcher=quote_fetcher)
            if quotes:
                body["equities"] = merge_equity_quotes(equities, quotes, last_scan_at)
            else:
                log("equity quote refresh skipped: no prices fetched")
        kalshi_section = None
        if refresh_kalshi:
            fetcher = kalshi_fetcher or fetch_kalshi_snapshot
            try:
                try:
                    kalshi_section = fetcher(checked_at=last_scan_at)
                except TypeError:
                    kalshi_section = fetcher()
            except Exception as exc:
                log(f"Kalshi snapshot skip: {type(exc).__name__}")
                kalshi_section = None
            if isinstance(kalshi_section, dict):
                body["kalshi"] = kalshi_section
                _, meta = resolve_scanner(scanner_id)
                alerts = scanner_error_alerts(scanners, meta["name"], status, last_scan_at)
                arya_state = derive_arya_state(status, kalshi_section, alerts)
                body["alerts"] = alerts
                body["arya_state"] = arya_state
                body["status_line"] = derive_status_line(kalshi_section, arya_state, display_time)
            else:
                log("Kalshi snapshot refresh skipped")
        post_status, post_payload = poster(body)
        if post_status < 200 or post_status >= 300:
            err = ""
            if isinstance(post_payload, dict):
                err = str(post_payload.get("error") or "")
            log(f"Command Center POST failed: HTTP {post_status}" + (f" {err}" if err else ""))
            return {"ok": False, "skipped": False, "reason": "post_failed"}
        _, meta = resolve_scanner(scanner_id)
        extra = ""
        if "equities" in body:
            extra += " + equities"
        if "kalshi" in body:
            extra += " + kalshi"
        log(f"Command Center push ok: {meta['name']} status={status}{extra}")
        return {
            "ok": True,
            "skipped": False,
            "scanner": meta["name"],
            "status": status,
            "last_scan_at": last_scan_at,
            "refreshed_equities": "equities" in body,
            "refreshed_kalshi": "kalshi" in body,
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
    ap.add_argument(
        "--refresh-kalshi",
        action="store_true",
        help="also refresh live Kalshi cash, positions, and resting orders (read-only GETs)",
    )
    return ap.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        resolve_scanner(args.scanner)
    except ValueError as exc:
        log(str(exc))
        return 0
    push_status(
        args.scanner,
        args.status,
        refresh_equities=args.refresh_equities,
        refresh_kalshi=args.refresh_kalshi,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
