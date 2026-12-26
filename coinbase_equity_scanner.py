#!/usr/bin/env python3
"""
coinbase_equity_scanner.py - Read-only Coinbase US Stock & ETF scanner + backtester.
UNIVERSE (2026-12-21 18:2x): 837 high-conviction tickers from high_conviction_837.json.
ACTIVE STRATEGY (2026-12-21): CONNORS_RSI2_MEAN_REVERSION only (strategy="connors_rsi2_only"). IBS excluded.
  Entry: completed daily Close > 200-DMA AND Wilder RSI(2) < 10, plus >=2/3 live quote sources agree within 0.35%.
  Watchlist: Close > 200-DMA AND 10 <= RSI(2) < 20.  Exit: Close > 5-DMA or max 5 trading days. No brackets.
Separate from /workspace/kalshi-scan/. Never places orders.

Live quote sources (free, no API keys):
  1. Yahoo Finance chart API  (15m candles 5d + live regular/extended price)
  2. CNBC quote API           (batched, all tickers in one call)
  3. Robinhood market data    (batched quotes, bid/ask)
  Stooq is probed but blocked from this box (JS browser-verification page / HTTP 404).

Cross-validation gate: >= 2 of 3 sources fresh and agreeing within <= 0.35%.

Usage:
  python3 coinbase_equity_scanner.py --once [--json] [--cash 19.86]
  python3 coinbase_equity_scanner.py --interval 300
  python3 coinbase_equity_scanner.py --backtest [--bt-interval 15m|60m]
"""
import argparse, json, math, os, sys, time
import urllib.parse, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
OUT_PATH = os.path.join(HERE, "coinbase_equity_scan_latest.json")
BT_PATH = os.path.join(HERE, "coinbase_equity_backtest_latest.json")
CT = ZoneInfo("America/Chicago")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"

# Verified as Coinbase EQUITY products ({TICKER}-USD) via coinbase_products_get(product_type=EQUITY), 2026-12-21.
DEFAULT_UNIVERSE = ["SPY", "QQQ", "IWM", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "META",
                    "AMD", "GOOGL", "PLTR", "COIN", "MSTR", "SOXL", "TQQQ", "SQQQ",
                    "SOFI", "F", "INTC", "BAC", "XLF"]
ETFS = {"SPY", "QQQ", "IWM", "SOXL", "TQQQ", "SQQQ", "XLF"}

MAX_DIVERGENCE = 0.0035
FRESH_MAX_AGE_SEC = 4 * 86400

TP_MIN, TP_MAX = 0.008, 0.020
TP_ATR_MULT = 1.2
SL_ATR_MULT = 0.8
SL_MIN, SL_MAX = 0.004, 0.015
MIN_RR = 1.3
RSI_LO, RSI_HI = 45.0, 68.0
MAX_EXT_VWAP = 0.015
MIN_ATR_PCT = 0.0025

NYSE_HOLIDAYS = {"2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19",
                 "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
                 "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
                 "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24"}


def http_get(url, timeout=8, accept="application/json"):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def http_json(url, timeout=8, retries=1):
    last = None
    for i in range(retries + 1):
        try:
            return json.loads(http_get(url, timeout=timeout))
        except Exception as e:
            last = e
            if i < retries:
                time.sleep(0.3)
    raise RuntimeError(type(last).__name__ + ": " + str(last))


def iso(ts):
    return datetime.fromtimestamp(ts, CT).isoformat(timespec="seconds") if ts is not None else None


def parse_iso(s):
    if not s:
        return None
    try:
        s = s.replace("Z", "+00:00")
        if len(s) >= 5 and s[-5] in "+-" and s[-3] != ":":
            s = s[:-2] + ":" + s[-2:]
        return datetime.fromisoformat(s).timestamp()
    except Exception:
        return None


def fnum(x):
    try:
        if x is None:
            return None
        v = float(str(x).replace(",", "").replace("$", ""))
        return v if v > 0 and math.isfinite(v) else None
    except Exception:
        return None


def r4(x, n=4):
    return round(x, n) if isinstance(x, (int, float)) else None


# ------------------------------------------------------------- session
def market_session(now=None):
    now = now or datetime.now(CT)
    d = now.strftime("%Y-%m-%d")
    wd = now.weekday()
    mins = now.hour * 60 + now.minute + now.second / 60.0
    hol = lambda x: x.strftime("%Y-%m-%d") in NYSE_HOLIDAYS
    if wd >= 5:
        sess = "CLOSED"
    elif d in NYSE_HOLIDAYS and mins < 19 * 60:
        sess = "CLOSED"
    elif mins >= 19 * 60:
        nxt = now + timedelta(days=1)
        sess = "CLOSED" if (nxt.weekday() >= 5 or hol(nxt)) else "OVERNIGHT"
    elif mins < 3 * 60:
        prev = now - timedelta(days=1)
        sess = "CLOSED" if (prev.weekday() >= 5 or hol(prev)) else "OVERNIGHT"
    elif mins < 8 * 60 + 30:
        sess = "PRE_MARKET"
    elif mins < 15 * 60:
        sess = "NORMAL"
    elif mins < 18 * 60 + 44.5:
        sess = "AFTER_HOURS"
    else:
        sess = "CLOSED"
    frac = sess == "NORMAL"
    if frac:
        rule = "fractional shares / notional orders down to USD 1 allowed"
    elif sess in ("PRE_MARKET", "AFTER_HOURS", "OVERNIGHT"):
        rule = "whole-share LIMIT orders only (no fractional)"
    else:
        rule = "market closed - no equity order entry"
    return {"session": sess, "now_ct": now.isoformat(timespec="seconds"), "fractional_ok": frac,
            "order_rule": rule, "extended_hours": sess in ("PRE_MARKET", "AFTER_HOURS", "OVERNIGHT")}


# ------------------------------------------------------------- sources
def yahoo_chart(ticker, interval="15m", rng="5d", prepost=True, period1=None, timeout=8):
    q = ("period1=%d&period2=%d" % (period1, int(time.time()) + 86400)) if period1 is not None else ("range=" + rng)
    last = None
    for host in ("query1", "query2"):
        url = ("https://%s.finance.yahoo.com/v8/finance/chart/%s?interval=%s&%s&includePrePost=%s"
               % (host, urllib.parse.quote(ticker), interval, q, "true" if prepost else "false"))
        try:
            d = http_json(url, timeout=timeout)
            r = (d.get("chart") or {}).get("result")
            if r:
                return r[0]
            last = (d.get("chart") or {}).get("error")
        except Exception as e:
            last = e
    raise RuntimeError("yahoo %s: %s" % (ticker, last))


def bars_from_chart(res, regular_only=False):
    ts = res.get("timestamp") or []
    q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    n = len(ts)
    bars = []
    for i, t in enumerate(ts):
        vals = [(q.get(k) or [None] * n)[i] for k in ("open", "high", "low", "close", "volume")]
        o, h, l, c, v = vals
        if None in (o, h, l, c):
            continue
        dt = datetime.fromtimestamp(t, CT)
        m = dt.hour * 60 + dt.minute
        regular = (8 * 60 + 30) <= m < 15 * 60
        if regular_only and not regular:
            continue
        bars.append({"t": t, "dt": dt, "o": o, "h": h, "l": l, "c": c, "v": v or 0, "regular": regular})
    return bars


def yahoo_parse(res, sess):
    meta = res.get("meta") or {}
    bars = bars_from_chart(res)
    reg_price, reg_time = fnum(meta.get("regularMarketPrice")), meta.get("regularMarketTime")
    ext = [b for b in bars if not b["regular"]]
    price, ptime, kind = reg_price, reg_time, "regular"
    if sess["extended_hours"] or sess["session"] == "CLOSED":
        if ext and ext[-1]["t"] >= (reg_time or 0):
            price, ptime, kind = ext[-1]["c"], ext[-1]["t"], "extended"
        elif fnum(meta.get("fulldayPrice")) and sess["extended_hours"]:
            price, ptime, kind = fnum(meta.get("fulldayPrice")), None, "fullday"
    return {"price": price, "time": ptime, "kind": kind, "regular_price": reg_price, "bars": bars}


def cnbc_quotes(tickers, sess):
    syms = "|".join(t.replace("-", ".") for t in tickers)
    url = ("https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol?symbols="
           + urllib.parse.quote(syms, safe="|.") +
           "&requestMethod=itv&noform=1&partnerId=2&fund=1&exthrs=1&output=json")
    d = http_json(url)
    out = {}
    for q in ((d.get("FormattedQuoteResult") or {}).get("FormattedQuote") or []):
        sym = (q.get("symbol") or "").replace(".", "-")
        if q.get("code") not in (0, "0"):
            continue
        ext = q.get("ExtendedMktQuote") or {}
        reg_price, reg_time = fnum(q.get("last")), parse_iso(q.get("last_time"))
        price, ptime, kind = reg_price, reg_time, "regular"
        et = parse_iso(ext.get("last_time"))
        if fnum(ext.get("last")) and (sess["extended_hours"] or (sess["session"] == "CLOSED" and (et or 0) > (reg_time or 0))):
            price, ptime, kind = fnum(ext.get("last")), et, "extended"
        out[sym] = {"price": price, "time": ptime, "kind": kind, "regular_price": reg_price}
    return out


def robinhood_quotes(tickers, sess):
    syms = ",".join(t.replace("-", ".") for t in tickers)
    d = http_json("https://api.robinhood.com/marketdata/quotes/?symbols=" + urllib.parse.quote(syms, safe=",."))
    out = {}
    for q in d.get("results") or []:
        if not q:
            continue
        sym = q.get("symbol", "").replace(".", "-")
        reg_price, reg_time = fnum(q.get("last_trade_price")), parse_iso(q.get("venue_last_trade_time"))
        ext_price = fnum(q.get("last_extended_hours_trade_price") or q.get("last_non_reg_trade_price"))
        ext_time = parse_iso(q.get("venue_last_non_reg_trade_time"))
        bid, ask = fnum(q.get("bid_price")), fnum(q.get("ask_price"))
        price, ptime, kind = reg_price, reg_time, "regular"
        if sess["extended_hours"]:
            if bid and ask and ask >= bid:
                price, ptime, kind = (bid + ask) / 2.0, parse_iso(q.get("venue_bid_time")) or ext_time, "ext_mid"
            elif ext_price:
                price, ptime, kind = ext_price, ext_time, "extended"
        elif sess["session"] == "CLOSED" and ext_price and (ext_time or 0) > (reg_time or 0):
            price, ptime, kind = ext_price, ext_time, "last_extended"
        out[sym] = {"price": price, "time": ptime, "kind": kind, "regular_price": reg_price, "bid": bid, "ask": ask}
    return out


def probe_stooq(path="https://stooq.com/q/l/?s=spy.us&f=sd2t2ohlcv&h&e=csv"):
    t0 = time.time()
    try:
        txt = http_get(path, timeout=6, accept="text/csv,*/*").decode("utf-8", "ignore")
        ok = txt.lower().startswith(("symbol", "date"))
        return {"ok": ok, "latency_sec": round(time.time() - t0, 3),
                "note": "csv ok" if ok else "non-CSV response (JavaScript browser-verification page)"}
    except urllib.error.HTTPError as e:
        return {"ok": False, "latency_sec": round(time.time() - t0, 3), "note": "HTTP %d" % e.code}
    except Exception as e:
        return {"ok": False, "latency_sec": round(time.time() - t0, 3), "note": type(e).__name__ + ": " + str(e)}


# ------------------------------------------------------------- indicators
def ema(vals, n):
    if len(vals) < n:
        return None
    k = 2.0 / (n + 1)
    e = sum(vals[:n]) / n
    for v in vals[n:]:
        e = v * k + e * (1 - k)
    return e


def rsi(vals, n=14):
    if len(vals) < n + 1:
        return None
    g = l = 0.0
    for i in range(1, n + 1):
        ch = vals[i] - vals[i - 1]
        g += max(ch, 0); l += max(-ch, 0)
    ag, al = g / n, l / n
    for i in range(n + 1, len(vals)):
        ch = vals[i] - vals[i - 1]
        ag = (ag * (n - 1) + max(ch, 0)) / n
        al = (al * (n - 1) + max(-ch, 0)) / n
    return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)


def atr(bars, n=14):
    if len(bars) < n + 1:
        return None
    trs = [max(bars[i]["h"] - bars[i]["l"], abs(bars[i]["h"] - bars[i - 1]["c"]), abs(bars[i]["l"] - bars[i - 1]["c"]))
           for i in range(1, len(bars))]
    a = sum(trs[:n]) / n
    for tr in trs[n:]:
        a = (a * (n - 1) + tr) / n
    return a


def to_hourly(bars):
    out, cur = [], None
    for b in bars:
        m = b["dt"].hour * 60 + b["dt"].minute - (8 * 60 + 30)
        key = (b["dt"].date(), m // 60)
        if cur is None or cur["key"] != key:
            if cur:
                out.append(cur)
            cur = dict(b, key=key)
        else:
            cur["h"] = max(cur["h"], b["h"]); cur["l"] = min(cur["l"], b["l"])
            cur["c"] = b["c"]; cur["v"] += b["v"]
    if cur:
        out.append(cur)
    return out


def compute_features(reg, price, bar_minutes=15):
    if len(reg) < 30:
        return None
    closes = [b["c"] for b in reg]
    last_day = reg[-1]["dt"].date()
    today = [b for b in reg if b["dt"].date() == last_day]
    prior = sorted({b["dt"].date() for b in reg if b["dt"].date() != last_day})
    hourly = reg if bar_minutes == 60 else to_hourly(reg)
    h1c = [b["c"] for b in hourly]
    vv = sum(b["v"] for b in today)
    vwap = sum((b["h"] + b["l"] + b["c"]) / 3.0 * b["v"] for b in today) / vv if vv > 0 else None
    day_vols = [sum(b["v"] for b in reg if b["dt"].date() == d) for d in prior]
    avg_dv = sum(day_vols) / len(day_vols) if day_vols else None
    bpd = len([b for b in reg if b["dt"].date() == prior[-1]]) if prior else len(today)
    frac = min(1.0, len(today) / max(bpd, 1))
    rvol = (vv / (avg_dv * frac)) if avg_dv and frac > 0 else None
    a1h = atr(hourly, 14)
    a_bar = atr(reg, 14)
    ref = price or closes[-1]
    per_hour = max(1, 60 // bar_minutes)
    return {
        "last_bar_close": closes[-1],
        "last_bar_time_ct": reg[-1]["dt"].isoformat(timespec="minutes"),
        "chg_15m_pct": (closes[-1] / closes[-2] - 1) * 100 if len(closes) > 1 and bar_minutes == 15 else None,
        "chg_1h_pct": (closes[-1] / closes[-1 - per_hour] - 1) * 100 if len(closes) > per_hour else None,
        "vwap": vwap,
        "ema20_15m": ema(closes, 20) if bar_minutes == 15 else None,
        "ema50_15m": ema(closes, 50) if bar_minutes == 15 else None,
        "ema20_1h": ema(h1c, 20), "ema50_1h": ema(h1c, 50),
        "rsi14_15m": rsi(closes, 14), "rsi14_1h": rsi(h1c, 14),
        "atr14_1h": a1h, "atr14_1h_pct": a1h / ref * 100 if a1h and ref else None,
        "atr14_bar_pct": a_bar / ref * 100 if a_bar and ref else None,
        "rel_volume": rvol,
        "day_high": max(b["h"] for b in today), "day_low": min(b["l"] for b in today),
        "swing_low": min(b["l"] for b in today[-per_hour * 2:]),
    }


def evaluate(f, price):
    if not f or not price:
        return "SKIP", None, ["insufficient candle data"], None
    reasons = []
    vwap, e20, e50, r = f["vwap"], f["ema20_1h"], f["ema50_1h"], f["rsi14_15m"]
    atrp = (f["atr14_1h_pct"] or 0) / 100.0
    if not vwap or e20 is None or r is None or atrp <= 0:
        return "SKIP", None, ["indicators unavailable"], None
    dv = price / vwap - 1
    trend_up = e50 is not None and e20 > e50 and price > e50
    reclaim = price > vwap
    pullback = trend_up and abs(price / e20 - 1) <= 0.006 and price >= vwap * 0.995
    mom_ok = (f["chg_1h_pct"] or 0) > -0.3 and (f["chg_15m_pct"] or 0) > -0.4
    rsi_ok = RSI_LO <= r <= RSI_HI
    not_chasing = dv <= MAX_EXT_VWAP
    atr_ok = atrp >= MIN_ATR_PCT
    setup = None
    if pullback:
        setup = "UPTREND_PULLBACK_EMA20"
    elif trend_up and reclaim:
        setup = "TREND_ABOVE_VWAP"
    elif reclaim and price > e20 and (f["chg_1h_pct"] or 0) > 0:
        setup = "VWAP_RECLAIM"

    entry = round(price, 2)
    tp_pct = min(max(TP_ATR_MULT * atrp, TP_MIN), TP_MAX)
    sl_pct = min(max(SL_ATR_MULT * atrp, SL_MIN), SL_MAX)
    sw = f.get("swing_low")
    if sw and sw < entry:
        struct = (entry - sw * 0.999) / entry
        if 0.5 * atrp <= struct < sl_pct:
            sl_pct = struct
    if tp_pct / sl_pct < MIN_RR:
        sl_pct = tp_pct / MIN_RR
    tp, sl = round(entry * (1 + tp_pct), 2), round(entry * (1 - sl_pct), 2)
    rr = (tp - entry) / (entry - sl) if entry > sl else None
    plan = {"entry": entry, "take_profit": tp, "stop_loss": sl, "tp_pct": round(tp_pct * 100, 3),
            "sl_pct": round(sl_pct * 100, 3), "rr": round(rr, 2) if rr else None, "commission_usd": 0.0}

    checks = [setup is not None, rsi_ok, mom_ok, not_chasing, atr_ok, rr is not None and rr >= MIN_RR - 1e-9]
    if price < vwap:
        reasons.append("below VWAP (%+.2f%%)" % (dv * 100))
    if not trend_up:
        reasons.append("no 1h uptrend (EMA20<=EMA50 or price<EMA50)")
    if not rsi_ok:
        reasons.append("RSI %.1f outside %d-%d" % (r, RSI_LO, RSI_HI))
    if not mom_ok:
        reasons.append("short-term momentum falling")
    if not not_chasing:
        reasons.append("extended %+.2f%% above VWAP" % (dv * 100))
    if not atr_ok:
        reasons.append("ATR too low (%.2f%%)" % (atrp * 100))
    passed = sum(checks)
    if all(checks):
        status = "QUALIFIED"
        reasons.insert(0, setup + ": trend/VWAP/RSI/momentum aligned")
    elif setup and passed >= len(checks) - 1 and price >= vwap:
        status = "WATCHLIST"
    elif price >= vwap and (trend_up or price > e20) and passed >= len(checks) - 2:
        status = "WATCHLIST"
        if not setup:
            reasons.insert(0, "above VWAP but no clean setup pattern yet")
    else:
        status = "SKIP"
    return status, setup, reasons, plan


def cross_validate(quotes, now_ts):
    fresh, detail = {}, {}
    for src, q in quotes.items():
        p = q.get("price") if q else None
        t = q.get("time") if q else None
        ok = bool(p) and (t is None or now_ts - t <= FRESH_MAX_AGE_SEC)
        detail[src] = {"price": r4(p), "time_ct": iso(t), "kind": q.get("kind") if q else None, "fresh": ok}
        if ok:
            fresh[src] = p
    best = []
    for s in fresh:
        grp = [o for o in fresh if abs(fresh[o] / fresh[s] - 1) <= MAX_DIVERGENCE]
        if len(grp) > len(best):
            best = grp
    consensus = sorted(fresh[s] for s in best)[len(best) // 2] if best else None
    pool = best if len(best) >= 2 else list(fresh)
    vals = [fresh[s] for s in pool]
    div = (max(vals) / min(vals) - 1) * 100 if len(vals) >= 2 else None
    return {"cross_validated": len(best) >= 2, "sources_responding": len(fresh), "sources_agreed": len(best),
            "agreeing_sources": sorted(best), "max_divergence_pct": r4(div),
            "consensus_price": r4(consensus), "sources": detail}


# (legacy 15m momentum run_scan/print_scan removed from active path; see .bak-pre-rsi2)


# ============================================================= Connors RSI(2) (ACTIVE STRATEGY, RSI2-only; IBS NOT used)
# Rules validated in strategy_research_fast.py (5y daily, $0 commission, 5 bps RT slippage, 60/40 IS/OOS):
#   Entry (long-only): completed daily Close > 200-DMA AND Wilder RSI(2) < 10  -> buy NEXT regular open.
#   Exit (held positions, no brackets): daily Close > 5-DMA, or after max 5 trading days.
# Indicators/backtest reuse strategy_research_fast.py directly so the math is identical.
STRATEGY = "connors_rsi2_only"
RSI2_ENTRY_MAX = 10.0
RSI2_WATCH_MAX = 20.0
RSI2_MAX_HOLD_DAYS = 5
TOP_OOS_WINNERS = ["IWM", "SPY", "XLF", "PLTR", "TSLA"]
OOS_LAGGARDS = ["META", "F", "COIN"]
DAILY_CACHE_SEC = 20 * 3600   # completed daily bars only change once per day


def _srf():
    if HERE not in sys.path:
        sys.path.insert(0, HERE)
    import strategy_research_fast as srf
    return srf


def _daily_cache_ok(fn, now):
    if not os.path.exists(fn):
        return False
    mt = datetime.fromtimestamp(os.path.getmtime(fn), CT)
    if (now - mt).total_seconds() > DAILY_CACHE_SEC:
        return False
    # must have been written after the most recent completed regular close (15:00 CT on a trading day)
    d = now
    for _ in range(10):
        close_dt = d.replace(hour=15, minute=5, second=0, microsecond=0)
        if d.weekday() < 5 and d.strftime("%Y-%m-%d") not in NYSE_HOLIDAYS and close_dt <= now:
            return mt >= close_dt
        d = (d - timedelta(days=1)).replace(hour=23)
    return True


def fetch_daily(t, force=False):
    """Full Yahoo daily history (adjusted like strategy_research_fast), cached in history_cache/rsi2live_*."""
    srf = _srf()
    fn = os.path.join(HERE, "history_cache", "rsi2live_%s_1d.json" % t)
    now = datetime.now(CT)
    src = "cache"
    if force or not _daily_cache_ok(fn, now):
        err = None
        for host in ("query1", "query2"):
            url = "https://%s.finance.yahoo.com/v8/finance/chart/%s?interval=1d&period1=0&period2=%d&includePrePost=false" % (
                host, urllib.parse.quote(t), int(time.time()) + 86400)
            try:
                d = json.loads(http_get(url, timeout=15))
                res = d["chart"]["result"][0]
                os.makedirs(os.path.dirname(fn), exist_ok=True)
                with open(fn + ".tmp", "w") as fh:
                    json.dump(res, fh)
                os.replace(fn + ".tmp", fn)
                src = "net"; err = None
                break
            except Exception as e:
                err = e
        if err is not None and not os.path.exists(fn):
            raise RuntimeError("daily %s: %s" % (t, err))
        if err is not None:
            src = "stale_cache"
    res = json.load(open(fn))
    df = srf.to_df(res, False)   # drops today's bar before 15:00 CT, adjusts OHLC, dedups dates
    return srf.prep_daily(df), src


def _rsi2_with_live(df, live_price):
    """Provisional RSI(2)/SMAs if today's (incomplete) session closed at live_price."""
    srf = _srf()
    import pandas as pd
    closes = list(df["c"].values) + [float(live_price)]
    c = pd.Series(closes, dtype=float)
    r2 = srf.rsi_wilder(c, 2).iloc[-1]
    return {"close": float(live_price), "rsi2": None if pd.isna(r2) else float(r2),
            "sma5": float(c.rolling(5).mean().iloc[-1]), "sma200": float(c.rolling(200).mean().iloc[-1])}


def next_regular_open_ct(now=None):
    now = now or datetime.now(CT)
    d = now
    if not (d.weekday() < 5 and d.strftime("%Y-%m-%d") not in NYSE_HOLIDAYS and (d.hour * 60 + d.minute) < 8 * 60 + 30):
        d = d + timedelta(days=1)
    while d.weekday() >= 5 or d.strftime("%Y-%m-%d") in NYSE_HOLIDAYS:
        d = d + timedelta(days=1)
    return d.replace(hour=8, minute=30, second=0, microsecond=0)


# ============================================================= 837 high-conviction universe (2026-12-21 switch)
import gzip, pickle
HC_PATH = os.path.join(HERE, "high_conviction_837.json")
FULL_CACHE = os.path.join(HERE, "full_universe_cache", "bars")
LIVE_CACHE = os.path.join(HERE, "history_cache")
SCAN_WORKERS = 20


def load_hc_universe():
    d = json.load(open(HC_PATH))
    return d["tickers"] if isinstance(d, dict) else d


def _wrap_pkl(o):
    return {"timestamp": o["timestamp"], "indicators": {"quote": [o["quote"]], "adjclose": [{"adjclose": o.get("adjclose")}]} }


def fetch_daily_837(t, yahoo_symbol, force=False):
    """Completed daily bars (split/dividend adjusted, identical math to the backtest).
    Order: live cache written by this scanner -> full-universe backtest cache -> Yahoo range=2y fetch.
    A cache is usable only if written after the most recent completed regular close."""
    srf = _srf()
    now = datetime.now(CT)
    live_fn = os.path.join(LIVE_CACHE, "rsi2_837_%s_1d.json" % t)
    full_fn = os.path.join(FULL_CACHE, t.replace("/", "_") + ".pkl.gz")
    if not force:
        if _daily_cache_ok(live_fn, now):
            return srf.prep_daily(srf.to_df(json.load(open(live_fn)), False)), "live_cache"
        if os.path.exists(full_fn) and _daily_cache_ok(full_fn, now):
            with gzip.open(full_fn, "rb") as fh:
                o = pickle.load(fh)
            return srf.prep_daily(srf.to_df(_wrap_pkl(o), False)), "full_universe_cache"
    err = None
    for host in (("query1", "query2") if hash(t) % 2 == 0 else ("query2", "query1")):
        url = "https://%s.finance.yahoo.com/v8/finance/chart/%s?interval=1d&range=2y&includePrePost=false" % (
            host, urllib.parse.quote(yahoo_symbol))
        try:
            res = json.loads(http_get(url, timeout=15))["chart"]["result"][0]
            os.makedirs(LIVE_CACHE, exist_ok=True)
            with open(live_fn + ".tmp", "w") as fh:
                json.dump(res, fh)
            os.replace(live_fn + ".tmp", live_fn)
            return srf.prep_daily(srf.to_df(res, False)), "net_2y"
        except Exception as e:
            err = e
            time.sleep(0.5)
    # network failed: fall back to any existing (possibly stale) cache rather than dropping the ticker
    for fn, kind in ((live_fn, "stale_live_cache"), (full_fn, "stale_full_universe_cache")):
        if os.path.exists(fn):
            if fn.endswith(".gz"):
                with gzip.open(fn, "rb") as fh:
                    res = _wrap_pkl(pickle.load(fh))
            else:
                res = json.load(open(fn))
            return srf.prep_daily(srf.to_df(res, False)), kind
    raise RuntimeError("daily %s: %s" % (t, err))


def _batched_quotes(fn, tickers, sess, size=40):
    out, errs = {}, []
    for i in range(0, len(tickers), size):
        chunk = tickers[i:i + size]
        try:
            out.update(fn(chunk, sess))
        except Exception as e:
            errs.append(str(e))
    return out, errs


def run_scan(args):
    t0 = time.time()
    sess = market_session()
    hc = load_hc_universe()
    meta = {x["ticker"]: x for x in hc}
    if args.tickers:
        universe = [t.strip().upper() for t in args.tickers.split(",")]
    else:
        universe = [x["ticker"] for x in hc]
    now_ts = time.time()
    errs = {}
    force = getattr(args, "refresh_daily", False)

    def dfetch(t):
        try:
            df, src = fetch_daily_837(t, (meta.get(t) or {}).get("yahoo_symbol") or t.replace(".", "-"), force=force)
            return t, df, src, None
        except Exception as e:
            return t, None, None, str(e)

    daily, dsrc, derr = {}, {}, {}
    with ThreadPoolExecutor(max_workers=SCAN_WORKERS) as ex:
        for t, df, src, e in ex.map(dfetch, universe):
            if df is not None and len(df) >= 200:
                daily[t] = df; dsrc[t] = src
            else:
                derr[t] = e or "insufficient daily history (<200 bars)"

    # ---- base Connors RSI(2) on completed daily bars (no IBS, no extra filters)
    now = datetime.now(CT)
    nxt_open = next_regular_open_ct(now)
    in_regular = sess["session"] == "NORMAL"
    results, cand = [], []
    for t in universe:
        m = meta.get(t) or {}
        pid = m.get("usd_product_id") or (t + "-USD")
        row = {"ticker": t, "coinbase_product": pid, "usd_product_id": pid, "fractionable": m.get("fractionable"),
               "type": m.get("type") or ("ETF" if t in ETFS else "STOCK"),
               "price": None, "regular_close": None,
               "cross_validated": None, "sources_responding": None, "sources_agreed": None,
               "agreeing_sources": [], "max_divergence_pct": None, "source_prices": None,
               "cross_validation_checked": False,
               "historical_oos_winner": t in TOP_OOS_WINNERS, "historical_oos_laggard": t in OOS_LAGGARDS,
               "hc_rank": m.get("rank"), "oos_trades": m.get("oos_trades"), "oos_win_rate_pct": m.get("oos_win_rate_pct"),
               "oos_avg_net_return_pct": m.get("oos_avg_net_return_pct"), "oos_profit_factor": m.get("oos_profit_factor")}
        reasons = []
        status = "SKIP"
        df = daily.get(t)
        if df is None:
            reasons.append("daily history unavailable: %s" % derr.get(t))
        else:
            last = df.iloc[-1]
            close, r2, s5, s200 = float(last["c"]), float(last["rsi2"]), float(last["sma5"]), float(last["sma200"])
            uptrend = close > s200
            row.update({
                "daily_bar_date": str(last["date"]), "daily_close": r4(close),
                "rsi2": r4(r2, 2), "sma5": r4(s5), "sma200": r4(s200),
                "close_vs_sma200_pct": r4((close / s200 - 1) * 100, 2),
                "above_200dma": uptrend,
                "dist_to_sma5_pct": r4((s5 / close - 1) * 100, 2),
                "exit_rule": "sell at daily close when Close > 5-DMA (%.2f), or after max %d trading days" % (s5, RSI2_MAX_HOLD_DAYS),
                "exit_signal_now": bool(close > s5),
                "daily_data_source": dsrc.get(t),
            })
            row["price"] = r4(close)
            row["regular_close"] = r4(close)
            if uptrend and r2 < RSI2_ENTRY_MAX:
                status = "QUALIFIED"
                reasons.append("CONNORS_RSI2: close %.2f > 200-DMA %.2f and RSI(2) %.2f < %.0f" % (close, s200, r2, RSI2_ENTRY_MAX))
            elif uptrend and RSI2_ENTRY_MAX <= r2 < RSI2_WATCH_MAX:
                status = "WATCHLIST"
                reasons.append("above 200-DMA, RSI(2) %.2f approaching < %.0f trigger" % (r2, RSI2_ENTRY_MAX))
            else:
                if not uptrend:
                    reasons.append("below 200-DMA (close %.2f vs %.2f, %+.2f%%)" % (close, s200, (close / s200 - 1) * 100))
                if r2 >= RSI2_WATCH_MAX:
                    reasons.append("RSI(2) %.2f not oversold" % r2)
            row["_df"] = df
        row["status"] = status
        row["reasons"] = reasons
        results.append(row)
        if status in ("QUALIFIED", "WATCHLIST"):
            cand.append(t)

    # ---- 3-source live quote cross-validation ONLY for QUALIFIED / WATCHLIST candidates
    yahoo, yerr, ylat, cnbc, rh, stooq = {}, {}, [], {}, {}, {"ok": None, "note": "not probed"}
    if cand:
        def yfetch(t):
            s = time.time()
            ys = (meta.get(t) or {}).get("yahoo_symbol") or t.replace(".", "-")
            try:
                return t, yahoo_parse(yahoo_chart(ys, "15m", "5d"), sess), None, time.time() - s
            except Exception as e:
                return t, None, str(e), time.time() - s
        csyms = [t.replace(".", "-") for t in cand]
        with ThreadPoolExecutor(max_workers=min(SCAN_WORKERS, len(cand) + 3)) as ex:
            fy = [ex.submit(yfetch, t) for t in cand]
            fc = ex.submit(_batched_quotes, cnbc_quotes, csyms, sess)
            fr = ex.submit(_batched_quotes, robinhood_quotes, csyms, sess)
            fs = ex.submit(probe_stooq)
            for fu in fy:
                t, p, e, lat = fu.result()
                ylat.append(lat)
                if p:
                    yahoo[t] = p
                else:
                    yerr[t] = e
            cnbc_raw, ce = fc.result()
            rh_raw, re_ = fr.result()
            if ce: errs["cnbc"] = "; ".join(ce)
            if re_: errs["robinhood"] = "; ".join(re_)
            # map back dot tickers (BRK.B etc.)
            back = {t.replace(".", "-"): t for t in cand}
            cnbc = {back.get(k, k): v for k, v in cnbc_raw.items()}
            rh = {back.get(k, k): v for k, v in rh_raw.items()}
            try:
                stooq = fs.result()
            except Exception as e:
                stooq = {"ok": False, "note": str(e)}
    fetch_sec = time.time() - t0

    by_t = {r["ticker"]: r for r in results}
    for t in cand:
        row = by_t[t]
        y = yahoo.get(t)
        xv = cross_validate({"yahoo": y, "cnbc": cnbc.get(t), "robinhood": rh.get(t)}, now_ts)
        price = xv["consensus_price"] or (y or {}).get("regular_price") or row.get("daily_close")
        row.update({"price": price, "regular_close": (y or {}).get("regular_price") or row.get("daily_close"),
                    "cross_validated": xv["cross_validated"], "sources_responding": xv["sources_responding"],
                    "sources_agreed": xv["sources_agreed"], "agreeing_sources": xv["agreeing_sources"],
                    "max_divergence_pct": xv["max_divergence_pct"], "source_prices": xv["sources"],
                    "cross_validation_checked": True,
                    "cross_validation_3_of_3": xv["sources_agreed"] >= 3})
        df = row.get("_df")
        if in_regular and price and df is not None:
            last = df.iloc[-1]
            prov = _rsi2_with_live(df[df["date"] < now.date()] if str(last["date"]) == str(now.date()) else df, price)
            row["provisional_intraday"] = {k: r4(v, 2) for k, v in prov.items()}
            pr2, pup = prov["rsi2"], prov["close"] > prov["sma200"]
            row["provisional_intraday"]["would_qualify_at_close"] = bool(pup and pr2 is not None and pr2 < RSI2_ENTRY_MAX)
            row["provisional_intraday"]["would_watch_at_close"] = bool(pup and pr2 is not None and RSI2_ENTRY_MAX <= pr2 < RSI2_WATCH_MAX)
        if not xv["cross_validated"]:
            if row["status"] == "QUALIFIED":
                row["status"] = "WATCHLIST"
                row["reasons"].insert(0, "BLOCKED: cross-validation failed (<2 sources agree within 0.35%)")
            else:
                row["reasons"].insert(0, "cross-validation failed (<2 sources agree within 0.35%)")

    for row in results:
        row.pop("_df", None)
        t = row["ticker"]
        price = row["price"]
        if row["status"] == "QUALIFIED":
            if in_regular:
                row["entry_timing"] = "Pre-close / regular hours fractional >= $1 (signal from prior daily close; backtest buys at the open)"
            else:
                row["entry_timing"] = "Buy at next regular market open 8:30 AM CT (%s)" % nxt_open.strftime("%a %b %d")
        else:
            row["entry_timing"] = None
        whole_ok = price is not None and price <= args.cash
        aff = {"fractional_ok": sess["fractional_ok"], "whole_share_affordable": whole_ok,
               "max_whole_shares": int(args.cash // price) if price else 0,
               "min_order_usd": 1.0 if (sess["fractional_ok"] and row.get("fractionable") is not False) else (round(price, 2) if price else None)}
        if not sess["fractional_ok"] and not whole_ok and price and row["status"] in ("QUALIFIED", "WATCHLIST"):
            row["reasons"].append("whole share (USD %.2f) exceeds cash USD %.2f in %s" % (price, args.cash, sess["session"]))
            aff["executable_now"] = False
        else:
            aff["executable_now"] = sess["session"] != "CLOSED"
        row["affordability"] = aff

    order = {"QUALIFIED": 0, "WATCHLIST": 1, "SKIP": 2}
    results.sort(key=lambda x: (order[x["status"]], x.get("rsi2") if x.get("rsi2") is not None else 999,
                                x.get("hc_rank") or 9999))
    cvrows = [r for r in results if r["cross_validation_checked"]]
    divs = [r["max_divergence_pct"] for r in cvrows if r["max_divergence_pct"] is not None]
    n_agree3 = sum(1 for r in cvrows if (r["sources_agreed"] or 0) >= 3)
    q = [r for r in results if r["status"] == "QUALIFIED"]
    w = [r for r in results if r["status"] == "WATCHLIST"]
    keys = ("ticker", "rsi2", "daily_close", "sma5", "sma200", "dist_to_sma5_pct", "price", "entry_timing",
            "historical_oos_winner", "sources_agreed", "usd_product_id", "fractionable", "hc_rank",
            "oos_trades", "oos_win_rate_pct", "oos_avg_net_return_pct", "oos_profit_factor",
            "cross_validated", "sources_responding", "agreeing_sources", "max_divergence_pct", "source_prices", "reasons")
    out = {
        "last_scan_ct": last_scan_ct(),
        "generated_at_ct": now.isoformat(timespec="seconds"),
        "timestamp_ct": now.isoformat(timespec="seconds"),
        "strategy": STRATEGY,
        "strategy_name": "CONNORS_RSI2_MEAN_REVERSION",
        "ibs_included": False,
        "extra_filters": [],
        "elapsed_sec": round(time.time() - t0, 3), "fetch_sec": round(fetch_sec, 3), "read_only": True,
        "execution": "Execution happens on Roo's Coinbase account (EQUITY products; use usd_product_id, which may be an opaque hash rather than {TICKER}-USD; USD 0.00 commission). This scanner places no orders.",
        "session": sess, "account_cash_usd": args.cash,
        "next_regular_open_ct": nxt_open.isoformat(timespec="minutes"),
        "universe_source": "cli" if args.tickers else "high_conviction_837.json (full-universe Connors RSI(2) backtest high-conviction pass list)",
        "universe_size": len(universe),
        "tickers_scanned": len(universe),
        "tickers_with_daily_data": len(daily),
        "candidates_cross_validated": len(cand),
        "source_status": {
            "yahoo_chart": {"ok": (bool(yahoo) if cand else None), "tickers_ok": len(yahoo), "errors": yerr,
                            "scope": "QUALIFIED/WATCHLIST candidates only",
                            "avg_latency_sec": round(sum(ylat) / len(ylat), 3) if ylat else None},
            "yahoo_daily_history": {"ok": len(daily) == len(universe), "tickers_ok": len(daily),
                                    "sources": {k: sum(1 for v in dsrc.values() if v == k) for k in set(dsrc.values())},
                                    "errors": derr},
            "cnbc_quote": {"ok": (bool(cnbc) if cand else None), "tickers_ok": len(cnbc), "error": errs.get("cnbc"),
                           "scope": "QUALIFIED/WATCHLIST candidates only"},
            "robinhood_quotes": {"ok": (bool(rh) if cand else None), "tickers_ok": len(rh), "error": errs.get("robinhood"),
                                 "scope": "QUALIFIED/WATCHLIST candidates only"},
            "stooq": stooq},
        "cross_validation": {"rule": ">=2 of 3 sources (Yahoo Finance, CNBC, Robinhood) fresh and within 0.35%; run on QUALIFIED/WATCHLIST candidates only",
                             "candidates_checked": len(cvrows),
                             "tickers_cross_validated": sum(1 for r in cvrows if r["cross_validated"]),
                             "tickers_3_of_3_agree": n_agree3,
                             "max_divergence_pct_overall": max(divs) if divs else None,
                             "median_divergence_pct": sorted(divs)[len(divs) // 2] if divs else None},
        "rules": {"primary_strategy": "CONNORS_RSI2_MEAN_REVERSION", "data": "daily Yahoo Finance bars (full-history warm-up via cached backtest bars, split/dividend adjusted); completed daily bars only",
                  "entry": "long-only: completed daily Close > 200-DMA AND Wilder RSI(2) < 10; plus >=2/3 live sources agree within 0.35%",
                  "entry_execution": "buy next regular open (backtest basis); fractional >= $1 allowed in regular hours",
                  "exit": "daily Close > 5-DMA or max 5 trading days; no bracket orders; T+1 cash settlement compatible",
                  "watchlist": "Close > 200-DMA AND 10 <= RSI(2) < 20",
                  "ranking": "QUALIFIED by lowest RSI(2) first; then high-conviction OOS rank",
                  "ibs": "excluded", "extra_filters": "none (no Hurst / OU / regime / volatility filters)", "commission_usd": 0.0},
        "qualified_count": len(q), "watchlist_count": len(w),
        "qualified_tickers": [{k: r.get(k) for k in keys} for r in q],
        "watchlist_tickers": [{k: r.get(k) for k in keys} for r in w],
        "results": results,
    }
    with open(OUT_PATH + ".tmp", "w") as fh:
        json.dump(out, fh, indent=1, default=str)
    os.replace(OUT_PATH + ".tmp", OUT_PATH)
    out = _attach_news_catalyst_gate(out)
    try:
        with open(OUT_PATH + ".tmp", "w") as fh:
            json.dump(out, fh, indent=1, default=str)
        os.replace(OUT_PATH + ".tmp", OUT_PATH)
    except Exception:
        pass
    return out


def last_scan_ct():
    """Human-readable Central time of the last completed scan (added 2026-12-21)."""
    return datetime.now(CT).strftime("%Y-%m-%d %H:%M CT")


def fmt(x, n=2):
    return ("%." + str(n) + "f") % x if isinstance(x, (int, float)) else "-"


def print_scan(out, as_json, compact=False):
    if as_json:
        print(json.dumps(out, default=str)); return
    if compact:
        # Compact --once output (2026-12-22): one summary line + QUALIFIED rows only.
        print("Last scan: " + str(out.get("last_scan_ct") or last_scan_ct()), flush=True)
        qs = [r for r in out["results"] if r["status"] == "QUALIFIED"]
        print("Coinbase RSI2 scan | session %s | scanned %d | qualified %d | watchlist %d | %ss" % (
            (out.get("session") or {}).get("session"), out["tickers_scanned"],
            out["qualified_count"], out["watchlist_count"], out["elapsed_sec"]))
        for r in qs:
            print("  QUALIFIED %s price=%s rsi2=%s sma5=%s sma200=%s" % (
                r["ticker"], fmt(r["price"]), fmt(r.get("rsi2")), fmt(r.get("sma5")), fmt(r.get("sma200"))))
        if not qs:
            print("  (no QUALIFIED tickers)")
        sys.stdout.flush()
        return
    print("Last scan: " + str(out.get("last_scan_ct") or last_scan_ct()), flush=True)
    s = out["session"]
    print("Coinbase equity scan [%s] %s | session %s | fractional_ok=%s | universe %d | scanned %d | data %d | %ss" % (
        out["strategy"], out["generated_at_ct"], s["session"], s["fractional_ok"], out.get("universe_size", out["tickers_scanned"]),
        out["tickers_scanned"], out.get("tickers_with_daily_data", out["tickers_scanned"]), out["elapsed_sec"]))
    print("sources: " + ", ".join("%s=%s(%s)" % (k, "OK" if v.get("ok") else ("n/a" if v.get("ok") is None else "FAIL"),
                                  v.get("tickers_ok", v.get("note", ""))) for k, v in out["source_status"].items()))
    de = out["source_status"]["yahoo_daily_history"]
    print("daily sources: %s | daily errors: %d" % (de.get("sources"), len(de.get("errors") or {})))
    cv = out["cross_validation"]
    print("candidates checked %s | cross-validated %d | 3/3 agree %d | max divergence %s%% | qualified %d | watchlist %d" % (
        cv.get("candidates_checked"), cv["tickers_cross_validated"], cv["tickers_3_of_3_agree"], cv["max_divergence_pct_overall"],
        out["qualified_count"], out["watchlist_count"]))
    show = [r for r in out["results"] if r["status"] in ("QUALIFIED", "WATCHLIST")]
    if len(out["results"]) <= 40:
        show = out["results"]
    print("%-6s%-10s%9s%6s%7s%8s%10s%10s%10s%8s  %s" % ("TICK", "STATUS", "PRICE", "AGREE", "DIV%", "RSI2", "CLOSE", "SMA5", "SMA200", "->5DMA%", "REASON"))
    for r in show:
        print("%-6s%-10s%9s%6s%7s%8s%10s%10s%10s%8s  %s" % (
            r["ticker"], r["status"], fmt(r["price"]), "-" if r["sources_agreed"] is None else r["sources_agreed"], fmt(r["max_divergence_pct"], 3),
            fmt(r.get("rsi2")), fmt(r.get("daily_close")), fmt(r.get("sma5")), fmt(r.get("sma200")),
            fmt(r.get("dist_to_sma5_pct")), "; ".join(r["reasons"])[:90]))
    if not show:
        print("(no QUALIFIED or WATCHLIST tickers)")
    up = [r for r in out["results"] if r.get("above_200dma") and r.get("rsi2") is not None]
    up.sort(key=lambda r: r["rsi2"])
    print("lowest RSI(2) above 200-DMA: " + ", ".join("%s %.1f" % (r["ticker"], r["rsi2"]) for r in up[:6]))
    print("IBS excluded; no extra filters.")
    sys.stdout.flush()


def run_backtest(args):
    """Exact 5-year daily Connors RSI(2) 60/40 IS/OOS validation from strategy_research_fast.py."""
    t0 = time.time()
    srf = _srf()
    universe = [t.strip().upper() for t in args.tickers.split(",")] if args.tickers else list(DEFAULT_UNIVERSE)
    data, errs, srcs = {}, {}, {}

    def job(t):
        try:
            r, s = srf.fetch(t, "1d", period1=0)
            return t, srf.to_df(r, False), s, None
        except Exception as e:
            return t, None, None, str(e)
    with ThreadPoolExecutor(max_workers=10) as ex:
        for t, df, s, e in ex.map(job, universe):
            if df is not None and len(df):
                data[t] = df; srcs[s] = srcs.get(s, 0) + 1
            else:
                errs[t] = e
    full = {t: srf.prep_daily(df) for t, df in data.items()}
    last_d = max(df["date"].iloc[-1] for df in full.values())
    cutoff = (srf.pd.Timestamp(last_d) - srf.pd.DateOffset(years=srf.DAILY_YEARS)).date()
    daily = {t: df[df["date"] >= cutoff].reset_index(drop=True) for t, df in full.items()}
    sd = srf.split_date_of(daily)

    def rsi2(mode, thr=10):
        out = []
        for t, df in daily.items():
            c = df["c"].values
            ent = srf.B((c > df["sma200"].values) & (df["rsi2"].values < thr))
            out += srf.sim_close_exit(df, t, ent, srf.B(c > df["sma5"].values), RSI2_MAX_HOLD_DAYS, mode)
        return out
    v = {"signal_close_entry": srf.evaluate(rsi2("signal_close"), sd)[0]["out_of_sample"],
         "rsi2<5_next_open": srf.evaluate(rsi2("next_open", 5), sd)[0]["out_of_sample"]}
    trades = rsi2("next_open")
    res = srf.pack("1", "Connors RSI(2): close>200DMA & RSI(2)<10 -> buy NEXT OPEN; exit at close when close>5DMA or after 5 trading days",
                   trades, sd, daily, v)
    out = {"generated_at_ct": datetime.now(CT).isoformat(timespec="seconds"), "strategy": STRATEGY,
           "strategy_name": "CONNORS_RSI2_MEAN_REVERSION", "ibs_included": False,
           "data_source": "Yahoo Finance chart API daily bars, full history (period1=0), split/dividend adjusted; cache history_cache/srch_* <= 6h",
           "data_load": srcs, "tickers": len(daily), "errors": errs, "universe": universe,
           "method": {"split": "chronological 60% in-sample / 40% out-of-sample by date", "cost": "5 bps round-trip slippage, $0 commission",
                      "daily_window": "last 5 years of daily bars (indicators warmed up on earlier history)",
                      "execution": "signal on completed daily close; buy next open; exit at close when close>5DMA or held 5 trading days"},
           "connors_rsi2": res,
           "trades": [{"ticker": x[0], "entry_date": x[1], "exit_date": x[2], "net_ret_pct": round(x[3] * 100, 4)} for x in trades]}
    out["elapsed_sec"] = round(time.time() - t0, 3)
    with open(BT_PATH + ".tmp", "w") as fh:
        json.dump(out, fh, indent=1, default=str)
    os.replace(BT_PATH + ".tmp", BT_PATH)
    return out


def print_bt(out, as_json):
    c = out["connors_rsi2"]
    if as_json:
        print(json.dumps({k: v for k, v in out.items() if k != "trades"}, default=str)); return
    print("Backtest [%s] Connors RSI(2) 5y daily | %d tickers | %ss | split OOS from %s" % (
        out["strategy"], out["tickers"], out["elapsed_sec"], c["data_depth"]["oos_start"]))
    for k in ("in_sample", "out_of_sample", "full_period"):
        s = c[k]
        print("  %-14s trades=%s win%%=%s avg_net%%=%s PF=%s t_clustered=%s" % (k, s.get("trades"), s.get("win_rate_pct"),
              s.get("avg_net_return_pct"), s.get("profit_factor"), s.get("t_stat_clustered_by_entry_date")))
    print("  OOS best: " + ", ".join("%s(PF %s)" % (b["ticker"], b["profit_factor"]) for b in c["oos_best_tickers"]))
    print("  flags: " + json.dumps(c["flags"]))


# ------------------------------------------------------------- backtest
def backtest_ticker(t, bars, bar_minutes):
    trades, n, i = [], len(bars), 60
    while i < n - 1:
        f = compute_features(bars[max(0, i - 400): i + 1], bars[i]["c"], bar_minutes)
        st, setup, _, plan = evaluate(f, bars[i]["c"])
        day = bars[i]["dt"].date()
        if st != "QUALIFIED" or bars[i + 1]["dt"].date() != day:
            i += 1; continue
        entry = bars[i]["c"]
        tp, sl = entry * (1 + plan["tp_pct"] / 100), entry * (1 - plan["sl_pct"] / 100)
        j, exit_px, why = i + 1, None, None
        while j < n and bars[j]["dt"].date() == day:
            b = bars[j]
            if b["o"] <= sl:
                exit_px, why = b["o"], "SL_GAP"
            elif b["l"] <= sl:
                exit_px, why = sl, "SL"      # SL first if both touched (conservative)
            elif b["h"] >= tp:
                exit_px, why = tp, "TP"
            if exit_px is not None:
                break
            j += 1
        if exit_px is None:
            j -= 1
            exit_px, why = bars[j]["c"], "EOD"
        trades.append({"ticker": t, "setup": setup, "entry_time_ct": bars[i]["dt"].isoformat(timespec="minutes"),
                       "exit_time_ct": bars[j]["dt"].isoformat(timespec="minutes"), "entry": round(entry, 4),
                       "tp": round(tp, 4), "sl": round(sl, 4), "exit": round(exit_px, 4), "exit_reason": why,
                       "ret_pct": round((exit_px / entry - 1) * 100, 4)})
        i = j + 1
    return trades


def summarize(trades):
    if not trades:
        return {"trades": 0}
    rets = [x["ret_pct"] for x in trades]
    wins, losses = [r for r in rets if r > 0], [r for r in rets if r <= 0]
    gp, gl = sum(wins), -sum(losses)
    eq = peak = mdd = 0.0
    for r in rets:
        eq += r; peak = max(peak, eq); mdd = min(mdd, eq - peak)
    reasons = {}
    for x in trades:
        reasons[x["exit_reason"]] = reasons.get(x["exit_reason"], 0) + 1
    return {"trades": len(trades), "wins": len(wins), "losses": len(losses),
            "win_rate_pct": round(len(wins) / len(trades) * 100, 2),
            "avg_return_pct": round(sum(rets) / len(rets), 4), "total_return_pct_sum": round(sum(rets), 3),
            "avg_win_pct": round(gp / len(wins), 4) if wins else None,
            "avg_loss_pct": round(-gl / len(losses), 4) if losses else None,
            "profit_factor": round(gp / gl, 3) if gl > 0 else None,
            "max_drawdown_pct_sum": round(mdd, 3), "exit_reasons": reasons}


def probe_history_depth(sample="AAPL"):
    depth = {}
    def span(a, b, n):
        return {"bars": n, "first": a, "last": b}
    y = {}
    try:
        ts = yahoo_chart(sample, "1d", prepost=False, period1=0, timeout=15)["timestamp"]
        y["daily"] = span(iso(ts[0])[:10], iso(ts[-1])[:10], len(ts))
    except Exception as e:
        y["daily"] = {"error": str(e)}
    for iv, rng in (("60m", "730d"), ("15m", "60d"), ("5m", "60d"), ("1m", "7d")):
        try:
            ts = yahoo_chart(sample, iv, rng, prepost=False, timeout=15)["timestamp"]
            y[iv] = span(iso(ts[0]), iso(ts[-1]), len(ts))
        except Exception as e:
            y[iv] = {"error": str(e)}
    y["note"] = "range=max&interval=1d downsamples to monthly/quarterly; period1=0 gives full daily history"
    depth["yahoo_chart"] = y
    c = {}
    try:
        pb = http_json("https://ts-api.cnbc.com/harmony/app/bars/%s/1D/19700101000000/20270101000000/adjusted/EST5EDT.json" % sample, timeout=15)["barData"]["priceBars"]
        c["daily"] = span(pb[0]["tradeTime"][:8], pb[-1]["tradeTime"][:8], len(pb))
    except Exception as e:
        c["daily"] = {"error": str(e)}
    s = (datetime.now() - timedelta(days=200)).strftime("%Y%m%d000000")
    for iv in ("1H", "30M", "5M", "1M"):
        try:
            pb = http_json("https://ts-api.cnbc.com/harmony/app/bars/%s/%s/%s/20270101000000/adjusted/EST5EDT.json" % (sample, iv, s), timeout=15)["barData"].get("priceBars") or []
            c[iv] = span(pb[0]["tradeTime"], pb[-1]["tradeTime"], len(pb)) if pb else {"bars": 0}
        except Exception as e:
            c[iv] = {"error": str(e)}
    c["note"] = "intraday capped ~3 months back; no 15M interval"
    depth["cnbc_bars"] = c
    rh = {}
    for q in ("interval=day&span=5year", "interval=hour&span=3month", "interval=5minute&span=week", "interval=10minute&span=week"):
        try:
            h = http_json("https://api.robinhood.com/marketdata/historicals/%s/?%s" % (sample, q), timeout=15).get("historicals") or []
            rh[q] = span(h[0]["begins_at"], h[-1]["begins_at"], len(h)) if h else {"bars": 0}
        except Exception as e:
            rh[q] = {"error": str(e)}
    depth["robinhood_historicals"] = rh
    depth["stooq"] = {"quote_probe": probe_stooq(),
                      "daily_history_probe": probe_stooq("https://stooq.com/q/d/l/?s=%s.us&i=d" % sample.lower()),
                      "intraday_history": "not offered via free CSV"}
    return depth


# Daemon market-hours gate (2026-12-21): the --interval loop only scans Mon-Fri 08:30-15:15 CT.
GATE_START_MIN = 8 * 60 + 30
GATE_END_MIN = 15 * 60 + 15


def in_scan_window(now=None):
    now = now or datetime.now(CT)
    mins = now.hour * 60 + now.minute + now.second / 60.0
    return now.weekday() < 5 and GATE_START_MIN <= mins <= GATE_END_MIN


def next_scan_window_start(now=None):
    now = now or datetime.now(CT)
    d = now.replace(hour=8, minute=30, second=0, microsecond=0)
    if now >= d:
        d = d + timedelta(days=1)
    while d.weekday() >= 5:
        d = d + timedelta(days=1)
    return d



def _attach_news_catalyst_gate(out):
    """Advisory news & catalyst check on QUALIFIED RSI(2) candidates + held positions.
    ALERT-ONLY by default (news_catalyst_gate.BLOCKING_ENABLED = False): candidates are
    tagged with news_gate risk, never removed. Never raises; never places orders."""
    try:
        import news_catalyst_gate as ncg
        q = out.get("qualified_tickers") or []
        guard = ncg.build_catalyst_guard(candidates=q)
        rows = guard.pop("_actionable_rows", None) or []
        tags = {str(r.get("ticker")).upper(): r.get("news_gate") for r in rows}
        for v in guard["pre_trade"].get("vetoed_candidates") or []:
            tags.setdefault(str(v.get("ticker")).upper(), {"risk_level": v.get("risk_level"),
                                                           "reasons": v.get("reasons"), "blocked": True})
        for r in q:
            tag = tags.get(str(r.get("ticker")).upper())
            if tag:
                r["news_gate"] = tag
        # Only when blocking is enabled later do vetoed candidates leave the actionable list.
        if guard.get("blocking_enabled") and guard["pre_trade"].get("vetoed_candidates"):
            veto = {str(v.get("ticker")).upper() for v in guard["pre_trade"]["vetoed_candidates"]}
            out["qualified_tickers"] = [r for r in q if str(r.get("ticker")).upper() not in veto]
            out["qualified_count"] = len(out["qualified_tickers"])
        out["catalyst_guard"] = guard
    except Exception as e:  # fail-safe: the RSI(2) scan output is unchanged
        out["catalyst_guard"] = {"error": "news gate unavailable: %s" % type(e).__name__,
                                 "mode": "advisory_alert_only", "blocking_enabled": False}
    return out

def main():
    ap = argparse.ArgumentParser(description="Read-only Coinbase US stock & ETF scanner")
    ap.add_argument("--once", action="store_true", help="run one live scan (default)")
    ap.add_argument("--interval", type=float, default=None, help="loop every N seconds")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--backtest", action="store_true")
    ap.add_argument("--bt-interval", default="15m", choices=["15m", "60m"])
    ap.add_argument("--tickers", default=None)
    ap.add_argument("--refresh-daily", action="store_true", help="force refetch of daily history")
    ap.add_argument("--cash", type=float, default=float(os.environ.get("COINBASE_CASH_USD", "19.86")))
    args = ap.parse_args()
    if args.backtest:
        print_bt(run_backtest(args), args.json); return
    gated = args.interval is not None and not args.once  # manual --once / single runs always scan
    off_logged = False
    while True:
        if gated and not in_scan_window():
            if not off_logged:
                nxt = next_scan_window_start()
                print("[%s] Outside regular market hours, sleeping until next window (%s CT)" % (
                    datetime.now(CT).isoformat(timespec="seconds"), nxt.strftime("%a %Y-%m-%d %H:%M")), flush=True)
                off_logged = True
            sys.stdout.flush()
            time.sleep(max(5.0, min(args.interval, 300.0)))
            continue
        if gated and off_logged:
            print("[%s] Regular market hours window open; resuming scans" % (
                datetime.now(CT).isoformat(timespec="seconds")), flush=True)
        off_logged = False
        print_scan(run_scan(args), args.json)
        if args.interval is None or args.once:
            break
        sys.stdout.flush()
        time.sleep(max(5.0, args.interval))


if __name__ == "__main__":
    main()
