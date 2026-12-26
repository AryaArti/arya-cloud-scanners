#!/usr/bin/env python3
"""news_catalyst_gate.py - zero-token equity news & catalyst gate (advisory by default).

Pure Python, deterministic keyword/filing rules, NO AI/LLM calls, NO Grok Bot tokens.
Free, keyless data only:
  * Yahoo Finance via yfinance: upcoming earnings date (Ticker.calendar /
    Ticker.get_earnings_dates) and recent ticker news (Ticker.news, last 5 days).
  * SEC EDGAR: ticker -> CIK map (company_tickers.json + company_tickers_mf.json for
    ETFs), cached on disk for 24h; recent submissions (data.sec.gov/submissions).

Advisory mode (default): BLOCKING_ENABLED = False.
  Every verdict carries risk_level CLEAR | WATCH | HIGH_RISK_ALERT. Flagged RSI(2)
  candidates are TAGGED, never removed from the actionable buy list. Only if
  BLOCKING_ENABLED is flipped to True (or env NEWS_GATE_BLOCKING=1) does a
  HIGH_RISK_ALERT pre-trade candidate get moved to vetoed_candidates.

Fail-safe: short HTTP timeouts, per-source errors recorded, never raises into the
RSI(2) scanner. Read-only; never places orders.
"""
from __future__ import annotations

import json
import os
import re
import socket
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

# ---------------------------------------------------------------- config
# Stopping power switch. False = alert-only (Kable reviews alerts manually).
BLOCKING_ENABLED = False
if os.environ.get("NEWS_GATE_BLOCKING", "").strip().lower() in ("1", "true", "yes", "on"):
    BLOCKING_ENABLED = True

MODE_ADVISORY = "advisory_alert_only"
MODE_BLOCKING = "blocking"

EARNINGS_HIGH_RISK_TDAYS = 3     # earnings within 3 trading days -> HIGH_RISK_ALERT
EARNINGS_WATCH_TDAYS = 7        # earnings within 4-7 trading days -> WATCH
NEWS_LOOKBACK_DAYS = 5
FILING_LOOKBACK_DAYS = 5
FORM4_CLUSTER_MIN = 3
HTTP_TIMEOUT = 7
TICKER_BUDGET_SEC = 25          # hard cap per ticker evaluation
TOTAL_BUDGET_SEC = 45           # hard cap for a batch
MAX_WORKERS = 6

SEC_UA = "AryaTradingOps contact@aryatrading.local"
HERE = os.path.dirname(os.path.abspath(__file__))
CACHE_DIR = os.environ.get("NEWS_GATE_CACHE_DIR") or os.path.join(HERE, ".news_gate_cache")
CIK_CACHE_TTL = 24 * 3600
SUBMISSIONS_CACHE_TTL = 30 * 60
SNAPSHOT_URL = os.environ.get("SNAPSHOT_URL", "https://arya-command-center.apps.grok.bot/api/snapshot")
CT = ZoneInfo("America/Chicago")
ET = ZoneInfo("America/New_York")

FALLBACK_HELD = {
    "robinhood": ["IPAR", "BBIO", "VCTR", "H", "EVER", "CSTL"],
    "coinbase": ["VGSH", "JPIE", "FOSL", "DNLI"],
}

NYSE_HOLIDAYS = {"2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19",
                 "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
                 "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
                 "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24"}

RISK_ORDER = {"CLEAR": 0, "WATCH": 1, "HIGH_RISK_ALERT": 2}

# ---------------------------------------------------------------- keyword rules
HIGH_RISK_PATTERNS = [
    ("dilution_offering", r"\b(public offering|secondary offering|direct offering|registered direct|at[- ]the[- ]market offering|atm offering|share offering|stock offering|equity offering|proposed offering|prices? (?:upsized )?offering|pricing of .{0,40}offering|dilut(?:ion|ive)|convertible (?:senior )?notes offering)\b"),
    ("earnings_miss_or_guidance_cut", r"\b(miss(?:es|ed)? (?:on )?(?:earnings|estimates|revenue|eps|expectations)|earnings miss|revenue miss|(?:cuts?|lowers?|slashes|reduces?|withdraws?|pulls?) (?:its |full[- ]year |fy ?\d* ?|annual |q\d )?(?:guidance|outlook|forecast)|guidance cut|outlook cut|warns on (?:profit|revenue|earnings)|profit warning|disappointing (?:results|quarter|guidance))\b"),
    ("fda_or_trial_failure", r"\b(complete response letter|\bcrl\b|fda reject(?:s|ed|ion)|rejects? .{0,30}(?:application|approval)|rejection of .{0,30}(?:application|nda|bla)|fails? to meet (?:the )?primary endpoint|failed (?:phase|trial|study|to meet)|clinical hold|safety hold|trial (?:failure|halted|paused|suspended)|discontinu(?:es|ed) (?:phase|trial|development)|negative topline)\b"),
    ("probe_or_restatement", r"\b(sec (?:investigation|probe|charges|subpoena)|doj (?:probe|investigation)|department of justice|subpoena|wells notice|accounting (?:restatement|irregularit\w*|errors)|restate(?:s|ment|d)? (?:its )?(?:financial|results|earnings)|non-reliance|securities fraud|class action|shareholder (?:lawsuit|suit))\b"),
    ("bankruptcy_or_delisting", r"\b(bankrupt(?:cy)?|chapter 11|chapter 7|delisting|delisted|noncompliance notice|going concern)\b"),
    ("exec_departure", r"\b(?:ceo|cfo|chief executive(?: officer)?|chief financial(?: officer)?)\b.{0,40}\b(?:resigns?|resigned|resignation|steps? down|stepping down|depart(?:s|ed|ure)|ousted|terminated|fired)\b|\b(?:resigns?|resignation of|departure of)\b.{0,20}\b(?:ceo|cfo)\b"),
]
WATCH_PATTERNS = [
    ("analyst_downgrade", r"\b(downgrade[sd]?|price target (?:cut|lowered|reduced)|cuts? (?:its )?price target|lowers? (?:its )?price target|underperform rating|sell rating)\b"),
    ("negative_tone", r"\b(plunge[sd]?|plummet\w*|tumble[sd]?|sinks?|slump\w*|selloff|sell-off|lawsuit|recall|short seller|short report|bearish|warning|weak (?:demand|guidance|sales)|layoffs?|cuts? jobs)\b"),
]
POSITIVE_PATTERNS = [
    ("fda_approval", r"\b(fda approv\w*|approval from (?:the )?fda|receives? approval|granted (?:fda )?approval|positive topline|meets? (?:the )?primary endpoint)\b"),
    ("major_contract", r"\b((?:government|defense|military|army|navy|air force|pentagon|dod|nasa|federal) contract|contract (?:award|win)|awarded .{0,40}contract|wins? .{0,30}contract|\$\d+(?:\.\d+)? ?(?:million|billion) contract)\b"),
    ("earnings_beat_or_raise", r"\b(beats? (?:on )?(?:earnings|estimates|expectations|revenue)|earnings beat|(?:raises?|boosts?|lifts?|hikes?) (?:its |full[- ]year |fy ?\d* ?|annual )?(?:guidance|outlook|forecast)|record (?:revenue|quarter|results))\b"),
    ("upgrade", r"\b(upgrade[sd]? to (?:buy|outperform|overweight)|raises? (?:its )?price target)\b"),
    ("insider_buying", r"\b(insider (?:buying|buys|purchase)|(?:ceo|cfo|director) buys? .{0,20}shares)\b"),
]
_HIGH = [(c, re.compile(p, re.I)) for c, p in HIGH_RISK_PATTERNS]
_WATCH = [(c, re.compile(p, re.I)) for c, p in WATCH_PATTERNS]
_POS = [(c, re.compile(p, re.I)) for c, p in POSITIVE_PATTERNS]

EIGHTK_HIGH_ITEMS = {
    "1.03": "8-K Item 1.03 bankruptcy or receivership",
    "3.01": "8-K Item 3.01 delisting notice / listing-rule failure",
    "4.02": "8-K Item 4.02 non-reliance on previously issued financials (restatement)",
}
DILUTION_FORMS = {"S-3", "S-3/A", "S-3ASR", "424B5", "F-3", "F-3ASR"}
LATE_FORMS = {"NT 10-K", "NT 10-Q", "NT 20-F", "NT 10-K/A", "NT 10-Q/A"}
ACTIVIST_FORMS = {"SC 13D", "SC 13D/A", "SCHEDULE 13D", "SCHEDULE 13D/A"}
FORM4_FORMS = {"4", "4/A"}


def blocking_enabled(override=None):
    return BLOCKING_ENABLED if override is None else bool(override)


def mode_label(override=None):
    return MODE_BLOCKING if blocking_enabled(override) else MODE_ADVISORY


# ---------------------------------------------------------------- helpers
def _now_ct():
    return datetime.now(CT)


def _is_trading_day(d):
    return d.weekday() < 5 and d.isoformat() not in NYSE_HOLIDAYS


def trading_days_until(target, today=None):
    """Trading sessions from today until target (0 = today). Negative if past."""
    today = today or _now_ct().date()
    if target < today:
        n, d = 0, target
        while d < today:
            if _is_trading_day(d):
                n += 1
            d += timedelta(days=1)
        return -n
    n, d = 0, today
    while d < target:
        d += timedelta(days=1)
        if _is_trading_day(d):
            n += 1
    return n


def _http_json(url, timeout=HTTP_TIMEOUT, ua=SEC_UA):
    req = urllib.request.Request(url, headers={"User-Agent": ua, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def _cache_path(name):
    return os.path.join(CACHE_DIR, name)


def _cache_read(name, ttl):
    p = _cache_path(name)
    try:
        if os.path.exists(p) and time.time() - os.path.getmtime(p) <= ttl:
            with open(p) as fh:
                return json.load(fh)
    except Exception:
        return None
    return None


def _cache_write(name, data):
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        p = _cache_path(name)
        with open(p + ".tmp", "w") as fh:
            json.dump(data, fh)
        os.replace(p + ".tmp", p)
    except Exception:
        pass


def _cache_read_stale(name):
    try:
        with open(_cache_path(name)) as fh:
            return json.load(fh)
    except Exception:
        return None


# ---------------------------------------------------------------- SEC EDGAR
def load_cik_map(errors=None):
    """ticker -> CIK (int). Operating companies + ETF share classes. Cached 24h."""
    cached = _cache_read("cik_map.json", CIK_CACHE_TTL)
    if isinstance(cached, dict) and cached:
        return cached
    out = {}
    try:
        d = _http_json("https://www.sec.gov/files/company_tickers.json")
        for v in d.values():
            t = str(v.get("ticker") or "").upper()
            if t:
                out[t] = int(v["cik_str"])
    except Exception as e:
        if errors is not None:
            errors.append("sec_ticker_map: %s" % type(e).__name__)
    try:
        mf = _http_json("https://www.sec.gov/files/company_tickers_mf.json")
        fields = mf.get("fields") or []
        ci, si = fields.index("cik"), fields.index("symbol")
        for row in mf.get("data") or []:
            t = str(row[si] or "").upper()
            if t and t not in out:
                out[t] = int(row[ci])
    except Exception as e:
        if errors is not None:
            errors.append("sec_mf_map: %s" % type(e).__name__)
    if out:
        _cache_write("cik_map.json", out)
        return out
    return _cache_read_stale("cik_map.json") or {}


def fetch_recent_filings(cik, today=None, lookback_days=FILING_LOOKBACK_DAYS):
    """Recent SEC filings within lookback calendar days. Returns (filings, company_name)."""
    today = today or _now_ct().date()
    name = "sub_CIK%010d.json" % int(cik)
    d = _cache_read(name, SUBMISSIONS_CACHE_TTL)
    if d is None:
        d = _http_json("https://data.sec.gov/submissions/CIK%010d.json" % int(cik))
        _cache_write(name, d)
    rec = ((d.get("filings") or {}).get("recent") or {})
    forms = rec.get("form") or []
    n = len(forms)
    out = []
    cutoff = today - timedelta(days=lookback_days)
    for i, form in enumerate(forms):
        try:
            fd = date.fromisoformat(rec["filingDate"][i])
        except Exception:
            continue
        if fd < cutoff or fd > today + timedelta(days=1):
            continue
        acc = (rec.get("accessionNumber") or [""] * n)[i]
        doc = (rec.get("primaryDocument") or [""] * n)[i]
        items = (rec.get("items") or [""] * n)[i] or ""
        link = "https://www.sec.gov/Archives/edgar/data/%d/%s/%s" % (int(cik), acc.replace("-", ""), doc)
        out.append({"form": form, "filed": fd.isoformat(), "items": items, "link": link})
    return out, d.get("name")


# ---------------------------------------------------------------- Yahoo Finance
def _yf_ticker(ticker):
    import yfinance as yf
    return yf.Ticker(ticker.replace(".", "-"))


def fetch_earnings_date(ticker, today=None):
    """Next upcoming earnings date (date) or None. Tries calendar, then earnings dates."""
    today = today or _now_ct().date()
    tk = _yf_ticker(ticker)
    found = []
    try:
        cal = tk.calendar or {}
        vals = (cal.get("Earnings Date") or []) if isinstance(cal, dict) else []
        for v in vals:
            if isinstance(v, datetime):
                v = v.date()
            elif isinstance(v, str):
                try:
                    v = date.fromisoformat(v[:10])
                except Exception:
                    v = None
            if isinstance(v, date):
                found.append(v)
    except Exception:
        pass
    if not any(d >= today for d in found):
        try:
            ed = tk.get_earnings_dates(limit=8)
            if ed is not None and len(ed):
                for idx in ed.index:
                    try:
                        d = idx.tz_convert(ET).date() if idx.tzinfo else idx.date()
                    except Exception:
                        d = idx.date()
                    found.append(d)
        except Exception:
            pass
    future = sorted(d for d in found if d >= today)
    return future[0] if future else None


def fetch_news(ticker, now=None, lookback_days=NEWS_LOOKBACK_DAYS):
    now = now or datetime.now(timezone.utc)
    tk = _yf_ticker(ticker)
    raw = tk.news or []
    out = []
    for n in raw:
        c = n.get("content") if isinstance(n.get("content"), dict) else n
        title = c.get("title") or ""
        summary = c.get("summary") or c.get("description") or ""
        pub = c.get("pubDate") or c.get("displayTime")
        ts = None
        if pub:
            try:
                ts = datetime.fromisoformat(str(pub).replace("Z", "+00:00"))
            except Exception:
                ts = None
        elif c.get("providerPublishTime"):
            try:
                ts = datetime.fromtimestamp(int(c["providerPublishTime"]), timezone.utc)
            except Exception:
                ts = None
        if ts is not None and (now - ts) > timedelta(days=lookback_days):
            continue
        prov = c.get("provider")
        publisher = prov.get("displayName") if isinstance(prov, dict) else (c.get("publisher") or prov)
        link = None
        for k in ("canonicalUrl", "clickThroughUrl"):
            v = c.get(k)
            if isinstance(v, dict) and v.get("url"):
                link = v["url"]
                break
        link = link or c.get("link")
        out.append({"title": title, "summary": str(summary)[:300], "publisher": publisher,
                    "link": link, "published": ts.isoformat() if ts else None})
    return out


_NAME_STOP = {"inc", "inc.", "corp", "corp.", "corporation", "co", "co.", "company", "holdings", "holding",
              "group", "ltd", "ltd.", "plc", "the", "sa", "nv", "ag", "llc", "lp", "class", "trust",
              "pharma", "therapeutics", "biosciences", "technologies", "international", "&"}


def _relevant(headline, ticker, company_name):
    text = (headline.get("title") or "") + " " + (headline.get("summary") or "")
    low = text.lower()
    if len(ticker) >= 2 and re.search(r"(?<![A-Za-z])%s(?![A-Za-z])" % re.escape(ticker), text):
        return True
    if company_name:
        words = [w for w in re.findall(r"[A-Za-z][A-Za-z.&'-]+", company_name) if w.lower() not in _NAME_STOP]
        if words:
            key = " ".join(words[:2]).lower() if len(words[0]) <= 3 and len(words) > 1 else words[0].lower()
            if len(key) >= 3 and key in low:
                return True
    return False


# ---------------------------------------------------------------- classification
def classify_headline(h):
    text = (h.get("title") or "") + ". " + (h.get("summary") or "")
    high = [c for c, rx in _HIGH if rx.search(text)]
    watch = [c for c, rx in _WATCH if rx.search(text)]
    pos = [c for c, rx in _POS if rx.search(text)]
    return high, watch, pos


def classify_filings(filings):
    """Returns (high_reasons, watch_reasons, positive, recent_8k, form4_count)."""
    high, watch, pos, eightk = [], [], [], []
    form4 = 0
    for f in filings:
        form = (f.get("form") or "").strip()
        items = [x.strip() for x in (f.get("items") or "").split(",") if x.strip()]
        if form in ("8-K", "8-K/A"):
            eightk.append(f)
            crit = [EIGHTK_HIGH_ITEMS[i] for i in items if i in EIGHTK_HIGH_ITEMS]
            if crit:
                high += ["%s filed %s" % (c, f["filed"]) for c in crit]
            else:
                watch.append("8-K filed %s%s" % (f["filed"], (" (Items %s)" % ", ".join(items)) if items else ""))
        elif form in DILUTION_FORMS:
            high.append("SEC %s filed %s (shelf / prospectus: possible share offering or dilution)" % (form, f["filed"]))
        elif form in LATE_FORMS:
            high.append("SEC %s late-filing notice filed %s" % (form, f["filed"]))
        elif form in ACTIVIST_FORMS:
            pos.append("activist SC 13D filed %s" % f["filed"])
        elif form in FORM4_FORMS:
            form4 += 1
    if form4 >= FORM4_CLUSTER_MIN:
        watch.append("%d Form 4 insider filings in last %d days (cluster; direction not parsed)" % (form4, FILING_LOOKBACK_DAYS))
    return high, watch, pos, eightk, form4


def _legacy_decision(risk, blocked):
    if blocked:
        return "VETO"
    return {"CLEAR": "ALLOW", "WATCH": "WARN", "HIGH_RISK_ALERT": "WARN"}[risk]


def evaluate_ticker(ticker, context="pre_trade", today=None, cik_map=None, blocking=None):
    """Evaluate one ticker. Never raises. context: 'pre_trade' or 'held'."""
    ticker = str(ticker).strip().upper()
    today = today or _now_ct().date()
    t0 = time.time()
    old_to = socket.getdefaulttimeout()
    socket.setdefaulttimeout(HTTP_TIMEOUT)
    errors = []
    earnings_date = None
    headlines, filings, company = [], [], None
    src = {"yahoo_earnings": None, "yahoo_news": None, "sec_edgar": None}
    try:
        try:
            earnings_date = fetch_earnings_date(ticker, today)
            src["yahoo_earnings"] = "ok"
        except Exception as e:
            src["yahoo_earnings"] = "error"
            errors.append("yahoo_earnings: %s" % type(e).__name__)
        try:
            headlines = fetch_news(ticker)
            src["yahoo_news"] = "ok"
        except Exception as e:
            src["yahoo_news"] = "error"
            errors.append("yahoo_news: %s" % type(e).__name__)
        try:
            cm = cik_map if cik_map is not None else load_cik_map(errors)
            cik = cm.get(ticker) or cm.get(ticker.replace(".", "-"))
            if cik:
                filings, company = fetch_recent_filings(cik, today)
                src["sec_edgar"] = "ok"
            else:
                src["sec_edgar"] = "no_cik"
        except Exception as e:
            src["sec_edgar"] = "error"
            errors.append("sec_edgar: %s" % type(e).__name__)
    finally:
        socket.setdefaulttimeout(old_to)

    return score_verdict(ticker, context=context, today=today, earnings_date=earnings_date,
                         headlines=headlines, filings=filings, company_name=company,
                         sources=src, errors=errors, blocking=blocking,
                         elapsed=round(time.time() - t0, 2))


def score_verdict(ticker, context="pre_trade", today=None, earnings_date=None, headlines=None,
                  filings=None, company_name=None, sources=None, errors=None, blocking=None,
                  elapsed=None):
    """Deterministic scoring from already-fetched data (also used by synthetic tests)."""
    today = today or _now_ct().date()
    headlines = headlines or []
    filings = filings or []
    high, watch, pos = [], [], []
    earnings_days = None
    if earnings_date is not None:
        earnings_days = trading_days_until(earnings_date, today)
        if 0 <= earnings_days <= EARNINGS_HIGH_RISK_TDAYS:
            high.append("earnings %s in %d trading day(s)" % (earnings_date.isoformat(), earnings_days))
        elif EARNINGS_HIGH_RISK_TDAYS < earnings_days <= EARNINGS_WATCH_TDAYS:
            watch.append("earnings %s in %d trading days" % (earnings_date.isoformat(), earnings_days))

    fh, fw, fp, eightk, form4 = classify_filings(filings)
    high += fh
    watch += fw
    pos += fp

    kept = []
    neg_cluster = 0
    for h in headlines:
        rel = _relevant(h, ticker, company_name)
        hh, hw, hp = classify_headline(h) if rel else ([], [], [])
        tag = None
        if hh:
            high += ["%s: \"%s\"" % (c, h.get("title")) for c in hh]
            tag = "HIGH_RISK_ALERT"
        elif hw:
            watch += ["%s: \"%s\"" % (c, h.get("title")) for c in hw]
            neg_cluster += 1
            tag = "WATCH"
        if hp:
            pos += ["%s: \"%s\"" % (c, h.get("title")) for c in hp]
            tag = tag or "POSITIVE"
        kept.append({"title": h.get("title"), "publisher": h.get("publisher"), "link": h.get("link"),
                     "published": h.get("published"), "relevant": rel, "tag": tag})
    if neg_cluster >= 3:
        watch.append("mixed/negative headline cluster (%d negative-tone headlines in %d days)" % (neg_cluster, NEWS_LOOKBACK_DAYS))

    risk = "HIGH_RISK_ALERT" if high else ("WATCH" if watch else "CLEAR")
    blk = blocking_enabled(blocking)
    blocked = bool(blk and context == "pre_trade" and risk == "HIGH_RISK_ALERT")
    score = max(0, min(100, 100 - 50 * len(high) - 10 * len(watch) + 5 * len(pos)))
    return {
        "ticker": ticker,
        "context": context,
        "risk_level": risk,
        "decision": _legacy_decision(risk, blocked),
        "blocked": blocked,
        "blocking_enabled": blk,
        "mode": mode_label(blocking),
        "score": score,
        "earnings_date": earnings_date.isoformat() if earnings_date else None,
        "earnings_days_away": earnings_days,
        "high_risk_reasons": high,
        "veto_reasons": high,
        "warnings": watch,
        "positive_catalysts": pos,
        "recent_8k": eightk,
        "recent_filings": filings,
        "form4_count": form4,
        "headlines": kept[:10],
        "sources": sources or {},
        "errors": errors or [],
        "elapsed_sec": elapsed,
    }


def _unavailable(t, context, blocking, err):
    return {"ticker": t, "context": context, "risk_level": "CLEAR", "decision": "ALLOW",
            "blocked": False, "blocking_enabled": blocking_enabled(blocking),
            "mode": mode_label(blocking), "score": None, "earnings_date": None,
            "earnings_days_away": None, "high_risk_reasons": [], "veto_reasons": [],
            "warnings": [], "positive_catalysts": [], "recent_8k": [], "recent_filings": [],
            "form4_count": 0, "headlines": [], "sources": {},
            "errors": ["gate_unavailable: %s" % err], "elapsed_sec": None}


def evaluate_many(tickers, context="pre_trade", today=None, blocking=None, budget_sec=TOTAL_BUDGET_SEC):
    tickers = [str(t).strip().upper() for t in tickers if str(t).strip()]
    if not tickers:
        return {}
    errors = []
    try:
        cik_map = load_cik_map(errors)
    except Exception:
        cik_map = {}
    out = {}
    deadline = time.time() + budget_sec
    ex = ThreadPoolExecutor(max_workers=min(MAX_WORKERS, len(tickers)))
    try:
        futs = {t: ex.submit(evaluate_ticker, t, context, today, cik_map, blocking) for t in tickers}
        for t, fu in futs.items():
            try:
                out[t] = fu.result(timeout=max(0.5, min(TICKER_BUDGET_SEC, deadline - time.time())))
            except Exception as e:
                out[t] = _unavailable(t, context, blocking, type(e).__name__)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    return out


def evaluate_pre_trade(ticker, **kw):
    return evaluate_ticker(ticker, context="pre_trade", **kw)


def evaluate_held(ticker, **kw):
    return evaluate_ticker(ticker, context="held", **kw)


# ---------------------------------------------------------------- held positions
def load_held_positions(snapshot=None):
    """Held equity tickers by account. Reads Mission Control snapshot (equities.accounts)
    when available; falls back to the last known holdings."""
    snap = snapshot
    if snap is None:
        token = (os.environ.get("SNAPSHOT_PUSH_TOKEN") or "").strip()
        if token:
            try:
                req = urllib.request.Request(SNAPSHOT_URL, headers={
                    "Authorization": "Bearer " + token, "User-Agent": "arya-news-catalyst-gate"})
                with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
                    snap = json.loads(r.read().decode("utf-8"))
            except Exception:
                snap = None
    if isinstance(snap, dict) and isinstance(snap.get("snapshot"), dict):
        snap = snap["snapshot"]
    held, source = {}, "fallback_last_known"
    try:
        accounts = ((snap or {}).get("equities") or {}).get("accounts") or []
        for acct in accounts:
            aid = str(acct.get("id") or acct.get("label") or "account").lower()
            ts = []
            for p in acct.get("positions") or []:
                t = str(p.get("ticker") or "").strip().upper()
                q = p.get("qty")
                if t and (q is None or float(q) > 0):
                    ts.append(t)
            if ts:
                held[aid] = ts
        if held:
            source = "mission_control_snapshot"
    except Exception:
        held = {}
    if not held:
        held = {k: list(v) for k, v in FALLBACK_HELD.items()}
    return held, source


# ---------------------------------------------------------------- gate application
def _tag(row, v):
    row["news_gate"] = {
        "risk_level": v.get("risk_level", "CLEAR"),
        "reasons": (v.get("high_risk_reasons") or []) + (v.get("warnings") or []),
        "positive_catalysts": v.get("positive_catalysts") or [],
        "earnings_date": v.get("earnings_date"),
        "earnings_days_away": v.get("earnings_days_away"),
        "blocked": bool(v.get("blocked")),
        "mode": v.get("mode"),
    }
    return row


def apply_pre_trade_gate(candidates, verdicts=None, blocking=None, today=None):
    """Tag RSI(2) candidates with advisory risk. Advisory mode keeps EVERY candidate in
    actionable. Only when blocking is enabled are HIGH_RISK_ALERT candidates moved to
    vetoed_candidates."""
    blk = blocking_enabled(blocking)
    cands = [dict(c) if isinstance(c, dict) else {"ticker": str(c)} for c in (candidates or [])]
    tickers = [str(c.get("ticker") or "").upper() for c in cands]
    if verdicts is None:
        verdicts = evaluate_many(tickers, context="pre_trade", today=today, blocking=blk)
    actionable, vetoed, flagged = [], [], []
    for c, t in zip(cands, tickers):
        v = dict(verdicts.get(t) or {"ticker": t, "risk_level": "CLEAR", "mode": mode_label(blk)})
        v["blocked"] = bool(blk and v.get("risk_level") == "HIGH_RISK_ALERT")
        _tag(c, v)
        if v.get("risk_level") in ("WATCH", "HIGH_RISK_ALERT"):
            flagged.append({"ticker": t, "risk_level": v.get("risk_level"),
                            "reasons": c["news_gate"]["reasons"], "blocked": v["blocked"]})
        if v["blocked"]:
            vetoed.append({"ticker": t, "risk_level": v.get("risk_level"), "reasons": c["news_gate"]["reasons"]})
        else:
            actionable.append(c)
    return {"actionable": actionable, "vetoed_candidates": vetoed, "flagged_candidates": flagged,
            "blocking_enabled": blk, "mode": mode_label(blk), "verdicts": verdicts}


def build_catalyst_guard(candidates=None, held=None, held_source=None, verdicts_pre=None,
                         verdicts_held=None, blocking=None, today=None):
    """Full advisory check: pre-trade candidates + held positions -> summary."""
    t0 = time.time()
    blk = blocking_enabled(blocking)
    if held is None:
        held, held_source = load_held_positions()
    held_owner = {}
    for acct, ts in (held or {}).items():
        for t in ts:
            held_owner.setdefault(str(t).upper(), []).append(acct)
    cand_rows = [dict(c) if isinstance(c, dict) else {"ticker": str(c)} for c in (candidates or [])]
    cand_tickers = [str(c.get("ticker") or "").upper() for c in cand_rows]
    if verdicts_pre is None:
        verdicts_pre = evaluate_many(cand_tickers, "pre_trade", today, blk) if cand_tickers else {}
    if verdicts_held is None:
        verdicts_held = evaluate_many(list(held_owner), "held", today, blk) if held_owner else {}
    gate = apply_pre_trade_gate(cand_rows, verdicts_pre, blk, today)

    held_rows = []
    for t, accts in held_owner.items():
        v = verdicts_held.get(t) or {}
        held_rows.append({
            "ticker": t, "accounts": accts, "risk_level": v.get("risk_level", "CLEAR"),
            "earnings_date": v.get("earnings_date"), "earnings_days_away": v.get("earnings_days_away"),
            "high_risk_reasons": v.get("high_risk_reasons") or [], "warnings": v.get("warnings") or [],
            "positive_catalysts": v.get("positive_catalysts") or [],
            "recent_8k": [{"filed": f.get("filed"), "items": f.get("items")} for f in (v.get("recent_8k") or [])],
            "recent_filings": [{"form": f.get("form"), "filed": f.get("filed"), "items": f.get("items")}
                               for f in (v.get("recent_filings") or []) if f.get("form") not in ("4", "4/A", "144", "144/A")],
            "headline_count": len(v.get("headlines") or []),
            "sources": v.get("sources") or {}, "errors": v.get("errors") or [],
        })
    held_rows.sort(key=lambda r: (-RISK_ORDER.get(r["risk_level"], 0), r["ticker"]))

    alerts = []
    for f in gate["flagged_candidates"]:
        if f["risk_level"] == "HIGH_RISK_ALERT":
            alerts.append({"ticker": f["ticker"], "scope": "pre_trade_candidate", "risk_level": "HIGH_RISK_ALERT",
                           "reasons": f["reasons"],
                           "action": "advisory only - candidate NOT blocked" if not f["blocked"] else "blocked (blocking enabled)"})
    for r in held_rows:
        if r["risk_level"] == "HIGH_RISK_ALERT":
            alerts.append({"ticker": r["ticker"], "scope": "held_position", "accounts": r["accounts"],
                           "risk_level": "HIGH_RISK_ALERT", "reasons": r["high_risk_reasons"],
                           "action": "advisory only - review manually"})
    banner = None
    if alerts:
        banner = "HIGH_RISK_ALERT (news/catalyst gate, %s): " % mode_label(blk) + "; ".join(
            "%s [%s] %s" % (a["ticker"], a["scope"], " | ".join(a["reasons"])[:240]) for a in alerts)
    vetoed_rows = [{"ticker": v["ticker"], "news_gate": {"risk_level": v["risk_level"], "reasons": v["reasons"], "blocked": True}}
                   for v in gate["vetoed_candidates"]]
    return {
        "generated_at_ct": _now_ct().isoformat(timespec="seconds"),
        "mode": mode_label(blk),
        "blocking_enabled": blk,
        "zero_ai_tokens": True,
        "held_source": held_source,
        "pre_trade": {
            "candidates_checked": len(cand_rows),
            "actionable_count": len(gate["actionable"]),
            "actionable_tickers": [c.get("ticker") for c in gate["actionable"]],
            "candidates": [{"ticker": c.get("ticker"), **c.get("news_gate", {})} for c in gate["actionable"]] + vetoed_rows,
            "flagged_candidates": gate["flagged_candidates"],
            "vetoed_candidates": gate["vetoed_candidates"],
        },
        "held": held_rows,
        "high_risk_alerts": alerts,
        "alert_banner": banner,
        "elapsed_sec": round(time.time() - t0, 2),
        "_actionable_rows": gate["actionable"],
    }


def compact_summary(guard):
    """Small dict safe to embed in snapshots / webhook payloads."""
    if not guard:
        return None
    return {
        "mode": guard.get("mode"),
        "blocking_enabled": guard.get("blocking_enabled"),
        "generated_at_ct": guard.get("generated_at_ct"),
        "pre_trade_flagged": guard.get("pre_trade", {}).get("flagged_candidates", []),
        "held": [{"ticker": r["ticker"], "risk_level": r["risk_level"], "earnings_date": r["earnings_date"],
                  "earnings_days_away": r["earnings_days_away"],
                  "reasons": (r["high_risk_reasons"] + r["warnings"])[:4]} for r in guard.get("held", [])],
        "high_risk_alerts": guard.get("high_risk_alerts", []),
        "alert_banner": guard.get("alert_banner"),
    }


def main(argv=None):
    import argparse
    ap = argparse.ArgumentParser(description="Zero-token equity news & catalyst gate (advisory by default)")
    ap.add_argument("tickers", nargs="*", help="tickers to evaluate (default: held positions)")
    ap.add_argument("--held", action="store_true", help="evaluate held positions (Robinhood + Coinbase)")
    ap.add_argument("--candidates", default="", help="comma-separated pre-trade RSI(2) candidates")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--out", default="", help="write full catalyst_guard JSON here")
    a = ap.parse_args(argv)
    held, src = None, None
    if a.tickers and not a.held:
        held, src = {"cli": [t.upper() for t in a.tickers]}, "cli"
    cands = [t.strip().upper() for t in a.candidates.split(",") if t.strip()]
    guard = build_catalyst_guard(candidates=cands, held=held, held_source=src)
    guard.pop("_actionable_rows", None)
    if a.out:
        with open(a.out, "w") as fh:
            json.dump(guard, fh, indent=1, default=str)
    if a.json:
        print(json.dumps(guard, indent=1, default=str))
    else:
        print("news catalyst gate | mode %s | blocking %s | held source %s | %.2fs" % (
            guard["mode"], guard["blocking_enabled"], guard["held_source"], guard["elapsed_sec"]))
        for r in guard["held"]:
            print(" %-5s %-15s earnings %s (%s td) | 8-K %d | %s" % (
                r["ticker"], r["risk_level"], r["earnings_date"], r["earnings_days_away"], len(r["recent_8k"]),
                "; ".join((r["high_risk_reasons"] + r["warnings"])[:3]) or "-"))
        for c in guard["pre_trade"]["candidates"]:
            print(" cand %-5s %-15s | %s" % (c.get("ticker"), c.get("risk_level"), "; ".join(c.get("reasons") or []) or "-"))
        if guard["alert_banner"]:
            print(guard["alert_banner"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
