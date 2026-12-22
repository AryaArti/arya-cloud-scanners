#!/usr/bin/env python3
"""FAST vectorized research backtest: 6 short-term strategies on 22 Coinbase Equities tickers.
Read-only. Yahoo Finance chart API (cached <= 6h in history_cache/srch_*). 60/40 chronological IS/OOS split
by date, 5 bps round-trip slippage, $0 commission, no lookahead, next-bar execution (unless labeled)."""
import json, math, os, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from zoneinfo import ZoneInfo
import numpy as np, pandas as pd
from scipy import stats

CT = ZoneInfo("America/Chicago")
HERE = os.path.dirname(os.path.abspath(__file__))
CACHE = os.path.join(HERE, "history_cache")
UNIVERSE = ["SPY", "QQQ", "IWM", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "META", "AMD", "GOOGL",
            "PLTR", "COIN", "MSTR", "SOXL", "TQQQ", "SQQQ", "SOFI", "F", "INTC", "BAC", "XLF"]
COST = 0.0005
SPLIT = 0.60
DAILY_YEARS = 5
UA = {"User-Agent": "Mozilla/5.0"}
T0 = time.time()


# ---------------- data ----------------
def fetch(t, interval, rng=None, period1=None):
    fn = os.path.join(CACHE, "srch_%s_%s_%s.json" % (t, interval, rng or "p%s" % period1))
    if os.path.exists(fn) and time.time() - os.path.getmtime(fn) < 6 * 3600:
        return json.load(open(fn)), "cache"
    q = ("period1=%d&period2=%d" % (period1, int(time.time()) + 86400)) if period1 is not None else "range=" + rng
    err = None
    for host in ("query1", "query2"):
        url = "https://%s.finance.yahoo.com/v8/finance/chart/%s?interval=%s&%s&includePrePost=false" % (
            host, urllib.parse.quote(t), interval, q)
        try:
            d = json.load(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=20))
            r = d["chart"]["result"][0]
            json.dump(r, open(fn, "w"))
            return r, "net"
        except Exception as e:
            err = e
    raise RuntimeError("%s %s: %s" % (t, interval, err))


def to_df(r, intraday):
    ts = r.get("timestamp") or []
    q = r["indicators"]["quote"][0]
    adj = (r["indicators"].get("adjclose") or [{}])[0].get("adjclose")
    df = pd.DataFrame({"ts": ts, "o": q["open"], "h": q["high"], "l": q["low"], "c": q["close"], "v": q["volume"]})
    if adj is not None and not intraday:
        df["adj"] = adj
    df = df.dropna(subset=["o", "h", "l", "c"])
    df = df[df["c"] > 0]
    dt = pd.to_datetime(df["ts"], unit="s", utc=True).dt.tz_convert(CT)
    df["dt"] = dt.dt.tz_localize(None)
    df["date"] = df["dt"].dt.date
    if intraday:
        m = df["dt"].dt.hour * 60 + df["dt"].dt.minute
        df = df[(m >= 510) & (m < 900)]
    else:
        if "adj" in df:
            f = (df["adj"] / df["c"]).where(df["adj"].notna() & (df["adj"] > 0), 1.0)
            for k in "ohlc":
                df[k] = df[k] * f
        df = df.drop_duplicates("date", keep="last")
        now = datetime.now(CT)
        if len(df) and df["date"].iloc[-1] == now.date() and now.hour < 15:
            df = df.iloc[:-1]
    return df.reset_index(drop=True)


def load_all():
    jobs = [(t, iv) for iv in ("1d", "1h", "15m") for t in UNIVERSE]
    out, errs, src = {}, {}, {"cache": 0, "net": 0}
    def job(j):
        t, iv = j
        try:
            r, s = fetch(t, "1d", period1=0) if iv == "1d" else fetch(t, iv, rng="730d" if iv == "1h" else "60d")
            return j, to_df(r, iv != "1d"), None, s
        except Exception as e:
            return j, None, str(e), None
    with ThreadPoolExecutor(max_workers=10) as ex:
        for j, df, e, s in ex.map(job, jobs):
            if s: src[s] += 1
            if df is not None and len(df):
                out[j] = df
            else:
                errs["%s_%s" % j] = e or "empty"
    return out, errs, src


# ---------------- indicators ----------------
def rsi_wilder(c, n):
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    rs = up / dn.replace(0, np.nan)
    r = 100 - 100 / (1 + rs)
    return r.where(~((dn == 0) & (up > 0)), 100.0)

def atr(df, n=14):
    pc = df["c"].shift()
    tr = pd.concat([df["h"] - df["l"], (df["h"] - pc).abs(), (df["l"] - pc).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / n, adjust=False, min_periods=n).mean()

def prep_daily(df):
    df = df.copy().reset_index(drop=True)
    c = df["c"]
    df["sma5"] = c.rolling(5).mean(); df["sma50"] = c.rolling(50).mean(); df["sma200"] = c.rolling(200).mean()
    df["rsi2"] = rsi_wilder(c, 2)
    rng = (df["h"] - df["l"]).replace(0, np.nan)
    df["ibs"] = ((c - df["l"]) / rng).fillna(0.5)
    df["atr"] = atr(df)
    return df

B = lambda a: np.nan_to_num(np.asarray(a, dtype=float)).astype(bool)


# ---------------- simulators ----------------
def sim_close_exit(df, t, ent, ex, max_hold, mode="next_open"):
    """Signal at close of bar i. next_open: buy open[i+1]; exit checked at close of entry bar onward.
    signal_close: buy close[i]; exit checked from close i+1. Exit at close when ex or held>=max_hold."""
    o, c, dates = df["o"].values, df["c"].values, df["date"].values
    n = len(df); out = []; i = 0
    while i < n - 1:
        if not ent[i]:
            i += 1; continue
        if mode == "next_open":
            e, ep, start = i + 1, o[i + 1], i + 1
        else:
            e, ep, start = i, c[i], i + 1
        if not ep > 0:
            i += 1; continue
        x = None
        for k in range(start, n):
            held = k - e + 1 if mode == "next_open" else k - e
            if ex[k] or held >= max_hold:
                x = k; break
        if x is None:
            break  # still open at end of data: excluded
        out.append((t, str(dates[e]), str(dates[x]), c[x] / ep - 1 - COST))
        i = max(x, i + 1)
    return out


def sim_bracket(df, t, sig_idx, tp_mult, sl_mult, max_bars, atr_arr, eod_dates=None):
    """Signal on bar s (completed). Enter at open of s+1. TP/SL from entry using ATR known at s.
    SL checked before TP in the same bar; gap through SL/TP fills at open. Time exit at close of bar e+max_bars-1.
    eod_dates: if given, force exit at close of last bar of entry day."""
    o, h, l, c = df["o"].values, df["h"].values, df["l"].values, df["c"].values
    dates = df["date"].values
    n = len(df); out = []; busy_until = -1
    for s in sig_idx:
        e = s + 1
        if e >= n or e <= busy_until:
            continue
        if eod_dates is not None and dates[e] != dates[s]:
            continue
        ep, a = o[e], atr_arr[s]
        if not (ep > 0 and a > 0):
            continue
        tp, sl = ep + tp_mult * a, ep - sl_mult * a
        last = min(n - 1, e + max_bars - 1)
        if eod_dates is not None:
            while last > e and dates[last] != dates[e]:
                last -= 1
        xp, x, why = None, None, None
        for k in range(e, last + 1):
            if k > e and o[k] <= sl: xp, why = o[k], "SL_gap"
            elif l[k] <= sl: xp, why = sl, "SL"
            elif k > e and o[k] >= tp: xp, why = o[k], "TP_gap"
            elif h[k] >= tp: xp, why = tp, "TP"
            if xp is not None:
                x = k; break
        if xp is None:
            x, xp, why = last, c[last], "TIME" if eod_dates is None else "EOD"
            if eod_dates is None and last == n - 1 and last < e + max_bars - 1:
                break
        out.append((t, str(dates[e]), str(dates[x]), xp / ep - 1 - COST, why))
        busy_until = x
    return out


# ---------------- stats ----------------
def summarize(tr):
    r = np.array([x[3] for x in tr], dtype=float)
    n = len(r)
    if n == 0:
        return {"trades": 0}
    w, l = r[r > 0], r[r <= 0]
    sd = r.std(ddof=1) if n > 1 else float("nan")
    ts = float(r.mean() / (sd / math.sqrt(n))) if n > 1 and sd > 0 else None
    p = float(2 * (1 - stats.t.cdf(abs(ts), n - 1))) if ts is not None else None
    dser = pd.Series(r, index=[x[1] for x in tr]).groupby(level=0).mean()
    tc = float(dser.mean() / (dser.std(ddof=1) / math.sqrt(len(dser)))) if len(dser) > 2 and dser.std(ddof=1) > 0 else None
    eq = np.cumsum(r); dd = float((eq - np.maximum.accumulate(np.concatenate([[0], eq]))[1:]).min())
    return {"trades": n, "win_rate_pct": round(100 * len(w) / n, 2),
            "avg_net_return_pct": round(100 * r.mean(), 4), "median_net_return_pct": round(100 * float(np.median(r)), 4),
            "profit_factor": round(float(w.sum() / -l.sum()), 3) if l.sum() < 0 else None,
            "t_stat": round(ts, 2) if ts is not None else None, "p_value": round(p, 4) if p is not None else None,
            "t_stat_clustered_by_entry_date": round(tc, 2) if tc is not None else None,
            "distinct_entry_dates": int(len(dser)), "max_drawdown_pct_sum_of_trades": round(100 * dd, 2),
            "avg_hold": None}

def per_ticker(tr, min_n=5):
    res = []
    for t in sorted(set(x[0] for x in tr)):
        s = summarize([x for x in tr if x[0] == t])
        if s["trades"] >= min_n:
            res.append({"ticker": t, "trades": s["trades"], "win_rate_pct": s["win_rate_pct"],
                        "avg_net_return_pct": s["avg_net_return_pct"], "profit_factor": s["profit_factor"], "t_stat": s["t_stat"]})
    return res

def yrs(a, b):
    return round((pd.Timestamp(b) - pd.Timestamp(a)).days / 365.25, 2)

def depth(frames, split_date):
    first = min(df["dt"].iloc[0] for df in frames.values()); last = max(df["dt"].iloc[-1] for df in frames.values())
    per = {t: yrs(df["dt"].iloc[0], df["dt"].iloc[-1]) for t, df in frames.items()}
    y = yrs(first, last)
    return {"first_bar_ct": str(first)[:16], "last_bar_ct": str(last)[:16], "years_of_history": y,
            "oos_start": str(split_date), "oos_years": yrs(split_date, last),
            "meets_2y_history_requirement": bool(y >= 2.0),
            "per_ticker_years_min": min(per.values()), "tickers_under_2y": [t for t, v in per.items() if v < 2.0]}

def split_date_of(frames):
    alld = sorted(set(d for df in frames.values() for d in df["date"]))
    return alld[int(len(alld) * SPLIT)]

def evaluate(tr, sd):
    s = str(sd)
    is_ = [x for x in tr if x[1] < s]; oos = [x for x in tr if x[1] >= s]
    return {"in_sample": summarize(is_), "out_of_sample": summarize(oos), "full_period": summarize(tr)}, oos

def pack(name, desc, tr, sd, frames, extra_variants=None):
    ev, oos = evaluate(tr, sd)
    d = depth(frames, sd)
    pt = per_ticker(oos)
    res = {"description": desc, "data_depth": d, **ev,
           "oos_best_tickers": sorted([p for p in pt if (p["profit_factor"] or 0) > 1], key=lambda p: -(p["profit_factor"] or 0))[:5],
           "oos_worst_tickers": sorted(pt, key=lambda p: (p["profit_factor"] or 0))[:3]}
    if extra_variants:
        res["other_variants"] = extra_variants
    fl = []
    if not d["meets_2y_history_requirement"]:
        fl.append("FLAG: only %.2f years of history (< 2 years required) - cannot validate; NOT eligible for recommendation" % d["years_of_history"])
    o = ev["out_of_sample"]
    if o.get("trades", 0) < 30:
        fl.append("FLAG: OOS sample small (%d trades)" % o.get("trades", 0))
    tc = o.get("t_stat_clustered_by_entry_date")
    if tc is not None and tc < 2.0:
        fl.append("OOS edge not statistically significant at 95%% (date-clustered t=%.2f)" % tc)
    if (o.get("avg_net_return_pct") or 0) <= 0:
        fl.append("FAILED OOS: non-positive average net return after 5 bps")
    res["flags"] = fl
    return res


# ---------------- strategies ----------------
def run():
    data, errs, src = load_all()
    t_load = time.time() - T0
    daily_full = {t: prep_daily(data[(t, "1d")]) for t in UNIVERSE if (t, "1d") in data}
    last_d = max(df["date"].iloc[-1] for df in daily_full.values())
    cutoff = (pd.Timestamp(last_d) - pd.DateOffset(years=DAILY_YEARS)).date()
    # indicators computed on full history (warm-up), then window trimmed to last 5 years
    daily = {t: df[df["date"] >= cutoff].reset_index(drop=True) for t, df in daily_full.items()}
    hourly = {t: data[(t, "1h")].reset_index(drop=True) for t in UNIVERSE if (t, "1h") in data}
    m15 = {t: data[(t, "15m")].reset_index(drop=True) for t in UNIVERSE if (t, "15m") in data}
    sd_d, sd_h, sd_15 = split_date_of(daily), split_date_of(hourly), split_date_of(m15)
    R = {}

    # 1. Connors RSI(2)
    def rsi2(mode, thr=10):
        out = []
        for t, df in daily.items():
            c = df["c"].values
            ent = B((c > df["sma200"].values) & (df["rsi2"].values < thr))
            out += sim_close_exit(df, t, ent, B(c > df["sma5"].values), 5, mode)
        return out
    v = {"signal_close_entry": evaluate(rsi2("signal_close"), sd_d)[0]["out_of_sample"],
         "rsi2<5_next_open": evaluate(rsi2("next_open", 5), sd_d)[0]["out_of_sample"]}
    R["1_connors_rsi2_daily"] = pack("1", "Connors RSI(2): close>200DMA & RSI(2)<10 -> buy NEXT OPEN; exit at close when close>5DMA or after 5 trading days",
                                     rsi2("next_open"), sd_d, daily, v)

    # 2. IBS < 0.20
    def ibs_s(mode):
        out = []
        for t, df in daily.items():
            c, h, ibs = df["c"].values, df["h"].values, df["ibs"].values
            ent = B((c > df["sma200"].values) & (ibs < 0.20))
            ph = np.concatenate([[np.inf], h[:-1]])
            out += sim_close_exit(df, t, ent, B((ibs > 0.80) | (c > ph)), 5, mode)
        return out
    R["2_ibs_mean_reversion_daily"] = pack("2", "IBS=(C-L)/(H-L): close>200DMA & IBS<0.20 -> buy NEXT OPEN; exit at close when IBS>0.80 or close>prior high or max 5 days",
                                           ibs_s("next_open"), sd_d, daily,
                                           {"signal_close_entry": evaluate(ibs_s("signal_close"), sd_d)[0]["out_of_sample"]})

    # 3. Overnight drift close->next open
    uncond, cond, cond_t1, uncond_t1 = [], [], [], []
    for t, df in daily.items():
        o, c, ibs, s50, dates = df["o"].values, df["c"].values, df["ibs"].values, df["sma50"].values, df["date"].values
        last_u, last_c = -10, -10
        for i in range(50, len(df) - 1):
            r = o[i + 1] / c[i] - 1 - COST
            uncond.append((t, str(dates[i]), str(dates[i + 1]), r))
            if i >= last_u + 2:
                uncond_t1.append((t, str(dates[i]), str(dates[i + 1]), r)); last_u = i
            if ibs[i] < 0.25 and c[i] > s50[i]:
                cond.append((t, str(dates[i]), str(dates[i + 1]), r))
                if i >= last_c + 2:
                    cond_t1.append((t, str(dates[i]), str(dates[i + 1]), r)); last_c = i
    R["3a_overnight_unconditional_daily"] = pack("3a", "Buy regular-session close, sell next open, every day (buy close, sell next open)", uncond, sd_d, daily)
    R["3b_overnight_ibs_daily"] = pack("3b", "Overnight close->next open only when IBS<0.25 & close>50DMA", cond, sd_d, daily,
                                       {"T+1_settled_cash_every_other_day": evaluate(cond_t1, sd_d)[0]})
    R["3a_overnight_unconditional_daily"]["other_variants"] = {"T+1_settled_cash_every_other_day": evaluate(uncond_t1, sd_d)[0]}
    for k in ("3a_overnight_unconditional_daily", "3b_overnight_ibs_daily"):
        R[k]["flags"].append("T+1 NOTE: in a cash account, proceeds of the next-morning sale settle the following business day, so the same cash can take this trade only every other day (see T+1 variant)")
        R[k]["flags"].append("COST SENSITIVE: holds ~17.5h; edge per trade is small vs 5 bps slippage; MOC/MOO auction fills assumed")

    # 4. Weekly RS leader rotation, top 2
    closes = pd.DataFrame({t: df.set_index("date")["c"] for t, df in daily.items()}).sort_index()
    opens = pd.DataFrame({t: df.set_index("date")["o"] for t, df in daily.items()}).sort_index()
    sma50 = closes.rolling(50).mean()
    mom = closes / closes.shift(20) - 1
    vol = closes.pct_change().rolling(20).std()
    score = mom / vol.replace(0, np.nan)
    dates = list(closes.index)
    trades, port = [], []
    k = 50
    while k + 1 + 5 < len(dates):
        d = dates[k]
        sc = score.loc[d].dropna()
        ok = [t for t in sc.index if closes.at[d, t] > sma50.at[d, t]]
        pick = list(sc[ok].sort_values(ascending=False).index[:2])
        e, x = k + 1, k + 1 + 5
        rets = []
        for t in pick:
            ep, xp = opens[t].iloc[e], opens[t].iloc[x]
            if ep > 0 and xp > 0:
                r = xp / ep - 1 - COST; rets.append(r)
                trades.append((t, str(dates[e]), str(dates[x]), r))
        port.append(("PORTFOLIO", str(dates[e]), str(dates[x]), float(np.mean(rets)) if rets else 0.0))
        k += 5
    R["4_weekly_rs_rotation_daily"] = pack("4", "Every 5 trading days at close rank by 20d return/20d volatility, keep close>50DMA, hold top 2 equal-weight from next open to open 5 trading days later",
                                           trades, sd_d, daily)
    pis, poos = evaluate(port, sd_d)[0]["in_sample"], evaluate(port, sd_d)[0]["out_of_sample"]
    oos_port = [p for p in port if p[1] >= str(sd_d)]
    R["4_weekly_rs_rotation_daily"]["portfolio_level"] = {
        "in_sample": pis, "out_of_sample": poos,
        "oos_compounded_return_pct": round(100 * (np.prod([1 + p[3] for p in oos_port]) - 1), 2),
        "oos_periods_in_cash": sum(1 for p in oos_port if p[3] == 0.0), "oos_periods": len(oos_port)}
    # SPY buy&hold over OOS for reference
    spy = daily.get("SPY")
    if spy is not None:
        s = spy[spy["date"] >= sd_d]
        R["4_weekly_rs_rotation_daily"]["portfolio_level"]["spy_buy_hold_oos_pct"] = round(100 * (s["c"].iloc[-1] / s["o"].iloc[0] - 1), 2)

    # 5. Hourly lower-BB flush + green reversal
    allt = []; sig_counts = {}
    for t, df in hourly.items():
        c = df["c"]
        sma20 = c.rolling(20).mean(); sd20 = c.rolling(20).std(ddof=0)
        bb_lo = (sma20 - 2 * sd20).values
        rsi14 = rsi_wilder(c, 14).values
        a = atr(df).values
        sig = B((df["l"].values < bb_lo) & (rsi14 < 35) & (c.values > df["o"].values))
        idx = np.flatnonzero(sig); sig_counts[t] = int(len(idx))
        allt += sim_bracket(df, t, idx, 1.8, 1.0, 12, a)
    R["5_hourly_bb_flush_green"] = pack("5", "60m: low<lower BB(20,2) & RSI(14)<35 & green bar -> buy NEXT bar open; TP 1.8x ATR14 / SL 1.0x ATR14 (SL first if both touched), max 12 bars",
                                        allt, sd_h, hourly)
    ex = pd.Series([x[4] for x in allt]).value_counts().to_dict() if allt else {}
    R["5_hourly_bb_flush_green"]["exit_reasons_full_period"] = {k: int(v) for k, v in ex.items()}
    R["5_hourly_bb_flush_green"]["sofi_only_oos"] = summarize([x for x in allt if x[0] == "SOFI" and x[1] >= str(sd_h)])
    R["5_hourly_bb_flush_green"]["flags"].append("Coinbase equities: no attached TP/SL brackets; TP/SL must be watched/placed separately after fill")

    # 6. ORB 15m (60d) - flagged
    datr = {t: dict(zip(df["date"], df["atr"].shift(1))) for t, df in daily_full.items()}
    def orb(frames, rvol_min=1.3):
        out = []
        for t, df in frames.items():
            da = datr.get(t, {})
            groups = list(df.groupby("date", sort=True))
            orvols = []
            for d, g in groups:
                o, h, l, c, v = (g[k].values for k in "ohlcv")
                if len(g) < 3:
                    orvols.append(np.nan); continue
                orh, orv = h[0], v[0]
                prior = [x for x in orvols[-20:] if not np.isnan(x)]
                orvols.append(orv)
                a = da.get(d)
                if a is None or np.isnan(a):
                    continue
                if len(prior) < 10 or orv < rvol_min * np.mean(prior):
                    continue
                brk = np.flatnonzero(h[1:-1] > orh)
                if not len(brk):
                    continue
                k = brk[0] + 1
                ep = max(orh, o[k]); tp, sl = ep + 1.5 * a, ep - 1.0 * a
                xp, why = None, None
                if o[k] < orh and l[k] <= sl: xp, why = sl, "SL"
                elif o[k] >= tp: xp, why = o[k], "TP_gap"
                elif o[k] >= orh and l[k] <= sl: xp, why = sl, "SL"
                elif h[k] >= tp: xp, why = tp, "TP"
                if xp is None:
                    for j in range(k + 1, len(g)):
                        if o[j] <= sl: xp, why = o[j], "SL_gap"
                        elif l[j] <= sl: xp, why = sl, "SL"
                        elif o[j] >= tp: xp, why = o[j], "TP_gap"
                        elif h[j] >= tp: xp, why = tp, "TP"
                        if xp is not None: break
                if xp is None:
                    xp, why = c[-1], "EOD"
                out.append((t, str(d), str(d), xp / ep - 1 - COST, why))
        return out
    R["6_orb_15m_60d"] = pack("6", "15m: first break above the first 15m regular-hours bar high, opening-bar RVOL>1.3 vs prior 20 days; stop entry at OR high; TP 1.5x / SL 1.0x prior-day daily ATR14; else EOD close exit",
                              orb(m15), sd_15, m15)
    R["6_orb_15m_60d"]["flags"].append("T+1 NOTE: same-day round trips in a cash account need settled funds")
    # supplemental depth check: first-hour ORB on 2y of 60m bars
    R["6b_supplemental_orb_60m_2y"] = pack("6b", "SUPPLEMENTAL depth check for ORB: 60m bars, first break above first-hour high, RVOL>1.3, TP 1.5x/SL 1.0x prior-day ATR, EOD exit",
                                           orb(hourly), sd_h, hourly)

    # ranking by OOS PF
    rank = sorted(R.items(), key=lambda kv: -(kv[1]["out_of_sample"].get("profit_factor") or 0))
    ranking = []
    for k, v in rank:
        o, d = v["out_of_sample"], v["data_depth"]
        ranking.append({"strategy": k, "oos_profit_factor": o.get("profit_factor"), "oos_win_rate_pct": o.get("win_rate_pct"),
                        "oos_avg_net_return_pct": o.get("avg_net_return_pct"), "oos_trades": o.get("trades"),
                        "oos_t_stat": o.get("t_stat"), "oos_t_clustered": o.get("t_stat_clustered_by_entry_date"),
                        "years_of_history": d["years_of_history"], "range": "%s..%s" % (d["first_bar_ct"][:10], d["last_bar_ct"][:10]),
                        "eligible_2y": d["meets_2y_history_requirement"],
                        "best_tickers": [b["ticker"] for b in v["oos_best_tickers"]]})
    out = {"generated_at_ct": datetime.now(CT).isoformat(timespec="seconds"), "elapsed_sec": round(time.time() - T0, 2),
           "load_sec": round(t_load, 2), "data_sources": src, "errors": errs, "universe": UNIVERSE,
           "method": {"split": "chronological 60% in-sample / 40% out-of-sample by date, one common split per dataset",
                      "cost": "5 bps round-trip slippage, $0 commission",
                      "daily_window": "last 5 years of Yahoo daily bars (indicators warmed up on earlier history)",
                      "execution": "signals on completed bars only; next-bar execution unless labeled; SL assumed hit before TP when both touched in one bar; trades still open at data end excluded",
                      "t_stat_clustered_by_entry_date": "returns averaged per entry date before t-test (same-day trades across tickers are correlated)",
                      "baseline_reference": "current momentum scanner OOS PF 1.03 on 15m, 0.95 on 60m"},
           "ranking_by_oos_profit_factor": ranking, "strategies": R}
    json.dump(out, open(os.path.join(HERE, "strategy_research_results.json"), "w"), indent=1, default=str)
    print("load %.2fs src=%s errors=%s" % (t_load, src, errs))
    for r in ranking:
        print("%-36s PF=%-6s win=%-6s avg=%-8s n=%-6s t=%-6s tc=%-6s yrs=%-5s %s elig2y=%s best=%s" % (
            r["strategy"], r["oos_profit_factor"], r["oos_win_rate_pct"], r["oos_avg_net_return_pct"], r["oos_trades"],
            r["oos_t_stat"], r["oos_t_clustered"], r["years_of_history"], r["range"], r["eligible_2y"], ",".join(r["best_tickers"])))
    print("elapsed %.2fs" % (time.time() - T0))

if __name__ == "__main__":
    run()
