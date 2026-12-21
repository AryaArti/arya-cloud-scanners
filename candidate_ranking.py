"""Agreement-based candidate ranking.

Ranking only changes the order of candidates. It never rejects a candidate
and never changes an entry rule, price, or size.
Requested by Roo on 2026-12-20 at 11:21 AM CT.

Perp scorecard adjustment (2026-12-20, 8:10 PM CT): closed-trade scorecard history
nudges perp candidate order inside the same live agreement score. Ranking only;
it never rejects, drops, or hard-blocks a qualifying candidate.
"""

import json
import os


def _num(v):
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def weather_agreement(consensus, conviction=None):
    checked = (consensus or {}).get("sources_checked") or {}
    total = len(checked)
    agree = sum(1 for v in checked.values() if isinstance(v, dict) and v.get("agrees"))
    frac = agree / total if total else 0.0
    return {
        "agreeing_sources": agree,
        "sources_checked": total,
        "agreement_fraction": round(frac, 3),
        "conviction": conviction or (consensus or {}).get("conviction"),
    }


def weather_rank_key(agreement, net_edge):
    conv = 1 if (agreement or {}).get("conviction") == "high" else 0
    # Fraction first, because rain markets have 3 forecast sources and
    # temperature markets have 4. Raw source count would unfairly favor temperature.
    return (
        -(agreement or {}).get("agreement_fraction", 0.0),
        -conv,
        -(_num(net_edge) or 0.0),
        -(agreement or {}).get("agreeing_sources", 0),
    )


def sports_agreement(row):
    srcs = row.get("external_sources") or {}
    basis = row.get("fair_basis") or ""
    market_sources = [k for k in srcs if k in ("espn_draftkings_devig", "polymarket_mid")]
    predictor = 1 if "espn_matchup_predictor" in srcs else 0
    disagree = _num(row.get("source_disagreement"))
    return {
        "market_sources": len(market_sources),
        "external_sources": len(srcs),
        "predictor_confirms": bool(predictor),
        "source_disagreement": disagree,
        "market_consensus": bool(basis) and basis != "espn_matchup_predictor_only",
    }


def sports_rank_key(row, edge_field="net_edge_maker"):
    a = sports_agreement(row)
    disagree = a["source_disagreement"]
    return (
        -int(a["market_consensus"]),
        -a["market_sources"],
        -int(a["predictor_confirms"]),
        disagree if disagree is not None else 9.0,
        -(_num(row.get(edge_field)) or 0.0),
    )


def _sign(v, deadband=0.0):
    v = _num(v)
    if v is None or abs(v) <= deadband:
        return 0
    return 1 if v > 0 else -1


def perps_agreement(row, side):
    """Count how many perp signals point the same way as side ('long' or 'short')."""
    want = 1 if side == "long" else -1
    rd = row.get("regime_detail") or {}
    regime = row.get("regime") or ""
    if regime == "UPTREND_BREAKOUT":
        trend = 1
    elif regime == "DOWNTREND_BREAKDOWN":
        trend = -1
    else:
        trend = _sign(rd.get("ret_4h_pct"), 0.1)
    fr = _num(row.get("funding_rate"))
    # Positive funding is paid by longs, which favors a short that collects it.
    funding = 0 if fr is None or abs(fr) < 0.00005 else (-1 if fr > 0 else 1)
    signals = {
        "book_order_flow": _sign(row.get("ofi_book"), 0.05),
        "taker_order_flow": _sign(row.get("ofi_taker"), 0.01),
        "trend": trend,
        "funding": funding,
    }
    agreeing = [k for k, v in signals.items() if v == want]
    opposing = [k for k, v in signals.items() if v == -want]
    return {
        "side": side,
        "agreeing": len(agreeing),
        "opposing": len(opposing),
        "neutral": 4 - len(agreeing) - len(opposing),
        "agreement_score": len(agreeing) - len(opposing),
        "agreeing_signals": agreeing,
        "opposing_signals": opposing,
        "signals": signals,
    }


def perps_rank_market(row):
    longs = perps_agreement(row, "long")
    shorts = perps_agreement(row, "short")
    best = longs if (longs["agreement_score"], longs["agreeing"]) >= (shorts["agreement_score"], shorts["agreeing"]) else shorts
    return best


def perps_rank_key(agreement, volume=0, scorecard_adj=0.0):
    # scorecard_adj sits after the live agreement score: it reorders only within the
    # same agreement score, then the existing agreeing-count / volume tie-breaks follow.
    return (
        -(agreement or {}).get("agreement_score", 0),
        -(_num(scorecard_adj) or 0.0),
        -(agreement or {}).get("agreeing", 0),
        -(_num(volume) or 0.0),
    )


def number_ranks(items):
    for i, item in enumerate(items, 1):
        item["rank"] = i
    return items


# ---------------------------------------------------------------------------
# Perp scorecard ranking adjustment (evaluation data influences order only).
# ---------------------------------------------------------------------------
PERPS_SCORECARD_SUMMARY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "perps_scorecard_summary.json")
SCORECARD_SHRINK_K = 3.0          # shrinkage n / (n + k)
SCORECARD_MAX_ADJ = 0.45         # hard bound on |adjustment|; < 1 agreement-score step
SCORECARD_CLASS_WEIGHT = 0.5     # asset-class fallback counts half vs own-ticker history
SCORECARD_NEUTRAL_RATING = 5.5    # midpoint of the 1-10 scale


def _clamp(x, lo, hi):
    return max(lo, min(hi, x))


def _scorecard_group_raw(g):
    """Raw quality in [-1, 1] for one scorecard aggregate (by_ticker / by_asset_class entry).

    Returns (raw, n_closed, detail) or None if the group has no closed trades.
    Components (closed trades only; open provisional ratings are ignored):
      rating : (avg_rating_closed - 5.5) / 4.5            weight 0.35
      speed  : fast TP (<=24h avg hold) +, slow (>24h) -  weight 0.45
      maker  : 2*maker_fraction - 1 (clean maker fills +) weight 0.10
      stops  : -stop_losses_hit / closed                  weight 0.10 (extra; rating already caps stops <= 2)
    """
    if not isinstance(g, dict):
        return None
    n = _num(g.get("closed")) or 0
    rating = _num(g.get("avg_rating_closed"))
    if n <= 0 or rating is None:
        return None
    rating_term = _clamp((rating - SCORECARD_NEUTRAL_RATING) / 4.5, -1.0, 1.0)
    hours = _num(g.get("avg_hours_held_closed"))
    tp_rate = _clamp((_num(g.get("take_profits_hit")) or 0) / n, 0.0, 1.0)
    if hours is None:
        speed_term = 0.0
    elif hours <= 24:
        speed_term = tp_rate
    else:
        speed_term = -_clamp((hours - 24.0) / 48.0, 0.0, 1.0)
    trades = _num(g.get("trades")) or n
    maker_frac = _clamp((_num(g.get("maker_entries")) or 0) / trades, 0.0, 1.0) if trades > 0 else 0.5
    maker_term = 2.0 * maker_frac - 1.0
    stop_rate = _clamp((_num(g.get("stop_losses_hit")) or 0) / n, 0.0, 1.0)
    stop_term = -stop_rate
    raw = 0.35 * rating_term + 0.45 * speed_term + 0.10 * maker_term + 0.10 * stop_term
    detail = {
        "avg_rating_closed": rating,
        "avg_hours_held_closed": hours,
        "take_profit_rate": round(tp_rate, 3),
        "maker_fraction": round(maker_frac, 3),
        "stop_loss_rate": round(stop_rate, 3),
        "raw": round(raw, 4),
    }
    return _clamp(raw, -1.0, 1.0), n, detail


def load_perps_scorecard(path=None):
    """Read perps_scorecard_summary.json once per scan. Never raises; {} on any problem."""
    try:
        with open(path or PERPS_SCORECARD_SUMMARY) as f:
            d = json.load(f)
        if not isinstance(d, dict):
            return {}
        if not isinstance(d.get("by_ticker"), dict) and not isinstance(d.get("by_asset_class"), dict):
            return {}
        return d
    except Exception:
        return {}


def perps_scorecard_adjustment(scorecard, ticker, asset_class=None):
    """Bounded ranking nudge from closed scorecard history. Always returns a dict; 0.0 = neutral.

    adj = clamp(raw * n/(n+k) * weight, -0.45, +0.45)
    Own-ticker closed history first; otherwise asset-class closed history at half weight.
    """
    out = {"scorecard_rating": None, "scorecard_n": 0, "scorecard_adj": 0.0,
           "scorecard_source": "neutral", "scorecard_summary": "no closed scorecard history"}
    try:
        if not isinstance(scorecard, dict) or not scorecard:
            out["scorecard_summary"] = "scorecard unavailable; neutral"
            return out
        g = (scorecard.get("by_ticker") or {}).get(ticker) if isinstance(scorecard.get("by_ticker"), dict) else None
        res = _scorecard_group_raw(g)
        source, weight = "ticker", 1.0
        if res is None and asset_class:
            g = (scorecard.get("by_asset_class") or {}).get(asset_class) if isinstance(scorecard.get("by_asset_class"), dict) else None
            res = _scorecard_group_raw(g)
            source, weight = "asset_class", SCORECARD_CLASS_WEIGHT
        if res is None:
            return out
        raw, n, detail = res
        shrink = n / (n + SCORECARD_SHRINK_K)
        adj = _clamp(raw * shrink * weight, -SCORECARD_MAX_ADJ, SCORECARD_MAX_ADJ)
        out.update({
            "scorecard_rating": detail["avg_rating_closed"],
            "scorecard_n": int(n),
            "scorecard_adj": round(adj, 4),
            "scorecard_source": source,
            "scorecard_detail": dict(detail, shrink=round(shrink, 4), weight=weight),
            "scorecard_summary": (f"{source} {ticker if source == 'ticker' else asset_class}: "
                                  f"closed n={int(n)}, avg rating {detail['avg_rating_closed']}, "
                                  f"avg hold {detail['avg_hours_held_closed']}h, TP rate {detail['take_profit_rate']}, "
                                  f"maker {detail['maker_fraction']}, stop rate {detail['stop_loss_rate']}; "
                                  f"adj {round(adj, 4):+}")
        })
    except Exception:
        return {"scorecard_rating": None, "scorecard_n": 0, "scorecard_adj": 0.0,
                "scorecard_source": "neutral", "scorecard_summary": "scorecard unreadable; neutral"}
    return out
