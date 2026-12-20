"""Agreement-based candidate ranking.

Ranking only changes the order of candidates. It never rejects a candidate
and never changes an entry rule, price, or size.
Requested by Roo on 2026-12-20 at 11:21 AM CT.
"""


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


def perps_rank_key(agreement, volume=0):
    return (
        -(agreement or {}).get("agreement_score", 0),
        -(agreement or {}).get("agreeing", 0),
        -(_num(volume) or 0.0),
    )


def number_ranks(items):
    for i, item in enumerate(items, 1):
        item["rank"] = i
    return items
