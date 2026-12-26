#!/usr/bin/env python3
"""Offline synthetic tests for the advisory news & catalyst gate (no network)."""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import news_catalyst_gate as ncg  # noqa: E402

TODAY = date(2026, 12, 28)  # Monday


def next_trading_days(start, n):
    d, k = start, 0
    while k < n:
        d += timedelta(days=1)
        if ncg._is_trading_day(d):
            k += 1
    return d


def main():
    assert ncg.BLOCKING_ENABLED is False, "gate must default to alert-only"
    fails = []

    def check(name, cond):
        print(("PASS " if cond else "FAIL ") + name)
        if not cond:
            fails.append(name)

    # 1) synthetic bad news + imminent earnings on a pre-trade candidate
    earn = next_trading_days(TODAY, 2)
    bad = ncg.score_verdict(
        "BADX", context="pre_trade", today=TODAY, earnings_date=earn,
        company_name="Bad Example Corp",
        headlines=[{"title": "Bad Example Corp Announces Pricing of $150 Million Public Offering", "summary": ""},
                   {"title": "Bad Example Corp receives FDA complete response letter", "summary": ""}],
        filings=[{"form": "424B5", "filed": "2026-12-24", "items": "", "link": ""}],
    )
    check("synthetic bad-news/imminent-earnings candidate -> HIGH_RISK_ALERT", bad["risk_level"] == "HIGH_RISK_ALERT")
    check("advisory mode: synthetic HIGH_RISK candidate not blocked", bad["blocked"] is False)
    check("reasons captured", len(bad["high_risk_reasons"]) >= 3)

    clean = ncg.score_verdict("GOODX", context="pre_trade", today=TODAY,
                              earnings_date=date(2027, 2, 20), company_name="Good Co",
                              headlines=[{"title": "Good Co wins $50 million defense contract", "summary": ""}])
    check("clean candidate -> CLEAR", clean["risk_level"] == "CLEAR")
    check("positive catalyst tagged", bool(clean["positive_catalysts"]))

    watch = ncg.score_verdict("WATX", context="pre_trade", today=TODAY, company_name="Watch Inc",
                              filings=[{"form": "8-K", "filed": "2026-12-24", "items": "7.01,9.01", "link": ""}])
    check("non-critical 8-K -> WATCH", watch["risk_level"] == "WATCH")

    cands = [{"ticker": "BADX", "rsi2": 4.2}, {"ticker": "GOODX", "rsi2": 6.1}, {"ticker": "WATX", "rsi2": 8.0}]
    verdicts = {"BADX": bad, "GOODX": clean, "WATX": watch}
    gate = ncg.apply_pre_trade_gate(cands, verdicts)
    act = [c["ticker"] for c in gate["actionable"]]
    check("advisory: HIGH_RISK_ALERT candidate STILL in actionable buy list", "BADX" in act and len(act) == 3)
    check("advisory: vetoed_candidates empty", gate["vetoed_candidates"] == [])
    tagged = {c["ticker"]: c["news_gate"]["risk_level"] for c in gate["actionable"]}
    check("candidates tagged with risk levels", tagged == {"BADX": "HIGH_RISK_ALERT", "GOODX": "CLEAR", "WATX": "WATCH"})

    guard = ncg.build_catalyst_guard(candidates=cands, held={"robinhood": ["HELDX"]},
                                     verdicts_pre=verdicts,
                                     verdicts_held={"HELDX": ncg.score_verdict(
                                         "HELDX", context="held", today=TODAY, company_name="Held Co",
                                         headlines=[{"title": "Held Co CFO resigns effective immediately", "summary": ""}])},
                                     today=TODAY)
    guard.pop("_actionable_rows", None)
    check("alert banner present for HIGH_RISK_ALERT", bool(guard["alert_banner"]) and "HIGH_RISK_ALERT" in guard["alert_banner"])
    scopes = {(a["ticker"], a["scope"]) for a in guard["high_risk_alerts"]}
    check("banner covers pre-trade candidate and held position",
          ("BADX", "pre_trade_candidate") in scopes and ("HELDX", "held_position") in scopes)
    check("guard actionable keeps all 3 candidates", guard["pre_trade"]["actionable_tickers"] == ["BADX", "GOODX", "WATX"])

    # webhook payload built by the cloud wrapper carries the banner and keeps the candidate
    import coinbase_rsi2_cloud as cloud  # noqa: E402
    tags = cloud.candidate_tags(guard)
    payload = {"new_qualified": [{"ticker": c["ticker"], "news_gate": tags.get(c["ticker"])} for c in cands],
               "catalyst_guard": cloud.compact_guard(guard)}
    if guard.get("alert_banner"):
        payload["alert_banner"] = guard["alert_banner"]
    check("webhook payload keeps BADX in new_qualified", "BADX" in [x["ticker"] for x in payload["new_qualified"]])
    check("webhook payload tags BADX HIGH_RISK_ALERT", payload["new_qualified"][0]["news_gate"]["risk_level"] == "HIGH_RISK_ALERT")
    check("webhook payload has alert banner", "BADX" in payload.get("alert_banner", ""))

    # 2) blocking switch, only if explicitly enabled later
    gate_b = ncg.apply_pre_trade_gate(cands, verdicts, blocking=True)
    check("blocking=True (opt-in) moves HIGH_RISK candidate to vetoed",
          [c["ticker"] for c in gate_b["actionable"]] == ["GOODX", "WATX"]
          and [v["ticker"] for v in gate_b["vetoed_candidates"]] == ["BADX"])

    # 3) trading-day math across weekend
    check("Sat->Mon = 1 trading day", ncg.trading_days_until(date(2026, 12, 28), date(2026, 12, 26)) == 1)
    check("earnings today = 0", ncg.trading_days_until(TODAY, TODAY) == 0)

    print("RESULT:", "ALL PASS" if not fails else "FAILURES: %s" % fails)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
