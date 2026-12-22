#!/usr/bin/env python3
"""Cloud watchdog: check every active GitHub Actions scanner workflow in this repo.

Stdlib only. Uses the built-in GITHUB_TOKEN (actions: read, contents: read).
Exits 0 when every active workflow is healthy; exits 1 with an alert summary
when any workflow's latest completed run failed/timed out or it has stalled
past its staleness threshold. A failed watchdog run triggers the existing
"Cloud scanner failure alert" routine.
"""
import base64
import json
import os
import re
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

REPO = os.environ.get("GITHUB_REPOSITORY", "AryaArti/arya-cloud-scanners")
API = os.environ.get("GITHUB_API_URL", "https://api.github.com")
TOKEN = os.environ.get("GITHUB_TOKEN", "")
CT = ZoneInfo("America/Chicago")
SELF_NAME = "Cloud watchdog"

# Staleness thresholds in minutes. GitHub scheduled runs are best-effort and
# routinely land 30-90 min apart even for "*/5" crons, so generous limits avoid
# false alarms while still catching real outages.
THRESHOLD_SLOW = 120   # ~30-minute (and jittery) scanners
THRESHOLD_FAST = 45    # dedicated 5-minute workflows such as Take-profit watcher
# Forecast guard's cron says */5 but GitHub actually runs it ~hourly, so it is
# treated as a slow scanner.
SLOW_NAMES = {"weather scout", "forecast guard", "sports scan"}
FAST_NAMES = {"take-profit watcher", "take profit watcher", "tp watcher"}
BAD_CONCLUSIONS = {"failure", "timed_out", "startup_failure"}
# Market-hours-only workflows (Coinbase RSI2 scan: cron */15 13-21 UTC Mon-Fri, the
# script itself gates to Mon-Fri 08:30-15:15 CT). Overnight, weekends and holidays
# they legitimately do not run, so staleness is only judged while the scan window
# has been open for at least MARKET_STALE_MIN minutes; failures are always checked.
MARKET_HOURS_NAMES = {"coinbase rsi2 scan"}
MARKET_STALE_MIN = 30
MARKET_OPEN_MIN = 8 * 60 + 30
MARKET_CHECK_START_MIN = 8 * 60 + 45
NYSE_HOLIDAYS = {"2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19",
                 "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
                 "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
                 "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24"}


def api_get(path):
    req = urllib.request.Request(API + path)
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    req.add_header("User-Agent", "arya-cloud-watchdog")
    if TOKEN:
        req.add_header("Authorization", "Bearer " + TOKEN)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def parse_ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def fmt_ct(dt):
    return dt.astimezone(CT).strftime("%Y-%m-%d %H:%M CT")


def fmt_age(minutes):
    if minutes < 60:
        return f"{minutes:.0f}m"
    return f"{int(minutes // 60)}h{int(minutes % 60):02d}m"


def cron_interval_minutes(text):
    """Smallest interval between runs implied by cron lines in a workflow file."""
    best = None
    for m in re.finditer(r"cron:\s*['\"]([^'\"]+)['\"]", text):
        fields = m.group(1).split()
        if len(fields) != 5:
            continue
        minute, hour = fields[0], fields[1]
        interval = None
        if minute == "*":
            interval = 1
        elif minute.startswith("*/"):
            interval = int(minute[2:]) if minute[2:].isdigit() else None
        elif "," in minute:
            interval = max(1, 60 // len(minute.split(",")))
        elif hour == "*":
            interval = 60
        elif hour.startswith("*/") and hour[2:].isdigit():
            interval = int(hour[2:]) * 60
        else:
            interval = 24 * 60
        if interval is not None and (best is None or interval < best):
            best = interval
    return best


def threshold_for(name, path):
    key = name.strip().lower()
    if key in SLOW_NAMES:
        return THRESHOLD_SLOW, "known scanner"
    if key in FAST_NAMES:
        return THRESHOLD_FAST, "5-min workflow"
    interval = None
    try:
        data = api_get(f"/repos/{REPO}/contents/{path}")
        text = base64.b64decode(data.get("content", "")).decode("utf-8", "replace")
        interval = cron_interval_minutes(text)
    except (urllib.error.URLError, ValueError, KeyError):
        interval = None
    if interval is not None and interval <= 10:
        return THRESHOLD_FAST, f"cron every ~{interval}m"
    if interval is None:
        return THRESHOLD_SLOW, "cron unknown, default"
    return THRESHOLD_SLOW, f"cron every ~{interval}m"


def check_workflow(wf, now):
    name = wf["name"]
    threshold, why = threshold_for(name, wf["path"])
    runs = api_get(
        f"/repos/{REPO}/actions/workflows/{wf['id']}/runs?per_page=3&exclude_pull_requests=true"
    ).get("workflow_runs", [])
    result = {"name": name, "threshold": threshold, "why": why, "problems": []}
    if not runs:
        result.update(last="never", age=None, status="none", conclusion="none")
        result["problems"].append("no runs found")
        return result

    newest = runs[0]
    newest_created = parse_ts(newest["created_at"])
    age = (now - newest_created).total_seconds() / 60.0
    result.update(
        last=fmt_ct(newest_created),
        age=age,
        status=newest.get("status"),
        conclusion=newest.get("conclusion") or "-",
        event=newest.get("event"),
        url=newest.get("html_url"),
    )

    completed = [r for r in runs if r.get("status") == "completed"]
    if completed:
        latest = completed[0]
        concl = latest.get("conclusion")
        if concl in BAD_CONCLUSIONS:
            result["problems"].append(
                f"latest completed run concluded {concl} ({fmt_ct(parse_ts(latest['created_at']))})"
            )
        elif concl == "cancelled":
            newer_success = any(
                r.get("conclusion") == "success" and parse_ts(r["created_at"]) > parse_ts(latest["created_at"])
                for r in runs
            )
            newer_active = any(
                r.get("status") != "completed" and parse_ts(r["created_at"]) > parse_ts(latest["created_at"])
                for r in runs
            )
            idx = completed.index(latest)
            prev_ok = idx + 1 < len(completed) and completed[idx + 1].get("conclusion") == "success"
            if not (newer_success or newer_active or prev_ok):
                result["problems"].append("latest completed run was cancelled and no recent run succeeded")
            else:
                result["note"] = "latest completed run cancelled; ignored (another recent run succeeded or is running)"

    if name.strip().lower() in MARKET_HOURS_NAMES:
        now_ct = now.astimezone(CT)
        mins = now_ct.hour * 60 + now_ct.minute
        window_open_long = (now_ct.weekday() < 5 and now_ct.strftime("%Y-%m-%d") not in NYSE_HOLIDAYS
                            and mins >= MARKET_CHECK_START_MIN and mins <= 15 * 60 + 45)
        result["threshold"] = MARKET_STALE_MIN
        if not window_open_long:
            result["note"] = (result.get("note", "") + " market-hours-only workflow; staleness not checked outside "
                              "the scan window").strip()
        elif age > MARKET_STALE_MIN:
            result["problems"].append(
                f"stalled: last run {fmt_age(age)} ago (limit {MARKET_STALE_MIN}m during market hours)"
            )
        return result

    if age > threshold:
        result["problems"].append(
            f"stalled: last run {fmt_age(age)} ago (limit {threshold}m)"
        )
    return result


def main():
    now = datetime.now(timezone.utc)
    print(f"Last scan: {now.astimezone(CT).strftime('%Y-%m-%d %H:%M')} CT")
    try:
        workflows = api_get(f"/repos/{REPO}/actions/workflows?per_page=100").get("workflows", [])
    except (urllib.error.URLError, ValueError) as exc:
        print(f"ALERT: could not list workflows for {REPO}: {exc}")
        return 1

    results = []
    for wf in workflows:
        if wf.get("name", "").strip().lower() == SELF_NAME.lower():
            continue
        if wf.get("state") != "active":
            print(f"- {wf.get('name')}: skipped (state={wf.get('state')})")
            continue
        try:
            results.append(check_workflow(wf, now))
        except (urllib.error.URLError, ValueError, KeyError) as exc:
            results.append({"name": wf.get("name"), "problems": [f"API error: {exc}"],
                            "last": "?", "age": None, "status": "?", "conclusion": "?",
                            "threshold": 0, "why": ""})

    if not results:
        print("ALERT: no active scanner workflows found")
        return 1

    alerts = []
    for r in results:
        age = fmt_age(r["age"]) if r.get("age") is not None else "n/a"
        verdict = "HEALTHY" if not r["problems"] else "ALERT"
        print(
            f"- {r['name']}: last run {r['last']}, age {age}, status {r['status']}, "
            f"conclusion {r['conclusion']}, stale limit {r['threshold']}m -> {verdict}"
        )
        if r.get("note"):
            print(f"    note: {r['note']}")
        for p in r["problems"]:
            print(f"    problem: {p}")
            alerts.append(f"{r['name']}: {p}")

    if alerts:
        print("")
        print("CLOUD WATCHDOG ALERT: " + "; ".join(alerts))
        return 1
    print("")
    print(f"All {len(results)} active cloud scanner workflow(s) healthy.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
