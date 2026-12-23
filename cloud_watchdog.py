#!/usr/bin/env python3
"""Cloud watchdog: check every active GitHub Actions scanner workflow in this repo.

Stdlib only. Uses the built-in GITHUB_TOKEN (actions: write, contents: read).
Exits 0 when every active workflow is healthy. When any workflow's latest
completed run failed/timed out or it has stalled past its staleness threshold,
the watchdog first AUTO-RESTARTS every scanner workflow (workflow_dispatch on
main for all active workflows except itself), polls the new runs, and exits 0
(recovery logged, nobody alerted) only if every restarted run concludes
"success". If a dispatch fails, a restarted run ends non-success, or a run does
not finish healthy within the timeout, it exits 1; that fails this workflow and
triggers the "Cloud scanner failure alert" routine.
"""
import base64
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

REPO = os.environ.get("GITHUB_REPOSITORY", "AryaArti/arya-cloud-scanners")
API = os.environ.get("GITHUB_API_URL", "https://api.github.com")
TOKEN = os.environ.get("GITHUB_TOKEN", "")
CT = ZoneInfo("America/Chicago")
SELF_NAME = "Cloud watchdog"
RESTART_REF = os.environ.get("RESTART_REF", "main")
RESTART_TIMEOUT_S = int(os.environ.get("RESTART_TIMEOUT_S", "240"))
RESTART_POLL_S = int(os.environ.get("RESTART_POLL_S", "10"))
FORCE_RESTART = os.environ.get("FORCE_RESTART", "").strip().lower() in {"1", "true", "yes"}

# Staleness thresholds in minutes. GitHub scheduled runs are best-effort and
# routinely land 30-90 min apart even for "*/5" crons, so generous limits avoid
# false alarms while still catching real outages.
THRESHOLD_SLOW = 120   # ~30-minute (and jittery) scanners
THRESHOLD_FAST = 60    # dedicated 5-minute workflows such as Take-profit watcher
# Forecast guard's cron says */5 but GitHub actually runs it ~hourly, so it is
# treated as a slow scanner.
SLOW_NAMES = {"weather scout", "forecast guard"}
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


def api_post(path, payload):
    """POST JSON; returns HTTP status (204 for a successful dispatch)."""
    req = urllib.request.Request(API + path, data=json.dumps(payload).encode("utf-8"), method="POST")
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    req.add_header("User-Agent", "arya-cloud-watchdog")
    req.add_header("Content-Type", "application/json")
    if TOKEN:
        req.add_header("Authorization", "Bearer " + TOKEN)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status


def parse_ts(value):
    return datetime.fromisoformat(value)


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


def is_scheduled(wf):
    """False only for workflows with no cron and no workflow_dispatch (e.g. the push-only Python gate).

    Those run only when code is pushed and cannot be workflow_dispatched, so
    treating them as stalled scanners makes every watchdog pass fail.
    If the workflow file cannot be read, keep monitoring it.
    """
    try:
        data = api_get(f"/repos/{REPO}/contents/{wf['path']}")
        text = base64.b64decode(data.get("content", "")).decode("utf-8", "replace")
    except (urllib.error.URLError, ValueError, KeyError):
        return True
    # A workflow stays watched if it has a cron OR can be workflow_dispatch'ed: the
    # Cloudflare timer now starts the scanners via dispatch, so GitHub crons are gone.
    has_cron = re.search(r"cron:\s*['\"]", text) is not None
    has_dispatch = re.search(r"^\s*workflow_dispatch\s*:", text, re.MULTILINE) is not None
    return has_cron or has_dispatch


def check_workflow(wf, now):
    name = wf["name"]
    threshold, why = threshold_for(name, wf["path"])
    runs = api_get(
        f"/repos/{REPO}/actions/workflows/{wf['id']}/runs?per_page=3&exclude_pull_requests=true"
    ).get("workflow_runs", [])
    result = {"name": name, "path": wf["path"], "threshold": threshold, "why": why, "problems": []}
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


def restart_all(workflows):
    """Dispatch every scanner workflow on main, then poll until each new run finishes.

    Returns (ok, failures). ok is True only if every dispatch succeeded and every
    restarted run completed with conclusion == "success" before the timeout.
    """
    targets = [wf for wf in workflows
               if wf.get("name", "").strip().lower() != SELF_NAME.lower() and wf.get("state") == "active"
               and is_scheduled(wf)]
    failures = []
    pending = {}   # workflow id -> {"name", "path", "run"}
    t0 = datetime.now(UTC)
    print(f"AUTO-RESTART: dispatching {len(targets)} scanner workflow(s) on {RESTART_REF}: "
          + ", ".join(os.path.basename(wf["path"]) for wf in targets))
    for wf in targets:
        fname = os.path.basename(wf["path"])
        try:
            status = api_post(f"/repos/{REPO}/actions/workflows/{fname}/dispatches", {"ref": RESTART_REF})
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:200]
            failures.append(f"{wf['name']}: dispatch failed HTTP {exc.code} {detail}")
            print(f"  - {wf['name']} ({fname}): dispatch FAILED HTTP {exc.code} {detail}")
            continue
        except (urllib.error.URLError, OSError) as exc:
            failures.append(f"{wf['name']}: dispatch failed {exc}")
            print(f"  - {wf['name']} ({fname}): dispatch FAILED {exc}")
            continue
        if status != 204:
            failures.append(f"{wf['name']}: dispatch returned HTTP {status}")
            print(f"  - {wf['name']} ({fname}): dispatch returned HTTP {status}")
            continue
        print(f"  - {wf['name']} ({fname}): dispatched (HTTP {status})")
        pending[wf["id"]] = {"name": wf["name"], "path": fname, "run": None}

    deadline = time.monotonic() + RESTART_TIMEOUT_S
    done = {}
    while pending and time.monotonic() < deadline:
        time.sleep(RESTART_POLL_S)
        for wid in list(pending):
            info = pending[wid]
            try:
                runs = api_get(
                    f"/repos/{REPO}/actions/workflows/{wid}/runs?event=workflow_dispatch&per_page=10"
                ).get("workflow_runs", [])
            except (urllib.error.URLError, ValueError) as exc:
                print(f"  poll error for {info['name']}: {exc}")
                continue
            fresh = [r for r in runs if parse_ts(r["created_at"]) >= t0 - timedelta(seconds=5)]
            if not fresh:
                continue
            run = min(fresh, key=lambda r: r["created_at"])
            info["run"] = run
            if run.get("status") == "completed":
                done[wid] = pending.pop(wid)
    lines = []
    for info in list(done.values()) + list(pending.values()):
        run = info["run"]
        if run is None:
            msg = f"{info['name']}: restarted run never appeared within {RESTART_TIMEOUT_S}s"
            failures.append(msg)
            lines.append(f"  - {msg}")
        elif run.get("status") != "completed":
            msg = (f"{info['name']}: restarted run {run['id']} still {run.get('status')} after "
                   f"{RESTART_TIMEOUT_S}s ({run.get('html_url')})")
            failures.append(msg)
            lines.append(f"  - {msg}")
        elif run.get("conclusion") != "success":
            msg = (f"{info['name']}: restarted run {run['id']} concluded {run.get('conclusion')} "
                   f"({run.get('html_url')})")
            failures.append(msg)
            lines.append(f"  - {msg}")
        else:
            lines.append(f"  - {info['name']}: restarted run {run['id']} concluded success")
    print("AUTO-RESTART results:")
    for line in lines:
        print(line)
    return (not failures), failures


def main():
    now = datetime.now(UTC)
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
        if not is_scheduled(wf):
            print(f"- {wf.get('name')}: skipped (no schedule; push-only workflow)")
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

    if alerts or FORCE_RESTART:
        print()
        if alerts:
            print("Detected unhealthy workflow(s): " + "; ".join(alerts))
        else:
            print("FORCE_RESTART set: exercising the auto-restart path on healthy workflows.")
        ok, failures = restart_all(workflows)
        if ok:
            print()
            print("CLOUD WATCHDOG RECOVERED: all scanner workflows restarted and completed "
                  "successfully. No alert needed.")
            return 0
        print()
        print("CLOUD WATCHDOG ALERT: auto-restart did not fully recover. "
              + "; ".join(failures + alerts))
        return 1
    print()
    print(f"All {len(results)} active cloud scanner workflow(s) healthy.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
