#!/usr/bin/env python3
"""rejection_log.py - tiny shared, append-only journal of rejected setups.

Writes one JSON line per logged rejection to .state/rejected_setups.jsonl
(repo-relative), with per-(source, ticker, reason) cooldown deduplication
(default 30 min) so daemons never spam the file. Cooldown state lives in
.state/.rejected_setups_cooldown.json.

Strictly local: no network, no credentials, never raises into the caller.
"""
import fcntl
import json
import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

BASE = os.path.dirname(os.path.abspath(__file__))
CT = ZoneInfo("America/Chicago")


def _state_dir():
    env = (os.environ.get("KALSHI_SCAN_DIR") or "").strip()
    if env:
        return os.path.join(os.path.abspath(env), ".state")
    for name in ("scout_scanner", "__main__"):
        mod = sys.modules.get(name)
        state_dir = getattr(mod, "STATE_DIR", None) if mod is not None else None
        if state_dir:
            return state_dir
    return os.path.join(BASE, ".state")


def _paths():
    state_dir = _state_dir()
    return (
        state_dir,
        os.path.join(state_dir, "rejected_setups.jsonl"),
        os.path.join(state_dir, ".rejected_setups_cooldown.json"),
        os.path.join(state_dir, ".rejected_setups.lock"),
    )


def _clean(v):
    if isinstance(v, float):
        return round(v, 6)
    if isinstance(v, dict):
        return {str(k): _clean(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_clean(x) for x in v]
    if v is None or isinstance(v, (str, int, bool)):
        return v
    try:
        return float(v)
    except Exception:
        return str(v)


def log_rejection(source, ticker, side, price, reason, metrics=None, cooldown_sec=1800):
    """Append a rejection record unless the same (source, ticker, reason) was logged
    within cooldown_sec. Returns True if written, False if suppressed/failed."""
    try:
        state_dir, journal, cooldown_state, lock_file = _paths()
        os.makedirs(state_dir, exist_ok=True)
        now = time.time()
        key = f"{source}|{ticker}|{reason}"
        with open(lock_file, "a+") as lk:
            fcntl.flock(lk, fcntl.LOCK_EX)
            try:
                try:
                    with open(cooldown_state) as fh:
                        state = json.load(fh)
                except Exception:
                    state = {}
                last = state.get(key, 0)
                if now - last < cooldown_sec:
                    return False
                rec = {
                    "ts": datetime.now(CT).isoformat(timespec="seconds"),
                    "source": str(source),
                    "ticker": str(ticker),
                    "side": (str(side).upper() if side else None),
                    "price": _clean(price) if price is not None else None,
                    "reason": str(reason),
                    "metrics": _clean(metrics or {}),
                }
                with open(journal, "a") as fh:
                    fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
                state[key] = now
                # prune stale cooldown keys (older than 7 days)
                state = {k: v for k, v in state.items() if now - v < 7 * 86400}
                tmp = cooldown_state + f".{os.getpid()}.tmp"
                with open(tmp, "w") as fh:
                    json.dump(state, fh)
                os.replace(tmp, cooldown_state)
                return True
            finally:
                fcntl.flock(lk, fcntl.LOCK_UN)
    except Exception:
        return False
