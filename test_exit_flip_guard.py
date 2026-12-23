"""Offline check (no network, no orders): exit guard in live_watcher cannot flip a position.
Run: python3 test_exit_flip_guard.py"""
import os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import live_watcher as lw

posted = []
NOW = time.time()


class Resp:
    def __init__(self, code, body):
        self.status_code, self._b, self.text = code, body, str(body)

    def json(self):
        return self._b


class World:
    """Fake exchange view: positions as the API reports them (may be stale), fills, resting orders."""
    def __init__(self, pos_fp, exposure, fills, resting):
        self.pos_fp, self.exposure, self.fills, self.resting = pos_fp, exposure, fills, resting


W = None


def fake_get(path, params=None):
    t = (params or {}).get("ticker", "T")
    if path == "/portfolio/positions":
        mp = [] if W.pos_fp == 0 else [{"ticker": t, "position_fp": str(W.pos_fp), "market_exposure_dollars": str(W.exposure)}]
        return Resp(200, {"market_positions": mp})
    if path == "/portfolio/fills":
        return Resp(200, {"fills": W.fills, "cursor": ""})
    if path == "/portfolio/orders":
        return Resp(200, {"orders": W.resting})
    return Resp(404, {})


class FakeRequests:
    @staticmethod
    def post(url, headers=None, json=None, timeout=None):
        posted.append(json)
        return Resp(201, {"order": {"status": "resting"}})


lw.get = fake_get
lw.requests = FakeRequests
lw.headers = lambda m, e: {}
lw.log = lambda m: None
lw.record_event = lambda e: None


def fill(book_side, age_s, q=1):
    return {"book_side": book_side, "count_fp": f"{q}.00", "ts": NOW - age_s}


def resting_yes_exit(q=1):
    return {"ticker": "T", "action": "sell", "side": "yes", "book_side": "ask", "remaining_count_fp": f"{q}.00"}


def park(rule, held_side, qty, fp):
    posted.clear()
    ms = {}
    lw._park_cooldown_until.clear()
    lw.maybe_park_tp("T", rule, fp, held_side, qty, ms)
    return ms


YES_RULE = {"side": "yes", "entry": 0.24, "tp": 0.27, "auto_park_tp": True}
fails = []


def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond:
        fails.append(name)


# 1) Incident: YES bought, TP exit filled 2s ago, positions API still says YES 1 -> no second exit
W = World(1.0, 0.24, [fill("bid", 1260), fill("ask", 2)], [])
ms = park(YES_RULE, "yes", 1, 1.0)
check("stale YES position right after exit fill -> NO second exit posted", posted == [])
check("  parked status says skipped", str(ms.get("tp_park", "")).startswith("skipped_"))

# 2) Position actually flat on re-read -> no exit
W = World(0.0, 0, [fill("bid", 1260), fill("ask", 400)], [])
park(YES_RULE, "yes", 1, 1.0)
check("flat on live re-read -> no exit", posted == [])

# 3) Held side changed (stale view says YES, live is NO) -> no YES-side exit
W = World(-1.0, 0.73, [fill("bid", 1260), fill("ask", 400), fill("ask", 300)], [])
park(YES_RULE, "yes", 1, 1.0)
check("held side changed to NO -> no exit with old side", posted == [])

# 4) Genuine uncovered YES position -> exit still posted (GTC post_only, no reduce_only)
W = World(1.0, 0.24, [fill("bid", 600)], [])
park(YES_RULE, "yes", 1, 1.0)
check("genuine uncovered YES gets exactly one exit", len(posted) == 1 and posted[0]["side"] == "ask"
      and posted[0]["price"] == "0.2700" and posted[0]["post_only"] and "reduce_only" not in posted[0])

# 5) Already covered by a live resting exit -> nothing more posted
W = World(1.0, 0.24, [fill("bid", 600)], [resting_yes_exit(1)])
park(YES_RULE, "yes", 1, 1.0)
check("covered position -> no extra exit", posted == [])

# 6) Rule says YES but live position is NO: use live NO entry (+3c), not the old YES tp 27c
W = World(-1.0, 0.73, [fill("bid", 1260), fill("ask", 700), fill("ask", 600)], [])
ms = park(YES_RULE, "no", 1, -1.0)
check("side mismatch derives TP from held NO entry (0.76 NO == 0.24 yes bid)",
      len(posted) == 1 and posted[0]["side"] == "bid" and posted[0]["price"] == "0.2400")

# 7) Old closing fill (>120s) with positions that disagree is not treated as lag
W = World(1.0, 0.24, [fill("bid", 1260), fill("ask", 900), fill("bid", 800)], [])
park(YES_RULE, "yes", 1, 1.0)
check("old fills only: still exits genuine uncovered position", len(posted) == 1)

# 8) Immediate exits carry reduce_only and are clamped to the live quantity
W = World(1.0, 0.24, [fill("bid", 600)], [])
posted.clear()
code, _ = lw.place_close_order("T", "yes", 3, 0.25, post_only=False)
check("IOC exit sets reduce_only and clamps count to live qty",
      code == 201 and posted[0]["reduce_only"] is True and posted[0]["count"] == "1"
      and posted[0]["time_in_force"] == "immediate_or_cancel")

# 9) Position read failure -> fail safe, nothing posted
orig = lw.get
lw.get = lambda p, params=None: Resp(500, {})
posted.clear()
code, txt = lw.place_close_order("T", "yes", 1, 0.27, post_only=True)
lw.get = orig
check("positions read failure -> nothing posted", posted == [] and code == 0)

print("ALL PASS" if not fails else f"FAILED: {fails}")
sys.exit(1 if fails else 0)
