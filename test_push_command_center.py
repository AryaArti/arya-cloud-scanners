"""Offline merge tests for push_command_center.py, plus a read-only live GET.

Run: python3 test_push_command_center.py
"""
import copy
import io
import json
import os
import sys
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timezone
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import push_command_center as pcc  # noqa: E402

LIVE_URL = "https://arya-command-center.apps.grok.bot/api/snapshot"

SAMPLE_SCANNERS = [
    {
        "kind": "cloud",
        "name": "Cloudflare Timer",
        "status": "ok",
        "cadence": "every 5m",
        "last_scan_at": "2026-12-25T17:45:59.000Z",
        "cadence_minutes": 5,
    },
    {
        "kind": "cloud",
        "name": "Weather Scout",
        "status": "ok",
        "cadence": "every 15m",
        "last_scan_at": "2026-12-25T17:45:59.000Z",
        "cadence_minutes": 15,
    },
    {
        "kind": "cloud",
        "name": "Take-Profit Watcher",
        "status": "ok",
        "cadence": "every 5m",
        "last_scan_at": "2026-12-25T17:45:59.000Z",
        "cadence_minutes": 5,
    },
    {
        "kind": "cloud",
        "name": "Forecast Guard",
        "status": "ok",
        "cadence": "every 5m",
        "last_scan_at": "2026-12-25T17:45:59.000Z",
        "cadence_minutes": 5,
    },
    {
        "kind": "cloud",
        "name": "Coinbase RSI2 Scan",
        "notes": "market hours",
        "status": "ok",
        "cadence": "every 15m",
        "last_scan_at": "2026-12-25T17:45:59.000Z",
        "cadence_minutes": 15,
    },
    {
        "kind": "cloud",
        "name": "Cloud Watchdog",
        "status": "ok",
        "cadence": "every 60m",
        "last_scan_at": "2026-12-25T17:44:23.000Z",
        "cadence_minutes": 60,
    },
    {
        "kind": "cloud",
        "name": "ASOS Lock Shadow",
        "notes": "log-only",
        "status": "ok",
        "cadence": "every 5m",
        "last_scan_at": "2026-12-25T17:45:59.000Z",
        "cadence_minutes": 5,
    },
    {
        "kind": "local",
        "name": "status_feed",
        "status": "running",
        "cadence": "every 1m",
        "last_scan_at": "2026-12-25T17:52:05.000Z",
        "cadence_minutes": 1,
    },
    {
        "kind": "local",
        "name": "live_watcher",
        "status": "running",
        "cadence": "every 1m",
        "last_scan_at": "2026-12-25T17:52:10.000Z",
        "cadence_minutes": 1,
    },
]

SAMPLE_EQUITIES = {
    "accounts": [
        {
            "id": "robinhood",
            "cash": 0.02,
            "label": "Robinhood ••2027",
            "buying_power": 0.02,
            "checked_at": "2026-12-25T16:35:00.000Z",
            "positions": [
                {
                    "qty": None,
                    "ticker": "IPAR",
                    "buy_price": None,
                    "total_pnl": None,
                    "current_price": None,
                    "pending_live_push": True,
                },
                {
                    "qty": 2,
                    "ticker": "BBIO",
                    "buy_price": 10.0,
                    "total_pnl": 1.0,
                    "current_price": 10.5,
                    "pending_live_push": False,
                },
            ],
        },
        {
            "id": "coinbase",
            "cash": 0.81,
            "label": "Coinbase",
            "buying_power": 0.81,
            "checked_at": "2026-12-25T16:35:00.000Z",
            "positions": [
                {
                    "qty": None,
                    "ticker": "VGSH",
                    "buy_price": None,
                    "total_pnl": None,
                    "current_price": None,
                    "pending_live_push": True,
                }
            ],
        },
    ],
    "strategy": "Connors RSI(2)",
    "checked_at": "2026-12-25T16:35:00.000Z",
}


def _row(scanners, name, kind=None):
    for row in scanners:
        if row.get("name") == name and (kind is None or row.get("kind") == kind):
            return row
    raise AssertionError(f"missing scanner {name}")


class MergeScannerTests(unittest.TestCase):
    def test_updates_only_reporting_cloud_row(self):
        original = copy.deepcopy(SAMPLE_SCANNERS)
        merged = pcc.merge_scanner_row(
            original, "weather-scout", "error", "2026-12-25T18:00:00.000Z"
        )
        weather = _row(merged, "Weather Scout", "cloud")
        self.assertEqual(weather["status"], "error")
        self.assertEqual(weather["last_scan_at"], "2026-12-25T18:00:00.000Z")
        self.assertEqual(weather["kind"], "cloud")
        self.assertEqual(weather["cadence"], "every 15m")
        self.assertEqual(weather["cadence_minutes"], 15)
        for row in original:
            if row["name"] == "Weather Scout":
                continue
            self.assertEqual(_row(merged, row["name"], row["kind"]), row)
        self.assertEqual(original, SAMPLE_SCANNERS)

    def test_preserves_notes_and_local_rows(self):
        merged = pcc.merge_scanner_row(
            SAMPLE_SCANNERS, "Coinbase RSI2 Scan", "ok", "2026-12-25T18:01:00.000Z"
        )
        coinbase = _row(merged, "Coinbase RSI2 Scan", "cloud")
        self.assertEqual(coinbase["notes"], "market hours")
        self.assertEqual(_row(merged, "status_feed", "local")["status"], "running")
        self.assertEqual(_row(merged, "ASOS Lock Shadow", "cloud")["notes"], "log-only")

    def test_appends_missing_cloud_row_without_dropping_others(self):
        scanners = [SAMPLE_SCANNERS[0], SAMPLE_SCANNERS[-1]]
        merged = pcc.merge_scanner_row(scanners, "forecast-guard", "ok", "2026-12-25T18:02:00.000Z")
        self.assertEqual(len(merged), 3)
        self.assertEqual(merged[0], scanners[0])
        self.assertEqual(merged[1], scanners[1])
        added = merged[2]
        self.assertEqual(added["name"], "Forecast Guard")
        self.assertEqual(added["kind"], "cloud")
        self.assertEqual(added["cadence"], "every 5m")


class MergeEquityTests(unittest.TestCase):
    def test_updates_price_without_wiping_qty_or_pending(self):
        quotes = {"IPAR": 124.57, "BBIO": 12.25, "VGSH": 58.1}
        merged = pcc.merge_equity_quotes(
            SAMPLE_EQUITIES, quotes, "2026-12-25T18:03:00.000Z"
        )
        rh = merged["accounts"][0]
        ipar = rh["positions"][0]
        bbio = rh["positions"][1]
        vgsh = merged["accounts"][1]["positions"][0]

        self.assertEqual(ipar["current_price"], 124.57)
        self.assertIsNone(ipar["qty"])
        self.assertIsNone(ipar["buy_price"])
        self.assertIsNone(ipar["total_pnl"])
        self.assertTrue(ipar["pending_live_push"])

        self.assertEqual(bbio["qty"], 2)
        self.assertEqual(bbio["buy_price"], 10.0)
        self.assertEqual(bbio["current_price"], 12.25)
        self.assertEqual(bbio["total_pnl"], 4.5)
        self.assertFalse(bbio["pending_live_push"])

        self.assertEqual(vgsh["current_price"], 58.1)
        self.assertTrue(vgsh["pending_live_push"])
        self.assertIsNone(vgsh["qty"])
        self.assertEqual(merged["strategy"], "Connors RSI(2)")
        self.assertEqual(rh["cash"], 0.02)
        self.assertEqual(merged["accounts"][1]["buying_power"], 0.81)
        self.assertEqual(SAMPLE_EQUITIES["accounts"][0]["positions"][0]["current_price"], None)

    def test_missing_quote_leaves_position_untouched(self):
        merged = pcc.merge_equity_quotes(
            SAMPLE_EQUITIES, {"IPAR": 100.0}, "2026-12-25T18:04:00.000Z"
        )
        self.assertEqual(
            merged["accounts"][0]["positions"][1],
            SAMPLE_EQUITIES["accounts"][0]["positions"][1],
        )
        self.assertEqual(
            merged["accounts"][1]["positions"][0],
            SAMPLE_EQUITIES["accounts"][1]["positions"][0],
        )


class PushFlowTests(unittest.TestCase):
    def test_skips_cleanly_when_token_unset(self):
        buf = io.StringIO()
        with mock.patch.dict(os.environ, {"SNAPSHOT_PUSH_TOKEN": ""}, clear=False):
            with mock.patch("sys.stdout", buf):
                result = pcc.push_status("weather-scout", "ok", token="")
        self.assertTrue(result["skipped"])
        self.assertIn("SNAPSHOT_PUSH_TOKEN unset", buf.getvalue())

    def test_get_merge_post_sends_full_scanners_and_never_logs_token(self):
        posted = {}
        token = "super-secret-snapshot-token"

        def getter():
            return 200, {"ok": True, "snapshot": {"scanners": SAMPLE_SCANNERS, "equities": SAMPLE_EQUITIES}}

        def poster(body):
            posted["body"] = body
            return 200, {"ok": True}

        buf = io.StringIO()
        with mock.patch("sys.stdout", buf):
            result = pcc.push_status(
                "take-profit-watcher",
                "ok",
                token=token,
                getter=getter,
                poster=poster,
                now=datetime(2026, 12, 25, 18, 5, 0, tzinfo=timezone.utc),
            )
        self.assertTrue(result["ok"])
        body = posted["body"]
        self.assertEqual(body["source"], "cloud-scanner")
        self.assertNotIn("equities", body)
        self.assertEqual(len(body["scanners"]), len(SAMPLE_SCANNERS))
        tp = _row(body["scanners"], "Take-Profit Watcher", "cloud")
        self.assertEqual(tp["status"], "ok")
        self.assertEqual(tp["last_scan_at"], "2026-12-25T18:05:00.000Z")
        self.assertEqual(_row(body["scanners"], "Weather Scout")["last_scan_at"], "2026-12-25T17:45:59.000Z")
        self.assertEqual(_row(body["scanners"], "live_watcher", "local")["kind"], "local")
        self.assertNotIn(token, buf.getvalue())
        self.assertNotIn(token, json.dumps(body))

    def test_refresh_equities_posts_merged_accounts(self):
        posted = {}

        def getter():
            return 200, {"snapshot": {"scanners": SAMPLE_SCANNERS, "equities": SAMPLE_EQUITIES}}

        def poster(body):
            posted["body"] = body
            return 200, {"ok": True}

        result = pcc.push_status(
            "coinbase-rsi2",
            "ok",
            token="tok",
            refresh_equities=True,
            getter=getter,
            poster=poster,
            quote_fetcher=lambda t: {"IPAR": 120.0, "BBIO": 11.0, "VGSH": 57.5}[t],
            now=datetime(2026, 12, 25, 18, 6, 0, tzinfo=timezone.utc),
        )
        self.assertTrue(result["refreshed_equities"])
        equities = posted["body"]["equities"]
        ipar = equities["accounts"][0]["positions"][0]
        self.assertEqual(ipar["current_price"], 120.0)
        self.assertTrue(ipar["pending_live_push"])
        self.assertIsNone(ipar["qty"])
        bbio = equities["accounts"][0]["positions"][1]
        self.assertEqual(bbio["qty"], 2)
        self.assertEqual(bbio["buy_price"], 10.0)

    def test_default_get_and_post_send_bearer_token(self):
        token = "super-secret-snapshot-token"
        seen = []

        class FakeResp:
            def __init__(self, payload):
                self.status = 200
                self._payload = payload

            def read(self):
                return json.dumps(self._payload).encode("utf-8")

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def fake_urlopen(req, timeout=None):
            seen.append({
                "method": req.get_method(),
                "auth": req.get_header("Authorization"),
                "timeout": timeout,
            })
            if req.get_method() == "GET":
                return FakeResp({"ok": True, "snapshot": {"scanners": SAMPLE_SCANNERS}})
            return FakeResp({"ok": True})

        buf = io.StringIO()
        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            with mock.patch("sys.stdout", buf):
                result = pcc.push_status("forecast-guard", "ok", token=token)
        self.assertTrue(result["ok"])
        self.assertEqual([row["method"] for row in seen], ["GET", "POST"])
        for row in seen:
            self.assertEqual(row["auth"], f"Bearer {token}")
            self.assertEqual(row["timeout"], 10)
        self.assertNotIn(token, buf.getvalue())

    def test_http_failure_does_not_raise(self):
        def getter():
            raise TimeoutError("slow")

        buf = io.StringIO()
        with mock.patch("sys.stdout", buf):
            result = pcc.push_status("cloud-watchdog", "error", token="tok", getter=getter)
        self.assertFalse(result["ok"])
        self.assertIn("TimeoutError", buf.getvalue())
        self.assertNotIn("tok", buf.getvalue())

    def test_main_always_exits_zero_on_failure(self):
        with mock.patch.object(pcc, "push_status", return_value={"ok": False}):
            rc = pcc.main(["--scanner", "asos-lock-shadow", "--status", "error"])
        self.assertEqual(rc, 0)


class LiveGetTests(unittest.TestCase):
    def test_live_schema_merge_preserves_rows(self):
        token = (os.environ.get("SNAPSHOT_PUSH_TOKEN") or "").strip()
        headers = {"User-Agent": pcc.UA, "Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(LIVE_URL, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403) and not token:
                self.skipTest("GET /api/snapshot requires SNAPSHOT_PUSH_TOKEN")
            raise
        snap = pcc.snapshot_body(payload)
        scanners = snap.get("scanners")
        self.assertIsInstance(scanners, list)
        self.assertGreaterEqual(len(scanners), 7)
        sample = next(r for r in scanners if r.get("name") == "Weather Scout")
        for key in ("kind", "name", "status", "cadence", "last_scan_at"):
            self.assertIn(key, sample)
        merged = pcc.merge_scanner_row(scanners, "weather-scout", "ok", "2026-12-25T18:07:00.000Z")
        self.assertEqual(len(merged), len(scanners))
        for before, after in zip(scanners, merged):
            if before.get("name") == "Weather Scout" and before.get("kind") == "cloud":
                self.assertEqual(after["last_scan_at"], "2026-12-25T18:07:00.000Z")
                self.assertEqual(after["kind"], "cloud")
            else:
                self.assertEqual(after, before)
        equities = snap.get("equities") or {}
        tickers = pcc.listed_equity_tickers(equities)
        self.assertTrue(tickers)
        quotes = {tickers[0]: 1.23}
        merged_eq = pcc.merge_equity_quotes(equities, quotes, "2026-12-25T18:07:00.000Z")
        before_pos = equities["accounts"][0]["positions"][0]
        after_pos = merged_eq["accounts"][0]["positions"][0]
        self.assertEqual(after_pos.get("qty"), before_pos.get("qty"))
        self.assertEqual(after_pos.get("buy_price"), before_pos.get("buy_price"))
        self.assertEqual(after_pos.get("pending_live_push"), before_pos.get("pending_live_push"))
        self.assertEqual(merged_eq.get("strategy"), equities.get("strategy"))


if __name__ == "__main__":
    unittest.main()
