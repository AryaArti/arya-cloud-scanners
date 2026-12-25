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

    def test_total_pnl_rounds_to_cents_when_qty_and_buy_present(self):
        equities = copy.deepcopy(SAMPLE_EQUITIES)
        equities["accounts"][0]["positions"][1]["qty"] = 3
        equities["accounts"][0]["positions"][1]["buy_price"] = 10.0
        merged = pcc.merge_equity_quotes(equities, {"BBIO": 10.333}, "2026-12-25T18:04:30.000Z")
        bbio = merged["accounts"][0]["positions"][1]
        self.assertEqual(bbio["current_price"], 10.333)
        self.assertEqual(bbio["total_pnl"], 1.0)
        self.assertEqual(bbio["qty"], 3)
        self.assertEqual(bbio["buy_price"], 10.0)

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
        cloud_names = [row["name"] for row in SAMPLE_SCANNERS if row.get("kind") == "cloud"]
        self.assertEqual([row["name"] for row in body["scanners"]], cloud_names)
        self.assertTrue(all(row.get("kind") == "cloud" for row in body["scanners"]))
        tp = _row(body["scanners"], "Take-Profit Watcher", "cloud")
        self.assertEqual(tp["status"], "ok")
        self.assertEqual(tp["last_scan_at"], "2026-12-25T18:05:00.000Z")
        self.assertEqual(_row(body["scanners"], "Weather Scout")["last_scan_at"], "2026-12-25T17:45:59.000Z")
        timer = _row(body["scanners"], "Cloudflare Timer", "cloud")
        self.assertEqual(timer["last_scan_at"], "2026-12-25T17:45:59.000Z")
        self.assertNotIn("kalshi", body)
        self.assertNotIn("equities", body)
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


class CloudflareTimerAndLocalDropTests(unittest.TestCase):
    def _push(self, event_name, now, scanners=None):
        posted = {}
        snap_scanners = SAMPLE_SCANNERS if scanners is None else scanners

        def getter():
            return 200, {
                "snapshot": {
                    "scanners": snap_scanners,
                    "equities": SAMPLE_EQUITIES,
                    "local_daemons": [{"name": "live_watcher"}],
                }
            }

        def poster(body):
            posted["body"] = body
            return 200, {"ok": True}

        result = pcc.push_status(
            "forecast-guard",
            "ok",
            token="tok",
            getter=getter,
            poster=poster,
            now=now,
            event_name=event_name,
        )
        self.assertTrue(result["ok"])
        return posted["body"]

    def test_workflow_dispatch_stamps_cloudflare_timer(self):
        body = self._push(
            "workflow_dispatch",
            datetime(2026, 12, 25, 18, 10, 0, tzinfo=timezone.utc),
        )
        timer = _row(body["scanners"], "Cloudflare Timer", "cloud")
        self.assertEqual(timer["name"], "Cloudflare Timer")
        self.assertEqual(timer["kind"], "cloud")
        self.assertEqual(timer["cadence"], "every 5m")
        self.assertEqual(timer["status"], "ok")
        self.assertEqual(timer["last_scan_at"], "2026-12-25T18:10:00.000Z")
        self.assertEqual(timer["cadence_minutes"], 5)
        guard = _row(body["scanners"], "Forecast Guard", "cloud")
        self.assertEqual(guard["last_scan_at"], "2026-12-25T18:10:00.000Z")
        self.assertEqual(body["local_daemons"], [])
        self.assertTrue(all(row.get("kind") != "local" for row in body["scanners"]))

    def test_workflow_dispatch_does_not_move_timer_backwards(self):
        scanners = copy.deepcopy(SAMPLE_SCANNERS)
        for row in scanners:
            if row["name"] == "Cloudflare Timer":
                row["last_scan_at"] = "2026-12-25T19:00:00.000Z"
                row["notes"] = "edge heartbeat"
        body = self._push(
            "workflow_dispatch",
            datetime(2026, 12, 25, 18, 10, 0, tzinfo=timezone.utc),
            scanners=scanners,
        )
        timer = _row(body["scanners"], "Cloudflare Timer", "cloud")
        self.assertEqual(timer["last_scan_at"], "2026-12-25T19:00:00.000Z")
        self.assertEqual(timer["notes"], "edge heartbeat")
        self.assertEqual(timer["status"], "ok")

    def test_workflow_dispatch_upserts_missing_timer_row(self):
        scanners = [row for row in SAMPLE_SCANNERS if row["name"] != "Cloudflare Timer"]
        body = self._push(
            "workflow_dispatch",
            datetime(2026, 12, 25, 18, 11, 0, tzinfo=timezone.utc),
            scanners=scanners,
        )
        timer = _row(body["scanners"], "Cloudflare Timer", "cloud")
        self.assertEqual(timer["kind"], "cloud")
        self.assertEqual(timer["cadence"], "every 5m")
        self.assertEqual(timer["status"], "ok")
        self.assertEqual(timer["last_scan_at"], "2026-12-25T18:11:00.000Z")

    def test_schedule_leaves_cloudflare_timer_untouched(self):
        body = self._push(
            "schedule",
            datetime(2026, 12, 25, 18, 12, 0, tzinfo=timezone.utc),
        )
        timer = _row(body["scanners"], "Cloudflare Timer", "cloud")
        self.assertEqual(timer["last_scan_at"], "2026-12-25T17:45:59.000Z")
        self.assertEqual(timer["status"], "ok")
        self.assertEqual(_row(body["scanners"], "Forecast Guard")["last_scan_at"], "2026-12-25T18:12:00.000Z")
        self.assertTrue(all(row.get("kind") != "local" for row in body["scanners"]))

    def test_unset_event_leaves_cloudflare_timer_untouched(self):
        body = self._push(
            "",
            datetime(2026, 12, 25, 18, 13, 0, tzinfo=timezone.utc),
        )
        timer = _row(body["scanners"], "Cloudflare Timer", "cloud")
        self.assertEqual(timer, SAMPLE_SCANNERS[0])
        self.assertTrue(all(row.get("kind") != "local" for row in body["scanners"]))
        names = [row["name"] for row in body["scanners"]]
        self.assertEqual(
            names,
            [
                "Cloudflare Timer",
                "Weather Scout",
                "Take-Profit Watcher",
                "Forecast Guard",
                "Coinbase RSI2 Scan",
                "Cloud Watchdog",
                "ASOS Lock Shadow",
            ],
        )


class KalshiMappingTests(unittest.TestCase):
    def test_maps_balance_positions_and_resting_orders_to_dollar_fields(self):
        balance = {
            "balance": 280,
            "balance_dollars": "2.8000",
            "portfolio_value": 145,
            "portfolio_value_dollars": "1.4500",
        }
        positions = [
            {
                "ticker": "KXRAIN-26DEC24-CHI",
                "position_fp": "4.00",
                "market_exposure_dollars": "1.1600",
            },
            {
                "ticker": "KXRAIN-26DEC24-IND",
                "position_fp": "-2.00",
                "market_exposure_dollars": "0.7000",
            },
            {
                "ticker": "KXRAIN-FLAT",
                "position_fp": "0.00",
                "market_exposure_dollars": "0.0000",
            },
        ]
        orders = [
            {
                "ticker": "KXRAIN-26DEC24-CHI",
                "side": "yes",
                "action": "sell",
                "remaining_count_fp": "4.00",
                "yes_price_dollars": "0.3200",
                "no_price_dollars": "0.6800",
            }
        ]
        markets = {
            "KXRAIN-26DEC24-CHI": {
                "yes_bid_dollars": "0.3100",
                "no_bid_dollars": "0.6800",
                "last_price_dollars": "0.3000",
            },
            "KXRAIN-26DEC24-IND": {
                "yes_bid_dollars": "0.6200",
                "no_bid_dollars": "0.3700",
                "last_price_dollars": "0.6300",
            },
        }
        watches = {
            "KXRAIN-26DEC24-CHI": {"side": "yes", "tp": 0.32},
            "KXRAIN-26DEC24-IND": {"side": "no", "tp": 0.39},
        }
        section = pcc.build_kalshi_section(
            balance, positions, orders, markets, "2026-12-25T18:14:00.000Z", watches
        )
        self.assertEqual(section["cash"], 2.8)
        self.assertEqual(section["portfolio_value"], 1.45)
        self.assertEqual(section["portfolio"], 1.45)
        self.assertEqual(section["resting_orders_count"], 1)
        self.assertEqual(section["checked_at"], "2026-12-25T18:14:00.000Z")
        self.assertEqual(len(section["positions"]), 2)

        chi = section["positions"][0]
        self.assertEqual(chi["market"], "KXRAIN-26DEC24-CHI")
        self.assertEqual(chi["side"], "yes")
        self.assertEqual(chi["qty"], 4.0)
        self.assertEqual(chi["buy_price"], 0.29)
        self.assertEqual(chi["current_price"], 0.31)
        self.assertEqual(chi["total_pnl"], 0.08)
        self.assertEqual(chi["take_profit"], 0.32)

        ind = section["positions"][1]
        self.assertEqual(ind["market"], "KXRAIN-26DEC24-IND")
        self.assertEqual(ind["side"], "no")
        self.assertEqual(ind["qty"], 2.0)
        self.assertEqual(ind["buy_price"], 0.35)
        self.assertEqual(ind["current_price"], 0.37)
        self.assertEqual(ind["total_pnl"], 0.04)
        self.assertEqual(ind["take_profit"], 0.39)

        order = section["resting_orders"][0]
        self.assertEqual(order["market"], "KXRAIN-26DEC24-CHI")
        self.assertEqual(order["side"], "yes")
        self.assertEqual(order["qty"], 4.0)
        self.assertEqual(order["price"], 0.32)
        self.assertEqual(order["action"], "sell")

    def test_fetch_kalshi_snapshot_uses_read_only_gets(self):
        calls = []

        class Resp:
            def __init__(self, body):
                self.status_code = 200
                self._body = body

            def json(self):
                return self._body

        def getter(path, params=None, auth=True):
            calls.append({"path": path, "params": params, "auth": auth})
            if path == "/portfolio/balance":
                return Resp({"balance_dollars": "3.10", "portfolio_value_dollars": "0.50"})
            if path == "/portfolio/positions":
                return Resp(
                    {
                        "market_positions": [
                            {
                                "ticker": "KXRAIN-26DEC24-CHI",
                                "position_fp": "1.00",
                                "market_exposure_dollars": "0.29",
                            }
                        ],
                        "cursor": "",
                    }
                )
            if path == "/portfolio/orders":
                return Resp({"orders": [], "cursor": ""})
            if path == "/markets/KXRAIN-26DEC24-CHI":
                self.assertFalse(auth)
                return Resp({"market": {"yes_bid_dollars": "0.30", "last_price_dollars": "0.30"}})
            raise AssertionError(path)

        section = pcc.fetch_kalshi_snapshot(
            getter=getter,
            watch_rules={"KXRAIN-26DEC24-CHI": {"side": "yes", "tp": 0.32}},
            checked_at="2026-12-25T18:15:00.000Z",
        )
        paths = [row["path"] for row in calls]
        self.assertEqual(
            paths,
            [
                "/portfolio/balance",
                "/portfolio/positions",
                "/portfolio/orders",
                "/markets/KXRAIN-26DEC24-CHI",
            ],
        )
        self.assertTrue(all(not str(row["path"]).startswith("/portfolio/events") for row in calls))
        self.assertEqual(section["cash"], 3.1)
        self.assertEqual(section["positions"][0]["qty"], 1.0)
        self.assertEqual(section["positions"][0]["take_profit"], 0.32)

    def test_refresh_kalshi_posts_board_fields_and_leaves_equities_out(self):
        posted = {}

        def getter():
            return 200, {"snapshot": {"scanners": SAMPLE_SCANNERS, "equities": SAMPLE_EQUITIES}}

        def poster(body):
            posted["body"] = body
            return 200, {"ok": True}

        def kalshi_fetcher(checked_at=None):
            return {
                "cash": 2.8,
                "portfolio": 1.45,
                "portfolio_value": 1.45,
                "resting_orders_count": 1,
                "checked_at": checked_at,
                "positions": [
                    {
                        "market": "KXRAIN-26DEC24-CHI",
                        "side": "yes",
                        "qty": 4,
                        "buy_price": 0.29,
                        "current_price": 0.31,
                        "total_pnl": 0.08,
                        "take_profit": 0.32,
                    }
                ],
                "resting_orders": [
                    {"market": "KXRAIN-26DEC24-CHI", "side": "yes", "qty": 4, "price": 0.32, "action": "sell"}
                ],
            }

        result = pcc.push_status(
            "take-profit-watcher",
            "ok",
            token="tok",
            refresh_kalshi=True,
            getter=getter,
            poster=poster,
            kalshi_fetcher=kalshi_fetcher,
            now=datetime(2026, 12, 25, 18, 16, 0, tzinfo=timezone.utc),
            event_name="workflow_dispatch",
        )
        self.assertTrue(result["ok"])
        self.assertTrue(result["refreshed_kalshi"])
        body = posted["body"]
        self.assertNotIn("equities", body)
        self.assertEqual(body["kalshi"]["cash"], 2.8)
        self.assertEqual(body["kalshi"]["portfolio_value"], 1.45)
        self.assertEqual(body["arya_state"], "trading")
        self.assertIn("Kalshi position", body["status_line"])
        self.assertEqual(body["alerts"], [])
        self.assertEqual(body["updated_at"], "2026-12-25T18:16:00.000Z")
        self.assertEqual(body["updated_at_display"], "2026-12-25 12:16:00 CT")
        timer = _row(body["scanners"], "Cloudflare Timer", "cloud")
        self.assertEqual(timer["last_scan_at"], "2026-12-25T18:16:00.000Z")
        self.assertTrue(all(row.get("kind") != "local" for row in body["scanners"]))

    def test_refresh_kalshi_error_sets_alert_state(self):
        posted = {}

        def getter():
            return 200, {"snapshot": {"scanners": SAMPLE_SCANNERS}}

        def poster(body):
            posted["body"] = body
            return 200, {"ok": True}

        result = pcc.push_status(
            "take-profit-watcher",
            "error",
            token="tok",
            refresh_kalshi=True,
            getter=getter,
            poster=poster,
            kalshi_fetcher=lambda checked_at=None: {
                "cash": 2.8,
                "portfolio_value": 0,
                "positions": [],
                "resting_orders": [],
                "resting_orders_count": 0,
            },
            now=datetime(2026, 12, 25, 18, 17, 0, tzinfo=timezone.utc),
            event_name="workflow_dispatch",
        )
        self.assertTrue(result["ok"])
        body = posted["body"]
        self.assertEqual(body["arya_state"], "alert")
        self.assertEqual(body["alerts"][0]["level"], "error")
        self.assertIn("Take-Profit Watcher", body["alerts"][0]["message"])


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
