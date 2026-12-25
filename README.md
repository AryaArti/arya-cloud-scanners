# Kalshi cloud scanners

Read-only Kalshi scanners for GitHub Actions and local runs. These scripts never place or cancel orders and never require Kalshi API keys.

## Scripts

- `forecast_guard.py` — watches positions in `watch_config.json` and alerts on new forecast or live-observation threats.
- `scout_scanner.py` — scans tomorrow-settlement weather markets and alerts on qualifying setups. Enforces a 5-location hard cap.
- `rejection_log.py` — shared rejection journal helper.

State and alert-dedupe files live in `.state/`. Webhook signing uses `GROK_WEBHOOK_SECRET`. Optional `GROK_WEBHOOK_URL` overrides the default automation webhook.

If `GROK_WEBHOOK_SECRET` is unset, weather alerts skip the webhook and log that fact instead of crashing.

## GitHub Actions secrets

| Secret | Purpose |
| --- | --- |
| `GROK_WEBHOOK_SECRET` | HMAC key for `X-Scanner-Signature` on weather/forecast webhooks |
| `SNAPSHOT_PUSH_TOKEN` | Bearer token for `GET` and `POST` `https://arya-command-center.apps.grok.bot/api/snapshot` |

Optional repository variable: `GROK_WEBHOOK_URL`.

Each cloud scanner workflow ends with an `if: always()` step that runs `push_command_center.py`. That helper GETs the current snapshot with `Authorization: Bearer $SNAPSHOT_PUSH_TOKEN`, updates the reporting scanner row (`last_scan_at`, `status`, `cadence`, `kind: "cloud"`), drops stale `kind: "local"` daemon rows, and POSTs the merged `scanners` array with `source: "cloud-scanner"`. When `GITHUB_EVENT_NAME` is `workflow_dispatch`, it also stamps the `Cloudflare Timer` row so that heartbeat stays fresh while the local computer sleeps. Backup `schedule` runs leave the `Cloudflare Timer` row untouched. If the secret is unset, the push is skipped and the scanner run still succeeds.

`tp-watcher.yml` also refreshes live Kalshi `cash`, `portfolio_value`, positions, and resting orders with read-only GETs (`--refresh-kalshi`) and updates `arya_state`, `status_line`, `alerts`, and `updated_at`. `coinbase-rsi2.yml` continues refreshing listed equity `current_price` values and recomputes `total_pnl` when qty and buy price are present. Other scanner pushes leave `equities` and `kalshi` unchanged.

Scanner workflows stay on `workflow_dispatch` from the Cloudflare `arya-scanner-timer`. The backup `schedule` cron remains on `cloud-watchdog.yml` only.

Workflows:

- `.github/workflows/weather-and-forecast.yml` — weather scout, dispatched by the Cloudflare timer.
- `.github/workflows/tp-watcher.yml` — take-profit watcher.
- `.github/workflows/forecast-guard.yml` — forecast guard.
- `.github/workflows/coinbase-rsi2.yml` — Coinbase RSI2 scan; also refreshes listed equity `current_price` values from Yahoo Finance chart quotes without wiping qty, buy price, or `pending_live_push`.
- `.github/workflows/cloud-watchdog.yml` — cloud watchdog (timer dispatch plus backup hourly cron).
- `.github/workflows/asos-lock-shadow.yml` — ASOS lock shadow logger.

## Test with workflow_dispatch

1. Open **Actions** → **Weather and forecast**.
2. Click **Run workflow**.
3. For weather, optionally enable **dry_run** to skip webhook delivery.

Local dry run:

```bash
python3 forecast_guard.py --once --no-webhook
python3 scout_scanner.py --once --no-webhook
```
