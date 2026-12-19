# Kalshi cloud scanners

Read-only Kalshi scanners for GitHub Actions and local runs. These scripts never place or cancel orders and never require Kalshi API keys.

## Scripts

- `forecast_guard.py` — watches positions in `watch_config.json` and alerts on new forecast or live-observation threats.
- `scout_scanner.py` — scans tomorrow-settlement weather markets and alerts on qualifying setups. Enforces a 5-location hard cap.
- `sports_scanner.py` — logs sports momentum setups. No trading webhook.
- `rejection_log.py` — shared rejection journal helper.

State and alert-dedupe files live in `.state/`. Webhook signing uses `GROK_WEBHOOK_SECRET`. Optional `GROK_WEBHOOK_URL` overrides the default automation webhook.

If `GROK_WEBHOOK_SECRET` is unset, weather alerts skip the webhook and log that fact instead of crashing.

## GitHub Actions secret

Add one repository secret:

| Secret | Purpose |
| --- | --- |
| `GROK_WEBHOOK_SECRET` | HMAC key for `X-Scanner-Signature` on weather/forecast webhooks |

Optional repository variable: `GROK_WEBHOOK_URL`.

Workflows:

- `.github/workflows/weather-and-forecast.yml` — every 30 minutes, runs `forecast_guard.py --once` then `scout_scanner.py --once`. Restores and saves `.state/` with `actions/cache` so duplicate alerts are not re-fired.
- `.github/workflows/sports-scan.yml` — every 30 minutes, runs `sports_scanner.py --once` and prints a concise summary.

## Test with workflow_dispatch

1. Open **Actions** → **Weather and forecast** or **Sports scan**.
2. Click **Run workflow**.
3. For weather, optionally enable **dry_run** to skip webhook delivery.

Local dry run:

```bash
python3 forecast_guard.py --once --no-webhook
python3 scout_scanner.py --once --no-webhook
python3 sports_scanner.py --once --no-webhook
```
