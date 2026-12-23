# Cloudflare scanner timer

Worker `arya-scanner-timer` runs every 5 minutes (`*/5 * * * *`) and dispatches the GitHub Actions cloud scanners.

- Every 5 minutes: `forecast-guard.yml`, `tp-watcher.yml`
- Every 15 minutes: `weather-and-forecast.yml`
- Every 15 minutes on weekdays 13-21 UTC: `coinbase-rsi2.yml`
- Hourly at :15: `cloud-watchdog.yml`

The worker secret `GITHUB_TOKEN` is stored only on Cloudflare. Do not commit it.

Deploy with Wrangler from this folder. The scanners themselves stay on GitHub Actions.
