// On-time dispatcher for AryaArti/arya-cloud-scanners workflows.
const REPO = "AryaArti/arya-cloud-scanners";

function due(now) {
  const m = now.getUTCMinutes();
  const h = now.getUTCHours();
  const day = now.getUTCDay(); // 0 Sun
  const weekday = day >= 1 && day <= 5;
  const jobs = [];
  if (m % 5 === 0) {
    jobs.push("forecast-guard.yml", "tp-watcher.yml", "asos-lock-shadow.yml");
  }
  if (m % 15 === 0) {
    jobs.push("weather-and-forecast.yml");
    if (weekday && h >= 13 && h <= 21) jobs.push("coinbase-rsi2.yml");
  }
  if (m === 15) jobs.push("cloud-watchdog.yml");
  return jobs;
}

async function dispatch(env, workflow) {
  const res = await fetch(`https://api.github.com/repos/${REPO}/actions/workflows/${workflow}/dispatches`, {
    method: "POST",
    headers: {
      "Authorization": `Bearer ${env.GITHUB_TOKEN}`,
      "Accept": "application/vnd.github+json",
      "User-Agent": "arya-cloudflare-timer",
      "X-GitHub-Api-Version": "2022-11-28",
    },
    body: JSON.stringify({ ref: "main" }),
  });
  return { workflow, status: res.status };
}

export default {
  async scheduled(event, env, ctx) {
    // Cron may fire a few seconds off the minute boundary; snap to the nearest 5-minute slot.
    const raw = Number(event.scheduledTime) || Date.now();
    const now = new Date(Math.round(raw / 300000) * 300000);
    const jobs = due(now);
    const results = await Promise.all(jobs.map((w) => dispatch(env, w)));
    console.log(JSON.stringify({ at: now.toISOString(), results }));
  },
};
