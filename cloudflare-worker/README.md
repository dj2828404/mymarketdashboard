# MyMarketDashboard Live Worker (DhanHQ v2)

Optional cloud proxy if you want **Live Pulse** on mobile or outside your PC using Cloudflare Workers Free Tier.

## Option A: Run Locally on Your PC (Zero Cloud Setup)
```bash
python scripts/live_server.py
```
Then open `Live Pulse` in your dashboard — connect via `http://127.0.0.1:8765` and paste your Dhan Client ID & 24h Access Token right inside the UI (stored locally in gitignored `data_cache/.dhan_auth.json`).

## Option B: Deploy to Cloudflare Workers (Optional)
1. Install Wrangler: `npm i -g wrangler` and sign in: `npx wrangler login`.
2. Inside `cloudflare-worker/`, add your Dhan credentials as encrypted secrets:
   ```bash
   npx wrangler secret put DHAN_CLIENT_ID
   npx wrangler secret put DHAN_ACCESS_TOKEN
   npx wrangler deploy
   ```
3. Paste your deployed `https://mymarketdashboard-live.<subdomain>.workers.dev` URL into the **Live Feed Server** box in the **Live Pulse** tab.
