# MyMarketDashboard Live Worker (DhanHQ v2)

Run **Live Pulse** from **any computer or phone** with zero terminal processes on your laptop, using **Cloudflare Workers Free Tier**.

## Security & Features Included
- **Dashboard PIN (`DASHBOARD_PIN`):** Constant-time (`crypto.subtle.timingSafeEqual`) header check so nobody else can query your Worker URL or use your Dhan quota.
- **Any-Device Token Update (`LIVE_KV` + `POST /auth`):** Paste a fresh Dhan token right inside **Live Pulse → Dhan Token Setup → Connect & Save** from any browser.
- **Automatic Daily 24h Renewal (`0 3 * * *`):** Runs at **8:30 AM IST** every morning via `RenewToken` and saves the extended token in `LIVE_KV`.

---

## One-Time Setup (Zero Terminal Needed — Pure Browser)

1. **Create a Free KV Namespace:**
   - Sign in to `dash.cloudflare.com` → **Storage & Databases → KV** → **Create a namespace** named `mymarketdashboard-live-kv`.
2. **Create & Deploy the Worker:**
   - Go to **Compute (Workers) → Create Worker** (e.g. `mymarketdashboard-live`) → **Deploy**.
   - Click **Edit Code**, paste the full contents of [`worker.js`](./worker.js), and click **Deploy**.
3. **Bind KV (`LIVE_KV`):**
   - Open your Worker's **Settings → Bindings → Add → KV namespace**:
     - Variable name: **`LIVE_KV`** (exact spelling!)
     - KV namespace: select `mymarketdashboard-live-kv` → **Deploy**.
4. **Set Your Secrets (`Settings → Variables and Secrets → Add`):**
   - Choose **Secret** type:
     - **`DASHBOARD_PIN`**: any private passcode you choose (e.g. a 8–16 char secret)
     - **`DHAN_CLIENT_ID`**: *(recommended)* your Dhan Client ID — locks `Connect & Save` so only your Client ID is ever accepted
     - *(Optional)* `DHAN_ACCESS_TOKEN`: initial token, or leave blank and enter it from the dashboard UI!
5. **Enable Daily Auto-Renew Cron (`Settings → Trigger Events → Add Cron Trigger`):**
   - Add cron **`0 3 * * *`** (`08:30 AM IST` daily).
6. **Connect From Any Browser or Phone:**
   - Open **`https://dj2828404.github.io/mymarketdashboard/?view=live`**.
   - Paste your Worker URL (`https://mymarketdashboard-live.<your-name>.workers.dev`) into **Live Feed URL**.
   - Click **Dhan Token Setup**, enter your **Dashboard PIN**, **Dhan Client ID**, and **Dhan Access Token**, then click **Connect & Save**.

---

## CLI Deploy Alternative (`wrangler`)
```bash
npm i -g wrangler && npx wrangler login
npx wrangler kv namespace create LIVE_KV   # paste the id into wrangler.jsonc
npx wrangler secret put DASHBOARD_PIN
npx wrangler secret put DHAN_CLIENT_ID
npx wrangler deploy
```
