# Top 20 Monthly Gainers and Triggers

A dashboard tracking the top 20 Indian stock gainers of the calendar month across **Mainboard** (Rs 500 crore+ market cap) and **SME** (Rs 50 crore+ market cap) segments on NSE and BSE, with AI-generated trigger explanations and daily price/turnover charts.

Live site: https://dj2828404.github.io/top20-monthly-gainers/

## How it works

- `scripts/update.py` downloads NSE and BSE daily bhavcopy files, ranks Mainboard and SME stocks by monthly split/bonus-adjusted return, checks market cap, valuation, quarterly financials, exchange announcements, and concall/presentation documents on Screener.in, gathers recent headlines from Google News RSS, and calls the Google Gemini API to generate trigger write-ups.
- `scripts/update_oi.py` incrementally updates NSE Participant Derivative OI & Trading Volume (`fao_participant_oi` / `fao_participant_vol` for `Client`, `DII`, `FII`, `Pro`), NSE `fii_stats` per-index (`NIFTY`, `BANKNIFTY`, `FINNIFTY`, `MIDCPNIFTY`, `NIFTYNXT50`) & derivative ₹ Cr flows, Nifty 50 OHLC, India VIX, and Cash FII/DII activity into `docs/data/fii_dii/` (per-year lazy-loaded JSON files).
- `.github/workflows/update.yml` runs `scripts/update.py` and `scripts/update_oi.py` automatically Monday through Friday at **13:30 UTC (7:00 PM IST)** via cron — with hourly retries at **8:00, 9:00, and 10:00 PM IST** (`14:30`, `15:30`, `16:30 UTC`) that skip immediately via `scripts/check_today.py` once today's data is already saved — as well as manually from **Actions → Update gainers → Run workflow**, and commits updated data under `docs/data/`.
- `docs/` is served by GitHub Pages as a zero-dependency static web app (with PWA support via `manifest.json` and `sw.js`). `docs/data/` stores `index.json` and one `YYYY-MM.json` file per month so past months remain browsable.

## One-time setup

1. Fork or create a repository on GitHub with this folder structure (including `.github/workflows/update.yml`).
2. **Enable GitHub Pages:** go to **Settings → Pages → Source: Deploy from a branch**, select branch `main` and folder `/docs`, and click **Save**.
   The site will be live at `https://<your-username>.github.io/<repository-name>/`.
3. **Add the Gemini API key:** create a key in Google AI Studio, then go to **Settings → Secrets and variables → Actions → New repository secret** and add:
   - Name: `GEMINI_API_KEY`
   - Value: your Gemini API key
   Without the key, price rankings still update, while new trigger write-ups fall back to `"Not researched yet"`.
4. **Run it manually once:** open **Actions → Update gainers → Run workflow** and confirm the run finishes cleanly.

## Configuration

- **Schedule:** configured in `.github/workflows/update.yml` (`cron: '30 13 * * 1-5'` for 7:00 PM IST on weekdays, plus `workflow_dispatch` for manual runs).
- **Gemini model:** override the default model (`gemini-3.8-flash`) by setting `GEMINI_MODEL` under `env:` in `.github/workflows/update.yml`.
- **Universe & list limits:** defined at the top of `scripts/update.py`:
  - `MIN_MCAP_MAIN_CR = 500` — minimum Mainboard market cap (Rs crore)
  - `MIN_MCAP_SME_CR = 50` — minimum SME market cap (Rs crore)
  - `TOP_N = 20` — number of stocks per segment
  - `MAX_CANDIDATES = 250` — maximum top-ranked candidates checked on Screener.in

## Local preview

```bash
python -m http.server 8000 -d docs
```

Then open `http://localhost:8000/`.

## Notes

- To save API calls, `scripts/update.py` caches an `evidence_hash` per stock and only calls Gemini again when new announcements, concalls/presentations, news, quarterly periods, or biggest-day moves appear.
- If NSE, BSE, or Screener.in temporarily blocks GitHub Actions runners, the workflow fails and GitHub Pages keeps serving the last good dataset.
- Trigger explanations reflect the strongest explanation found in public filings and news, not proof of causation or investment advice.
