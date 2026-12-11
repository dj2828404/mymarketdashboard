# mymarketdashboard

An end-to-end Indian equities & derivatives research dashboard tracking:
- **Monthly Gainers:** Top 20 Indian stock gainers of the calendar month across **Mainboard** (Rs 500 Cr+ market cap) and **SME** (Rs 50 Cr+ market cap) segments on NSE and BSE, with AI-generated trigger explanations and daily price/turnover charts (linking NSE stocks to NSE Charting daily view and BSE stocks to TradingView).
- **FII / DII Data:** Lazy-loaded 2020–present archive of NSE Participant Derivative OI & Volume (`Client`, `DII`, `FII`, `Pro`), per-index `fii_stats` flows (`NIFTY`, `BANKNIFTY`, `FINNIFTY`, `MIDCPNIFTY`, `NIFTYNXT50`), Nifty 50 / India VIX / Cash FII-DII flows, NPAH, and Long/Short ratios.
- **Market Monitor:** 1.5-year (~380 trading days) Situational Awareness & Breadth engine combining **MBI 2.0** (decoded **EM** & **XP** regimes, `4.5%+/-`, Rejection %, `F10/20/50`), **Stockbee Market Monitor**, **MA Breadth** (`5/10/20/50/200 SMA` & `10-DCR`), **MBM 2.0 Velocity/Extension/Tape Quality**, **Multi-Timeframe Net New Highs** (`1Y/1Q/1M/W`), and **20 NSE Industry Weekly EMA** breadth heatmaps.

Live site: https://dj2828404.github.io/mymarketdashboard/

## How it works

- `scripts/update.py` downloads NSE and BSE daily bhavcopy files, ranks Mainboard and SME stocks by monthly split/bonus-adjusted return, checks market cap, valuation, quarterly financials, exchange announcements, and concall/presentation documents on Screener.in, gathers recent headlines from Google News RSS, and calls the Google Gemini API to generate trigger write-ups.
- `scripts/update_oi.py` incrementally updates NSE Participant Derivative OI & Trading Volume (`fao_participant_oi` / `fao_participant_vol`), NSE `fii_stats` per-index & derivative Rs Cr flows, Nifty 50 OHLC, India VIX, and Cash FII/DII activity into `docs/data/fii_dii/` (per-year JSON archives).
- `scripts/update_monitor.py` maintains a rolling split/bonus-adjusted NSE Cash Bhavcopy EOD matrix in `data_cache/monitor_state.npz` (~2,770 active EQ/BE stocks) and exports 1.5-year daily breadth metrics (`docs/data/monitor/daily.json`) plus Nifty 750 weekly sectoral EMA breadth (`docs/data/monitor/sectors.json`).
- `.github/workflows/update.yml` runs automatically Monday through Friday at **13:37 UTC (7:07 PM IST)** via cron — with hourly retries at **8:07, 9:07, and 10:07 PM IST** (`14:37`, `15:37`, `16:37 UTC`) that skip completed feeds via `scripts/check_today.py` — as well as manually from **Actions → Update gainers → Run workflow**, committing updated datasets under `docs/data/` and `data_cache/`.
- `docs/` is served by GitHub Pages as a zero-dependency static web app (with PWA support via `manifest.json` and `sw.js`).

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

- **Schedule:** configured in `.github/workflows/update.yml` (`cron: '37 13-16 * * 1-5'` for 7:07–10:07 PM IST on weekdays with `check_today.py` gating, plus `workflow_dispatch` for manual runs).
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
