"""Build and incrementally update Situational Awareness & Market Monitor datasets from NSE EOD archives."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import datetime as dt
import io
import json
import math
from pathlib import Path
import threading
import time
import warnings

import numpy as np
import requests

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "docs" / "data" / "monitor"
CACHE_DIR = ROOT / "data_cache"
STATE_PATH = CACHE_DIR / "monitor_state.npz"
SECTORS_CACHE_PATH = CACHE_DIR / "nse_sectors.json"
MCAP_CACHE_PATH = CACHE_DIR / "nse_mcap.json"
CAP_EMA_PERIODS = (10, 20, 50, 200)

BHAV_URLS = (
    "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{d}.csv",
    "https://archives.nseindia.com/products/content/sec_bhavdata_full_{d}.csv",
)
FNO_LOTS_URL = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
SECTOR_CSV_URLS = (
    "https://www.niftyindices.com/IndexConstituent/ind_niftytotalmarket_list.csv",
    "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv",
)
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

DAILY_ROLLING_KEEP = 265   # > 252 trading days for 1Y NH-NL + 200 SMA
DISPLAY_DAYS_DEFAULT = 380 # ~1.5 years of trading sessions (~375+)
WEEKLY_PERIODS = (10, 20, 50, 100, 150, 200)
_thread_local = threading.local()


def log(*args: object) -> None:
    print(*args, flush=True)


def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({
        "User-Agent": UA,
        "Accept": "*/*",
        "Accept-Language": "en-IN,en;q=0.9",
        "Referer": "https://www.nseindia.com/",
    })
    return s


def get_thread_session() -> requests.Session:
    s = getattr(_thread_local, "session", None)
    if s is None:
        s = make_session()
        _thread_local.session = s
    return s


def _parse_csv_date(raw: str) -> dt.date | None:
    s = raw.strip()
    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            return dt.datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def parse_bhavcopy_csv(
    text: str,
    expected_date: dt.date | None = None,
) -> dict[str, tuple[float, float, float, float, float, float, float]] | None:
    """Parse NSE sec_bhavdata_full CSV for EQ/BE cash stocks.

    When expected_date is provided, rejects files whose DATE1 column does not
    match (NSE archives return HTTP 200 with the previous day's file on holidays).
    Returns {symbol: (open, high, low, close, prev_close, qty, turnover_lacs)}.
    """
    lines = text.splitlines()
    if not lines or not lines[0].lstrip().upper().startswith("SYMBOL"):
        return None
    reader = csv.reader(lines)
    header = [h.strip().upper() for h in next(reader)]
    try:
        ix = {
            k: header.index(k)
            for k in ("SYMBOL", "SERIES", "PREV_CLOSE", "OPEN_PRICE", "HIGH_PRICE", "LOW_PRICE", "CLOSE_PRICE", "TTL_TRD_QNTY", "TURNOVER_LACS")
        }
    except ValueError:
        return None
    date_ix = header.index("DATE1") if "DATE1" in header else None

    out: dict[str, tuple[float, float, float, float, float, float, float]] = {}
    max_ix = max(ix.values())
    date_checked = expected_date is None
    for row in reader:
        if len(row) <= max_ix:
            continue
        if not date_checked:
            if date_ix is None or len(row) <= date_ix:
                return None
            file_date = _parse_csv_date(row[date_ix])
            if file_date is None:
                continue
            if file_date != expected_date:
                log(f"  Skipping holiday/stale bhavcopy for {expected_date.isoformat()} (CSV DATE1={file_date.isoformat()})")
                return None
            date_checked = True
        ser = row[ix["SERIES"]].strip().upper()
        if ser not in {"EQ", "BE"}:
            continue
        sym = row[ix["SYMBOL"]].strip().upper()
        if not sym:
            continue
        # Prefer EQ over BE if both ever appear on the same day
        if sym in out and ser != "EQ":
            continue
        try:
            op = float(row[ix["OPEN_PRICE"]].strip())
            hi = float(row[ix["HIGH_PRICE"]].strip())
            lo = float(row[ix["LOW_PRICE"]].strip())
            cl = float(row[ix["CLOSE_PRICE"]].strip())
            pv = float(row[ix["PREV_CLOSE"]].strip())
            qt = float(row[ix["TTL_TRD_QNTY"]].strip())
            tv = float(row[ix["TURNOVER_LACS"]].strip())
        except ValueError:
            continue
        if cl <= 0 or pv <= 0:
            continue
        out[sym] = (op, hi, lo, cl, pv, qt, tv)
    return out if (date_checked and len(out) >= 200) else None


def fetch_bhavcopy(day: dt.date, session: requests.Session | None = None) -> dict[str, tuple[float, float, float, float, float, float, float]] | None:
    sess = session or get_thread_session()
    stamp = day.strftime("%d%m%Y")
    for tpl in BHAV_URLS:
        url = tpl.format(d=stamp)
        for attempt in range(2):
            try:
                r = sess.get(url, timeout=18)
            except requests.RequestException:
                time.sleep(0.5 * (attempt + 1))
                continue
            if r.status_code == 404:
                break
            if r.status_code == 200:
                parsed = parse_bhavcopy_csv(r.text, expected_date=day)
                if parsed:
                    return parsed
                break
            time.sleep(0.3)
    return None


def fetch_bhav_batch(dates: list[dt.date], max_workers: int = 12) -> dict[str, dict]:
    """Download multiple NSE Bhavcopies in parallel; returns {iso_date: parsed_dict}."""
    results: dict[str, dict] = {}
    total = len(dates)
    done = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = {pool.submit(fetch_bhavcopy, d): d for d in dates}
        for fut in as_completed(futs):
            d = futs[fut]
            done += 1
            try:
                res = fut.result()
                if res:
                    results[d.isoformat()] = res
            except Exception:
                pass
            if done % 100 == 0 or done == total:
                log(f"  Fetched {done}/{total} dates ({len(results)} trading days found)")
    return results


def fetch_fno_symbols(session: requests.Session) -> set[str]:
    """Fetch active NSE F&O equity underlyings from fo_mktlots.csv."""
    try:
        r = session.get(FNO_LOTS_URL, timeout=15)
        if r.status_code == 200:
            out: set[str] = set()
            reader = csv.reader(io.StringIO(r.text))
            header = next(reader, [])
            sym_idx = 1 if len(header) > 1 else 0
            for row in reader:
                if len(row) <= sym_idx:
                    continue
                sym = row[sym_idx].strip().upper()
                if sym and sym not in {"SYMBOL", "NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"}:
                    out.add(sym)
            if len(out) > 100:
                return out
    except requests.RequestException:
        pass
    return set()


def fetch_sector_map(session: requests.Session) -> dict[str, str]:
    """Fetch symbol -> NSE industry mapping from Nifty Total Market (fallback Nifty 500 or cached JSON)."""
    mapping: dict[str, str] = {}
    for url in SECTOR_CSV_URLS:
        try:
            r = session.get(url, timeout=15)
            if r.status_code == 200 and "Symbol" in r.text and "Industry" in r.text:
                reader = csv.DictReader(io.StringIO(r.text))
                for row in reader:
                    sym = (row.get("Symbol") or "").strip().upper()
                    ind = (row.get("Industry") or "").strip()
                    if sym and ind:
                        mapping.setdefault(sym, ind)
                if len(mapping) >= 450:
                    CACHE_DIR.mkdir(parents=True, exist_ok=True)
                    SECTORS_CACHE_PATH.write_text(json.dumps(mapping, indent=1, sort_keys=True), encoding="utf-8")
                    return mapping
        except requests.RequestException:
            continue
    if SECTORS_CACHE_PATH.exists():
        return json.loads(SECTORS_CACHE_PATH.read_text(encoding="utf-8"))
    return mapping


def logit100(val: float) -> float:
    c = min(max(val, 1e-4), 99.9999)
    return math.log(c / (100.0 - c))


def compute_em_and_xp(history_records: list[dict]) -> None:
    """Populate decoded EM and XP score fields in place across chronological daily records."""
    z_state: float | None = None
    xp_prev: float | None = None
    p45_hist: list[float] = []
    m45_hist: list[float] = []

    for rec in history_records:
        mbi = rec["mbi"]
        p45 = mbi["p45p"]
        m45 = mbi["p45m"]
        p10 = mbi["p10p"]
        p20 = mbi["p20p"]
        p45_hist.append(p45)
        m45_hist.append(m45)

        # Decoded EM (Two-Tier 9-day Follow-Through Logistic formula)
        if len(p45_hist) >= 9:
            s4p = (0.1843 * p45_hist[-1] + sum(p45_hist[-9:-1])) / 8.1843
        else:
            w0 = 0.1843
            rest = p45_hist[:-1]
            s4p = (w0 * p45_hist[-1] + sum(rest)) / (w0 + len(rest))
        s4p = max(s4p, 1e-4)
        s4m = max(sum(m45_hist[-3:]) / len(m45_hist[-3:]), 1e-4)
        z_em = (
            -2.58498
            + 1.16965 * math.log(s4p)
            - 0.03223 * math.log(s4m + 0.5)
            - 2.43739 * (p10 / 100.0)
            + 0.93461 * logit100(p10)
            + 0.19605 * (p20 / 100.0)
        )
        em_val = round(100.0 / (1.0 + math.exp(-max(min(z_em, 20.0), -20.0))), 2)
        mbi["em"] = em_val

        # XP Reference Formula
        if z_state is None:
            z_state = max(p45, 0.05)
        else:
            z_state = 0.162 * p45 + 0.838 * z_state
        if xp_prev is None:
            xp_prev = em_val
        else:
            lxp = (
                0.59 * math.log(max(xp_prev, 0.1))
                + 0.47 * math.log(max(z_state, 0.05))
                + 0.20 * logit100(p10)
                + 0.33
                - 0.07 * math.log(max(m45, 0.05))
                - 0.08 * logit100(p20)
            )
            xp_prev = math.exp(max(min(lxp, 6.0), -4.0))
        mbi["xp"] = round(xp_prev, 2)


class RollingMarketEngine:
    """Maintains split-adjusted rolling EOD arrays, weekly EMAs, and breadth accumulators."""

    def __init__(self, symbols: list[str], keep_days: int = DAILY_ROLLING_KEEP, preserve_order: bool = False) -> None:
        self.keep_days = keep_days
        self.symbols = list(symbols) if preserve_order else sorted(set(symbols))
        self.sym_to_idx = {s: i for i, s in enumerate(self.symbols)}
        n = len(self.symbols)

        self.dates: list[str] = []
        self.O = np.full((keep_days, n), np.nan, dtype=np.float32)
        self.H = np.full((keep_days, n), np.nan, dtype=np.float32)
        self.L = np.full((keep_days, n), np.nan, dtype=np.float32)
        self.C = np.full((keep_days, n), np.nan, dtype=np.float32)
        self.T = np.zeros((keep_days, n), dtype=np.float32)  # turnover in lacs
        self.raw_last_close = np.full(n, np.nan, dtype=np.float32)

        # Daily 10-day EMA per stock (recursive)
        self.ema10d = np.full(n, np.nan, dtype=np.float32)
        # Daily 20-day EMA per stock (recursive, for MR 20)
        self.ema20d = np.full(n, np.nan, dtype=np.float32)

        # Weekly EMAs per stock (updated at ISO week rollovers & evaluated on latest week close)
        self.cur_week: tuple[int, int] | None = None
        self.cur_week_close = np.full(n, np.nan, dtype=np.float32)
        self.w_emas = np.full((len(WEEKLY_PERIODS), n), np.nan, dtype=np.float32)
        self.prev_week_w_emas = np.full((len(WEEKLY_PERIODS), n), np.nan, dtype=np.float32)
        self.prev_week_high = np.full(n, np.nan, dtype=np.float32)
        self.prev_week_low = np.full(n, np.nan, dtype=np.float32)
        self.cur_week_high = np.full(n, np.nan, dtype=np.float32)
        self.cur_week_low = np.full(n, np.nan, dtype=np.float32)
        # Rolling 52-week weekly high/low ring buffer (52 completed weeks)
        self.wk_H = np.full((52, n), np.nan, dtype=np.float32)
        self.wk_L = np.full((52, n), np.nan, dtype=np.float32)
        self.wk_count = 0

        # Rolling history of breadth series needed for smoothed counts & 10-DCR
        self.hist_c_ma = []      # list of [c5, c10, c20, c50]
        self.hist_b4_s4 = []     # list of (b4, s4) Stockbee counts
        self.hist_20ab = []      # list of (above20, below20)
        self.hist_50ab = []      # list of (above50, below50)
        self.hist_mkt_turn = []  # total daily cash turnover (lacs)
        self.count = 0

    def ensure_symbols(self, new_syms: set[str]) -> None:
        missing = sorted(s for s in new_syms if s not in self.sym_to_idx)
        if not missing:
            return
        k = len(missing)
        old_n = len(self.symbols)
        for idx_offset, sym in enumerate(missing):
            self.sym_to_idx[sym] = old_n + idx_offset
        self.symbols.extend(missing)

        def pad2(arr: np.ndarray, fill: float) -> np.ndarray:
            extra = np.full((arr.shape[0], k), fill, dtype=arr.dtype)
            return np.hstack([arr, extra])

        def pad1(arr: np.ndarray, fill: float) -> np.ndarray:
            extra = np.full(k, fill, dtype=arr.dtype)
            return np.concatenate([arr, extra])

        self.O = pad2(self.O, np.nan)
        self.H = pad2(self.H, np.nan)
        self.L = pad2(self.L, np.nan)
        self.C = pad2(self.C, np.nan)
        self.T = pad2(self.T, 0.0)
        self.raw_last_close = pad1(self.raw_last_close, np.nan)
        self.ema10d = pad1(self.ema10d, np.nan)
        self.ema20d = pad1(self.ema20d, np.nan)
        self.cur_week_close = pad1(self.cur_week_close, np.nan)
        self.w_emas = pad2(self.w_emas, np.nan)
        self.prev_week_w_emas = pad2(self.prev_week_w_emas, np.nan)
        self.prev_week_high = pad1(self.prev_week_high, np.nan)
        self.prev_week_low = pad1(self.prev_week_low, np.nan)
        self.cur_week_high = pad1(self.cur_week_high, np.nan)
        self.cur_week_low = pad1(self.cur_week_low, np.nan)
        self.wk_H = pad2(self.wk_H, np.nan)
        self.wk_L = pad2(self.wk_L, np.nan)

    def _finalize_week(self) -> None:
        """Commit completed week into 52-week buffer and update base weekly EMAs."""
        valid = np.isfinite(self.cur_week_close)
        if not np.any(valid):
            return
        for wi, p in enumerate(WEEKLY_PERIODS):
            alpha = 2.0 / (p + 1.0)
            prev_e = self.w_emas[wi]
            init_m = valid & ~np.isfinite(prev_e)
            upd_m = valid & np.isfinite(prev_e)
            self.w_emas[wi, init_m] = self.cur_week_close[init_m]
            self.w_emas[wi, upd_m] = alpha * self.cur_week_close[upd_m] + (1.0 - alpha) * prev_e[upd_m]

        if self.wk_count < 52:
            self.wk_H[self.wk_count] = self.cur_week_high
            self.wk_L[self.wk_count] = self.cur_week_low
            self.wk_count += 1
        else:
            self.wk_H[:-1] = self.wk_H[1:]
            self.wk_L[:-1] = self.wk_L[1:]
            self.wk_H[-1] = self.cur_week_high
            self.wk_L[-1] = self.cur_week_low

        self.prev_week_w_emas[:] = self.w_emas
        self.cur_week_close.fill(np.nan)
        self.cur_week_high.fill(np.nan)
        self.cur_week_low.fill(np.nan)

    def step_weekly_only(self, d_str: str, bhav: dict) -> None:
        """Lightweight weekly close ingestion for pre-daily 200W EMA warm-up."""
        self.ensure_symbols(set(bhav.keys()))
        d_obj = dt.date.fromisoformat(d_str)
        iso = d_obj.isocalendar()
        wk = (iso.year, iso.week)
        if self.cur_week is not None and wk != self.cur_week:
            self._finalize_week()
        self.cur_week = wk

        for sym, (op, hi, lo, cl, pv, qt, tv) in bhav.items():
            idx = self.sym_to_idx[sym]
            prev_raw = self.raw_last_close[idx]
            if np.isfinite(prev_raw) and prev_raw > 0 and abs(pv / prev_raw - 1.0) > 0.015:
                fac = pv / prev_raw
                self.w_emas[:, idx] *= fac
                self.prev_week_w_emas[:, idx] *= fac
                self.wk_H[:, idx] *= fac
                self.wk_L[:, idx] *= fac
                if np.isfinite(self.cur_week_close[idx]):
                    self.cur_week_close[idx] *= fac
                if np.isfinite(self.cur_week_high[idx]):
                    self.cur_week_high[idx] *= fac
                if np.isfinite(self.cur_week_low[idx]):
                    self.cur_week_low[idx] *= fac
            self.raw_last_close[idx] = cl
            self.cur_week_close[idx] = cl
            self.cur_week_high[idx] = hi if not np.isfinite(self.cur_week_high[idx]) else max(self.cur_week_high[idx], hi)
            self.cur_week_low[idx] = lo if not np.isfinite(self.cur_week_low[idx]) else min(self.cur_week_low[idx], lo)

    def step_daily(
        self,
        d_str: str,
        bhav: dict,
        fno_syms: set[str],
        compute_output: bool = True,
    ) -> dict | None:
        """Advance rolling matrices by 1 trading session and optionally compute breadth metrics."""
        self.ensure_symbols(set(bhav.keys()))
        n = len(self.symbols)
        d_obj = dt.date.fromisoformat(d_str)
        iso = d_obj.isocalendar()
        wk = (iso.year, iso.week)
        if self.cur_week is not None and wk != self.cur_week:
            self._finalize_week()
        self.cur_week = wk

        # Shift rolling window if full
        if self.count < self.keep_days:
            pos = self.count
            self.count += 1
        else:
            self.O[:-1] = self.O[1:]
            self.H[:-1] = self.H[1:]
            self.L[:-1] = self.L[1:]
            self.C[:-1] = self.C[1:]
            self.T[:-1] = self.T[1:]
            pos = self.keep_days - 1
        self.dates.append(d_str)
        if len(self.dates) > self.keep_days:
            self.dates = self.dates[-self.keep_days:]

        # Forward-fill non-traded stocks' adjusted close/EMA gracefully; clear today's O/H/L/T first
        self.O[pos].fill(np.nan)
        self.H[pos].fill(np.nan)
        self.L[pos].fill(np.nan)
        self.C[pos].fill(np.nan)
        self.T[pos].fill(0.0)

        traded_mask = np.zeros(n, dtype=bool)
        pv_arr = np.full(n, np.nan, dtype=np.float32)

        for sym, (op, hi, lo, cl, pv, qt, tv) in bhav.items():
            idx = self.sym_to_idx[sym]
            traded_mask[idx] = True
            pv_arr[idx] = pv
            prev_raw = self.raw_last_close[idx]
            if np.isfinite(prev_raw) and prev_raw > 0 and abs(pv / prev_raw - 1.0) > 0.015:
                fac = np.float32(pv / prev_raw)
                if pos > 0:
                    self.O[:pos, idx] *= fac
                    self.H[:pos, idx] *= fac
                    self.L[:pos, idx] *= fac
                    self.C[:pos, idx] *= fac
                if np.isfinite(self.ema10d[idx]):
                    self.ema10d[idx] *= fac
                if np.isfinite(self.ema20d[idx]):
                    self.ema20d[idx] *= fac
                self.w_emas[:, idx] *= fac
                self.prev_week_w_emas[:, idx] *= fac
                self.wk_H[:, idx] *= fac
                self.wk_L[:, idx] *= fac
                if np.isfinite(self.cur_week_close[idx]):
                    self.cur_week_close[idx] *= fac
                if np.isfinite(self.cur_week_high[idx]):
                    self.cur_week_high[idx] *= fac
                if np.isfinite(self.cur_week_low[idx]):
                    self.cur_week_low[idx] *= fac

            self.O[pos, idx] = op
            self.H[pos, idx] = hi
            self.L[pos, idx] = lo
            self.C[pos, idx] = cl
            self.T[pos, idx] = tv
            self.raw_last_close[idx] = cl
            self.cur_week_close[idx] = cl
            self.cur_week_high[idx] = hi if not np.isfinite(self.cur_week_high[idx]) else max(self.cur_week_high[idx], hi)
            self.cur_week_low[idx] = lo if not np.isfinite(self.cur_week_low[idx]) else min(self.cur_week_low[idx], lo)

        # Update daily EMAs (10D & 20D) for traded stocks
        c_now = self.C[pos]
        for period, ema_arr in ((10, self.ema10d), (20, self.ema20d)):
            alpha = 2.0 / (period + 1.0)
            init_m = traded_mask & ~np.isfinite(ema_arr)
            upd_m = traded_mask & np.isfinite(ema_arr)
            ema_arr[init_m] = c_now[init_m]
            ema_arr[upd_m] = alpha * c_now[upd_m] + (1.0 - alpha) * ema_arr[upd_m]

        # Track market cash turnover for Kedia Volume impulse
        mkt_turn = float(np.sum(self.T[pos, traded_mask]))
        self.hist_mkt_turn.append(mkt_turn)
        if len(self.hist_mkt_turn) > 60:
            self.hist_mkt_turn = self.hist_mkt_turn[-60:]

        # Active cash universe (traded today, Rs 10..20,000, positive turnover)
        o_now = self.O[pos]
        h_now = self.H[pos]
        l_now = self.L[pos]
        t_now = self.T[pos]
        univ = traded_mask & (c_now >= 10.0) & (c_now <= 20000.0) & (t_now > 0)
        u_cnt = int(np.sum(univ))
        if u_cnt < 100:
            return None

        # Precompute SMA counts using available trailing rows up to pos+1
        C_sub = self.C[: pos + 1]
        H_sub = self.H[: pos + 1]
        L_sub = self.L[: pos + 1]

        def sma_vals(win: int) -> tuple[np.ndarray, np.ndarray]:
            w = min(win, C_sub.shape[0])
            sub = C_sub[-w:]
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)
                mean_v = np.nanmean(sub, axis=0)
            ok_cnt = np.sum(np.isfinite(sub), axis=0) >= max(1, int(win * 0.7))
            return mean_v, ok_cnt

        sma5, ok5 = sma_vals(5)
        sma10, ok10 = sma_vals(10)
        sma20, ok20 = sma_vals(20)
        sma50, ok50 = sma_vals(50)
        sma200, ok200 = sma_vals(200)

        c5_abv = int(np.sum(univ & ok5 & (c_now > sma5)))
        c10_abv = int(np.sum(univ & ok10 & (c_now > sma10)))
        c20_abv = int(np.sum(univ & ok20 & (c_now > sma20)))
        c50_abv = int(np.sum(univ & ok50 & (c_now > sma50)))
        c200_abv = int(np.sum(univ & ok200 & (c_now > sma200)))
        c10_bel = int(np.sum(univ & ok10 & (c_now < sma10)))
        c20_bel = int(np.sum(univ & ok20 & (c_now < sma20)))
        c50_bel = int(np.sum(univ & ok50 & (c_now < sma50)))
        c200_bel = int(np.sum(univ & ok200 & (c_now < sma200)))
        ce20_abv = int(np.sum(univ & ok20 & (c_now > self.ema20d)))

        self.hist_c_ma.append((c5_abv, c10_abv, c20_abv, c50_abv))
        if len(self.hist_c_ma) > 60:
            self.hist_c_ma = self.hist_c_ma[-60:]
        self.hist_20ab.append((c20_abv, c20_bel))
        self.hist_50ab.append((c50_abv, c50_bel))
        if len(self.hist_20ab) > 20:
            self.hist_20ab = self.hist_20ab[-20:]
        if len(self.hist_50ab) > 20:
            self.hist_50ab = self.hist_50ab[-20:]

        # Stockbee 4% liquid filter: Close >= 20, Close <= 20000, and 20D avg turnover >= 25 Lacs
        w_t = min(20, pos + 1)
        avg_turn20 = np.mean(self.T[pos + 1 - w_t : pos + 1], axis=0)
        sb_univ = traded_mask & (c_now >= 20.0) & (c_now <= 20000.0) & (avg_turn20 >= 25.0)
        pct_chg = (c_now / pv_arr - 1.0) * 100.0
        b4 = int(np.sum(sb_univ & (pct_chg >= 4.0)))
        s4 = int(np.sum(sb_univ & (pct_chg <= -4.0)))
        self.hist_b4_s4.append((b4, s4))
        if len(self.hist_b4_s4) > 20:
            self.hist_b4_s4 = self.hist_b4_s4[-20:]

        if not compute_output:
            return None

        # Smoothed MA counts (last N days mean of count above N-DMA)
        def smooth_cnt(col_i: int, win: int) -> float:
            vals = [r[col_i] for r in self.hist_c_ma[-win:]]
            return round(sum(vals) / len(vals), 1)

        def dcr10(pair_hist: list[tuple[int, int]]) -> float:
            tail = pair_hist[-10:]
            up = sum(x[0] for x in tail)
            dn = sum(x[1] for x in tail)
            return round(up / max(dn, 1), 2)

        # MBI % fields
        p45p = round(100.0 * np.sum(univ & (pct_chg >= 4.5)) / u_cnt, 2)
        p45m = round(100.0 * np.sum(univ & (pct_chg <= -4.5)) / u_cnt, 2)
        r45 = round((p45p / max(p45m, 0.05)) * 100.0, 1)

        # Rejection % in +4% stocks: 100 * (High - Close)/(High - Low)
        up4_mask = univ & (pct_chg >= 4.0)
        up4_pct = round(100.0 * np.sum(up4_mask) / u_cnt, 2)
        hl_span = h_now - l_now
        rej_mask = up4_mask & (hl_span > 0)
        rej_val = round(float(np.mean(100.0 * (h_now[rej_mask] - c_now[rej_mask]) / hl_span[rej_mask])), 2) if np.any(rej_mask) else 0.0

        # F&O F10 / F20 / F50
        fno_mask = np.zeros(n, dtype=bool)
        for fsym in fno_syms:
            fi = self.sym_to_idx.get(fsym)
            if fi is not None:
                fno_mask[fi] = True
        fno_active = univ & fno_mask
        fn_cnt = max(int(np.sum(fno_active)), 1)
        f10 = round(100.0 * np.sum(fno_active & ok10 & (c_now > sma10)) / fn_cnt, 2)
        f20 = round(100.0 * np.sum(fno_active & ok20 & (c_now > sma20)) / fn_cnt, 2)
        f50 = round(100.0 * np.sum(fno_active & ok50 & (c_now > sma50)) / fn_cnt, 2)

        # 52W / 1Q / 1M High & Low checks (up to 252, 65, 20 trading days)
        def roll_max_min(arr: np.ndarray, win: int, is_max: bool) -> np.ndarray:
            w = min(win, arr.shape[0])
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)
                return np.nanmax(arr[-w:], axis=0) if is_max else np.nanmin(arr[-w:], axis=0)

        bars_avail = np.sum(np.isfinite(C_sub[-min(252, C_sub.shape[0]):]), axis=0)
        ok_1y = bars_avail >= 120
        ok_1q = bars_avail >= 35
        ok_1m = bars_avail >= 10

        h252 = roll_max_min(H_sub, 252, True)
        l252 = roll_max_min(L_sub, 252, False)
        h65 = roll_max_min(H_sub, 65, True)
        l65 = roll_max_min(L_sub, 65, False)
        h20 = roll_max_min(H_sub, 20, True)
        l20 = roll_max_min(L_sub, 20, False)

        yc_nh = int(np.sum(univ & ok_1y & (h_now >= h252 - 1e-4)))
        yc_nl = int(np.sum(univ & ok_1y & (l_now <= l252 + 1e-4)))
        y_nh = round(100.0 * yc_nh / u_cnt, 2)
        y_nl = round(100.0 * yc_nl / u_cnt, 2)
        q_nh = round(100.0 * np.sum(univ & ok_1q & (h_now >= h65 - 1e-4)) / u_cnt, 2)
        q_nl = round(100.0 * np.sum(univ & ok_1q & (l_now <= l65 + 1e-4)) / u_cnt, 2)
        m_nh = round(100.0 * np.sum(univ & ok_1m & (h_now >= h20 - 1e-4)) / u_cnt, 2)
        m_nl = round(100.0 * np.sum(univ & ok_1m & (l_now <= l20 + 1e-4)) / u_cnt, 2)

        # Weekly NH - NL (including current developing week High/Low vs trailing 51 completed weeks)
        if self.wk_count > 0:
            w_take = min(51, self.wk_count)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)
                wh52 = np.fmax(np.nanmax(self.wk_H[self.wk_count - w_take : self.wk_count], axis=0), self.cur_week_high)
                wl52 = np.fmin(np.nanmin(self.wk_L[self.wk_count - w_take : self.wk_count], axis=0), self.cur_week_low)
            w_nh = 100.0 * np.sum(univ & (self.cur_week_high >= wh52 - 1e-4)) / u_cnt
            w_nl = 100.0 * np.sum(univ & (self.cur_week_low <= wl52 + 1e-4)) / u_cnt
            w_net = round(w_nh - w_nl, 2)
        else:
            w_net = round(y_nh - y_nl, 2)

        # Stockbee Q25, M25, M50, 34/13
        cmin65 = roll_max_min(C_sub, 65, False)
        cmax65 = roll_max_min(C_sub, 65, True)
        cmin34 = roll_max_min(C_sub, 34, False)
        cmax34 = roll_max_min(C_sub, 34, True)
        q25b = int(np.sum(sb_univ & (c_now >= cmin65 * 1.25)))
        q25s = int(np.sum(sb_univ & (c_now <= cmax65 * 0.75)))
        b34 = int(np.sum(sb_univ & (c_now >= cmin34 * 1.13)))
        s34 = int(np.sum(sb_univ & (c_now <= cmax34 * 0.87)))

        if pos >= 20:
            c20_ago = self.C[pos - 20]
            m25_ok = sb_univ & np.isfinite(c20_ago) & (c20_ago > 0)
            m25b = int(np.sum(m25_ok & (c_now >= c20_ago * 1.25)))
            m25s = int(np.sum(m25_ok & (c_now <= c20_ago * 0.75)))
            m50b = int(np.sum(m25_ok & (c_now >= c20_ago * 1.50)))
            m50s = int(np.sum(m25_ok & (c_now <= c20_ago * 0.50)))
        else:
            m25b = m25s = m50b = m50s = 0

        r5_tail = self.hist_b4_s4[-5:]
        r5 = round(sum(x[0] for x in r5_tail) / max(sum(x[1] for x in r5_tail), 1), 2)
        r10 = dcr10(self.hist_b4_s4)

        # MBM 2.0 Velocity, Extension & Proximity
        if pos >= 5:
            c5_ago = self.C[pos - 5]
            u5_ok = univ & np.isfinite(c5_ago) & (c5_ago > 0)
            u15_5d = round(100.0 * np.sum(u5_ok & (c_now >= c5_ago * 1.15)) / u_cnt, 2)
            d10_5d = round(100.0 * np.sum(u5_ok & (c_now <= c5_ago * 0.90)) / u_cnt, 2)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)
                h5_max = np.nanmax(H_sub[-5:], axis=0)
                l5_min = np.nanmin(L_sub[-5:], axis=0)
            rng5 = round(100.0 * np.sum(univ & ((h5_max - l5_min) / np.maximum(l5_min, 1e-4) >= 0.10)) / u_cnt, 2)
        else:
            u15_5d = d10_5d = rng5 = 0.0

        rng3 = round(100.0 * np.sum(univ & ((h_now - l_now) / pv_arr >= 0.03)) / u_cnt, 2)
        ext10p = round(100.0 * np.sum(univ & (c_now >= self.ema10d * 1.10)) / u_cnt, 2)
        ext10m = round(100.0 * np.sum(univ & (c_now <= self.ema10d * 0.90)) / u_cnt, 2)

        if pos >= 1:
            c20_prev_hi = roll_max_min(C_sub[:-1], 20, True)
            c20_prev_lo = roll_max_min(C_sub[:-1], 20, False)
            bo20 = round(100.0 * np.sum(univ & (c_now > c20_prev_hi)) / u_cnt, 2)
            bd20 = round(100.0 * np.sum(univ & (c_now < c20_prev_lo)) / u_cnt, 2)
        else:
            bo20 = bd20 = 0.0

        upc = round(100.0 * np.sum(univ & (c_now > o_now)) / u_cnt, 2)
        dnc = round(100.0 * np.sum(univ & (c_now < o_now)) / u_cnt, 2)
        adv = round(100.0 * np.sum(univ & (c_now > pv_arr)) / u_cnt, 2)

        turn_sma20 = sum(self.hist_mkt_turn[-20:]) / len(self.hist_mkt_turn[-20:])
        vol_imp = round(mkt_turn / max(turn_sma20, 1.0), 2)

        p15h = round(100.0 * np.sum(univ & ok_1y & (c_now >= h252 * 0.85)) / u_cnt, 2)
        p15l = round(100.0 * np.sum(univ & ok_1y & (c_now <= l252 * 1.15)) / u_cnt, 2)
        p30h = round(100.0 * np.sum(univ & ok_1y & (c_now >= h252 * 0.70)) / u_cnt, 2)
        p30l = round(100.0 * np.sum(univ & ok_1y & (c_now <= l252 * 1.30)) / u_cnt, 2)

        return {
            "d": d_str,
            "u": u_cnt,
            "ma": [
                round(100.0 * c5_abv / u_cnt, 2),
                round(100.0 * c10_abv / u_cnt, 2),
                round(100.0 * c20_abv / u_cnt, 2),
                round(100.0 * c50_abv / u_cnt, 2),
                round(100.0 * c200_abv / u_cnt, 2),
                round(100.0 * ce20_abv / u_cnt, 2),
            ],
            "mac": [c5_abv, c10_abv, c20_abv, c50_abv, c200_abv],
            "mas": [
                smooth_cnt(0, 5),
                smooth_cnt(1, 10),
                smooth_cnt(2, 20),
                smooth_cnt(3, 50),
            ],
            "dcr": [r10, dcr10(self.hist_20ab), dcr10(self.hist_50ab)],
            "mbi": {
                "p45p": p45p,
                "p45m": p45m,
                "r45": r45,
                "p10p": round(100.0 * c10_abv / u_cnt, 2),
                "p10m": round(100.0 * c10_bel / u_cnt, 2),
                "p20p": round(100.0 * c20_abv / u_cnt, 2),
                "p20m": round(100.0 * c20_bel / u_cnt, 2),
                "p50p": round(100.0 * c50_abv / u_cnt, 2),
                "p50m": round(100.0 * c50_bel / u_cnt, 2),
                "p200p": round(100.0 * c200_abv / u_cnt, 2),
                "p200m": round(100.0 * c200_bel / u_cnt, 2),
                "wh52": y_nh,
                "wl52": y_nl,
                "f10": f10,
                "f20": f20,
                "f50": f50,
                "rej": rej_val,
                "up4": up4_pct,
            },
            "sb": {
                "b4": b4,
                "s4": s4,
                "r5": r5,
                "r10": r10,
                "q25b": q25b,
                "q25s": q25s,
                "q25r": round(q25b / max(q25s, 1), 2),
                "m25b": m25b,
                "m25s": m25s,
                "m50b": m50b,
                "m50s": m50s,
                "b34": b34,
                "s34": s34,
            },
            "vel": {
                "netb": round(p45p - p45m, 2),
                "rng3": rng3,
                "rng5": rng5,
                "vol_imp": vol_imp,
                "u15_5d": u15_5d,
                "d10_5d": d10_5d,
                "ext10p": ext10p,
                "ext10m": ext10m,
                "bo20": bo20,
                "bd20": bd20,
                "upc": upc,
                "dnc": dnc,
                "adv": adv,
                "p15h": p15h,
                "p15l": p15l,
                "p30h": p30h,
                "p30l": p30l,
            },
            "nh": {
                "y_nh": y_nh,
                "y_nl": y_nl,
                "y_net": round(y_nh - y_nl, 2),
                "q_nh": q_nh,
                "q_nl": q_nl,
                "q_net": round(q_nh - q_nl, 2),
                "m_nh": m_nh,
                "m_nl": m_nl,
                "m_net": round(m_nh - m_nl, 2),
                "w_net": w_net,
                "yc_nh": yc_nh,
                "yc_nl": yc_nl,
            },
        }

    def compute_sectors(self, sector_map: dict[str, str]) -> list[dict]:
        """Compute % of sector constituents above live 10/20/50/100/150/200 Weekly EMAs."""
        if not self.dates or not sector_map:
            return []
        # Use latest live close (cur_week_close) against live weekly EMAs computed as of cur_week_close
        c_wk = self.cur_week_close
        live_emas = self.prev_week_w_emas.copy()
        valid = np.isfinite(c_wk) & (c_wk > 0)
        for wi, p in enumerate(WEEKLY_PERIODS):
            alpha = 2.0 / (p + 1.0)
            init_m = valid & ~np.isfinite(live_emas[wi])
            upd_m = valid & np.isfinite(live_emas[wi])
            live_emas[wi, init_m] = c_wk[init_m]
            live_emas[wi, upd_m] = alpha * c_wk[upd_m] + (1.0 - alpha) * live_emas[wi, upd_m]

        by_sec: dict[str, list[int]] = {}
        for sym, ind in sector_map.items():
            idx = self.sym_to_idx.get(sym)
            if idx is not None and valid[idx]:
                by_sec.setdefault(ind, []).append(idx)

        out = []
        for ind, idxs in by_sec.items():
            if len(idxs) < 2:
                continue
            arr_i = np.array(idxs, dtype=np.int32)
            cs = c_wk[arr_i]
            row: dict[str, object] = {"sector": ind, "count": len(idxs)}
            for wi, p in enumerate(WEEKLY_PERIODS):
                es = live_emas[wi, arr_i]
                ok = np.isfinite(es)
                row[f"w{p}"] = round(100.0 * float(np.sum(ok & (cs > es))) / max(int(np.sum(ok)), 1), 2)
            out.append(row)
        out.sort(key=lambda r: (-float(r["w10"]), -float(r["w20"]), str(r["sector"])))
        return out

    def compute_cap_ema(self, mcap_map: dict[str, float]) -> dict | None:
        """Compute 10/20/50/200 EMA breadth across <5K, 5K-50K, and >50K Cr market-cap buckets."""
        if not self.dates or self.count <= 0 or not mcap_map:
            return None
        C_sub = self.C[: self.count].astype(np.float64)
        c_now = C_sub[-1]

        buckets = [
            {"id": "lt5k", "label": "Below 5,000 Cr", "short": "< 5K Cr", "sub": "Small & Micro Cap", "min": 0.0, "max": 5000.0},
            {"id": "b5k_50k", "label": "5,000 – 50,000 Cr", "short": "5K–50K Cr", "sub": "Mid Cap", "min": 5000.0, "max": 50000.0},
            {"id": "gt50k", "label": "Above 50,000 Cr", "short": "> 50K Cr", "sub": "Large Cap", "min": 50000.0, "max": float("inf")},
        ]
        stats = {
            b["id"]: {"n": 0, "c": {p: 0 for p in CAP_EMA_PERIODS}, "el": {p: 0 for p in CAP_EMA_PERIODS}}
            for b in buckets
        }

        def _col_ema(col: np.ndarray, period: int) -> float | None:
            vals = col[np.isfinite(col) & (col > 0)]
            if len(vals) < period:
                return None
            alpha = 2.0 / (period + 1.0)
            ema_val = float(np.mean(vals[:period]))
            for v in vals[period:]:
                ema_val = alpha * float(v) + (1.0 - alpha) * ema_val
            return ema_val

        for j, sym in enumerate(self.symbols):
            px = float(c_now[j])
            if not np.isfinite(px) or px <= 0:
                continue
            mc = mcap_map.get(sym)
            if not isinstance(mc, (int, float)) or mc <= 0:
                continue
            bid = "lt5k" if mc < 5000.0 else ("b5k_50k" if mc <= 50000.0 else "gt50k")
            st = stats[bid]
            st["n"] += 1
            col = C_sub[:, j]
            for p in CAP_EMA_PERIODS:
                em = _col_ema(col, p)
                if em is not None:
                    st["el"][p] += 1
                    if px > em:
                        st["c"][p] += 1

        out_buckets = []
        total_classified = 0
        for b in buckets:
            st = stats[b["id"]]
            n = st["n"]
            total_classified += n
            emas = {}
            for p in CAP_EMA_PERIODS:
                cnt = st["c"][p]
                el = st["el"][p]
                emas[str(p)] = {
                    "c": cnt,
                    "el": el,
                    "p": round(100.0 * cnt / n, 1) if n > 0 else 0.0,
                    "pe": round(100.0 * cnt / el, 1) if el > 0 else 0.0,
                }
            out_buckets.append({
                "id": b["id"],
                "label": b["label"],
                "short": b["short"],
                "sub": b["sub"],
                "n": n,
                "ema": emas,
            })

        return {
            "date": self.dates[-1],
            "total": total_classified,
            "periods": list(CAP_EMA_PERIODS),
            "buckets": out_buckets,
        }

    def save_state(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        k = self.count
        np.savez_compressed(
            path,
            symbols=np.array(self.symbols, dtype=object),
            dates=np.array(self.dates, dtype=object),
            O=self.O[:k],
            H=self.H[:k],
            L=self.L[:k],
            C=self.C[:k],
            T=self.T[:k],
            raw_last_close=self.raw_last_close,
            ema10d=self.ema10d,
            ema20d=self.ema20d,
            cur_week=np.array(list(self.cur_week) if self.cur_week else [-1, -1], dtype=np.int32),
            cur_week_close=self.cur_week_close,
            w_emas=self.w_emas,
            prev_week_w_emas=self.prev_week_w_emas,
            cur_week_high=self.cur_week_high,
            cur_week_low=self.cur_week_low,
            wk_H=self.wk_H[: self.wk_count],
            wk_L=self.wk_L[: self.wk_count],
            hist_c_ma=np.array(self.hist_c_ma, dtype=np.int32),
            hist_b4_s4=np.array(self.hist_b4_s4, dtype=np.int32),
            hist_20ab=np.array(self.hist_20ab, dtype=np.int32),
            hist_50ab=np.array(self.hist_50ab, dtype=np.int32),
            hist_mkt_turn=np.array(self.hist_mkt_turn, dtype=np.float64),
        )

    @classmethod
    def load_state(cls, path: Path) -> "RollingMarketEngine":
        z = np.load(path, allow_pickle=True)
        symbols = [str(s) for s in z["symbols"].tolist()]
        eng = cls(symbols, keep_days=DAILY_ROLLING_KEEP, preserve_order=True)
        eng.dates = [str(d) for d in z["dates"].tolist()]
        k = len(eng.dates)
        eng.count = k
        eng.O[:k] = z["O"]
        eng.H[:k] = z["H"]
        eng.L[:k] = z["L"]
        eng.C[:k] = z["C"]
        eng.T[:k] = z["T"]
        eng.raw_last_close = z["raw_last_close"]
        eng.ema10d = z["ema10d"]
        eng.ema20d = z["ema20d"]
        cw = z["cur_week"].tolist()
        eng.cur_week = (int(cw[0]), int(cw[1])) if cw[0] > 0 else None
        eng.cur_week_close = z["cur_week_close"]
        eng.w_emas = z["w_emas"]
        eng.prev_week_w_emas = z["prev_week_w_emas"]
        eng.cur_week_high = z["cur_week_high"]
        eng.cur_week_low = z["cur_week_low"]
        wk_c = z["wk_H"].shape[0]
        eng.wk_H[:wk_c] = z["wk_H"]
        eng.wk_L[:wk_c] = z["wk_L"]
        eng.wk_count = wk_c
        eng.hist_c_ma = [tuple(int(v) for v in r) for r in z["hist_c_ma"].tolist()]
        eng.hist_b4_s4 = [tuple(int(v) for v in r) for r in z["hist_b4_s4"].tolist()]
        eng.hist_20ab = [tuple(int(v) for v in r) for r in z["hist_20ab"].tolist()]
        eng.hist_50ab = [tuple(int(v) for v in r) for r in z["hist_50ab"].tolist()]
        eng.hist_mkt_turn = [float(v) for v in z["hist_mkt_turn"].tolist()]
        return eng


def _load_mcap_map() -> dict[str, float]:
    if not MCAP_CACHE_PATH.exists():
        return {}
    try:
        raw = json.loads(MCAP_CACHE_PATH.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def save_outputs(days: list[dict], sectors: list[dict], fno_cnt: int, cap_ema: dict | None = None) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if len(days) > DISPLAY_DAYS_DEFAULT:
        days = days[-DISPLAY_DAYS_DEFAULT:]
    compute_em_and_xp(days)
    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    daily_payload = {
        "generated_at": now_iso,
        "start_date": days[0]["d"] if days else None,
        "end_date": days[-1]["d"] if days else None,
        "total_days": len(days),
        "fno_universe": fno_cnt,
        "days": days,
    }
    (DATA_DIR / "daily.json").write_text(json.dumps(daily_payload, separators=(",", ":")), encoding="utf-8")
    sec_payload = {
        "generated_at": now_iso,
        "date": days[-1]["d"] if days else None,
        "sectors": sectors,
    }
    (DATA_DIR / "sectors.json").write_text(json.dumps(sec_payload, separators=(",", ":")), encoding="utf-8")
    if cap_ema is not None:
        cap_payload = {"generated_at": now_iso, **cap_ema}
        (DATA_DIR / "cap_ema.json").write_text(json.dumps(cap_payload, separators=(",", ":")), encoding="utf-8")


def run_backfill(workers: int = 12) -> None:
    today = dt.datetime.now(IST).date()
    sess = make_session()
    fno_syms = fetch_fno_symbols(sess)
    sector_map = fetch_sector_map(sess)
    log(f"Metadata loaded: fno_syms={len(fno_syms)}, sector_mapped={len(sector_map)}")

    # 1. Weekly warm-up dates (2022-01-01 .. 2024-05-31): collect Fridays (and Thursdays as fallback for Friday holidays)
    wk_candidates: list[dt.date] = []
    cur = dt.date(2022, 1, 1)
    wk_end = dt.date(2024, 5, 31)
    while cur <= wk_end:
        if cur.weekday() in (3, 4):  # Thu + Fri ensures >=1 end-of-week trading day per week
            wk_candidates.append(cur)
        cur += dt.timedelta(days=1)

    log(f"Downloading weekly warm-up Bhavcopies ({len(wk_candidates)} Thu/Fri candidates)...")
    wk_bhav = fetch_bhav_batch(wk_candidates, max_workers=workers)
    # Keep only the latest available day per ISO week
    wk_by_iso: dict[tuple[int, int], str] = {}
    for d_str in sorted(wk_bhav):
        d_obj = dt.date.fromisoformat(d_str)
        iso = d_obj.isocalendar()
        wk_by_iso[(iso.year, iso.week)] = d_str
    wk_dates_sorted = sorted(wk_by_iso.values())
    log(f"Selected {len(wk_dates_sorted)} weekly anchor sessions ({wk_dates_sorted[0]} -> {wk_dates_sorted[-1]})")

    # 2. Daily Bhavcopies from 2024-06-01 -> today
    daily_candidates: list[dt.date] = []
    cur = dt.date(2024, 6, 1)
    while cur <= today:
        if cur.weekday() < 5:
            daily_candidates.append(cur)
        cur += dt.timedelta(days=1)

    log(f"Downloading daily Bhavcopies ({len(daily_candidates)} weekday candidates)...")
    daily_bhav = fetch_bhav_batch(daily_candidates, max_workers=workers)
    daily_dates_sorted = sorted(daily_bhav)
    log(f"Found {len(daily_dates_sorted)} daily sessions ({daily_dates_sorted[0]} -> {daily_dates_sorted[-1]})")

    all_syms: set[str] = set()
    for d_str in wk_dates_sorted:
        all_syms.update(wk_bhav[d_str].keys())
    for d_str in daily_dates_sorted:
        all_syms.update(daily_bhav[d_str].keys())

    eng = RollingMarketEngine(sorted(all_syms), keep_days=DAILY_ROLLING_KEEP)
    for d_str in wk_dates_sorted:
        eng.step_weekly_only(d_str, wk_bhav[d_str])

    # Output records start ~2025-05-15 (so full >= 380 sessions + 9-day EM warmup!)
    out_start_idx = max(0, len(daily_dates_sorted) - (DISPLAY_DAYS_DEFAULT + 15))
    records: list[dict] = []
    log(f"Computing daily monitor series (warm-up {out_start_idx} days, outputting {len(daily_dates_sorted) - out_start_idx} days)...")
    for idx, d_str in enumerate(daily_dates_sorted):
        rec = eng.step_daily(d_str, daily_bhav[d_str], fno_syms, compute_output=(idx >= out_start_idx))
        if rec:
            records.append(rec)

    sectors = eng.compute_sectors(sector_map)
    cap_ema = eng.compute_cap_ema(_load_mcap_map())
    save_outputs(records, sectors, len(fno_syms), cap_ema=cap_ema)
    eng.save_state(STATE_PATH)
    sz_mb = STATE_PATH.stat().st_size / (1024 * 1024)
    log(f"Backfill complete: saved {min(len(records), DISPLAY_DAYS_DEFAULT)} daily rows, {len(sectors)} sectors, state={sz_mb:.2f} MB.")


def run_daily_update() -> None:
    daily_path = DATA_DIR / "daily.json"
    if not STATE_PATH.exists() or not daily_path.exists():
        log("Monitor state missing; running initial backfill...")
        run_backfill()
        return

    eng = RollingMarketEngine.load_state(STATE_PATH)
    payload = json.loads(daily_path.read_text(encoding="utf-8"))
    records: list[dict] = payload.get("days") or []
    last_date = eng.dates[-1] if eng.dates else (records[-1]["d"] if records else None)
    today = dt.datetime.now(IST).date()

    if last_date:
        start_scan = dt.date.fromisoformat(last_date) + dt.timedelta(days=1)
    else:
        start_scan = today - dt.timedelta(days=7)

    sess = make_session()
    fno_syms = fetch_fno_symbols(sess)
    sector_map = fetch_sector_map(sess)

    cur = start_scan
    added = 0
    while cur <= today:
        if cur.weekday() < 5:
            bhav = fetch_bhavcopy(cur, sess)
            if bhav:
                rec = eng.step_daily(cur.isoformat(), bhav, fno_syms, compute_output=True)
                if rec:
                    records.append(rec)
                    added += 1
                    log(f"  + Monitor added {cur.isoformat()} (universe={rec['u']})")
        cur += dt.timedelta(days=1)

    if added > 0:
        sectors = eng.compute_sectors(sector_map)
        cap_ema = eng.compute_cap_ema(_load_mcap_map())
        save_outputs(records, sectors, len(fno_syms), cap_ema=cap_ema)
        eng.save_state(STATE_PATH)
        log(f"Monitor daily update complete: +{added} day(s), latest={records[-1]['d']}.")
    else:
        log("Monitor daily update: no new NSE Bhavcopy available yet.")


def run_cap_ema_only() -> None:
    if not STATE_PATH.exists():
        log("Monitor state missing; cannot compute cap_ema.json.")
        return
    eng = RollingMarketEngine.load_state(STATE_PATH)
    cap_ema = eng.compute_cap_ema(_load_mcap_map())
    if cap_ema is None:
        log("Cap EMA calculation skipped (no dates or market-cap cache).")
        return
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cap_payload = {"generated_at": now_iso, **cap_ema}
    (DATA_DIR / "cap_ema.json").write_text(json.dumps(cap_payload, separators=(",", ":")), encoding="utf-8")
    log(f"Wrote cap_ema.json (date={cap_ema['date']}, total={cap_ema['total']}).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Update Situational Awareness & Market Monitor datasets")
    parser.add_argument("--backfill", action="store_true", help="Full historical backfill (~2022 weekly + ~2024 daily)")
    parser.add_argument("--cap-ema", action="store_true", help="Recompute cap_ema.json from cached monitor_state.npz")
    parser.add_argument("--workers", type=int, default=12, help="Download worker threads during backfill")
    args = parser.parse_args()

    if args.backfill:
        run_backfill(workers=args.workers)
    elif args.cap_ema:
        run_cap_ema_only()
    else:
        run_daily_update()


if __name__ == "__main__":
    main()
