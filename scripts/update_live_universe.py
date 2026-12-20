"""Generate compact EOD baseline & Dhan SecurityId mapping for Live Pulse."""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
from pathlib import Path
import time
import warnings

import numpy as np
import requests

ROOT = Path(__file__).resolve().parent.parent
CACHE_DIR = ROOT / "data_cache"
STATE_PATH = CACHE_DIR / "monitor_state.npz"
SECTORS_PATH = CACHE_DIR / "nse_sectors.json"
FNO_PATH = CACHE_DIR / "fno_symbols.json"
MCAP_PATH = CACHE_DIR / "nse_mcap.json"
DHAN_IDS_CACHE = CACHE_DIR / "dhan_eq_ids.json"
TV_SECTORS_CACHE = CACHE_DIR / "tv_sectors.json"
OUT_PATH = ROOT / "docs" / "data" / "live" / "universe.json"

DHAN_SCRIP_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"
TV_SCANNER_URL = "https://scanner.tradingview.com/india/scan"
TV_IND_OVERRIDES = {
    "Food Distributors": "Fast Moving Consumer Goods",
    "Cable/Satellite TV": "Media Entertainment & Publication",
    "Publishing: Books/Magazines": "Media Entertainment & Publication",
    "Publishing: Newspapers": "Media Entertainment & Publication",
    "Advertising/Marketing Services": "Media Entertainment & Publication",
    "Contract Drilling": "Oil Gas & Consumable Fuels",
    "Oilfield Services/Equipment": "Oil Gas & Consumable Fuels",
    "Tools & Hardware": "Capital Goods",
    "Recreational Products": "Consumer Durables",
}
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


def log(*args: object) -> None:
    print(*args, flush=True)


def load_dhan_ids(force_refresh: bool = False) -> tuple[dict[str, int], dict[str, int]]:
    """Return ({NSE_SYMBOL: SecurityId}, {INDEX_NAME: SecurityId}), cached 7 days locally."""
    if not force_refresh and DHAN_IDS_CACHE.exists():
        age_sec = time.time() - DHAN_IDS_CACHE.stat().st_mtime
        if age_sec < 7 * 86400:
            try:
                cached = json.loads(DHAN_IDS_CACHE.read_text(encoding="utf-8"))
                eq = {str(k): int(v) for k, v in (cached.get("eq") or {}).items()}
                idx = {str(k): int(v) for k, v in (cached.get("idx") or {}).items()}
                if len(eq) > 1000 and idx:
                    return eq, idx
            except (OSError, ValueError):
                pass

    try:
        r = requests.get(DHAN_SCRIP_URL, headers={"User-Agent": UA}, timeout=45)
        if r.status_code == 200 and len(r.text) > 100000:
            eq_map: dict[str, tuple[int, str]] = {}
            idx_map: dict[str, int] = {}
            reader = csv.DictReader(io.StringIO(r.text))
            for row in reader:
                exch = (row.get("SEM_EXM_EXCH_ID") or "").strip().upper()
                seg = (row.get("SEM_SEGMENT") or "").strip().upper()
                srs = (row.get("SEM_SERIES") or "").strip().upper()
                sym = (row.get("SEM_TRADING_SYMBOL") or "").strip().upper()
                inst = (row.get("SEM_INSTRUMENT_NAME") or "").strip().upper()
                sid_s = (row.get("SEM_SMST_SECURITY_ID") or "").strip()
                if not sym or not sid_s:
                    continue
                try:
                    sid = int(sid_s)
                except ValueError:
                    continue
                if exch == "NSE" and seg == "E" and inst == "EQUITY":
                    if sym not in eq_map or srs == "EQ":
                        eq_map[sym] = (sid, srs)
                elif exch == "NSE" and seg == "I" and sym in {"NIFTY", "INDIA VIX", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"}:
                    idx_map[sym] = sid
            eq_clean = {sym: pair[0] for sym, pair in sorted(eq_map.items())}
            if len(eq_clean) > 1000:
                CACHE_DIR.mkdir(parents=True, exist_ok=True)
                DHAN_IDS_CACHE.write_text(
                    json.dumps({"updated_at": dt.date.today().isoformat(), "eq": eq_clean, "idx": idx_map}, separators=(",", ":")),
                    encoding="utf-8",
                )
                return eq_clean, idx_map
    except (requests.RequestException, OSError):
        pass

    if DHAN_IDS_CACHE.exists():
        cached = json.loads(DHAN_IDS_CACHE.read_text(encoding="utf-8"))
        return (
            {str(k): int(v) for k, v in (cached.get("eq") or {}).items()},
            {str(k): int(v) for k, v in (cached.get("idx") or {}).items()},
        )
    raise RuntimeError("Could not load Dhan scrip master SecurityIds")


def load_tv_sectors(force_refresh: bool = False) -> dict[str, list[str]]:
    """Return {NSE_SYMBOL: [tv_sector, tv_industry]}, cached 7 days locally."""
    if not force_refresh and TV_SECTORS_CACHE.exists() and (time.time() - TV_SECTORS_CACHE.stat().st_mtime) < 7 * 86400:
        try:
            cached = json.loads(TV_SECTORS_CACHE.read_text(encoding="utf-8"))
            if len(cached) > 1000:
                return cached
        except (OSError, ValueError):
            pass
    try:
        r = requests.post(
            TV_SCANNER_URL,
            json={"filter": [{"left": "exchange", "operation": "equal", "right": "NSE"}], "columns": ["name", "sector", "industry"], "range": [0, 5000]},
            headers={"User-Agent": UA},
            timeout=25,
        )
        if r.status_code == 200:
            rows = (r.json() or {}).get("data") or []
            out = {str(x["d"][0]).strip().upper(): [x["d"][1] or "", x["d"][2] or ""] for x in rows if x.get("d") and x["d"][0] and x["d"][1]}
            if len(out) > 1000:
                CACHE_DIR.mkdir(parents=True, exist_ok=True)
                TV_SECTORS_CACHE.write_text(json.dumps(out, separators=(",", ":")), encoding="utf-8")
                return out
    except (requests.RequestException, OSError, ValueError):
        pass
    if TV_SECTORS_CACHE.exists():
        try:
            return json.loads(TV_SECTORS_CACHE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            pass
    return {}


def build_universe() -> dict:
    if not STATE_PATH.exists():
        raise FileNotFoundError(f"Missing {STATE_PATH}. Run scripts/update_monitor.py first.")

    z = np.load(STATE_PATH, allow_pickle=True)
    symbols = [str(s) for s in z["symbols"].tolist()]
    dates = [str(d) for d in z["dates"].tolist()]
    H = z["H"].astype(np.float64)
    L = z["L"].astype(np.float64)
    C = z["C"].astype(np.float64)
    T = z["T"].astype(np.float64)
    ema20_arr = None
    if C.shape[0] >= 20:
        alpha = 2.0 / 21.0
        tail = C[-min(150, C.shape[0]):]
        ema = np.where(np.isfinite(tail[0]) & (tail[0] > 0), tail[0], np.nan)
        for t in range(1, tail.shape[0]):
            ct = tail[t]
            valid = np.isfinite(ct) & (ct > 0)
            ema = np.where(valid, np.where(np.isfinite(ema), ct * alpha + ema * (1.0 - alpha), ct), ema)
        ema20_arr = ema

    sectors = json.loads(SECTORS_PATH.read_text(encoding="utf-8")) if SECTORS_PATH.exists() else {}
    fno_syms = set(json.loads(FNO_PATH.read_text(encoding="utf-8"))) if FNO_PATH.exists() else set()
    mcap_map = json.loads(MCAP_PATH.read_text(encoding="utf-8")) if MCAP_PATH.exists() else {}
    eq_ids, idx_ids = load_dhan_ids()
    tv_sectors = load_tv_sectors()

    c_now = C[-1]
    c_5d = C[-6] if C.shape[0] >= 6 else np.full_like(c_now, np.nan)
    active_syms = {symbols[i] for i in range(len(symbols)) if np.isfinite(c_now[i]) and c_now[i] > 0}
    missing_eq = [s for s in active_syms if s not in eq_ids]
    cache_stale_18h = not DHAN_IDS_CACHE.exists() or (time.time() - DHAN_IDS_CACHE.stat().st_mtime) > 64800
    if missing_eq and cache_stale_18h:
        log(f"Detected {len(missing_eq)} newly active symbol(s) missing from Dhan ID cache; refreshing IDs & sectors...")
        eq_ids, idx_ids = load_dhan_ids(force_refresh=True)
        tv_sectors = load_tv_sectors(force_refresh=True)

    ind_votes: dict[str, dict[str, int]] = {}
    sec_votes: dict[str, dict[str, int]] = {}
    for sym, nse_ind in sectors.items():
        pair = tv_sectors.get(sym)
        if not pair or not pair[0]:
            continue
        ts, ti = pair[0], pair[1]
        if ti:
            ind_votes.setdefault(ti, {})[nse_ind] = ind_votes.get(ti, {}).get(nse_ind, 0) + 1
        sec_votes.setdefault(ts, {})[nse_ind] = sec_votes.get(ts, {}).get(nse_ind, 0) + 1
    ind_map = {k: max(v.items(), key=lambda kv: kv[1])[0] for k, v in ind_votes.items()}
    sec_map = {k: max(v.items(), key=lambda kv: kv[1])[0] for k, v in sec_votes.items()}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        avg_t20 = np.nanmean(T[-20:], axis=0)
        V = np.where((C > 0) & np.isfinite(C) & (T > 0), (T * 100000.0) / C, 0.0)
        avg_v10 = np.nanmean(V[-10:], axis=0)
        avg_v20 = np.nanmean(V[-20:], axis=0)
        avg_v50 = np.nanmean(V[-50:], axis=0)
        sma7 = np.nanmean(C[-7:], axis=0)
        sma65 = np.nanmean(C[-65:], axis=0)
        min65 = np.nanmin(C[-64:], axis=0)
        max65 = np.nanmax(C[-64:], axis=0)
        h252 = np.nanmax(H[-min(252, H.shape[0]):], axis=0)
        l252 = np.nanmin(L[-min(252, L.shape[0]):], axis=0)
        rng3 = np.nanmax(H[-3:] - L[-3:], axis=0)
        min_turn2 = np.nanmin(T[-2:], axis=0)
        tr = np.maximum(
            H[-14:] - L[-14:],
            np.maximum(np.abs(H[-14:] - C[-15:-1]), np.abs(L[-14:] - C[-15:-1])),
        )
        atr14 = np.nanmean(tr, axis=0)
        rets_10 = (C[-10:] / C[-11:-1] - 1.0) * 100.0
        min_ret_10 = np.nanmin(rets_10, axis=0)
        max_ret_10 = np.nanmax(rets_10, axis=0)
        up3_prior = (C[-1] > C[-2]) & (C[-2] > C[-3]) & (C[-3] > C[-4])
        dn3_prior = (C[-1] < C[-2]) & (C[-2] < C[-3]) & (C[-3] < C[-4])
        prev_rng = H[-1] - L[-1]
        prev_narrow_neg = (prev_rng <= 0.9 * atr14) | (C[-1] <= C[-2])
        prev_narrow_pos = (prev_rng <= 0.9 * atr14) | (C[-1] >= C[-2])
        prev_pct_le2 = np.where(C[-2] > 0, ((C[-1] / C[-2]) - 1.0) * 100.0 <= 2.0, False)

    # Prior N-1 sums so live SMA_N = (prior_sum + ltp) / N accurately mid-session
    def prior_sum(win: int) -> np.ndarray:
        sub = C[-(win - 1):]
        cnt = np.sum(np.isfinite(sub), axis=0)
        s = np.nansum(sub, axis=0)
        return np.where(cnt == (win - 1), s, np.nan)

    sum9 = prior_sum(10)
    sum19 = prior_sum(20)
    sum49 = prior_sum(50)
    sum199 = prior_sum(200)

    rows = []
    for i, sym in enumerate(symbols):
        if not np.isfinite(c_now[i]) or c_now[i] <= 0:
            continue
        sid = eq_ids.get(sym)
        if not sid:
            continue
        mc = float(mcap_map.get(sym, 0.0) or 0.0)
        at20_cr = round(float(avg_t20[i]) / 100.0, 2) if np.isfinite(avg_t20[i]) else 0.0
        is_fno = sym in fno_syms
        is_liq500 = (at20_cr >= 5.0) and (mc > 500.0)
        sec = sectors.get(sym, "")
        if not sec and sym in tv_sectors:
            ts, ti = tv_sectors[sym][0], tv_sectors[sym][1]
            sec = TV_IND_OVERRIDES.get(ti) or ind_map.get(ti) or sec_map.get(ts) or ""

        e20_val = float(ema20_arr[i]) if (ema20_arr is not None and np.isfinite(ema20_arr[i])) else None
        ti65_val = round(float(sma7[i] / sma65[i]), 3) if (np.isfinite(sma7[i]) and np.isfinite(sma65[i]) and sma65[i] > 0) else None
        dt_val = round(float(c_now[i] / l252[i]), 2) if (np.isfinite(l252[i]) and l252[i] > 0) else None
        sb_mask = (
            (1 if bool(up3_prior[i]) else 0)
            | (2 if bool(dn3_prior[i]) else 0)
            | (4 if bool(prev_narrow_neg[i]) else 0)
            | (8 if bool(prev_narrow_pos[i]) else 0)
            | (16 if (np.isfinite(min_ret_10[i]) and min_ret_10[i] > -4.0) else 0)
            | (32 if (np.isfinite(max_ret_10[i]) and max_ret_10[i] < 4.0) else 0)
            | (64 if bool(prev_pct_le2[i]) else 0)
            | (128 if (np.isfinite(min_turn2[i]) and min_turn2[i] >= 100.0) else 0)
        )
        rows.append({
            "s": sym,
            "id": sid,
            "sec": sec,
            "f": 1 if is_fno else 0,
            "l5": 1 if is_liq500 else 0,
            "mc": round(mc, 1) if mc > 0 else None,
            "pc": round(float(c_now[i]), 2),
            "w5c": round(float(c_5d[i]), 2) if (np.isfinite(c_5d[i]) and c_5d[i] > 0) else None,
            "ph": round(float(H[-1, i]), 2) if np.isfinite(H[-1, i]) else None,
            "pl": round(float(L[-1, i]), 2) if np.isfinite(L[-1, i]) else None,
            "s10": round(float(sum9[i]), 2) if np.isfinite(sum9[i]) else None,
            "s20": round(float(sum19[i]), 2) if np.isfinite(sum19[i]) else None,
            "s50": round(float(sum49[i]), 2) if np.isfinite(sum49[i]) else None,
            "s200": round(float(sum199[i]), 2) if np.isfinite(sum199[i]) else None,
            "e20": round(e20_val, 2) if e20_val is not None else None,
            "vp": int(round(float(V[-1, i]))) if np.isfinite(V[-1, i]) else 0,
            "av10": int(round(float(avg_v10[i]))) if np.isfinite(avg_v10[i]) else 0,
            "av20": int(round(float(avg_v20[i]))) if np.isfinite(avg_v20[i]) else 0,
            "av50": int(round(float(avg_v50[i]))) if np.isfinite(avg_v50[i]) else 0,
            "at20": at20_cr,
            "atr": round(float(atr14[i]), 2) if np.isfinite(atr14[i]) else None,
            "rng3": round(float(rng3[i]), 2) if np.isfinite(rng3[i]) else None,
            "h52": round(float(h252[i]), 2) if np.isfinite(h252[i]) else None,
            "l52": round(float(l252[i]), 2) if np.isfinite(l252[i]) else None,
            "min65": round(float(min65[i]), 2) if np.isfinite(min65[i]) else None,
            "max65": round(float(max65[i]), 2) if np.isfinite(max65[i]) else None,
            "ti65": ti65_val,
            "dt": dt_val,
            "sb": sb_mask,
        })

    rows.sort(key=lambda r: (-(r["mc"] or 0.0), r["s"]))
    return {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "base_date": dates[-1],
        "count": len(rows),
        "indices": idx_ids or {"NIFTY": 13, "INDIA VIX": 21, "BANKNIFTY": 25},
        "stocks": rows,
    }


def main() -> None:
    payload = build_universe()
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    sz_kb = OUT_PATH.stat().st_size / 1024.0
    log(f"Live universe updated for {payload['base_date']}: {payload['count']} stocks mapped to Dhan IDs | {sz_kb:.1f} KB")


if __name__ == "__main__":
    main()
