"""Generate Stockbee EOD Scanners & Situational Awareness Verdict from monitor_state.npz."""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
from pathlib import Path
import warnings

import numpy as np
import requests

ROOT = Path(__file__).resolve().parent.parent
CACHE_DIR = ROOT / "data_cache"
STATE_PATH = CACHE_DIR / "monitor_state.npz"
SECTORS_CACHE_PATH = CACHE_DIR / "nse_sectors.json"
FNO_CACHE_PATH = CACHE_DIR / "fno_symbols.json"
MONITOR_DAILY_PATH = ROOT / "docs" / "data" / "monitor" / "daily.json"
OUT_DIR = ROOT / "docs" / "data" / "stockbee"

FNO_LOTS_URL = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


def log(*args: object) -> None:
    print(*args, flush=True)


def load_fno_symbols() -> set[str]:
    """Fetch active NSE F&O equity underlyings, caching locally for offline fallback."""
    try:
        sess = requests.Session()
        sess.headers.update({"User-Agent": UA, "Referer": "https://www.nseindia.com/"})
        r = sess.get(FNO_LOTS_URL, timeout=12)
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
                CACHE_DIR.mkdir(parents=True, exist_ok=True)
                FNO_CACHE_PATH.write_text(json.dumps(sorted(out)), encoding="utf-8")
                return out
    except requests.RequestException:
        pass
    if FNO_CACHE_PATH.exists():
        return set(json.loads(FNO_CACHE_PATH.read_text(encoding="utf-8")))
    return set()


def load_sector_map() -> dict[str, str]:
    if SECTORS_CACHE_PATH.exists():
        return json.loads(SECTORS_CACHE_PATH.read_text(encoding="utf-8"))
    return {}


def compute_verdict(days: list[dict]) -> dict:
    """Compute Stockbee Situational Awareness regime verdict from Market Monitor daily history."""
    if not days:
        return {
            "verdict": "NO DATA",
            "direction": "CASH",
            "risk_pct": "0.0%",
            "cls": "sel",
            "summary": "Market Monitor history unavailable.",
            "reasons": [],
            "metrics": {},
        }

    latest = days[-1]
    sb = latest.get("sb") or {}
    mbi = latest.get("mbi") or {}
    ma = latest.get("ma") or [0, 0, 0, 0, 0, 0]

    b4 = int(sb.get("b4", 0))
    s4 = int(sb.get("s4", 0))
    r5 = float(sb.get("r5", 0.0))
    r10 = float(sb.get("r10", 0.0))
    q25b = int(sb.get("q25b", 0))
    q25s = int(sb.get("q25s", 0))
    q25r = float(sb.get("q25r", 0.0))
    m25b = int(sb.get("m25b", 0))
    m25s = int(sb.get("m25s", 0))
    m50b = int(sb.get("m50b", 0))
    m50s = int(sb.get("m50s", 0))
    b34 = int(sb.get("b34", 0))
    s34 = int(sb.get("s34", 0))
    em = mbi.get("em")

    tail5 = days[-5:]
    thrust_up_5d = sum(1 for x in tail5 if (x.get("sb") or {}).get("b4", 0) >= 120)
    thrust_dn_5d = sum(1 for x in tail5 if (x.get("sb") or {}).get("s4", 0) >= 120)
    primary_bull = q25b > q25s

    reasons: list[dict[str, str]] = []
    if primary_bull:
        reasons.append({"tone": "pos", "text": f"Primary Q25 Bullish: {q25b} stocks up 25%+ in 65D vs {q25s} down (Ratio {q25r:.2f})."})
    else:
        reasons.append({"tone": "neg", "text": f"Primary Q25 Bearish: {q25s} stocks down 25%+ in 65D vs {q25b} up (Ratio {q25r:.2f})."})

    if r10 >= 2.0:
        reasons.append({"tone": "pos", "text": f"10-Day 4% Breadth Ratio at {r10:.2f} (>= 2.0 bullish thrust; 5D Ratio {r5:.2f})."})
    elif r10 <= 0.50:
        reasons.append({"tone": "neg", "text": f"10-Day 4% Breadth Ratio at {r10:.2f} (<= 0.50 bearish breakdown thrust; 5D Ratio {r5:.2f})."})
    else:
        reasons.append({"tone": "warn", "text": f"10-Day 4% Breadth Ratio neutral at {r10:.2f} (between 0.50 and 2.00; 5D Ratio {r5:.2f})."})

    if b34 >= s34:
        reasons.append({"tone": "pos", "text": f"34/13 Medium-Term Breadth favors bulls ({b34} up 13%+ vs {s34} down 13%+)."})
    else:
        reasons.append({"tone": "neg", "text": f"34/13 Medium-Term Breadth favors bears ({s34} down 13%+ vs {b34} up 13%+)."})

    if thrust_up_5d >= 2 or b4 >= 150:
        reasons.append({"tone": "pos", "text": f"Buying pressure cluster: {thrust_up_5d} of last 5 days had >=120 4%+ gainers (today {b4})."})
    if thrust_dn_5d >= 2 or s4 >= 150:
        reasons.append({"tone": "neg", "text": f"Selling pressure cluster: {thrust_dn_5d} of last 5 days had >=120 4%+ decliners (today {s4})."})

    if m50b >= 20:
        reasons.append({"tone": "warn", "text": f"Overheated Warning: {m50b} stocks up 50%+ in 20D (>= 20 threshold) — pullback risk elevated."})
    if q25b < 200:
        reasons.append({"tone": "warn", "text": f"Capitulation Zone: Q25 Up at {q25b} (< 200) — watch closely for high-power bottom reversal."})
    if q25s < 100:
        reasons.append({"tone": "warn", "text": f"Extreme Euphoria Warning: Q25 Down at {q25s} (< 100 NSE low) — tighten trailing stops."})

    # Final Stockbee Verdict decision tree
    if primary_bull and r10 >= 2.0 and m50b < 20:
        verdict = "TRADE LONG · AGGRESSIVE"
        direction = "LONG"
        risk_pct = "0.5% – 1.0%"
        cls = "bull"
        summary = "Primary Q25 trend and 10-day 4% thrust both align bullish. Focus on A-quality Momentum Bursts, Anticipation coils, and EPs."
    elif primary_bull and r10 >= 1.0:
        if m50b >= 20 or q25s < 100:
            verdict = "TRADE LONG · OVERHEATED (TIGHTEN STOPS)"
            direction = "LONG (CAUTIOUS)"
            risk_pct = "0.25% – 0.5%"
            cls = "sel"
            summary = "Primary trend is bullish, but monthly 50%+ / low Q25-down breadth signals short-term froth. Trade A-setups only and exit into strength."
        else:
            verdict = "TRADE LONG · NORMAL"
            direction = "LONG"
            risk_pct = "0.5%"
            cls = "bull"
            summary = "Primary Q25 regime is bullish and 10-day breadth >= 1.0. Trade clean A-quality breakouts and anticipation setups."
    elif (not primary_bull) and r10 >= 2.0 and b34 >= s34:
        verdict = "SELECTIVE LONG · EARLY THRUST"
        direction = "LONG (REDUCED)"
        risk_pct = "0.25%"
        cls = "sel"
        summary = "Primary Q25 is still bearish, but 10-day 4% thrust (>= 2.0) and 34/13 breadth turned positive. Trade small (0.25% risk) on A-setups & EPs until Q25 flips bullish."
    elif (not primary_bull) and r10 <= 0.50 and s34 > b34:
        verdict = "TRADE SHORT · F&O ONLY"
        direction = "SHORT (F&O)"
        risk_pct = "0.25% – 0.5%"
        cls = "bear"
        summary = "Confirmed bearish primary Q25 trend with bearish 10-day thrust (<= 0.50). Focus on F&O 4%/Rupee breakdowns and bearish anticipation coils."
    else:
        verdict = "CAUTION · CASH / EP & SIPS ONLY"
        direction = "CASH / SELECTIVE"
        risk_pct = "0.25%"
        cls = "bear" if (not primary_bull and r10 < 1.0) else "sel"
        summary = "Breadth is mixed or lacking clear thrust. Avoid marginal breakouts; sit in cash or restrict trades to high-volume Episodic Pivots at 0.25% risk."

    return {
        "date": latest.get("d"),
        "verdict": verdict,
        "direction": direction,
        "risk_pct": risk_pct,
        "cls": cls,
        "summary": summary,
        "reasons": reasons,
        "metrics": {
            "b4": b4,
            "s4": s4,
            "r5": r5,
            "r10": r10,
            "q25b": q25b,
            "q25s": q25s,
            "q25r": q25r,
            "m25b": m25b,
            "m25s": m25s,
            "m50b": m50b,
            "m50s": m50s,
            "b34": b34,
            "s34": s34,
            "em": em,
            "ma10": ma[1] if len(ma) > 1 else None,
            "ma20": ma[2] if len(ma) > 2 else None,
            "thrust_up_5d": thrust_up_5d,
            "thrust_dn_5d": thrust_dn_5d,
        },
    }


def build_stock_row(
    idx: int,
    sym: str,
    sector_map: dict[str, str],
    fno_syms: set[str],
    O: np.ndarray,
    H: np.ndarray,
    L: np.ndarray,
    C: np.ndarray,
    T: np.ndarray,
    V: np.ndarray,
    atr14: float,
    ti65: float,
    dt_ratio: float,
    avgv20: float,
    avgv50: float,
    avg_turn20: float,
    side: str,
    scan_tags: list[str],
    checks: list[tuple[str, bool]],
    trigger_price: float | None = None,
) -> dict:
    """Serialize one candidate row with risk math, A-quality checks, and 15D sparkline."""
    c_now = float(C[-1, idx])
    o_now = float(O[-1, idx])
    h_now = float(H[-1, idx])
    l_now = float(L[-1, idx])
    c_prev = float(C[-2, idx])
    t_now = float(T[-1, idx])
    v_now = float(V[-1, idx])

    pct = (c_now / c_prev - 1.0) * 100.0
    open_chg_pct = ((c_now - o_now) / o_now * 100.0) if o_now > 0 else 0.0
    gap_pct = ((o_now / c_prev) - 1.0) * 100.0 if c_prev > 0 else 0.0
    hl_span = h_now - l_now
    range_pos = ((c_now - l_now) / hl_span * 100.0) if hl_span > 0 else 50.0

    # Stop: entry day low for longs, entry day high for shorts (with tiny guard if flat)
    stop = l_now if side == "long" else h_now
    entry_ref = trigger_price if trigger_price is not None else c_now
    risk_per_sh = (entry_ref - stop) if side == "long" else (stop - entry_ref)
    if risk_per_sh <= 0:
        risk_per_sh = max(entry_ref * 0.01, 0.05)
        stop = round(entry_ref - risk_per_sh, 2) if side == "long" else round(entry_ref + risk_per_sh, 2)
    risk_pct = (risk_per_sh / entry_ref * 100.0) if entry_ref > 0 else 0.0

    score = sum(1 for _, ok in checks if ok)
    max_score = len(checks)
    spark_slice = C[-15:, idx]
    spark = [round(float(x), 2) for x in spark_slice if np.isfinite(x)]

    return {
        "sym": sym,
        "sec": sector_map.get(sym, "—"),
        "fno": sym in fno_syms,
        "c": round(c_now, 2),
        "o": round(o_now, 2),
        "h": round(h_now, 2),
        "l": round(l_now, 2),
        "pct": round(pct, 2),
        "oc_pct": round(open_chg_pct, 2),
        "gap_pct": round(gap_pct, 2),
        "rpos": round(range_pos, 1),
        "turn_cr": round(t_now / 100.0, 2),
        "avg_turn_cr": round(avg_turn20 / 100.0, 2),
        "vx20": round(v_now / max(avgv20, 1.0), 2),
        "vx50": round(v_now / max(avgv50, 1.0), 2),
        "ti65": round(ti65, 3),
        "dt": round(dt_ratio, 2),
        "atr_pct": round((atr14 / c_now) * 100.0, 2) if c_now > 0 else 0.0,
        "trig": round(entry_ref, 2),
        "stop": round(stop, 2),
        "risk_pct": round(risk_pct, 2),
        "score": score,
        "max_score": max_score,
        "tags": scan_tags,
        "checks": [{"k": k, "ok": ok} for k, ok in checks],
        "spark": spark,
    }


def run_scanners() -> dict:
    if not STATE_PATH.exists():
        raise FileNotFoundError(f"Missing {STATE_PATH}. Run scripts/update_monitor.py first.")
    if not MONITOR_DAILY_PATH.exists():
        raise FileNotFoundError(f"Missing {MONITOR_DAILY_PATH}. Run scripts/update_monitor.py first.")

    z = np.load(STATE_PATH, allow_pickle=True)
    symbols = [str(s) for s in z["symbols"].tolist()]
    dates = [str(d) for d in z["dates"].tolist()]
    O = z["O"].astype(np.float64)
    H = z["H"].astype(np.float64)
    L = z["L"].astype(np.float64)
    C = z["C"].astype(np.float64)
    T = z["T"].astype(np.float64)  # turnover in Rs Lacs

    if len(dates) < 70:
        raise RuntimeError(f"Need >= 70 days in monitor_state.npz, found {len(dates)}")

    daily_payload = json.loads(MONITOR_DAILY_PATH.read_text(encoding="utf-8"))
    days = daily_payload.get("days") or []
    verdict = compute_verdict(days)

    fno_syms = load_fno_symbols()
    sector_map = load_sector_map()

    # Split-adjusted share volume proxy: Turnover(Lacs)*100000 / AdjClose
    with np.errstate(divide="ignore", invalid="ignore"):
        V = np.where((C > 0) & np.isfinite(C) & (T > 0), (T * 100000.0) / C, 0.0)

    c_now = C[-1]
    c_prev = C[-2]
    o_now = O[-1]
    h_now = H[-1]
    l_now = L[-1]
    t_now = T[-1]
    v_now = V[-1]
    v_prev = V[-2]

    # Rolling indicators
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        sma7 = np.nanmean(C[-7:], axis=0)
        sma10 = np.nanmean(C[-10:], axis=0)
        sma20 = np.nanmean(C[-20:], axis=0)
        sma65 = np.nanmean(C[-65:], axis=0)
        minl252 = np.nanmin(L[-min(252, C.shape[0]):], axis=0)
        avg_turn20 = np.nanmean(T[-20:], axis=0)
        min_turn3 = np.nanmin(T[-3:], axis=0)
        avgv10_prev = np.nanmean(V[-11:-1], axis=0)
        avgv20_prev = np.nanmean(V[-21:-1], axis=0)
        avgv50_prev = np.nanmean(V[-51:-1], axis=0)

        # True Range over last 15 bars -> 14D ATR (as of yesterday and today)
        tr_win = np.maximum(
            H[-15:] - L[-15:],
            np.maximum(np.abs(H[-15:] - C[-16:-1]), np.abs(L[-15:] - C[-16:-1])),
        )
        atr14 = np.nanmean(tr_win[-14:], axis=0)
        atr14_prev = np.nanmean(tr_win[:14], axis=0)

        # Daily returns for last 11 sessions (indices -11..-1 vs -12..-2)
        rets_11 = (C[-11:] / C[-12:-1] - 1.0) * 100.0
        min_ret_10_prev = np.nanmin(rets_11[:-1], axis=0)  # prior 10 sessions excluding today
        max_ret_10_prev = np.nanmax(rets_11[:-1], axis=0)

        # 3-day range max prior to today
        rng_prev3 = np.nanmax(H[-4:-1] - L[-4:-1], axis=0)

    ti65 = np.where(sma65 > 0, sma7 / sma65, 0.0)
    dt_ratio = np.where(minl252 > 0, c_now / minl252, 0.0)
    pct_chg = np.where(c_prev > 0, (c_now / c_prev - 1.0) * 100.0, 0.0)
    prev_pct_chg = np.where(C[-3] > 0, (C[-2] / C[-3] - 1.0) * 100.0, 0.0)
    oc_pct = np.where(o_now > 0, (c_now - o_now) / o_now * 100.0, 0.0)
    gap_pct = np.where(c_prev > 0, (o_now / c_prev - 1.0) * 100.0, 0.0)

    # Prior 3-day consecutive direction checks (excluding today)
    up3_prior = (C[-2] > C[-3]) & (C[-3] > C[-4]) & (C[-4] > C[-5])
    dn3_prior = (C[-2] < C[-3]) & (C[-3] < C[-4]) & (C[-4] < C[-5])

    # Prior day narrow or negative/positive
    prev_rng = H[-2] - L[-2]
    prev_narrow_or_neg = (prev_rng <= 0.9 * atr14_prev) | (C[-2] <= C[-3])
    prev_narrow_or_pos = (prev_rng <= 0.9 * atr14_prev) | (C[-2] >= C[-3])

    hl_span = h_now - l_now
    with np.errstate(divide="ignore", invalid="ignore"):
        close_near_high = np.where(hl_span > 0, (c_now - l_now) / hl_span >= 0.65, False) & (c_now >= o_now)
        close_near_low = np.where(hl_span > 0, (h_now - c_now) / hl_span >= 0.60, False) & (c_now <= o_now)

    # Base liquid NSE universe: Rs 20..20,000, active today, >= 65 valid closes, 20D avg turnover >= Rs 1 Cr (100 lacs)
    valid_bars = np.sum(np.isfinite(C[-65:]), axis=0) >= 50
    base = (
        np.isfinite(c_now)
        & np.isfinite(c_prev)
        & np.isfinite(o_now)
        & np.isfinite(atr14)
        & valid_bars
        & (c_now >= 20.0)
        & (c_now <= 20000.0)
        & (t_now >= 50.0)
        & (avg_turn20 >= 100.0)
        & (hl_span > 0)  # Exclude locked circuit single-price ticks (H == L)
    )

    bull_mb: list[dict] = []
    bull_ant: list[dict] = []
    ep_shock: list[dict] = []
    bear_bd: list[dict] = []
    bear_ant: list[dict] = []

    for i in np.flatnonzero(base):
        sym = symbols[i]
        a14 = float(atr14[i])
        t65 = float(ti65[i])
        dtr = float(dt_ratio[i])
        av20 = float(avgv20_prev[i]) if np.isfinite(avgv20_prev[i]) else 1.0
        av50 = float(avgv50_prev[i]) if np.isfinite(avgv50_prev[i]) else 1.0
        av10 = float(avgv10_prev[i]) if np.isfinite(avgv10_prev[i]) else 1.0
        at20 = float(avg_turn20[i])

        p_chg = float(pct_chg[i])
        oc_p = float(oc_pct[i])
        gp_p = float(gap_pct[i])
        rn = float(hl_span[i])
        tn = float(t_now[i])
        vn = float(v_now[i])
        vp = float(v_prev[i])

        # 1. Bullish Momentum Burst (4% BO OR Rupee/ATR BO, OR 3D Range Expansion)
        is_4p_bo = (p_chg >= 4.0) and (vn > vp) and (tn >= 100.0)
        is_rs_bo = (oc_p >= 3.0) and ((float(c_now[i]) - float(o_now[i])) >= 1.2 * a14) and (tn >= 200.0)
        is_rng_exp = (rn > float(rng_prev3[i])) and (float(prev_pct_chg[i]) <= 2.0) and (p_chg >= 3.0) and (vn > vp) and (tn >= 150.0)

        if (is_4p_bo or is_rs_bo or is_rng_exp) and oc_p > 0:
            day_stop_pct = ((float(c_now[i]) - float(l_now[i])) / float(c_now[i]) * 100.0) if float(c_now[i]) > 0 else 99.0
            tags = []
            if is_4p_bo:
                tags.append("4% BO")
            if is_rs_bo:
                tags.append("₹ BO")
            if is_rng_exp:
                tags.append("3D RE")
            if t65 >= 1.05:
                tags.append("TI65+")
            if dtr >= 1.8:
                tags.append("DT")
            if p_chg > 8.0:
                tags.append("Ext >8%")
            checks = [
                ("Close near high (>=65%)", bool(close_near_high[i])),
                ("Not up 3 days prior", not bool(up3_prior[i])),
                ("Prior narrow/neg day", bool(prev_narrow_or_neg[i])),
                ("No -4% BD in 10D", bool(min_ret_10_prev[i] > -4.0)),
                ("TI65 >= 1.03 (Trend)", t65 >= 1.03),
                ("Vol > prev & >= 1.2x 10D", (vn > vp) and (vn >= 1.2 * av10)),
                ("Not extended (<15% >20SMA)", float(c_now[i]) < 1.15 * float(sma20[i])),
                ("Day move <= 8% & Risk <= 8%", (p_chg <= 8.0) and (day_stop_pct <= 8.0)),
            ]
            bull_mb.append(
                build_stock_row(i, sym, sector_map, fno_syms, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "long", tags, checks)
            )

        # 2. Bullish Anticipation (+1% / -1% Coils on TI65 >= 1.05 or DT >= 1.8)
        if (t65 >= 1.05 or dtr >= 1.80) and (-1.5 <= p_chg <= 1.5) and (float(min_turn3[i]) >= 100.0):
            if (not bool(up3_prior[i])) and (float(min_ret_10_prev[i]) > -4.0) and (rn <= 1.05 * a14):
                tags = []
                if t65 >= 1.05:
                    tags.append("TI65+")
                if dtr >= 1.8:
                    tags.append("DT")
                if rn <= 0.75 * a14:
                    tags.append("NR Coil")
                trig_px = max(float(h_now[i]), float(H[-2, i]))
                checks = [
                    ("Tight range <= 0.85x ATR", rn <= 0.85 * a14),
                    ("Low vol pullback (<10D avg)", vn < av10),
                    ("No -4% BD in 10D", bool(min_ret_10_prev[i] > -4.0)),
                    ("Not up 3 days prior", not bool(up3_prior[i])),
                    ("TI65 >= 1.05", t65 >= 1.05),
                    ("Double Trouble >= 1.8x", dtr >= 1.80),
                    ("Within 10% of 20SMA", float(c_now[i]) <= 1.10 * float(sma20[i])),
                ]
                bull_ant.append(
                    build_stock_row(i, sym, sector_map, fno_syms, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "long", tags, checks, trigger_price=trig_px)
                )

        # 3. Episodic Pivot / Volume Shock (EP / EP9 proxy)
        vx50 = vn / max(av50, 1.0)
        if (p_chg >= 5.0 or gp_p >= 4.0) and (vx50 >= 3.0) and (tn >= 500.0):
            tags = ["EP Vol Shock"]
            if vx50 >= 5.0 or tn >= 5000.0:
                tags.append("Mega Vol")
            if gp_p >= 4.0:
                tags.append(f"Gap +{gp_p:.1f}%")
            if t65 >= 1.05:
                tags.append("TI65+")
            checks = [
                ("Vol >= 5x 50D Avg", vx50 >= 5.0),
                ("Turnover >= Rs 25 Cr", tn >= 2500.0),
                ("Close near high (>=60%)", bool(close_near_high[i])),
                ("Gap up >= 3%", gp_p >= 3.0),
                ("Move >= 8%", p_chg >= 8.0),
                ("Up from open (C > O)", oc_p > 0),
                ("Not extended prior (no -4% 10D)", bool(min_ret_10_prev[i] > -4.0)),
            ]
            ep_shock.append(
                build_stock_row(i, sym, sector_map, fno_syms, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "long", tags, checks)
            )

        # 4. Bearish Breakdown (-4% BD OR -Rupee/ATR BD)
        is_4p_bd = (p_chg <= -4.0) and (vn > vp) and (tn >= 100.0)
        is_rs_bd = (oc_p <= -3.0) and ((float(o_now[i]) - float(c_now[i])) >= 1.2 * a14) and (tn >= 200.0)
        if (is_4p_bd or is_rs_bd) and oc_p < 0:
            day_stop_pct = ((float(h_now[i]) - float(c_now[i])) / float(c_now[i]) * 100.0) if float(c_now[i]) > 0 else 99.0
            tags = []
            if is_4p_bd:
                tags.append("4% BD")
            if is_rs_bd:
                tags.append("₹ BD")
            if t65 <= 0.95:
                tags.append("TI65-")
            if p_chg < -8.0:
                tags.append("Ext <-8%")
            checks = [
                ("Close near low", bool(close_near_low[i])),
                ("Not down 3 days prior", not bool(dn3_prior[i])),
                ("Prior narrow/pos day", bool(prev_narrow_or_pos[i])),
                ("No +4% BO in 10D", bool(max_ret_10_prev[i] < 4.0)),
                ("TI65 <= 0.97 (Downtrend)", t65 <= 0.97),
                ("Vol > prev & >= 1.2x 10D", (vn > vp) and (vn >= 1.2 * av10)),
                ("F&O Shortable Overnight", sym in fno_syms),
                ("Day drop <= 8% & Risk <= 8%", (p_chg >= -8.0) and (day_stop_pct <= 8.0)),
            ]
            bear_bd.append(
                build_stock_row(i, sym, sector_map, fno_syms, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "short", tags, checks)
            )

        # 5. Bearish Anticipation (TI65 <= 0.95, tight pause, prioritize F&O)
        if (t65 <= 0.95) and (-1.5 <= p_chg <= 1.5) and (float(min_turn3[i]) >= 100.0):
            if (not bool(dn3_prior[i])) and (float(max_ret_10_prev[i]) < 4.0) and (rn <= 1.05 * a14):
                tags = ["TI65-"]
                if rn <= 0.75 * a14:
                    tags.append("Bear Coil")
                trig_px = min(float(l_now[i]), float(L[-2, i]))
                checks = [
                    ("Tight range <= 0.85x ATR", rn <= 0.85 * a14),
                    ("Low vol bounce (<10D avg)", vn < av10),
                    ("No +4% BO in 10D", bool(max_ret_10_prev[i] < 4.0)),
                    ("Not down 3 days prior", not bool(dn3_prior[i])),
                    ("TI65 <= 0.95", t65 <= 0.95),
                    ("Below 20SMA", float(c_now[i]) < float(sma20[i])),
                    ("F&O Shortable Overnight", sym in fno_syms),
                ]
                bear_ant.append(
                    build_stock_row(i, sym, sector_map, fno_syms, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "short", tags, checks, trigger_price=trig_px)
                )

    # Stockbee 2017 sorting:
    # Bullish MB sorted by A-score (which penalizes >8% extended candles), non-extended first, then C-O %
    bull_mb.sort(key=lambda r: (-r["score"], r["pct"] > 8.0, -r["oc_pct"], -r["turn_cr"]))
    bull_ant.sort(key=lambda r: (-r["score"], r["atr_pct"], -r["ti65"]))
    ep_shock.sort(key=lambda r: (-r["vx50"], -r["turn_cr"]))
    bear_bd.sort(key=lambda r: (-int(r["fno"]), -r["score"], r["oc_pct"]))
    bear_ant.sort(key=lambda r: (-int(r["fno"]), -r["score"], r["ti65"]))

    # Cap each list at 120 rows so static JSON stays fast & lightweight
    payload = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date": dates[-1],
        "universe_checked": int(np.sum(base)),
        "fno_count": len(fno_syms),
        "verdict": verdict,
        "counts": {
            "bull_mb": len(bull_mb),
            "bull_ant": len(bull_ant),
            "ep_shock": len(ep_shock),
            "bear_bd": len(bear_bd),
            "bear_ant": len(bear_ant),
        },
        "scans": {
            "bull_mb": bull_mb[:120],
            "bull_ant": bull_ant[:120],
            "ep_shock": ep_shock[:120],
            "bear_bd": bear_bd[:120],
            "bear_ant": bear_ant[:120],
        },
    }
    return payload


def main() -> None:
    payload = run_scanners()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = OUT_DIR / "latest.json"
    out_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    sz_kb = out_path.stat().st_size / 1024.0
    c = payload["counts"]
    log(
        f"Stockbee EOD scan complete for {payload['date']} ({payload['universe_checked']} liquid stocks): "
        f"verdict='{payload['verdict']['verdict']}' | "
        f"bull_mb={c['bull_mb']}, bull_ant={c['bull_ant']}, ep={c['ep_shock']}, "
        f"bear_bd={c['bear_bd']}, bear_ant={c['bear_ant']} | saved {sz_kb:.1f} KB"
    )


if __name__ == "__main__":
    main()
