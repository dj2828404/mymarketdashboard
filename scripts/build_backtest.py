"""Build compact Backtest + Setup Charts datasets from HuggingFace 1-min & daily NSE Parquet.

Source: https://huggingface.co/datasets/xxparthparekhxx/indian-stock-market-minute-data
Outputs into docs/data/backtest/ (compact, GitHub-Pages-safe):
  - meta.json         metadata & setup counts
  - breadth.json      daily Cash/F&O MR20, U4/D4, U2/D2, W20/Dw20, CR net, T3A streak, SA regime, EM, FII Z60 (2022–2026-11-13)
  - setups.json       matched setups with exact 3-min trigger time/price, SA/FII context & post-entry OHLC
  - daily_bars.json   deduplicated daily OHLCV for matched symbols (60D+ pre-window through post-window)
  - m_YYYY-MM.json    lazy monthly 3-minute OHLCV+VWAP replay chunks keyed by "SYMBOL|YYYY-MM-DD"

Raw 13.7 GB 1-min shards are streamed one at a time to a scratch dir and deleted immediately after scanning.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
import datetime as dt
import json
import math
from pathlib import Path
import subprocess
import time

import duckdb
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "docs" / "data" / "backtest"
HF_BASE = "https://huggingface.co/datasets/xxparthparekhxx/indian-stock-market-minute-data/resolve/main"
DEFAULT_SCRATCH = Path(
    "/home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/"
    "a79a79a3-2018-4e7a-a8b6-af2306774dea/scratch/hf_data"
)

MIN_SHARDS = [f"minute/train-{i:05d}.parquet" for i in range(10)]


def log(msg: str) -> None:
    print(f"[backtest] {msg}", flush=True)


def load_fno_symbols() -> set[str]:
    u_path = ROOT / "docs" / "data" / "live" / "universe.json"
    if not u_path.exists():
        return set()
    data = json.loads(u_path.read_text(encoding="utf-8"))
    return {s["s"] for s in data.get("stocks", []) if s.get("f")}


def load_monitor_em() -> dict[str, float]:
    p = ROOT / "docs" / "data" / "monitor" / "daily.json"
    if not p.exists():
        return {}
    data = json.loads(p.read_text(encoding="utf-8"))
    out: dict[str, float] = {}
    for row in data.get("days", []):
        em = (row.get("mbi") or {}).get("em")
        if row.get("d") and em is not None:
            out[row["d"]] = round(float(em), 2)
    return out


def load_fii_z60() -> dict[str, float]:
    fii_dir = ROOT / "docs" / "data" / "fii_dii"
    rows = []
    for yr in range(2020, 2028):
        yp = fii_dir / f"{yr}.json"
        if not yp.exists():
            continue
        payload = json.loads(yp.read_text(encoding="utf-8"))
        for r in payload.get("days", []):
            fii = ((r.get("oi") or {}).get("FII")) or []
            if len(fii) >= 4:
                l, s = fii[2] or 0, fii[3] or 0
                lp = (l / (l + s) * 100.0) if (l + s) > 0 else None
                rows.append((r["d"], lp))
    rows.sort(key=lambda x: x[0])
    out: dict[str, float] = {}
    vals: list[float] = []
    for d_str, lp in rows:
        if lp is None:
            continue
        vals.append(lp)
        win = vals[-60:]
        if len(win) >= 20:
            arr = np.asarray(win, dtype=np.float64)
            sd = float(arr.std(ddof=0))
            if sd > 1e-9:
                out[d_str] = round((lp - float(arr.mean())) / sd, 2)
    return out


def classify_sa_regime(mr20: float, mr20_prev: float | None, w20: int, u4: int, d4: int, flips4: int) -> str:
    """SA Traffic Signal Model 2.0 from @rk_onkar's Article 3 infographic."""
    if mr20 < 35:
        return "DANGER"
    if mr20 >= 80 and w20 >= 15 and d4 > u4:
        return "DANGER"
    if mr20 > 45 and u4 >= 200 and d4 <= 45:
        return "TRENDING"
    if mr20 > 50 and u4 >= 90 and d4 <= 45 and u4 > d4 and flips4 <= 2:
        return "TRENDING"
    if mr20 > 50 and u4 > d4 * 1.35 and flips4 <= 2:
        return "TRENDING"
    if flips4 >= 3 or (u4 >= 45 and d4 >= 45 and abs(u4 - d4) <= max(25, 0.35 * max(u4, d4))):
        return "CHOP"
    if 35 <= mr20 <= 55:
        return "CAUTION"
    if mr20_prev is not None and mr20 < mr20_prev and d4 >= u4:
        return "CAUTION"
    return "CAUTION"


def compute_breadth(con: duckdb.DuckDBPyConnection, day_pq: Path, eq_syms: list[str], fno_syms: set[str]) -> dict[str, dict]:
    """Compute Cash MR20 (20 EMA), F&O MR20, U4/D4, U2/D2, W20/Dw20, CR net, T3A streak, SA Traffic Signal."""
    log("Computing daily market breadth (2022–2026-11-13) from day.parquet...")
    con.execute("DROP TABLE IF EXISTS _b_eq")
    con.execute("CREATE TEMP TABLE _b_eq (symbol VARCHAR, is_fno BOOLEAN)")
    con.executemany("INSERT INTO _b_eq VALUES (?, ?)", [(s, s in fno_syms) for s in eq_syms])

    rows = con.execute(
        f"""
        SELECT
            d.symbol,
            CAST(d.timestamp + INTERVAL 330 MINUTE AS DATE) AS dt,
            d.open, d.high, d.low, d.close, d.volume,
            e.is_fno
        FROM '{day_pq}' d
        JOIN _b_eq e ON e.symbol = d.symbol
        WHERE CAST(d.timestamp + INTERVAL 330 MINUTE AS DATE) >= DATE '2021-06-01'
        ORDER BY d.symbol, dt
        """
    ).fetchall()

    # Recursive 20-day EMA per symbol + 1D/5D returns + CR %
    alpha = 2.0 / 21.0
    agg: dict[str, list[float]] = defaultdict(lambda: [0] * 14)
    # [cash_n, cash_abv, fno_n, fno_abv, u4, d4, u2_f, d2_f, w20, dw20, c_cr_hi, c_cr_lo, f_cr_hi, f_cr_lo]

    cur_sym = None
    ema20 = None
    closes: list[float] = []
    for sym, dt_obj, o, h, l, c, v, is_fno in rows:
        if sym != cur_sym:
            cur_sym = sym
            ema20 = float(c)
            closes = [float(c)]
            prev_c = None
            c5 = None
        else:
            prev_c = closes[-1]
            c5 = closes[-5] if len(closes) >= 5 else None
            ema20 = float(c) * alpha + ema20 * (1.0 - alpha)
            closes.append(float(c))
            if len(closes) > 10:
                closes.pop(0)

        if dt_obj < dt.date(2022, 1, 1):
            continue
        if v is None or v <= 0 or c is None or c <= 0:
            continue
        d_str = dt_obj.isoformat()
        a = agg[d_str]
        a[0] += 1
        if c > ema20:
            a[1] += 1
        if is_fno:
            a[2] += 1
            if c > ema20:
                a[3] += 1

        if prev_c and prev_c > 0:
            r1 = (c - prev_c) / prev_c
            if r1 >= 0.04:
                a[4] += 1
            elif r1 <= -0.04:
                a[5] += 1
            if is_fno:
                if r1 >= 0.02:
                    a[6] += 1
                elif r1 <= -0.02:
                    a[7] += 1
        if c5 and c5 > 0:
            r5 = (c - c5) / c5
            if r5 >= 0.20:
                a[8] += 1
            elif r5 <= -0.20:
                a[9] += 1

        rng = (h - l) if (h is not None and l is not None) else 0.0
        if rng > 0:
            cr = (c - l) / rng
            if cr >= 0.70:
                a[10] += 1
                if is_fno:
                    a[12] += 1
            elif cr <= 0.30:
                a[11] += 1
                if is_fno:
                    a[13] += 1

    em_map = load_monitor_em()
    z60_map = load_fii_z60()

    dates = sorted(agg)
    out: dict[str, dict] = {}
    streak = 0
    dirs: list[int] = []
    prev_mr20 = None
    for d_str in dates:
        a = agg[d_str]
        cash_mr20 = round(100.0 * a[1] / a[0], 2) if a[0] else 0.0
        fno_mr20 = round(100.0 * a[3] / a[2], 2) if a[2] else 0.0
        if prev_mr20 is None:
            cur_dir = 0
            streak = 0
        else:
            cur_dir = 1 if cash_mr20 >= prev_mr20 else -1
            if dirs and dirs[-1] == cur_dir:
                streak += cur_dir
            else:
                streak = cur_dir
            dirs.append(cur_dir)
        flips4 = 0
        tail = dirs[-5:]
        for i in range(1, len(tail)):
            if tail[i] != tail[i - 1]:
                flips4 += 1
        regime = classify_sa_regime(cash_mr20, prev_mr20, int(a[8]), int(a[4]), int(a[5]), flips4)
        out[d_str] = {
            "d": d_str,
            "n": int(a[0]),
            "mr20": cash_mr20,
            "f_mr20": fno_mr20,
            "u4": int(a[4]),
            "d4": int(a[5]),
            "u2": int(a[6]),
            "d2": int(a[7]),
            "w20": int(a[8]),
            "dw20": int(a[9]),
            "c_cr": int(a[10] - a[11]),
            "f_cr": int(a[12] - a[13]),
            "t3a": int(streak),
            "flips4": int(flips4),
            "sa": regime,
            "em": em_map.get(d_str),
            "z60": z60_map.get(d_str),
        }
        prev_mr20 = cash_mr20
    log(f"Breadth ready: {len(out)} days ({dates[0]} -> {dates[-1]}), latest MR20={out[dates[-1]]['mr20']}%")
    return out


def r2(v: float | None) -> float:
    if v is None or not math.isfinite(v):
        return 0.0
    return round(float(v), 2)


def build_daily_candidates(
    con: duckdb.DuckDBPyConnection,
    day_pq: Path,
    eq_syms: list[str],
    fno_syms: set[str],
    breadth: dict[str, dict],
    start_date: str,
    end_date: str,
    min_vp_cr: float,
) -> tuple[dict[tuple[str, str], dict], dict[str, list[list]], set[str]]:
    """Find daily candidate (symbol, date) pairs and extract deduplicated daily bars (60D+ buffer)."""
    log(f"Scanning daily candidates ({start_date} -> {end_date}, VP >= Rs {min_vp_cr} Cr or F&O)...")
    start_dt = dt.date.fromisoformat(start_date)
    buf_dt = start_dt - dt.timedelta(days=115)  # ~75 trading days before start for 60D chart window

    con.execute("DROP TABLE IF EXISTS _c_eq")
    con.execute("CREATE TEMP TABLE _c_eq (symbol VARCHAR, is_fno BOOLEAN)")
    con.executemany("INSERT INTO _c_eq VALUES (?, ?)", [(s, s in fno_syms) for s in eq_syms])

    rows = con.execute(
        f"""
        WITH base AS (
            SELECT
                d.symbol,
                CAST(d.timestamp + INTERVAL 330 MINUTE AS DATE) AS dt,
                d.open, d.high, d.low, d.close, d.volume,
                e.is_fno
            FROM '{day_pq}' d
            JOIN _c_eq e ON e.symbol = d.symbol
            WHERE CAST(d.timestamp + INTERVAL 330 MINUTE AS DATE) >= DATE '{buf_dt.isoformat()}'
              AND CAST(d.timestamp + INTERVAL 330 MINUTE AS DATE) <= DATE '{end_date}'
            ORDER BY d.symbol, dt
        )
        SELECT symbol, dt, open, high, low, close, volume, is_fno FROM base
        """
    ).fetchall()

    # Group by symbol for clean forward (D1..D4) and backward (prior 1..20) indexing
    by_sym: dict[str, list[tuple]] = defaultdict(list)
    for row in rows:
        if row[6] is not None and row[6] > 0 and row[5] is not None and row[5] > 0:
            by_sym[row[0]].append(row)

    candidates: dict[tuple[str, str], dict] = {}
    matched_syms: set[str] = set()

    for sym, bars in by_sym.items():
        n = len(bars)
        is_fno = bool(bars[0][7])
        for i in range(5, n):
            _, dt_obj, o, h, l, c, v, _ = bars[i]
            d_str = dt_obj.isoformat()
            if d_str < start_date:
                continue
            o, h, l, c, v = float(o), float(h), float(l), float(c), int(v)
            if c < 20.0 or o <= 0 or h <= 0 or l <= 0:
                continue
            vp_cr = c * v / 1e7
            if not is_fno and vp_cr < min_vp_cr:
                continue

            _, _, po, ph, pl, pc, _, _ = bars[i - 1]
            _, _, p2o, _, _, p2c, _, _ = bars[i - 2]
            _, _, _, _, _, p3c, _, _ = bars[i - 3]
            _, _, _, _, _, p4c, _, _ = bars[i - 4]
            pc, p2c, p3c, p4c = float(pc), float(p2c), float(p3c), float(p4c)
            if pc <= 0 or p2c <= 0 or p3c <= 0:
                continue

            rng = h - l
            cr_pct = ((c - l) / rng * 100.0) if rng > 0 else 50.0
            body = abs(c - o)
            b1 = abs(float(pc) - float(po))
            b2 = abs(float(p2c) - float(p2o))
            day_pct = (c - pc) / pc * 100.0
            from_open = (c - o) / o * 100.0
            prev1_chg = (pc - p2c) / p2c * 100.0
            prev2_chg = (p2c - p3c) / p3c * 100.0

            w20_bars = bars[max(0, i - 20):i]
            v20 = sum(float(x[6]) for x in w20_bars) / len(w20_bars) if w20_bars else 0.0
            vp20 = sum(float(x[5]) * float(x[6]) / 1e7 for x in w20_bars) / len(w20_bars) if w20_bars else 0.0
            rvol = (v / v20) if v20 > 0 else 0.0

            # Trailing 5-day high/low & 20-day high for Bottom Bounce / Reversal
            w5_bars = bars[max(0, i - 5):i]
            w5_hi = max(float(x[3]) for x in w5_bars)
            w5_lo = min(float(x[4]) for x in w5_bars)
            tight_rng_pct = ((w5_hi - w5_lo) / pc * 100.0) if pc > 0 else 99.0
            h20 = max(float(x[3]) for x in w20_bars) if w20_bars else pc
            dd20_pct = ((pc - h20) / h20 * 100.0) if h20 > 0 else 0.0

            # Consecutive up/down streaks before today
            up_streak = 0
            for k in range(i - 1, max(0, i - 10), -1):
                if float(bars[k][5]) > float(bars[k - 1][5]):
                    up_streak += 1
                else:
                    break
            down_streak = 0
            for k in range(i - 1, max(0, i - 10), -1):
                if float(bars[k][5]) < float(bars[k - 1][5]):
                    down_streak += 1
                else:
                    break

            b_info = breadth.get(d_str) or {}
            mr20 = float(b_info.get("mr20") or 50.0)

            tags: list[str] = []
            # 1. MB Bullish (8-rule RE OR % threshold)
            mb_re_bull = (
                cr_pct >= 80.0
                and vp_cr >= 5.0
                and body >= max(b1, b2)
                and prev1_chg <= 2.5
                and prev2_chg <= 2.5
                and 0.6 <= from_open <= 20.0
                and c > o
            )
            mb_pct_bull = (c > o and vp_cr >= 5.0 and day_pct >= (2.5 if is_fno else 4.0))
            if mb_re_bull or mb_pct_bull:
                tags.append("mb_bull")

            # 2. MB Bearish (mirror)
            mb_re_bear = (
                cr_pct <= 20.0
                and vp_cr >= 5.0
                and body >= max(b1, b2)
                and prev1_chg >= -2.5
                and prev2_chg >= -2.5
                and -20.0 <= from_open <= -0.6
                and c < o
            )
            mb_pct_bear = (c < o and vp_cr >= 5.0 and day_pct <= (-2.5 if is_fno else -4.0))
            if mb_re_bear or mb_pct_bear:
                tags.append("mb_bear")

            # 3. EPV (transparent High-RVOL catalyst bar rule)
            if vp_cr >= 10.0 and rvol >= 3.0 and day_pct >= 5.0:
                tags.append("epv_bull")
            if vp_cr >= 10.0 and rvol >= 3.0 and day_pct <= -5.0:
                tags.append("epv_bear")

            # 4. Bottom Bounce (MR20 < 20, F&O or liquid >= 20 Cr avg, tight 2-5d + expansion)
            if (
                mr20 < 20.0
                and (is_fno or vp20 >= 20.0)
                and tight_rng_pct <= 10.0
                and dd20_pct <= -8.0
                and c > o
                and body > max(b1, b2)
                and vp_cr >= 5.0
            ):
                tags.append("bb")

            # 5. Reversal Bullish (3+ down days then strong bullish close)
            if (
                down_streak >= 3
                and c > o
                and cr_pct >= 65.0
                and (is_fno or vp20 >= 15.0)
                and vp_cr >= 5.0
            ):
                tags.append("rev_bull")

            # 6. Fade Short intraday candidate (hit >= +4.5% non-F&O or >= +3% F&O intraday)
            hi_pct = (h - pc) / pc * 100.0
            if hi_pct >= (3.0 if is_fno else 4.5) and vp_cr >= (10.0 if is_fno else 15.0):
                tags.append("fade_cand")

            if not tags:
                continue

            # Forward Day 1..4 OHLCV (for instant client-side SL/Exit recalculation)
            fwd: list[list[float]] = []
            for k in range(1, 5):
                if i + k < n:
                    _, fdt, fo, fh, fl, fc, _, _ = bars[i + k]
                    fwd.append([r2(fo), r2(fh), r2(fl), r2(fc)])

            candidates[(sym, d_str)] = {
                "sym": sym,
                "d": d_str,
                "is_fno": is_fno,
                "o": o,
                "h": h,
                "l": l,
                "c": c,
                "v": v,
                "pc": pc,
                "vp_cr": vp_cr,
                "rvol": rvol,
                "cr_pct": cr_pct,
                "day_pct": day_pct,
                "from_open": from_open,
                "body_re": (body / max(b1, b2)) if max(b1, b2) > 0 else 1.0,
                "prev1_chg": prev1_chg,
                "prev2_chg": prev2_chg,
                "mb_re_bull": mb_re_bull,
                "mb_pct_bull": mb_pct_bull,
                "mb_re_bear": mb_re_bear,
                "mb_pct_bear": mb_pct_bear,
                "tight_rng_pct": tight_rng_pct,
                "dd20_pct": dd20_pct,
                "up_streak": up_streak,
                "down_streak": down_streak,
                "tags": tags,
                "fwd": fwd,
            }
            matched_syms.add(sym)

    # Extract deduplicated daily bars for matched symbols (buf_dt -> end_date)
    daily_bars: dict[str, list[list]] = {}
    for sym in sorted(matched_syms):
        daily_bars[sym] = [
            [int(b[1].strftime("%Y%m%d")), r2(b[2]), r2(b[3]), r2(b[4]), r2(b[5]), int(b[6])]
            for b in by_sym[sym]
        ]

    log(f"Daily candidates: {len(candidates)} unique (sym, date) across {len(matched_syms)} symbols.")
    return candidates, daily_bars, matched_syms


def process_minute_shard(
    con: duckdb.DuckDBPyConnection,
    shard_path: Path,
    candidates: dict[tuple[str, str], dict],
    start_date: str,
    end_date: str,
    chunks: dict[str, dict[str, list[list]]],
    out_setups: list[list],
    breadth: dict[str, dict],
) -> tuple[int, int]:
    """Aggregate 1-min -> 3-min OHLCV + true 1-min VWAP for candidate (sym, date) pairs in one shard."""
    # Check which symbols reside in this shard to avoid registering huge tables unnecessarily
    shard_syms = {
        r[0] for r in con.execute(f"SELECT DISTINCT symbol FROM '{shard_path}'").fetchall()
    }
    needed_pairs = [(s, d) for (s, d) in candidates if s in shard_syms]
    if not needed_pairs:
        return 0, 0

    con.execute("DROP TABLE IF EXISTS _need")
    con.execute("CREATE TEMP TABLE _need (symbol VARCHAR, dt DATE)")
    con.executemany("INSERT INTO _need VALUES (?, ?)", [(s, dt.date.fromisoformat(d)) for s, d in needed_pairs])

    # Aggregate 1-min UTC -> IST (+330 min) -> 3-min buckets (09:15..15:30 IST = minute 555..930)
    # Also compute true cumulative 1-min typical-price * volume for accurate VWAP!
    q = f"""
    WITH m1 AS (
        SELECT
            m.symbol,
            CAST(m.timestamp + INTERVAL 330 MINUTE AS DATE) AS dt,
            EXTRACT(HOUR FROM m.timestamp + INTERVAL 330 MINUTE) * 60
                + EXTRACT(MINUTE FROM m.timestamp + INTERVAL 330 MINUTE) AS tmin,
            m.open, m.high, m.low, m.close, m.volume,
            SUM(((m.high + m.low + m.close) / 3.0) * m.volume)
                OVER (PARTITION BY m.symbol, CAST(m.timestamp + INTERVAL 330 MINUTE AS DATE) ORDER BY m.timestamp) AS cum_pv,
            SUM(m.volume)
                OVER (PARTITION BY m.symbol, CAST(m.timestamp + INTERVAL 330 MINUTE AS DATE) ORDER BY m.timestamp) AS cum_v
        FROM '{shard_path}' m
        JOIN _need n
          ON n.symbol = m.symbol
         AND CAST(m.timestamp + INTERVAL 330 MINUTE AS DATE) = n.dt
        WHERE CAST(m.timestamp + INTERVAL 330 MINUTE AS DATE) BETWEEN DATE '{start_date}' AND DATE '{end_date}'
    ),
    b3 AS (
        SELECT
            symbol,
            dt,
            CAST(FLOOR(tmin / 3) * 3 AS INTEGER) AS bmin,
            arg_min(open, tmin) AS o,
            MAX(high) AS h,
            MIN(low) AS l,
            arg_max(close, tmin) AS c,
            SUM(volume) AS v,
            arg_max(cum_pv / NULLIF(cum_v, 0), tmin) AS vwap
        FROM m1
        WHERE tmin >= 555 AND tmin < 930
        GROUP BY symbol, dt, bmin
    )
    SELECT symbol, dt, bmin, o, h, l, c, v, vwap
    FROM b3
    ORDER BY symbol, dt, bmin
    """
    rows = con.execute(q).fetchall()
    by_pair: dict[tuple[str, str], list[list]] = defaultdict(list)
    for sym, dt_obj, bmin, o, h, l, c, v, vwap in rows:
        d_str = dt_obj.isoformat()
        by_pair[(sym, d_str)].append([int(bmin), r2(o), r2(h), r2(l), r2(c), int(v or 0), r2(vwap if vwap else c)])

    added_setups = 0
    saved_days = 0
    for (sym, d_str), bars3 in by_pair.items():
        if len(bars3) < 10:
            continue
        info = candidates[(sym, d_str)]
        pc = info["pc"]
        is_fno = info["is_fno"]
        b_info = breadth.get(d_str) or {}
        mr20 = b_info.get("mr20")
        f_mr20 = b_info.get("f_mr20")
        c_cr_net = b_info.get("c_cr")
        f_cr_net = b_info.get("f_cr")
        em = b_info.get("em")
        z60 = b_info.get("z60")
        sa = b_info.get("sa")
        t3a = b_info.get("t3a")
        fwd = info["fwd"]

        day_open = bars3[0][1]
        day_close = bars3[-1][4]
        day_high = max(b[2] for b in bars3)
        day_low = min(b[3] for b in bars3)
        tot_v = sum(b[5] for b in bars3) or 1
        cum_v = 0
        cum_turn_cr = 0.0
        matched_any_for_day = False

        def fmt_time(tmin: int) -> str:
            return f"{tmin // 60:02d}:{tmin % 60:02d}"

        def sim_long(entry_idx: int, entry_p: float, max_sl_pct: float = 4.0) -> tuple[float, float, float, float, float, list[float]]:
            """Simulate long trade: stop at day's low up to entry (capped at max_sl_pct), exit Day 3 close."""
            lod_to_entry = min(b[3] for b in bars3[:entry_idx + 1])
            stop_p = max(lod_to_entry, entry_p * (1.0 - max_sl_pct / 100.0))
            if stop_p >= entry_p * 0.995:
                stop_p = entry_p * (1.0 - min(max_sl_pct, 2.0) / 100.0)
            risk_pct = (entry_p - stop_p) / entry_p * 100.0
            stopped = False
            exit_p = day_close
            # Intraday check after entry
            for b in bars3[entry_idx + 1:]:
                if b[3] <= stop_p:
                    stopped = True
                    exit_p = stop_p
                    break
            d_rets: list[float] = []
            best_hi = max((b[2] for b in bars3[entry_idx + 1:]), default=entry_p)
            for k, fo_bar in enumerate(fwd):
                fo_o, fo_h, fo_l, fo_c = fo_bar
                if not stopped:
                    if fo_l <= stop_p:
                        stopped = True
                        exit_p = stop_p
                    else:
                        best_hi = max(best_hi, fo_h)
                        if k == 2:
                            exit_p = fo_c
                if k < 3:
                    d_rets.append(r2((fo_c - entry_p) / entry_p * 100.0))
            if not stopped and len(fwd) < 3 and fwd:
                exit_p = fwd[-1][3]
            raw_ret = (exit_p - entry_p) / entry_p * 100.0
            net_ret = raw_ret - 0.25  # approx CNC charges + slippage
            r_mult = net_ret / risk_pct if risk_pct > 0 else 0.0
            best4_pct = (best_hi - entry_p) / entry_p * 100.0
            return r2(stop_p), r2(exit_p), r2(net_ret), r2(r_mult), r2(best4_pct), d_rets

        def sim_short_swing(entry_idx: int, entry_p: float, max_sl_pct: float = 4.0) -> tuple[float, float, float, float, float, list[float]]:
            hod_to_entry = max(b[2] for b in bars3[:entry_idx + 1])
            stop_p = min(hod_to_entry, entry_p * (1.0 + max_sl_pct / 100.0))
            if stop_p <= entry_p * 1.005:
                stop_p = entry_p * (1.0 + min(max_sl_pct, 2.0) / 100.0)
            risk_pct = (stop_p - entry_p) / entry_p * 100.0
            stopped = False
            exit_p = day_close
            for b in bars3[entry_idx + 1:]:
                if b[2] >= stop_p:
                    stopped = True
                    exit_p = stop_p
                    break
            best_lo = min((b[3] for b in bars3[entry_idx + 1:]), default=entry_p)
            d_rets: list[float] = []
            for k, fo_bar in enumerate(fwd):
                fo_o, fo_h, fo_l, fo_c = fo_bar
                if not stopped:
                    if fo_h >= stop_p:
                        stopped = True
                        exit_p = stop_p
                    else:
                        best_lo = min(best_lo, fo_l)
                        if k == 2:
                            exit_p = fo_c
                if k < 3:
                    d_rets.append(r2((entry_p - fo_c) / entry_p * 100.0))
            if not stopped and len(fwd) < 3 and fwd:
                exit_p = fwd[-1][3]
            raw_ret = (entry_p - exit_p) / entry_p * 100.0
            net_ret = raw_ret - 0.25
            r_mult = net_ret / risk_pct if risk_pct > 0 else 0.0
            best4_pct = (entry_p - best_lo) / entry_p * 100.0
            return r2(stop_p), r2(exit_p), r2(net_ret), r2(r_mult), r2(best4_pct), d_rets

        def add_row(
            setup: str,
            entry_idx: int,
            entry_p: float,
            stop_p: float,
            exit_p: float,
            ret_pct: float,
            r_mult: float,
            best_pct: float,
            d_rets: list[float],
            extra: dict,
        ) -> None:
            nonlocal added_setups, matched_any_for_day
            t_min = bars3[entry_idx][0]
            mv_sig = (entry_p - pc) / pc * 100.0
            fo_sig = (entry_p - day_open) / day_open * 100.0 if day_open > 0 else 0.0
            gt25 = 1 if (abs(info["day_pct"]) > 25.0 or abs(mv_sig) > 25.0) else 0
            out_setups.append([
                sym,
                d_str,
                fmt_time(t_min),
                t_min,
                setup,
                1 if is_fno else 0,
                r2(entry_p),
                r2(pc),
                r2(day_open),
                r2(day_high),
                r2(day_low),
                r2(day_close),
                r2(info["cr_pct"]),
                r2(fo_sig),
                r2(mv_sig),
                r2(info["day_pct"]),
                r2(info["vp_cr"]),
                r2(info["rvol"]),
                r2(stop_p),
                r2(exit_p),
                r2(ret_pct),
                r2(r_mult),
                r2(best_pct),
                d_rets[0] if len(d_rets) > 0 else None,
                d_rets[1] if len(d_rets) > 1 else None,
                d_rets[2] if len(d_rets) > 2 else None,
                mr20,
                f_mr20,
                c_cr_net,
                f_cr_net,
                em,
                z60,
                sa,
                t3a,
                gt25,
                extra,
            ])
            added_setups += 1
            matched_any_for_day = True

        # Precompute running cumulative turnover (Rs Cr) per 3-min bar
        cum_turns = []
        running = 0.0
        for b in bars3:
            running += (b[4] * b[5]) / 1e7
            cum_turns.append(running)

        tags = set(info["tags"])
        bull_thr = 2.5 if is_fno else 4.0
        bear_thr = -bull_thr

        # --- 1. MB Bullish ---
        if "mb_bull" in tags:
            trig_idx = None
            for idx, b in enumerate(bars3):
                chg = (b[4] - pc) / pc * 100.0
                if chg >= bull_thr and b[4] > day_open:
                    trig_idx = idx
                    break
            if trig_idx is None:
                trig_idx = len(bars3) - 1
            entry_p = bars3[trig_idx][4]
            sl_cap = 2.5 if is_fno else 4.0
            sp, ep, ret, rm, best4, drets = sim_long(trig_idx, entry_p, sl_cap)
            mb_mode = "re" if info["mb_re_bull"] else "pct"
            add_row("mb_bull", trig_idx, entry_p, sp, ep, ret, rm, best4, drets, {
                "mode": mb_mode,
                "re": r2(info["body_re"]),
                "t_cr": r2(cum_turns[trig_idx]),
                "sl_cap": sl_cap,
            })

        # --- 2. MB Bearish ---
        if "mb_bear" in tags:
            trig_idx = None
            for idx, b in enumerate(bars3):
                chg = (b[4] - pc) / pc * 100.0
                if chg <= bear_thr and b[4] < day_open:
                    trig_idx = idx
                    break
            if trig_idx is None:
                trig_idx = len(bars3) - 1
            entry_p = bars3[trig_idx][4]
            sl_cap = 2.5 if is_fno else 4.0
            sp, ep, ret, rm, best4, drets = sim_short_swing(trig_idx, entry_p, sl_cap)
            mb_mode = "re" if info["mb_re_bear"] else "pct"
            add_row("mb_bear", trig_idx, entry_p, sp, ep, ret, rm, best4, drets, {
                "mode": mb_mode,
                "re": r2(info["body_re"]),
                "t_cr": r2(cum_turns[trig_idx]),
                "sl_cap": sl_cap,
            })

        # --- 3. EPV Bullish / Bearish ---
        if "epv_bull" in tags:
            trig_idx = next((i for i, b in enumerate(bars3) if (b[4] - pc) / pc * 100.0 >= 4.0), 0)
            entry_p = bars3[trig_idx][4]
            sp, ep, ret, rm, best4, drets = sim_long(trig_idx, entry_p, 4.0)
            add_row("epv_bull", trig_idx, entry_p, sp, ep, ret, rm, best4, drets, {
                "t_cr": r2(cum_turns[trig_idx]),
                "sl_cap": 4.0,
            })
        if "epv_bear" in tags:
            trig_idx = next((i for i, b in enumerate(bars3) if (b[4] - pc) / pc * 100.0 <= -4.0), 0)
            entry_p = bars3[trig_idx][4]
            sp, ep, ret, rm, best4, drets = sim_short_swing(trig_idx, entry_p, 4.0)
            add_row("epv_bear", trig_idx, entry_p, sp, ep, ret, rm, best4, drets, {
                "t_cr": r2(cum_turns[trig_idx]),
                "sl_cap": 4.0,
            })

        # --- 4. Bottom Bounce (Article 4: MR20 < 20, tight base, SL 2% LOD, exit Day 3 close) ---
        if "bb" in tags:
            trig_idx = next((i for i, b in enumerate(bars3) if (b[4] - day_open) / day_open * 100.0 >= 1.0 and b[4] > b[1]), len(bars3) - 1)
            entry_p = bars3[trig_idx][4]
            sp, ep, ret, rm, best4, drets = sim_long(trig_idx, entry_p, 2.0)
            add_row("bb", trig_idx, entry_p, sp, ep, ret, rm, best4, drets, {
                "tight": r2(info["tight_rng_pct"]),
                "dd20": r2(info["dd20_pct"]),
                "t_cr": r2(cum_turns[trig_idx]),
                "sl_cap": 2.0,
            })

        # --- 5. Reversal Bullish (entry ~15:12 IST, SL day's low capped 2%, exit Day 3 close) ---
        if "rev_bull" in tags:
            trig_idx = next((i for i, b in enumerate(bars3) if b[0] >= 912), len(bars3) - 1)
            entry_p = bars3[trig_idx][4]
            sp, ep, ret, rm, best4, drets = sim_long(trig_idx, entry_p, 2.0)
            add_row("rev_bull", trig_idx, entry_p, sp, ep, ret, rm, best4, drets, {
                "dn_str": info["down_streak"],
                "t_cr": r2(cum_turns[trig_idx]),
                "sl_cap": 2.0,
            })

        # --- 6. Fade Short (EXACT Dec 28 rule: 1st red 3-min candle 09:18-10:30, drop vs prev range >= 70%, cover 15:15) ---
        if "fade_cand" in tags:
            fade_thr = 3.0 if is_fno else 4.5
            red_count = 0
            for idx in range(1, len(bars3)):
                b = bars3[idx]
                if b[0] > 630:  # past 10:30 IST
                    break
                pb = bars3[idx - 1]
                prev_rng = pb[2] - pb[3]
                if b[4] < b[1]:  # red 3-min candle
                    red_count += 1
                    drop_ratio = ((b[2] - b[4]) / prev_rng) if prev_rng > 0 else 0.0
                    hi_so_far = max(x[2] for x in bars3[:idx + 1])
                    mv_hi = (hi_so_far - pc) / pc * 100.0
                    mv_cur = (b[4] - pc) / pc * 100.0
                    if mv_hi >= fade_thr and mv_cur >= 2.0 and drop_ratio >= 0.70 and cum_turns[idx] >= 2.0:
                        entry_p = b[4]
                        stop_p = b[2]
                        risk_pct = (stop_p - entry_p) / entry_p * 100.0
                        if risk_pct < 0.3:
                            stop_p = entry_p * 1.01
                            risk_pct = 1.0
                        if risk_pct > 3.5:
                            break
                        # Intraday cover at 15:15 IST (915)
                        cover_idx = next((j for j in range(idx + 1, len(bars3)) if bars3[j][0] >= 915), len(bars3) - 1)
                        stopped = False
                        exit_p = bars3[cover_idx][4]
                        exit_t = bars3[cover_idx][0]
                        best_lo = entry_p
                        for j in range(idx + 1, cover_idx + 1):
                            bj = bars3[j]
                            if bj[2] >= stop_p:
                                stopped = True
                                exit_p = stop_p
                                exit_t = bj[0]
                                break
                            best_lo = min(best_lo, bj[3])
                        raw_ret = (entry_p - exit_p) / entry_p * 100.0
                        # Dhan intraday charges (~0.04% roundtrip) + 0.10% slippage each way = 0.24%
                        net_ret = raw_ret - 0.24
                        r_mult = net_ret / risk_pct if risk_pct > 0 else 0.0
                        best_pct = (entry_p - best_lo) / entry_p * 100.0
                        gap_pct = (day_open - pc) / pc * 100.0
                        net_hi_pct = (day_high - entry_p) / entry_p * 100.0
                        add_row("fade_short", idx, entry_p, stop_p, exit_p, net_ret, r_mult, best_pct, [], {
                            "drop": round(drop_ratio * 100.0),
                            "red_n": red_count,
                            "gap": r2(gap_pct),
                            "up_str": info["up_streak"],
                            "net_hi": r2(net_hi_pct),
                            "t_cr": r2(cum_turns[idx]),
                            "raw_ret": r2(raw_ret),
                            "exit_t": fmt_time(exit_t),
                            "stopped": 1 if stopped else 0,
                            "sl_cap": r2(risk_pct),
                        })
                        break
                    if red_count >= 2:
                        break

        if matched_any_for_day:
            mk = d_str
            chunks[mk][f"{sym}|{d_str}"] = bars3
            saved_days += 1

    return added_setups, saved_days


def download_shard(rel_path: str, dest: Path) -> None:
    url = f"{HF_BASE}/{rel_path}"
    dest.parent.mkdir(parents=True, exist_ok=True)
    cmd = ["curl", "-sSL", "--fail", "--retry", "3", "-o", str(dest), url]
    subprocess.run(cmd, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build MyMarketDashboard Backtest & Replay JSONs")
    parser.add_argument("--start", default="2026-08-01", help="Intraday start date (YYYY-MM-DD)")
    parser.add_argument("--end", default="2026-11-13", help="Intraday end date (YYYY-MM-DD)")
    parser.add_argument("--min-vp", type=float, default=15.0, help="Min daily turnover Rs Cr for non-F&O (default: 15)")
    parser.add_argument("--scratch", type=Path, default=DEFAULT_SCRATCH, help="Scratch dir for HF parquet files")
    parser.add_argument("--max-shards", type=int, default=10, help="Max minute shards to scan (10 = full universe)")
    parser.add_argument("--keep-shards", action="store_true", help="Keep downloaded minute shards on disk")
    args = parser.parse_args()

    t0 = time.time()
    scratch = args.scratch
    scratch.mkdir(parents=True, exist_ok=True)
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    # Ensure daily + metadata exist in scratch
    for fn, rel in [("symbols.csv", "symbols.csv"), ("calendar.csv", "calendar.csv"), ("day.parquet", "day/train-00000.parquet")]:
        fp = scratch / fn
        if not fp.exists() or fp.stat().st_size == 0:
            log(f"Downloading {rel}...")
            download_shard(rel, fp)

    with open(scratch / "symbols.csv", encoding="utf-8") as f:
        eq_syms = [r["symbol"] for r in csv.DictReader(f) if r.get("type") == "EQ"]
    fno_syms = load_fno_symbols()
    log(f"Universe: {len(eq_syms)} EQ symbols, {len(fno_syms)} F&O symbols.")

    con = duckdb.connect()
    breadth = compute_breadth(con, scratch / "day.parquet", eq_syms, fno_syms)
    (OUT_DIR / "breadth.json").write_text(
        json.dumps([breadth[d] for d in sorted(breadth)], separators=(",", ":")),
        encoding="utf-8",
    )

    candidates, daily_bars, _ = build_daily_candidates(
        con, scratch / "day.parquet", eq_syms, fno_syms, breadth,
        start_date=args.start, end_date=args.end, min_vp_cr=args.min_vp,
    )

    chunks: dict[str, dict[str, list[list]]] = defaultdict(dict)
    out_setups: list[list] = []
    total_saved_days = 0

    shards = MIN_SHARDS[: args.max_shards]
    for si, rel in enumerate(shards):
        local_pq = scratch / f"min_{si:05d}.parquet"
        ts = time.time()
        if not local_pq.exists() or local_pq.stat().st_size < 10_000_000:
            log(f"[{si+1}/{len(shards)}] Downloading {rel}...")
            download_shard(rel, local_pq)
        sz_mb = local_pq.stat().st_size / 1e6
        n_setups, n_days = process_minute_shard(
            con, local_pq, candidates, args.start, args.end, chunks, out_setups, breadth
        )
        total_saved_days += n_days
        log(f"[{si+1}/{len(shards)}] Processed {rel} ({sz_mb:.0f} MB) in {time.time()-ts:.1f}s -> +{n_setups} setups, +{n_days} replay days")
        if not args.keep_shards:
            local_pq.unlink(missing_ok=True)

    # Sort setups newest date, latest trigger time, highest turnover
    out_setups.sort(key=lambda r: (r[1], r[3], r[16]), reverse=True)
    # Prepend compact numeric ID
    final_rows = [[i] + row for i, row in enumerate(out_setups)]

    # Keep only daily bars for symbols that actually produced a final setup
    used_syms = {r[1] for r in final_rows}
    filtered_daily = {s: daily_bars[s] for s in sorted(used_syms) if s in daily_bars}

    # Write outputs
    cols = [
        "id", "sym", "d", "t", "tmin", "setup", "fno",
        "ep", "pc", "o", "h", "l", "c", "cr", "fo", "mv", "dpct", "vp", "rvol",
        "sl", "ex", "ret", "rm", "best", "d1", "d2", "d3",
        "mr20", "f_mr20", "c_cr", "f_cr", "em", "z60", "sa", "t3a", "gt25", "x"
    ]
    (OUT_DIR / "setups.json").write_text(
        json.dumps({"cols": cols, "rows": final_rows}, separators=(",", ":")),
        encoding="utf-8",
    )
    (OUT_DIR / "daily_bars.json").write_text(
        json.dumps(filtered_daily, separators=(",", ":")),
        encoding="utf-8",
    )
    chunk_meta: dict[str, dict] = {}
    for mk in sorted(chunks):
        cp = OUT_DIR / f"d_{mk}.json"
        cp.write_text(json.dumps(chunks[mk], separators=(",", ":")), encoding="utf-8")
        chunk_meta[mk] = {"days": len(chunks[mk]), "bytes": cp.stat().st_size}

    counts: dict[str, int] = defaultdict(int)
    for r in final_rows:
        counts[r[5]] += 1

    meta = {
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "source": "xxparthparekhxx/indian-stock-market-minute-data (MIT)",
        "breadth_range": [min(breadth), max(breadth)] if breadth else [],
        "intraday_start": args.start,
        "intraday_end": args.end,
        "min_vp_non_fno_cr": args.min_vp,
        "total_setups": len(final_rows),
        "total_replay_days": total_saved_days,
        "symbols": len(filtered_daily),
        "fno_count": len(fno_syms),
        "counts": dict(counts),
        "chunks": chunk_meta,
    }
    (OUT_DIR / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    tot_bytes = sum(p.stat().st_size for p in OUT_DIR.glob("*.json"))
    log(
        f"DONE in {time.time()-t0:.1f}s! Setups={len(final_rows)}, ReplayDays={total_saved_days}, "
        f"Symbols={len(filtered_daily)}, TotalSize={tot_bytes/1e6:.2f} MB"
    )
    log(f"Breakdown: {dict(counts)}")


if __name__ == "__main__":
    main()
