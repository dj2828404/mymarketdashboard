"""One-time backfill builder for 6-year Stockbee Market Monitor history (docs/data/stockbee/history.json).

Downloads official NSE sec_bhavdata_full archives from 2020-09-01 (4-month warmup) through the
latest trading day, strictly verifies each file's internal DATE1 column to drop NSE holiday
duplicate files, replays them through RollingMarketEngine from update_monitor.py for exact
formula parity (split/bonus-adjusted), and exports a compact positional-array JSON covering
2021-01-01 -> present (~1,470+ real NSE trading days).

For nightly incremental updates, scripts/update_stockbee.py merges docs/data/monitor/daily.json
into history.json without re-downloading historical bhavcopies.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import datetime as dt
import json
from pathlib import Path
import sys
import time

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import update_monitor as um  # noqa: E402

ROOT = SCRIPT_DIR.parent
DAILY_PATH = ROOT / "docs" / "data" / "monitor" / "daily.json"
OUT_PATH = ROOT / "docs" / "data" / "stockbee" / "history.json"

FIELDS = [
    "d",
    "u",
    "b4",
    "s4",
    "r5",
    "r10",
    "q25b",
    "q25s",
    "q25r",
    "m25b",
    "m25s",
    "m50b",
    "m50s",
    "b34",
    "s34",
    "ma10",
    "em",
    "t_up",
    "t_dn",
]


def _csv_matches_date(text: str, target_date: dt.date) -> bool:
    """Return True only if the CSV's DATE1 column actually equals target_date.

    NSE archives frequently return HTTP 200 with the previous trading day's file
    on market holidays; checking DATE1 prevents duplicate holiday sessions.
    """
    lines = text.splitlines()
    if len(lines) < 2:
        return False
    reader = csv.reader(lines[:12])
    try:
        header = [h.strip().upper() for h in next(reader)]
        date_ix = header.index("DATE1")
    except (StopIteration, ValueError):
        return False
    for row in reader:
        if len(row) <= date_ix:
            continue
        raw = row[date_ix].strip()
        if not raw:
            continue
        for fmt in ("%d-%b-%Y", "%d-%b-%y", "%Y-%m-%d", "%d-%m-%Y"):
            try:
                return dt.datetime.strptime(raw, fmt).date() == target_date
            except ValueError:
                continue
    return False


def fetch_verified_bhavcopy(day: dt.date) -> dict | None:
    sess = um.get_thread_session()
    stamp = day.strftime("%d%m%Y")
    for tpl in um.BHAV_URLS:
        url = tpl.format(d=stamp)
        for attempt in range(2):
            try:
                r = sess.get(url, timeout=18)
            except Exception:
                time.sleep(0.5 * (attempt + 1))
                continue
            if r.status_code == 404:
                break
            if r.status_code == 200:
                if not _csv_matches_date(r.text, day):
                    # Holiday file repeating prior session's DATE1
                    return None
                parsed = um.parse_bhavcopy_csv(r.text)
                if parsed:
                    return parsed
            time.sleep(0.3)
    return None


def fetch_verified_batch(dates: list[dt.date], max_workers: int = 14) -> dict[str, dict]:
    results: dict[str, dict] = {}
    total = len(dates)
    done = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = {pool.submit(fetch_verified_bhavcopy, d): d for d in dates}
        for fut in as_completed(futs):
            d = futs[fut]
            done += 1
            try:
                res = fut.result()
                if res:
                    results[d.isoformat()] = res
            except Exception:
                pass
            if done % 150 == 0 or done == total:
                um.log(f"  Fetched {done}/{total} weekdays ({len(results)} real trading days)")
    return results


def record_to_row(rec: dict, t_up: int = 0, t_dn: int = 0) -> list:
    sb = rec.get("sb") or {}
    ma = rec.get("ma") or []
    mbi = rec.get("mbi") or {}
    ma10 = float(ma[1]) if len(ma) > 1 and ma[1] is not None else 0.0
    em = round(float(mbi["em"]), 2) if mbi.get("em") is not None else None
    return [
        str(rec["d"]),
        int(rec.get("u") or 0),
        int(sb.get("b4") or 0),
        int(sb.get("s4") or 0),
        round(float(sb.get("r5") or 0.0), 2),
        round(float(sb.get("r10") or 0.0), 2),
        int(sb.get("q25b") or 0),
        int(sb.get("q25s") or 0),
        round(float(sb.get("q25r") or 0.0), 2),
        int(sb.get("m25b") or 0),
        int(sb.get("m25s") or 0),
        int(sb.get("m50b") or 0),
        int(sb.get("m50s") or 0),
        int(sb.get("b34") or 0),
        int(sb.get("s34") or 0),
        round(ma10, 2),
        em,
        int(t_up),
        int(t_dn),
    ]


def recompute_thrust(rows: list[list]) -> list[list]:
    """Recompute 5D thrust day counts (t_up: b4>=120, t_dn: s4>=120) chronologically."""
    b4_idx = FIELDS.index("b4")
    s4_idx = FIELDS.index("s4")
    tup_idx = FIELDS.index("t_up")
    tdn_idx = FIELDS.index("t_dn")
    rows.sort(key=lambda r: r[0])
    out: list[list] = []
    for i, row in enumerate(rows):
        tail = rows[max(0, i - 4) : i + 1]
        t_up = sum(1 for x in tail if int(x[b4_idx]) >= 120)
        t_dn = sum(1 for x in tail if int(x[s4_idx]) >= 120)
        r_copy = list(row)
        r_copy[tup_idx] = t_up
        r_copy[tdn_idx] = t_dn
        out.append(r_copy)
    return out


def weekdays_between(start: dt.date, end: dt.date) -> list[dt.date]:
    days: list[dt.date] = []
    cur = start
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur)
        cur += dt.timedelta(days=1)
    return days


def main() -> None:
    parser = argparse.ArgumentParser(description="Build 6-year Stockbee Market Monitor history.json")
    parser.add_argument("--warmup-start", default="2020-09-01", help="Warmup start date (YYYY-MM-DD)")
    parser.add_argument("--start", default="2021-01-01", help="Output start date (YYYY-MM-DD)")
    parser.add_argument("--end", default="", help="End date (YYYY-MM-DD, defaults to daily.json end_date)")
    parser.add_argument("--workers", type=int, default=16, help="Parallel NSE download workers")
    args = parser.parse_args()

    daily_obj = json.loads(DAILY_PATH.read_text(encoding="utf-8")) if DAILY_PATH.exists() else {}
    end_str = args.end or str(daily_obj.get("end_date") or dt.date.today().isoformat())

    warmup_start = dt.date.fromisoformat(args.warmup_start)
    out_start_str = args.start
    end_date = dt.date.fromisoformat(end_str)

    all_dates = weekdays_between(warmup_start, end_date)
    um.log(f"Downloading verified NSE sec_bhavdata_full for {len(all_dates)} weekdays ({warmup_start} -> {end_date})...")
    bhav_by_date = fetch_verified_batch(all_dates, max_workers=args.workers)
    trading_dates = sorted(bhav_by_date.keys())
    um.log(f"Verified {len(trading_dates)} unique real trading sessions (holiday duplicates dropped).")
    if not trading_dates:
        raise RuntimeError("No bhavcopy files downloaded!")

    all_syms: set[str] = set()
    for ds in trading_dates:
        all_syms.update(bhav_by_date[ds].keys())
    um.log(f"Unique EQ/BE symbols across period: {len(all_syms)}")

    eng = um.RollingMarketEngine(sorted(all_syms), keep_days=280, preserve_order=True)
    records: list[dict] = []
    empty_fno: set[str] = set()
    for idx, ds in enumerate(trading_dates):
        rec = eng.step_daily(ds, bhav_by_date[ds], empty_fno, compute_output=(ds >= out_start_str))
        if rec is not None:
            records.append(rec)
        if (idx + 1) % 250 == 0 or (idx + 1) == len(trading_dates):
            um.log(f"  Replayed {idx + 1}/{len(trading_dates)} sessions (output rows={len(records)})")

    um.compute_em_and_xp(records)
    rows = recompute_thrust([record_to_row(rec) for rec in records if rec["d"] >= out_start_str])

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "start_date": rows[0][0] if rows else "",
        "end_date": rows[-1][0] if rows else "",
        "total_days": len(rows),
        "fields": FIELDS,
        "rows": rows,
    }
    OUT_PATH.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    size_kb = OUT_PATH.stat().st_size / 1024.0
    um.log(
        f"Wrote {OUT_PATH} ({size_kb:.1f} KB): {len(rows)} real trading sessions "
        f"({payload['start_date']} -> {payload['end_date']})."
    )


if __name__ == "__main__":
    main()
