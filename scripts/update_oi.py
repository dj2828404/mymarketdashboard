"""Fetch and update NSE Participant OI, Trading Volume, FII Derivatives Stats, Nifty OHLC, VIX, and Cash FII/DII data."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import datetime as dt
import io
import json
import re
import threading
import time
from pathlib import Path

import requests
import xlrd

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
DATA_DIR = Path(__file__).resolve().parent.parent / "docs" / "data" / "fii_dii"
PARTICIPANTS = ("Client", "DII", "FII", "Pro")
TRACKED_INDICES = ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50")
OI_FIELDS = (
    "fut_idx_long",
    "fut_idx_short",
    "fut_stk_long",
    "fut_stk_short",
    "opt_idx_call_long",
    "opt_idx_put_long",
    "opt_idx_call_short",
    "opt_idx_put_short",
    "opt_stk_call_long",
    "opt_stk_put_long",
    "opt_stk_call_short",
    "opt_stk_put_short",
)
OI_ARCHIVE_URLS = (
    "https://nsearchives.nseindia.com/content/nsccl/fao_participant_oi_{stamp}.csv",
    "https://archives.nseindia.com/content/nsccl/fao_participant_oi_{stamp}.csv",
)
VOL_ARCHIVE_URLS = (
    "https://nsearchives.nseindia.com/content/nsccl/fao_participant_vol_{stamp}.csv",
    "https://archives.nseindia.com/content/nsccl/fao_participant_vol_{stamp}.csv",
)
FII_STATS_URLS = (
    "https://nsearchives.nseindia.com/content/fo/fii_stats_{stamp}.xls",
    "https://archives.nseindia.com/content/fo/fii_stats_{stamp}.xls",
)
INDEX_YAHOO_SYMBOLS = {
    "NIFTY": "%5ENSEI",
    "BANKNIFTY": "%5ENSEBANK",
    "FINNIFTY": "NIFTY_FIN_SERVICE.NS",
    "MIDCPNIFTY": "NIFTY_MID_SELECT.NS",
}
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)
_thread_local = threading.local()


def log(*args: object) -> None:
    print(*args, flush=True)


def make_nse_session() -> requests.Session:
    """Create an HTTP session primed with NSE homepage cookies."""
    s = requests.Session()
    s.headers.update({
        "User-Agent": UA,
        "Accept": "*/*",
        "Accept-Language": "en-IN,en;q=0.9",
    })
    try:
        s.get("https://www.nseindia.com", timeout=12)
        time.sleep(0.3)
    except requests.RequestException:
        pass
    return s


def get_thread_session() -> requests.Session:
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = make_nse_session()
        _thread_local.session = sess
    return sess


def parse_number(value: object) -> float | None:
    if value is None:
        return None
    text = str(value).strip().replace(",", "")
    if not text or text in {"-", "--", "NA"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def parse_participant_csv(csv_text: str) -> dict[str, list[int]] | None:
    """Parse an NSE participant OI or trading volume CSV string into 12-int arrays per participant."""
    out: dict[str, list[int]] = {}
    reader = csv.reader(io.StringIO(csv_text))
    for cols in reader:
        if len(cols) < 13:
            continue
        ptype = cols[0].strip()
        if ptype not in PARTICIPANTS:
            continue
        try:
            vals = [int(float(cols[i].strip().replace(",", ""))) for i in range(1, 13)]
        except ValueError:
            continue
        out[ptype] = vals
    return out if len(out) == 4 else None


def fetch_participant_csv(
    session: requests.Session, templates: tuple[str, ...], day: dt.date
) -> dict[str, list[int]] | None:
    """Download and parse participant OI or trading volume CSV for one trading date."""
    stamp = day.strftime("%d%m%Y")
    for template in templates:
        url = template.format(stamp=stamp)
        for attempt in range(2):
            try:
                r = session.get(url, timeout=15, headers={"Referer": "https://www.nseindia.com/"})
            except requests.RequestException:
                time.sleep(0.8 * (attempt + 1))
                continue
            if r.status_code == 404:
                break
            if r.status_code == 200 and "Client" in r.text:
                parsed = parse_participant_csv(r.text)
                if parsed:
                    return parsed
            time.sleep(0.4)
    return None


def parse_fii_stats_xls(content: bytes) -> dict | None:
    """Parse NSE fii_stats_DD-Mon-YYYY.xls into segment totals and per-index Futures/Options stats."""
    try:
        wb = xlrd.open_workbook(file_contents=content)
        sh = wb.sheet_by_index(0)
    except Exception:
        return None

    totals: dict[str, list[float]] = {}
    idx_map: dict[str, dict[str, list[float]]] = {}
    total_keys = {
        "INDEX FUTURES": "fut_idx",
        "INDEX OPTIONS": "opt_idx",
        "STOCK FUTURES": "fut_stk",
        "STOCK OPTIONS": "opt_stk",
    }

    for r_idx in range(sh.nrows):
        row = sh.row_values(r_idx)
        if not row or len(row) < 7:
            continue
        label = re.sub(r"\s+", " ", str(row[0] or "").strip().upper())
        if not label:
            continue

        nums = [parse_number(row[c]) for c in range(1, 7)]
        if any(v is None for v in nums):
            continue
        vec = [
            int(round(nums[0])),
            round(float(nums[1]), 2),
            int(round(nums[2])),
            round(float(nums[3]), 2),
            int(round(nums[4])),
            round(float(nums[5]), 2),
        ]

        if label in total_keys:
            totals[total_keys[label]] = vec
            continue

        for name in TRACKED_INDICES:
            if label == f"{name} FUTURES":
                idx_map.setdefault(name, {})["fut"] = vec
                break
            if label == f"{name} OPTIONS":
                idx_map.setdefault(name, {})["opt"] = vec
                break

    if not totals:
        return None
    out: dict = {"totals": totals}
    if idx_map:
        out["idx"] = idx_map
    return out


def fetch_fii_stats_day(session: requests.Session, day: dt.date) -> dict | None:
    """Download and parse NSE fii_stats Excel report for a single trading date."""
    stamp = day.strftime("%d-%b-%Y")
    for template in FII_STATS_URLS:
        url = template.format(stamp=stamp)
        for attempt in range(2):
            try:
                r = session.get(url, timeout=15, headers={"Referer": "https://www.nseindia.com/"})
            except requests.RequestException:
                time.sleep(0.8 * (attempt + 1))
                continue
            if r.status_code == 404:
                break
            if r.status_code == 200 and len(r.content) > 512:
                parsed = parse_fii_stats_xls(r.content)
                if parsed:
                    return parsed
            time.sleep(0.4)
    return None


def fetch_yahoo_ohlc(symbol: str, start_date: dt.date, end_date: dt.date) -> dict[str, dict[str, float]]:
    """Fetch daily {close, high, low} OHLC values from Yahoo Finance chart API indexed by YYYY-MM-DD."""
    out: dict[str, dict[str, float]] = {}
    p1 = int(dt.datetime.combine(start_date - dt.timedelta(days=5), dt.time.min, tzinfo=IST).timestamp())
    p2 = int(dt.datetime.combine(end_date + dt.timedelta(days=2), dt.time.min, tzinfo=IST).timestamp())
    headers = {"User-Agent": UA, "Accept": "application/json"}
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        url = f"https://{host}/v8/finance/chart/{symbol}?period1={p1}&period2={p2}&interval=1d"
        try:
            r = requests.get(url, headers=headers, timeout=20)
            if r.status_code != 200:
                continue
            payload = r.json().get("chart", {}).get("result", [])
            if not payload:
                continue
            res = payload[0]
            timestamps = res.get("timestamp", [])
            q = res.get("indicators", {}).get("quote", [{}])[0]
            closes = q.get("close", [])
            highs = q.get("high", [])
            lows = q.get("low", [])
            for i, ts in enumerate(timestamps):
                cl = closes[i] if i < len(closes) else None
                if cl is None:
                    continue
                d_str = dt.datetime.fromtimestamp(ts, IST).date().isoformat()
                item: dict[str, float] = {"c": round(float(cl), 2)}
                hi = highs[i] if i < len(highs) else None
                lo = lows[i] if i < len(lows) else None
                if hi is not None:
                    item["h"] = round(float(hi), 2)
                if lo is not None:
                    item["l"] = round(float(lo), 2)
                out[d_str] = item
            if out:
                return out
        except (requests.RequestException, ValueError, KeyError, IndexError):
            continue
    return out


def fetch_yahoo_closes(symbol: str, start_date: dt.date, end_date: dt.date) -> dict[str, float]:
    """Convenience wrapper returning daily closes mapped by YYYY-MM-DD."""
    return {d: v["c"] for d, v in fetch_yahoo_ohlc(symbol, start_date, end_date).items()}


def fetch_nse_nifty_history(
    session: requests.Session, start_date: dt.date, end_date: dt.date
) -> dict[str, dict[str, float]]:
    """Fallback Nifty 50 close/high/low fetcher via NSE historical index API."""
    out: dict[str, dict[str, float]] = {}
    cur = start_date
    while cur <= end_date:
        chunk_end = min(cur + dt.timedelta(days=45), end_date)
        url = (
            "https://www.nseindia.com/api/historical/indicesHistory"
            f"?indexType=NIFTY%2050&from={cur.strftime('%d-%m-%Y')}&to={chunk_end.strftime('%d-%m-%Y')}"
        )
        try:
            r = session.get(url, timeout=15, headers={"Referer": "https://www.nseindia.com/"})
            if r.status_code == 200:
                for item in r.json().get("data", []):
                    raw_dt = item.get("EOD_TIMESTAMP") or item.get("HistoricalDate") or item.get("indexCloseOnlineRecDate")
                    cl = parse_number(item.get("EOD_CLOSE_INDEX_VAL") or item.get("CLOSE") or item.get("closeValue"))
                    if not raw_dt or cl is None:
                        continue
                    hi = parse_number(item.get("EOD_HIGH_INDEX_VAL") or item.get("HIGH"))
                    lo = parse_number(item.get("EOD_LOW_INDEX_VAL") or item.get("LOW"))
                    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d-%m-%Y", "%d %b %Y"):
                        try:
                            d_str = dt.datetime.strptime(str(raw_dt).strip(), fmt).date().isoformat()
                            rec: dict[str, float] = {"c": round(cl, 2)}
                            if hi is not None:
                                rec["h"] = round(hi, 2)
                            if lo is not None:
                                rec["l"] = round(lo, 2)
                            out[d_str] = rec
                            break
                        except ValueError:
                            continue
        except (requests.RequestException, ValueError):
            pass
        cur = chunk_end + dt.timedelta(days=1)
    return out


def fetch_cash_fii_dii(session: requests.Session) -> dict[str, dict[str, float]]:
    """Fetch recent daily Cash FII/DII numbers (Rs Cr) from Moneycontrol and NSE."""
    cash: dict[str, dict[str, float]] = {}

    try:
        r = requests.get(
            "https://www.moneycontrol.com/markets/fii-dii-data/cash/",
            headers={"User-Agent": UA},
            timeout=15,
        )
        if r.status_code == 200:
            m = re.search(r"__NEXT_DATA__[^>]*>(.*?)</script>", r.text)
            if m:
                payload = json.loads(m.group(1))
                rows = (
                    payload.get("props", {})
                    .get("pageProps", {})
                    .get("FiiDiiData", {})
                    .get("fiiDiiData", [])
                )
                for row in rows:
                    d_str = str(row.get("date") or "").strip()
                    if not re.match(r"^\d{4}-\d{2}-\d{2}$", d_str):
                        continue
                    fii_b = parse_number(row.get("fiiPurchase"))
                    fii_s = parse_number(row.get("fiiSales"))
                    fii_n = parse_number(row.get("fiiNet"))
                    dii_b = parse_number(row.get("diiPurchase"))
                    dii_s = parse_number(row.get("diiSale"))
                    dii_n = parse_number(row.get("diiNet"))
                    if fii_n is not None and dii_n is not None:
                        entry: dict[str, float] = {"fii_n": round(fii_n, 2), "dii_n": round(dii_n, 2)}
                        if fii_b is not None:
                            entry["fii_b"] = round(fii_b, 2)
                        if fii_s is not None:
                            entry["fii_s"] = round(fii_s, 2)
                        if dii_b is not None:
                            entry["dii_b"] = round(dii_b, 2)
                        if dii_s is not None:
                            entry["dii_s"] = round(dii_s, 2)
                        cash[d_str] = entry
    except (requests.RequestException, ValueError, KeyError):
        pass

    try:
        r = session.get(
            "https://www.nseindia.com/api/fiidiiTradeReact",
            headers={"Referer": "https://www.nseindia.com/reports/fii-dii"},
            timeout=15,
        )
        if r.status_code == 200:
            items = r.json()
            by_date: dict[str, dict[str, float]] = {}
            for item in items if isinstance(items, list) else []:
                raw_date = str(item.get("date") or "").strip()
                cat = str(item.get("category") or "").upper()
                try:
                    d_str = dt.datetime.strptime(raw_date, "%d-%b-%Y").date().isoformat()
                except ValueError:
                    continue
                b = parse_number(item.get("buyValue"))
                s = parse_number(item.get("sellValue"))
                n = parse_number(item.get("netValue"))
                if n is None:
                    continue
                rec = by_date.setdefault(d_str, {})
                if "FII" in cat or "FPI" in cat:
                    rec["fii_n"] = round(n, 2)
                    if b is not None:
                        rec["fii_b"] = round(b, 2)
                    if s is not None:
                        rec["fii_s"] = round(s, 2)
                elif "DII" in cat:
                    rec["dii_n"] = round(n, 2)
                    if b is not None:
                        rec["dii_b"] = round(b, 2)
                    if s is not None:
                        rec["dii_s"] = round(s, 2)
            for d_str, rec in by_date.items():
                if "fii_n" in rec and "dii_n" in rec:
                    cash[d_str] = rec
    except (requests.RequestException, ValueError):
        pass

    return cash


def load_workbook_records(xlsx_path: Path) -> tuple[dict[str, dict], dict[str, float]]:
    """Read OI Data and Conclusion Nifty closes from an existing Excel workbook."""
    import openpyxl

    wb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)
    oi_by_date: dict[str, dict[str, list[int]]] = {}
    for row in wb["OI Data"].iter_rows(min_row=3, values_only=True):
        if not row or not row[0] or not row[1]:
            continue
        d_str = row[0].strftime("%Y-%m-%d") if hasattr(row[0], "strftime") else str(row[0])[:10]
        ptype = str(row[1]).strip()
        if ptype not in PARTICIPANTS:
            continue
        vals = [int(row[i] or 0) for i in range(2, 14)]
        oi_by_date.setdefault(d_str, {})[ptype] = vals

    nifty_by_date: dict[str, float] = {}
    for row in wb["Conclusion"].iter_rows(min_row=6, values_only=True):
        if not row or not row[0] or row[3] is None:
            continue
        d_str = row[0].strftime("%Y-%m-%d") if hasattr(row[0], "strftime") else str(row[0])[:10]
        val = parse_number(row[3])
        if val is not None:
            nifty_by_date[d_str] = round(val, 2)

    wb.close()
    complete_oi = {d: v for d, v in oi_by_date.items() if len(v) == 4}
    return complete_oi, nifty_by_date


def load_year_file(year: int) -> dict:
    path = DATA_DIR / f"{year}.json"
    if not path.exists():
        return {"year": year, "prev_anchor": None, "days": []}
    return json.loads(path.read_text(encoding="utf-8"))


def save_year_file(year: int, payload: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DATA_DIR / f"{year}.json"
    path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")


def write_index(years_meta: list[dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    years_meta.sort(key=lambda item: item["year"], reverse=True)
    latest_date = max((m["end_date"] for m in years_meta if m.get("end_date")), default=None)
    index_obj = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "latest_date": latest_date,
        "total_days": sum(m["days"] for m in years_meta),
        "years": years_meta,
    }
    (DATA_DIR / "index.json").write_text(json.dumps(index_obj, indent=2), encoding="utf-8")


def build_year_meta(payload: dict) -> dict:
    days = payload.get("days", [])
    return {
        "year": payload["year"],
        "days": len(days),
        "start_date": days[0]["d"] if days else None,
        "end_date": days[-1]["d"] if days else None,
    }


def merge_day_record(
    d_str: str,
    oi: dict[str, list[int]],
    existing: dict | None,
    nifty_ohlc: dict[str, dict[str, float]],
    xl_nifty: dict[str, float],
    vix: dict[str, float],
    cash: dict[str, dict[str, float]],
    vol_map: dict[str, dict[str, list[int]]],
    fs_map: dict[str, dict],
    idx_ltp_map: dict[str, dict[str, float]],
) -> dict:
    rec: dict = {"d": d_str, "oi": oi}

    ohlc = nifty_ohlc.get(d_str)
    n_val = ohlc["c"] if ohlc else xl_nifty.get(d_str)
    if n_val is None and existing:
        n_val = existing.get("n")
    if n_val is not None:
        rec["n"] = n_val

    nh_val = ohlc.get("h") if ohlc else (existing.get("nh") if existing else None)
    nl_val = ohlc.get("l") if ohlc else (existing.get("nl") if existing else None)
    if nh_val is not None:
        rec["nh"] = nh_val
    if nl_val is not None:
        rec["nl"] = nl_val

    v_val = vix.get(d_str)
    if v_val is None and existing:
        v_val = existing.get("v")
    if v_val is not None:
        rec["v"] = v_val

    c_val = cash.get(d_str) or (existing.get("c") if existing else None)
    if c_val:
        rec["c"] = c_val

    vol_val = vol_map.get(d_str) or (existing.get("vol") if existing else None)
    if vol_val:
        rec["vol"] = vol_val

    fs_val = fs_map.get(d_str) or (existing.get("fs") if existing else None)
    if fs_val:
        fs_copy = {"totals": fs_val["totals"]}
        if fs_val.get("idx"):
            ltps = idx_ltp_map.get(d_str, {})
            idx_out: dict[str, dict] = {}
            for name, block in fs_val["idx"].items():
                item = dict(block)
                if name in ltps:
                    item["ltp"] = ltps[name]
                idx_out[name] = item
            fs_copy["idx"] = idx_out
        rec["fs"] = fs_copy

    return rec


def fetch_vol_and_fs_batch(
    dates_needed_vol: list[str],
    dates_needed_fs: list[str],
    max_workers: int = 6,
) -> tuple[dict[str, dict[str, list[int]]], dict[str, dict]]:
    """Concurrently fetch participant trading volume CSVs and fii_stats .xls files for given dates."""
    vol_out: dict[str, dict[str, list[int]]] = {}
    fs_out: dict[str, dict] = {}
    all_target = sorted(set(dates_needed_vol) | set(dates_needed_fs))
    if not all_target:
        return vol_out, fs_out

    need_v = set(dates_needed_vol)
    need_f = set(dates_needed_fs)

    def task(d_str: str) -> tuple[str, dict | None, dict | None]:
        day = dt.date.fromisoformat(d_str)
        sess = get_thread_session()
        v_res = fetch_participant_csv(sess, VOL_ARCHIVE_URLS, day) if d_str in need_v else None
        f_res = fetch_fii_stats_day(sess, day) if d_str in need_f else None
        return d_str, v_res, f_res

    done_count = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(task, d) for d in all_target]
        for fut in as_completed(futures):
            d_str, v_res, f_res = fut.result()
            if v_res:
                vol_out[d_str] = v_res
            if f_res:
                fs_out[d_str] = f_res
            done_count += 1
            if done_count % 100 == 0 or done_count == len(all_target):
                log(f"  Fetched vol/fii_stats {done_count}/{len(all_target)} dates (vol={len(vol_out)}, fs={len(fs_out)})")

    return vol_out, fs_out


def fetch_all_index_ltps(start_date: dt.date, end_date: dt.date) -> tuple[dict[str, dict[str, float]], dict[str, dict[str, float]]]:
    """Fetch Nifty 50 OHLC plus close prices for BANKNIFTY, FINNIFTY, and MIDCPNIFTY."""
    nifty_ohlc = fetch_yahoo_ohlc("%5ENSEI", start_date, end_date)
    ltp_by_date: dict[str, dict[str, float]] = {}
    for d_str, ohlc in nifty_ohlc.items():
        ltp_by_date.setdefault(d_str, {})["NIFTY"] = ohlc["c"]

    for name, sym in INDEX_YAHOO_SYMBOLS.items():
        if name == "NIFTY":
            continue
        series = fetch_yahoo_closes(sym, start_date, end_date)
        for d_str, cl in series.items():
            ltp_by_date.setdefault(d_str, {})[name] = cl

    return nifty_ohlc, ltp_by_date


def run_seed(xlsx_path: Path, target_years: list[int] | None, workers: int = 6) -> None:
    log(f"Seeding from workbook: {xlsx_path}")
    oi_map, xl_nifty = load_workbook_records(xlsx_path)
    all_xl_dates = sorted(oi_map)
    if not all_xl_dates:
        raise RuntimeError("No complete OI dates found in workbook.")

    years_to_write = sorted({int(d[:4]) for d in all_xl_dates})
    if target_years:
        years_to_write = [y for y in years_to_write if y in target_years]
    if not years_to_write:
        raise RuntimeError("No matching years found in workbook.")

    # Preserve already cached vol / fs / cash / oi from existing JSON files
    existing_by_date: dict[str, dict] = {}
    for y in sorted({int(d[:4]) for d in all_xl_dates}):
        yp = load_year_file(y)
        for item in yp.get("days", []):
            existing_by_date[item["d"]] = item
            if "oi" in item:
                oi_map.setdefault(item["d"], item["oi"])

    start_dt = dt.date.fromisoformat(f"{min(years_to_write)}-01-01")
    end_dt = dt.datetime.now(IST).date()
    session = make_nse_session()

    latest_existing = max(oi_map)
    scan_from = dt.date.fromisoformat(latest_existing) + dt.timedelta(days=1)
    if scan_from <= end_dt:
        log(f"Backfilling new NSE OI days from {scan_from} to {end_dt}...")
        cur = scan_from
        while cur <= end_dt:
            if cur.weekday() < 5:
                parsed = fetch_participant_csv(session, OI_ARCHIVE_URLS, cur)
                if parsed:
                    oi_map[cur.isoformat()] = parsed
                    log(f"  + OI {cur.isoformat()}")
                time.sleep(0.15)
            cur += dt.timedelta(days=1)

    all_dates = sorted(oi_map)
    target_date_set = {d for d in all_dates if int(d[:4]) in years_to_write}
    # Ensure anchor dates (immediately preceding any target year) also get vol/fs when easy
    for y in years_to_write:
        prev_dates = [d for d in all_dates if d < f"{y}-01-01"]
        if prev_dates:
            target_date_set.add(prev_dates[-1])

    need_vol = sorted(d for d in target_date_set if not existing_by_date.get(d, {}).get("vol"))
    need_fs = sorted(d for d in target_date_set if not existing_by_date.get(d, {}).get("fs"))
    log(f"Downloading missing archives: {len(need_vol)} volume CSVs, {len(need_fs)} fii_stats .xls...")
    vol_map, fs_map = fetch_vol_and_fs_batch(need_vol, need_fs, max_workers=workers)

    log("Fetching Nifty 50 OHLC, India VIX, Index LTPs, and Cash FII/DII...")
    fetch_start = min(start_dt, dt.date.fromisoformat(min(target_date_set)))
    nifty_ohlc, idx_ltp_map = fetch_all_index_ltps(fetch_start, end_dt)
    if len(nifty_ohlc) < 20:
        nse_n = fetch_nse_nifty_history(session, fetch_start, end_dt)
        for k, v in nse_n.items():
            nifty_ohlc.setdefault(k, v)
            idx_ltp_map.setdefault(k, {}).setdefault("NIFTY", v["c"])
    vix = fetch_yahoo_closes("%5EINDIAVIX", fetch_start, end_dt)
    cash = fetch_cash_fii_dii(session)
    log(f"Market feeds: nifty_ohlc={len(nifty_ohlc)}, vix={len(vix)}, cash={len(cash)}")

    all_years_present = set(years_to_write)
    if (DATA_DIR / "index.json").exists():
        prev_idx = json.loads((DATA_DIR / "index.json").read_text(encoding="utf-8"))
        all_years_present.update(m["year"] for m in prev_idx.get("years", []) if m.get("year"))

    for y in sorted(years_to_write, reverse=True):
        y_dates = [d for d in all_dates if d.startswith(f"{y}-")]
        prev_dates = [d for d in all_dates if d < f"{y}-01-01"]
        prev_anchor = None
        if prev_dates:
            pd_str = prev_dates[-1]
            prev_anchor = merge_day_record(
                pd_str,
                oi_map[pd_str],
                existing_by_date.get(pd_str),
                nifty_ohlc,
                xl_nifty,
                vix,
                cash,
                vol_map,
                fs_map,
                idx_ltp_map,
            )
        days_list = [
            merge_day_record(
                d,
                oi_map[d],
                existing_by_date.get(d),
                nifty_ohlc,
                xl_nifty,
                vix,
                cash,
                vol_map,
                fs_map,
                idx_ltp_map,
            )
            for d in y_dates
        ]
        payload = {"year": y, "prev_anchor": prev_anchor, "days": days_list}
        save_year_file(y, payload)
        log(f"Saved {y}.json ({len(days_list)} days, {y_dates[0]} -> {y_dates[-1]})")

    years_meta = []
    for y in sorted(all_years_present, reverse=True):
        yp = load_year_file(y)
        if yp.get("days"):
            years_meta.append(build_year_meta(yp))
    write_index(years_meta)


def run_daily_update() -> None:
    today = dt.datetime.now(IST).date()
    index_path = DATA_DIR / "index.json"
    if not index_path.exists():
        log("No docs/data/fii_dii/index.json found; skipping incremental update.")
        return

    existing_index = json.loads(index_path.read_text(encoding="utf-8"))
    years_present = {m["year"] for m in existing_index.get("years", []) if m.get("year")}
    years_present.add(today.year)

    active_year = today.year
    payload = load_year_file(active_year)
    if not payload["days"] and (active_year - 1) in years_present:
        prev_payload = load_year_file(active_year - 1)
        if prev_payload["days"]:
            payload["prev_anchor"] = prev_payload["days"][-1]

    days_by_date = {item["d"]: item for item in payload["days"]}
    existing_dates = sorted(days_by_date)
    if existing_dates:
        scan_start = max(
            dt.date(active_year, 1, 1),
            dt.date.fromisoformat(existing_dates[-1]) - dt.timedelta(days=5),
        )
    else:
        scan_start = max(dt.date(active_year, 1, 1), today - dt.timedelta(days=14))

    session = make_nse_session()
    cur = scan_start
    new_or_refreshed = 0
    vol_map: dict[str, dict[str, list[int]]] = {}
    fs_map: dict[str, dict] = {}
    while cur <= today:
        if cur.weekday() < 5:
            d_str = cur.isoformat()
            ex = days_by_date.get(d_str)
            if not ex or not ex.get("oi"):
                parsed_oi = fetch_participant_csv(session, OI_ARCHIVE_URLS, cur)
                if parsed_oi:
                    days_by_date[d_str] = {"d": d_str, "oi": parsed_oi}
                    ex = days_by_date[d_str]
                    new_or_refreshed += 1
                    log(f"  + Added OI for {d_str}")
            if ex and ex.get("oi"):
                if not ex.get("vol"):
                    v_res = fetch_participant_csv(session, VOL_ARCHIVE_URLS, cur)
                    if v_res:
                        vol_map[d_str] = v_res
                if not ex.get("fs"):
                    f_res = fetch_fii_stats_day(session, cur)
                    if f_res:
                        fs_map[d_str] = f_res
            time.sleep(0.15)
        cur += dt.timedelta(days=1)

    feed_start = dt.date.fromisoformat(existing_dates[0]) if existing_dates else scan_start
    nifty_ohlc, idx_ltp_map = fetch_all_index_ltps(feed_start, today)
    if not nifty_ohlc:
        nse_n = fetch_nse_nifty_history(session, scan_start, today)
        for k, v in nse_n.items():
            nifty_ohlc[k] = v
            idx_ltp_map.setdefault(k, {})["NIFTY"] = v["c"]
    vix = fetch_yahoo_closes("%5EINDIAVIX", feed_start, today)
    cash = fetch_cash_fii_dii(session)

    updated_days = [
        merge_day_record(
            d_str,
            days_by_date[d_str]["oi"],
            days_by_date[d_str],
            nifty_ohlc,
            {},
            vix,
            cash,
            vol_map,
            fs_map,
            idx_ltp_map,
        )
        for d_str in sorted(days_by_date)
    ]
    payload["days"] = updated_days
    if updated_days:
        save_year_file(active_year, payload)

    years_meta = []
    for y in sorted(years_present, reverse=True):
        yp = payload if y == active_year else load_year_file(y)
        if yp.get("days"):
            years_meta.append(build_year_meta(yp))
    write_index(years_meta)
    log(f"FII/DII daily update complete: +{new_or_refreshed} OI day(s), +{len(vol_map)} vol, +{len(fs_map)} fs, active year={active_year} ({len(updated_days)} days).")

    try:
        from update_bse_oi import update_bse_sensex_opt

        update_bse_sensex_opt(backfill_days=0, lookback_weekdays=6)
    except Exception as exc:  # noqa: BLE001 - keep BSE isolated from NSE updates
        log(f"Warning: standalone BSE Sensex Options update failed (NSE unaffected): {exc}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Update FII/DII Derivatives OI, Volume, FII Stats, and Flow JSONs")
    parser.add_argument("--seed-xlsx", type=Path, help="Seed archive from Derivative_OI_Complete.xlsx")
    parser.add_argument("--years", type=int, nargs="*", help="Limit seeded output to specific year(s), e.g. --years 2026")
    parser.add_argument("--workers", type=int, default=6, help="Concurrent worker count for archive backfill")
    args = parser.parse_args()

    if args.seed_xlsx:
        run_seed(args.seed_xlsx, args.years, workers=args.workers)
    else:
        run_daily_update()


if __name__ == "__main__":
    main()
