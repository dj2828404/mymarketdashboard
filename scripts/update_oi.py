"""Fetch and update NSE Participant Derivative OI, Nifty 50, India VIX, and Cash FII/DII data."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import re
import time
from pathlib import Path

import requests

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
DATA_DIR = Path(__file__).resolve().parent.parent / "docs" / "data" / "fii_dii"
PARTICIPANTS = ("Client", "DII", "FII", "Pro")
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
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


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
        time.sleep(0.5)
    except requests.RequestException:
        pass
    return s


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


def parse_oi_csv(csv_text: str) -> dict[str, list[int]] | None:
    """Parse an NSE fao_participant_oi CSV string into participant integer arrays."""
    out: dict[str, list[int]] = {}
    reader = csv.reader(io.StringIO(csv_text))
    for cols in reader:
        if len(cols) < 13:
            continue
        ptype = cols[0].strip()
        if ptype not in PARTICIPANTS:
            continue
        try:
            vals = [int(cols[i].strip().replace(",", "")) for i in range(1, 13)]
        except ValueError:
            continue
        out[ptype] = vals
    return out if len(out) == 4 else None


def fetch_oi_day(session: requests.Session, day: dt.date) -> dict[str, list[int]] | None:
    """Download participant OI CSV for a single trading date."""
    stamp = day.strftime("%d%m%Y")
    for template in OI_ARCHIVE_URLS:
        url = template.format(stamp=stamp)
        for attempt in range(2):
            try:
                r = session.get(url, timeout=15, headers={"Referer": "https://www.nseindia.com/"})
            except requests.RequestException:
                time.sleep(1.5)
                continue
            if r.status_code == 404:
                break
            if r.status_code == 200 and "Client" in r.text:
                parsed = parse_oi_csv(r.text)
                if parsed:
                    return parsed
            time.sleep(0.5)
    return None


def fetch_yahoo_series(symbol: str, start_date: dt.date, end_date: dt.date) -> dict[str, float]:
    """Fetch daily closing prices from Yahoo Finance chart API indexed by YYYY-MM-DD."""
    out: dict[str, float] = {}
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
            closes = res.get("indicators", {}).get("quote", [{}])[0].get("close", [])
            for ts, close in zip(timestamps, closes):
                if close is None:
                    continue
                d_str = dt.datetime.fromtimestamp(ts, IST).date().isoformat()
                out[d_str] = round(float(close), 2)
            if out:
                return out
        except (requests.RequestException, ValueError, KeyError, IndexError):
            continue
    return out


def fetch_nse_nifty_history(
    session: requests.Session, start_date: dt.date, end_date: dt.date
) -> dict[str, float]:
    """Fallback Nifty 50 close fetcher via NSE historical index API."""
    out: dict[str, float] = {}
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
                    raw_cl = item.get("EOD_CLOSE_INDEX_VAL") or item.get("CLOSE") or item.get("closeValue")
                    cl = parse_number(raw_cl)
                    if not raw_dt or cl is None:
                        continue
                    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d-%m-%Y", "%d %b %Y"):
                        try:
                            d_str = dt.datetime.strptime(str(raw_dt).strip(), fmt).date().isoformat()
                            out[d_str] = round(cl, 2)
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

    # 1. Moneycontrol (~30 latest sessions)
    try:
        r = requests.get(
            "https://www.moneycontrol.com/markets/fii-dii-data/cash/",
            headers={"User-Agent": UA},
            timeout=15,
        )
        if r.status_code == 200:
            m = re.search(r'__NEXT_DATA__[^>]*>(.*?)</script>', r.text)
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

    # 2. NSE official latest day (takes precedence for today's provisional/final figure)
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
    nifty: dict[str, float],
    vix: dict[str, float],
    cash: dict[str, dict[str, float]],
) -> dict:
    rec: dict = {"d": d_str, "oi": oi}
    n_val = nifty.get(d_str)
    if n_val is None and existing:
        n_val = existing.get("n")
    if n_val is not None:
        rec["n"] = n_val

    v_val = vix.get(d_str)
    if v_val is None and existing:
        v_val = existing.get("v")
    if v_val is not None:
        rec["v"] = v_val

    c_val = cash.get(d_str) or (existing.get("c") if existing else None)
    if c_val:
        rec["c"] = c_val
    return rec


def run_seed(xlsx_path: Path, target_years: list[int] | None) -> None:
    log(f"Seeding from workbook: {xlsx_path}")
    oi_map, xl_nifty = load_workbook_records(xlsx_path)
    all_dates = sorted(oi_map)
    if not all_dates:
        raise RuntimeError("No complete OI dates found in workbook.")

    years_to_write = sorted({int(d[:4]) for d in all_dates})
    if target_years:
        years_to_write = [y for y in years_to_write if y in target_years]
    if not years_to_write:
        raise RuntimeError("No matching years found in workbook.")

    start_dt = dt.date.fromisoformat(f"{min(years_to_write)}-01-01")
    end_dt = dt.datetime.now(IST).date()
    session = make_nse_session()

    log(f"Fetching live backfill from {max(start_dt, dt.date.fromisoformat(all_dates[-1]) + dt.timedelta(days=1))} to {end_dt}...")
    cur = dt.date.fromisoformat(all_dates[-1]) + dt.timedelta(days=1)
    added_oi = 0
    while cur <= end_dt:
        if cur.weekday() < 5:
            parsed = fetch_oi_day(session, cur)
            if parsed:
                oi_map[cur.isoformat()] = parsed
                added_oi += 1
                log(f"  + OI {cur.isoformat()}")
            time.sleep(0.2)
        cur += dt.timedelta(days=1)
    log(f"Backfilled {added_oi} NSE OI trading days.")

    log("Fetching Nifty 50, India VIX, and Cash FII/DII...")
    yh_nifty = fetch_yahoo_series("%5ENSEI", start_dt, end_dt)
    if len(yh_nifty) < 20:
        yh_nifty.update(fetch_nse_nifty_history(session, start_dt, end_dt))
    nifty = {**xl_nifty, **yh_nifty}
    vix = fetch_yahoo_series("%5EINDIAVIX", start_dt, end_dt)
    cash = fetch_cash_fii_dii(session)
    log(f"Market feeds: nifty={len(nifty)}, vix={len(vix)}, cash={len(cash)}")

    all_dates = sorted(oi_map)
    years_meta = []
    for y in sorted(years_to_write, reverse=True):
        y_dates = [d for d in all_dates if d.startswith(f"{y}-")]
        prev_dates = [d for d in all_dates if d < f"{y}-01-01"]
        prev_anchor = None
        if prev_dates:
            pd_str = prev_dates[-1]
            prev_anchor = {
                "d": pd_str,
                "n": nifty.get(pd_str),
                "v": vix.get(pd_str),
                "oi": oi_map[pd_str],
            }
        days_list = [merge_day_record(d, oi_map[d], None, nifty, vix, cash) for d in y_dates]
        payload = {"year": y, "prev_anchor": prev_anchor, "days": days_list}
        save_year_file(y, payload)
        years_meta.append(build_year_meta(payload))
        log(f"Saved {y}.json ({len(days_list)} trading days, {y_dates[0]} -> {y_dates[-1]})")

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
            last_prev = prev_payload["days"][-1]
            payload["prev_anchor"] = {
                "d": last_prev["d"],
                "n": last_prev.get("n"),
                "v": last_prev.get("v"),
                "oi": last_prev["oi"],
            }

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
    while cur <= today:
        if cur.weekday() < 5:
            d_str = cur.isoformat()
            if d_str not in days_by_date:
                parsed = fetch_oi_day(session, cur)
                if parsed:
                    days_by_date[d_str] = {"d": d_str, "oi": parsed}
                    new_or_refreshed += 1
                    log(f"  + Added OI for {d_str}")
                time.sleep(0.2)
        cur += dt.timedelta(days=1)

    feed_start = dt.date.fromisoformat(existing_dates[0]) if existing_dates else scan_start
    nifty = fetch_yahoo_series("%5ENSEI", feed_start, today)
    if not nifty:
        nifty = fetch_nse_nifty_history(session, scan_start, today)
    vix = fetch_yahoo_series("%5EINDIAVIX", feed_start, today)
    cash = fetch_cash_fii_dii(session)

    updated_days = [
        merge_day_record(d_str, days_by_date[d_str]["oi"], days_by_date[d_str], nifty, vix, cash)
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
    log(f"FII/DII daily update complete: +{new_or_refreshed} OI day(s), active year={active_year} ({len(updated_days)} days).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Update FII/DII Derivatives OI and Market Flow JSONs")
    parser.add_argument("--seed-xlsx", type=Path, help="Seed archive from Derivative_OI_Complete.xlsx")
    parser.add_argument("--years", type=int, nargs="*", help="Limit seeded output to specific year(s), e.g. --years 2026")
    args = parser.parse_args()

    if args.seed_xlsx:
        run_seed(args.seed_xlsx, args.years)
    else:
        run_daily_update()


if __name__ == "__main__":
    main()
