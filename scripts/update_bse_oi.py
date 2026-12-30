"""Fetch and maintain standalone BSE Sensex Options participant OI & Volume JSON.

Source: https://beta.bseindia.com/markets/Derivatives/DeriReports/DeriMarketDisclosures.aspx
Output: docs/data/fii_dii/bse_sensex_opt.json

Strictly separate from NSE's 2020-2026 FII/DII Z60 series — never merged into NSE JSONs.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
from html.parser import HTMLParser
import json
import re
import time
from pathlib import Path

import requests

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
BSE_URL = "https://beta.bseindia.com/markets/Derivatives/DeriReports/DeriMarketDisclosures.aspx"
OUT_PATH = Path(__file__).resolve().parent.parent / "docs" / "data" / "fii_dii" / "bse_sensex_opt.json"

PARTICIPANT_MAP = {
    "client": "Client",
    "fii": "FII",
    "fii/fpi": "FII",
    "fpi": "FII",
    "dii": "DII",
    "proprietary": "Pro",
    "pro": "Pro",
    "total": "Total",
}
DAY_ABBR = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
AS_ON_RE = re.compile(r"As on\s+([A-Za-z]+\s+\d{1,2},\s+\d{4})", re.I)
HIDDEN_INPUT_RE = re.compile(
    r'<input[^>]*type=["\']hidden["\'][^>]*name=["\']([^"\']+)["\'][^>]*value=["\']([^"\']*)["\']',
    re.I,
)
HIDDEN_INPUT_ALT_RE = re.compile(
    r'<input[^>]*name=["\']([^"\']+)["\'][^>]*type=["\']hidden["\'][^>]*value=["\']([^"\']*)["\']',
    re.I,
)
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def log(msg: str) -> None:
    print(f"[bse-oi] {msg}", flush=True)


def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update(HEADERS)
    return s


def _parse_int(raw: str) -> int:
    s = raw.strip().replace(",", "")
    if not s or s in ("-", "--", "NA", "N/A"):
        return 0
    try:
        return int(round(float(s)))
    except ValueError:
        return 0


def _parse_as_on(raw: str) -> str | None:
    s = " ".join(raw.strip().split())
    for fmt in ("%B %d, %Y", "%b %d, %Y"):
        try:
            return dt.datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def _extract_hidden_fields(html: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    for pat in (HIDDEN_INPUT_RE, HIDDEN_INPUT_ALT_RE):
        for name, val in pat.findall(html):
            fields[name] = val
    return fields


class _BseDisclosureParser(HTMLParser):
    """Extract all HTML tables (handling nested layout wrappers) with id/name metadata."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[tuple[str, str, list[list[str]]]] = []
        self._stack: list[tuple[str, str, list[list[str]]]] = []
        self._in_cell = False
        self._recent_text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        if tag == "table":
            meta = f"{attr_map.get('id', '')} {attr_map.get('name', '')}".lower()
            heading = " ".join(self._recent_text[-12:]).lower()
            self._stack.append((meta, heading, []))
        elif tag == "tr" and self._stack:
            self._stack[-1][2].append([])
        elif tag in ("td", "th") and self._stack and self._stack[-1][2]:
            self._stack[-1][2][-1].append([])
            self._in_cell = True

    def handle_data(self, data: str) -> None:
        if self._stack and self._in_cell and self._stack[-1][2] and self._stack[-1][2][-1]:
            self._stack[-1][2][-1][-1].append(data)
        elif not self._stack:
            txt = data.strip()
            if txt:
                self._recent_text.append(txt)
                if len(self._recent_text) > 30:
                    self._recent_text = self._recent_text[-30:]

    def handle_endtag(self, tag: str) -> None:
        if tag in ("td", "th"):
            self._in_cell = False
        elif tag == "table" and self._stack:
            meta, heading, raw_rows = self._stack.pop()
            rows = [
                [" ".join("".join(cell).split()) for cell in tr]
                for tr in raw_rows
            ]
            rows = [r for r in rows if any(r)]
            if len(rows) >= 6:
                self.tables.append((meta, heading, rows))


def _extract_effective_date(html: str, is_post: bool) -> str | None:
    """Extract effective trading date.

    On POST archive responses, BSE puts the queried date in the top header
    before the 'Participant wise Trading Volume' sub-heading, while leaving
    sub-table labels pinned to the latest live date.
    """
    vol_idx = html.lower().find("participant wise trading volume/open interest")
    sub_vol_idx = html.lower().find("participant wise trading volume", (vol_idx + 40) if vol_idx >= 0 else 0)
    if is_post and sub_vol_idx > 0:
        head_slice = html[max(0, vol_idx if vol_idx >= 0 else 0):sub_vol_idx]
        m = AS_ON_RE.search(head_slice)
        if m:
            return _parse_as_on(m.group(1))
        return None
    m = AS_ON_RE.search(html)
    return _parse_as_on(m.group(1)) if m else None


def _parse_rows(rows: list[list[str]]) -> tuple[dict[str, list[int]], dict[str, list[int]]] | None:
    """Return (idx_opt_map, idx_fut_map) from one BSE participant table."""
    opt_map: dict[str, list[int]] = {}
    fut_map: dict[str, list[int]] = {}
    for row in rows:
        if len(row) < 13:
            continue
        raw_key = row[0].strip().rstrip("*").strip().lower()
        key = PARTICIPANT_MAP.get(raw_key)
        if not key:
            continue
        fut_map[key] = [_parse_int(row[1]), _parse_int(row[2])]
        # Columns 5..8: Index Options [Long Call, Long Put, Short Call, Short Put]
        opt_map[key] = [
            _parse_int(row[5]),
            _parse_int(row[6]),
            _parse_int(row[7]),
            _parse_int(row[8]),
        ]
    required = ("Client", "FII", "DII", "Pro", "Total")
    if not all(k in opt_map for k in required):
        return None
    return opt_map, fut_map


def parse_bse_html(html: str, is_post: bool = False) -> dict | None:
    """Parse BSE DeriMarketDisclosures HTML into a compact session record."""
    if not html:
        return None
    parser = _BseDisclosureParser()
    parser.feed(html)
    if len(parser.tables) < 2:
        return None

    vol_tbl = None
    oi_tbl = None
    for meta, _heading, rows in parser.tables:
        if "openinter" in meta and oi_tbl is None:
            oi_tbl = rows
        elif ("tradingvolume" in meta or "trading82" in meta) and vol_tbl is None:
            vol_tbl = rows
    if vol_tbl is None or oi_tbl is None:
        # Fallback to observed BSE ordering: table 0 = Trading Volume, table 1 = Open Interest.
        vol_tbl, oi_tbl = parser.tables[0][2], parser.tables[1][2]

    vol_parsed = _parse_rows(vol_tbl)
    oi_parsed = _parse_rows(oi_tbl)
    if not vol_parsed or not oi_parsed:
        return None

    eff_date = _extract_effective_date(html, is_post=is_post)
    if not eff_date:
        return None

    vol_opt, _ = vol_parsed
    oi_opt, oi_fut = oi_parsed

    # Basic sanity check: Long calls == Short calls and Long puts == Short puts on Total row.
    tot_oi = oi_opt["Total"]
    if tot_oi[0] != tot_oi[2] or tot_oi[1] != tot_oi[3]:
        log(f"Warning: {eff_date} OI total mismatch {tot_oi}")

    d_obj = dt.date.fromisoformat(eff_date)
    return {
        "d": eff_date,
        "day": DAY_ABBR[d_obj.weekday()],
        "exp": d_obj.weekday() == 3,
        "oi": oi_opt,
        "vol": vol_opt,
        "fut_oi": oi_fut,
    }


def fetch_latest_and_form(session: requests.Session) -> tuple[dict | None, dict[str, str]]:
    resp = session.get(BSE_URL, timeout=25)
    resp.raise_for_status()
    hidden = _extract_hidden_fields(resp.text)
    rec = parse_bse_html(resp.text, is_post=False)
    return rec, hidden


def fetch_date_record(
    session: requests.Session,
    target_date: dt.date,
    hidden: dict[str, str],
) -> tuple[dict | None, dict[str, str]]:
    payload = dict(hidden)
    payload["ctl00$ContentPlaceHolder1$txtDate1"] = target_date.strftime("%d/%m/%Y")
    payload["ctl00$ContentPlaceHolder1$btnTradeArchives"] = "Submit"
    resp = session.post(BSE_URL, data=payload, headers={"Referer": BSE_URL}, timeout=25)
    resp.raise_for_status()
    new_hidden = _extract_hidden_fields(resp.text) or hidden
    rec = parse_bse_html(resp.text, is_post=True)
    if rec and rec["d"] != target_date.isoformat():
        log(f"Skipping mismatched date response: wanted {target_date.isoformat()}, got {rec['d']}")
        return None, new_hidden
    return rec, new_hidden


def load_existing() -> dict:
    if OUT_PATH.exists():
        try:
            data = json.loads(OUT_PATH.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("days"), list):
                return data
        except (OSError, json.JSONDecodeError) as exc:
            log(f"Could not read existing {OUT_PATH.name}: {exc}")
    return {"days": []}


def save_output(days_by_date: dict[str, dict]) -> dict:
    ordered = [days_by_date[d] for d in sorted(days_by_date)]
    latest_date = ordered[-1]["d"] if ordered else None
    payload = {
        "generated_at": dt.datetime.now(IST).isoformat(timespec="seconds"),
        "source": BSE_URL,
        "latest_date": latest_date,
        "note": "Standalone BSE Sensex/Index Options participant OI & Volume. Separate from NSE Z60 series.",
        "days": ordered,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    return payload


def _fetch_chunk(dates: list[dt.date], delay: float = 0.08) -> tuple[list[dict], int, int]:
    """Fetch a chunk of dates using one thread-local session and refreshed hidden fields."""
    if not dates:
        return [], 0, 0
    s = make_session()
    _, hidden = fetch_latest_and_form(s)
    results: list[dict] = []
    misses = 0
    errors = 0
    for target_dt in dates:
        rec = None
        for attempt in range(2):
            try:
                rec, hidden = fetch_date_record(s, target_dt, hidden)
                break
            except Exception as exc:  # noqa: BLE001 - retry once per date
                if attempt == 0:
                    time.sleep(0.4)
                    try:
                        _, hidden = fetch_latest_and_form(s)
                    except Exception:  # noqa: BLE001
                        pass
                else:
                    errors += 1
                    log(f"  ! Error fetching {target_dt.isoformat()}: {exc}")
        if rec:
            results.append(rec)
        else:
            misses += 1
        if delay > 0:
            time.sleep(delay)
    return results, misses, errors


def update_bse_sensex_opt(
    backfill_days: int = 0,
    lookback_weekdays: int = 6,
    start_date: str | None = None,
    workers: int = 4,
) -> dict:
    """Incrementally update (or backfill) docs/data/fii_dii/bse_sensex_opt.json."""
    existing = load_existing()
    days_by_date = {item["d"]: item for item in existing.get("days", []) if item.get("d")}

    session = make_session()
    latest_rec, hidden = fetch_latest_and_form(session)
    added = 0
    if latest_rec:
        d_str = latest_rec["d"]
        if d_str not in days_by_date or days_by_date[d_str] != latest_rec:
            days_by_date[d_str] = latest_rec
            added += 1
            log(f"  + Latest BSE record: {d_str} (FII Opt OI={latest_rec['oi']['FII']})")
        anchor = dt.date.fromisoformat(d_str)
    else:
        log("Warning: latest BSE GET returned no parsable table.")
        anchor = dt.datetime.now(IST).date()

    # Determine weekdays to query for gaps or backfill.
    target_dates: list[dt.date] = []
    if start_date:
        start_dt = dt.date.fromisoformat(start_date)
        cur = anchor - dt.timedelta(days=1)
        while cur >= start_dt:
            if cur.weekday() < 5 and cur.isoformat() not in days_by_date:
                target_dates.append(cur)
            cur -= dt.timedelta(days=1)
    elif backfill_days > 0:
        cur = anchor - dt.timedelta(days=1)
        count = 0
        while count < backfill_days:
            if cur.weekday() < 5:
                if cur.isoformat() not in days_by_date:
                    target_dates.append(cur)
                count += 1
            cur -= dt.timedelta(days=1)
    else:
        cur = anchor - dt.timedelta(days=1)
        checked = 0
        while checked < lookback_weekdays:
            if cur.weekday() < 5:
                if cur.isoformat() not in days_by_date:
                    target_dates.append(cur)
                checked += 1
            cur -= dt.timedelta(days=1)

    if len(target_dates) > 12 and workers > 1:
        n_workers = min(workers, len(target_dates))
        log(f"Backfilling {len(target_dates)} missing weekday(s) with {n_workers} worker(s)...")
        chunks = [target_dates[i::n_workers] for i in range(n_workers)]
        misses = 0
        errors = 0
        with ThreadPoolExecutor(max_workers=n_workers) as pool:
            futs = [pool.submit(_fetch_chunk, ch, 0.08) for ch in chunks]
            for fut in as_completed(futs):
                recs, m, e = fut.result()
                misses += m
                errors += e
                for rec in recs:
                    days_by_date[rec["d"]] = rec
                    added += 1
        log(f"  · Backfill done: +{added} added/updated, {misses} holidays/no-record, {errors} errors.")
    else:
        for target_dt in target_dates:
            try:
                rec, hidden = fetch_date_record(session, target_dt, hidden)
                if rec:
                    days_by_date[rec["d"]] = rec
                    added += 1
                    log(f"  + Backfilled {rec['d']} ({rec['day']}) FII OI={rec['oi']['FII']}")
                else:
                    log(f"  · No BSE data for {target_dt.isoformat()} (holiday/unavailable)")
            except Exception as exc:  # noqa: BLE001 - keep going on single-date transient errors
                log(f"  ! Error fetching {target_dt.isoformat()}: {exc}")
            time.sleep(0.25)

    payload = save_output(days_by_date)
    log(
        f"Saved {OUT_PATH.relative_to(OUT_PATH.parents[3])}: "
        f"{len(payload['days'])} trading days (latest {payload['latest_date']}, +{added} updated)."
    )
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch standalone BSE Sensex Options OI & Volume JSON")
    parser.add_argument(
        "--backfill",
        type=int,
        default=0,
        help="Number of prior weekdays to check/backfill when missing (e.g. --backfill 45)",
    )
    parser.add_argument(
        "--start",
        type=str,
        default=None,
        help="Backfill all missing weekdays starting from YYYY-MM-DD (e.g. --start 2026-01-01)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Concurrent workers for large backfills (default: 4)",
    )
    parser.add_argument(
        "--lookback",
        type=int,
        default=6,
        help="Weekdays to check for gaps during incremental daily updates",
    )
    args = parser.parse_args()
    update_bse_sensex_opt(
        backfill_days=args.backfill,
        lookback_weekdays=args.lookback,
        start_date=args.start,
        workers=args.workers,
    )


if __name__ == "__main__":
    main()
