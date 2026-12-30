"""Generate Stockbee EOD Scanners & Situational Awareness Verdict from monitor_state.npz."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import datetime as dt
import io
import json
from pathlib import Path
import re
import warnings

import numpy as np
import requests

ROOT = Path(__file__).resolve().parent.parent
CACHE_DIR = ROOT / "data_cache"
STATE_PATH = CACHE_DIR / "monitor_state.npz"
SECTORS_CACHE_PATH = CACHE_DIR / "nse_sectors.json"
FNO_CACHE_PATH = CACHE_DIR / "fno_symbols.json"
MCAP_CACHE_PATH = CACHE_DIR / "nse_mcap.json"
LISTING_TYPES_CACHE_PATH = CACHE_DIR / "listing_types.json"
EQUITY_L_CACHE_PATH = CACHE_DIR / "equity_l_recent.json"
SME_EQUITY_L_CACHE_PATH = CACHE_DIR / "sme_equity_l_recent.json"
SME_HISTORY_CACHE_PATH = CACHE_DIR / "sme_history.json"
MONITOR_DAILY_PATH = ROOT / "docs" / "data" / "monitor" / "daily.json"
OUT_DIR = ROOT / "docs" / "data" / "stockbee"

FNO_LOTS_URL = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
PR_ZIP_URL = "https://nsearchives.nseindia.com/archives/equities/bhavcopy/pr/PR{ddmmyy}.zip"
EQUITY_L_URL = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
SME_EQUITY_L_URL = "https://nsearchives.nseindia.com/emerge/corporates/content/SME_EQUITY_L.csv"
BHAV_FULL_URL = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{ddmmyyyy}.csv"
NSE_HOME_URL = "https://www.nseindia.com"
NSE_CIRCULARS_URL = "https://www.nseindia.com/api/circulars"
NSE_CORP_ACTIONS_URL = "https://www.nseindia.com/api/corporates-corporateActions"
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


def load_mcap_map(dates: list[str]) -> dict[str, float]:
    """Fetch official NSE daily Market Cap (Rs Cr) from PR zip archive, with local cache fallback."""
    import zipfile

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA, "Referer": "https://www.nseindia.com/"})
    for ds in reversed(dates[-5:]):
        try:
            d_obj = dt.date.fromisoformat(ds)
        except ValueError:
            continue
        url = PR_ZIP_URL.format(ddmmyy=d_obj.strftime("%d%m%y"))
        mcap_csv = f"mcap{d_obj.strftime('%d%m%Y')}.csv"
        try:
            r = sess.get(url, timeout=20)
            if r.status_code != 200:
                continue
            zf = zipfile.ZipFile(io.BytesIO(r.content))
            target_name = next((n for n in zf.namelist() if n.lower() == mcap_csv), None)
            if not target_name:
                target_name = next((n for n in zf.namelist() if "mcap" in n.lower() and n.lower().endswith(".csv")), None)
            if not target_name:
                continue
            out: dict[str, float] = {}
            with zf.open(target_name) as fh:
                reader = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", errors="ignore"))
                for raw in reader:
                    row = {k.strip(): v for k, v in raw.items() if k}
                    sym = (row.get("Symbol") or "").strip().upper()
                    srs = (row.get("Series") or "").strip().upper()
                    val = (row.get("Market Cap(Rs.)") or "").strip().replace(",", "")
                    if sym and srs in {"EQ", "BE", "BZ", "SM", "ST"} and val:
                        try:
                            cr = round(float(val) / 1e7, 1)
                            if cr > out.get(sym, 0.0):
                                out[sym] = cr
                        except ValueError:
                            pass
            if len(out) > 500:
                CACHE_DIR.mkdir(parents=True, exist_ok=True)
                MCAP_CACHE_PATH.write_text(json.dumps(out, separators=(",", ":")), encoding="utf-8")
                return out
        except (requests.RequestException, zipfile.BadZipFile, OSError):
            continue
    if MCAP_CACHE_PATH.exists():
        return json.loads(MCAP_CACHE_PATH.read_text(encoding="utf-8"))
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
    mcap_map: dict[str, float],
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
    w5_pct: float | None = None,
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
        "mcap_cr": mcap_map.get(sym),
        "c": round(c_now, 2),
        "o": round(o_now, 2),
        "h": round(h_now, 2),
        "l": round(l_now, 2),
        "pct": round(pct, 2),
        "w5_pct": round(float(w5_pct), 2) if w5_pct is not None else None,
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


def _norm_company_name(name: str) -> str:
    s = str(name or "").lower()
    s = re.sub(r"\(formerly[^)]*\)", " ", s)
    s = re.sub(r"\b(limited|ltd|india|pvt|private|the)\b", " ", s)
    return re.sub(r"[^a-z0-9]+", "", s)


def _parse_nse_date(raw: str) -> dt.date | None:
    s = str(raw or "").strip()
    for fmt in ("%d-%b-%Y", "%d-%b-%y", "%Y-%m-%d", "%d-%m-%Y", "%Y%m%d"):
        try:
            return dt.datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def load_listing_types_cache(today: dt.date) -> tuple[dict[str, dict], dict[str, dict]]:
    """Incrementally fetch NSE Listing circulars & demerger corporate actions, cached in data_cache/listing_types.json."""
    cache: dict = {"last_fetched": "", "by_name": {}, "ex_demergers": {}}
    if LISTING_TYPES_CACHE_PATH.exists():
        try:
            loaded = json.loads(LISTING_TYPES_CACHE_PATH.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cache["last_fetched"] = str(loaded.get("last_fetched") or "")
                cache["by_name"] = dict(loaded.get("by_name") or {})
                cache["ex_demergers"] = dict(loaded.get("ex_demergers") or {})
        except Exception:
            pass

    by_name: dict[str, dict] = cache["by_name"]
    ex_demergers: dict[str, dict] = cache["ex_demergers"]

    last_dt = _parse_nse_date(cache["last_fetched"]) if cache["last_fetched"] else None
    if last_dt is None or (today - last_dt).days > 90 or not by_name:
        circ_from = today - dt.timedelta(days=120)
        ca_from = today - dt.timedelta(days=95)
    else:
        circ_from = last_dt - dt.timedelta(days=7)
        ca_from = last_dt - dt.timedelta(days=14)

    updated = False
    try:
        sess = requests.Session()
        sess.headers.update({
            "User-Agent": UA,
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
        })
        sess.get(NSE_HOME_URL, timeout=10)
        api_hdr = {"Referer": "https://www.nseindia.com/"}

        # 1. Listing circulars -> exact IPO vs Demerger (Scheme of Arrangement) vs SME Migration vs New Listing
        r_circ = sess.get(
            NSE_CIRCULARS_URL,
            params={"fromDate": circ_from.strftime("%d-%m-%Y"), "toDate": today.strftime("%d-%m-%Y")},
            headers=api_hdr,
            timeout=25,
        )
        if r_circ.status_code == 200:
            rows = (r_circ.json() or {}).get("data") or []
            for x in rows:
                if str(x.get("circDepartment", "")).strip() != "Listing":
                    continue
                sub = str(x.get("sub", "")).strip()
                if re.search(
                    r"additional|preferential|esop|bonus|rights|warrant|ncd|bond|further|reissue|convertible|qib|qip|swap|allotment|delisting|trade for trade|revocation|suspension|sme ipo",
                    sub,
                    re.I,
                ):
                    continue
                m = re.search(
                    r"Listing of [Ee]quity [Ss]hares of\s+(.+?)(?:\s+on Capital Market|\s+pursuant to|\s*\((IPO|New [Ll]isting|Direct [Ll]isting)\)|$)",
                    sub,
                    re.I,
                )
                if not m:
                    continue
                comp_name = m.group(1).strip()
                if re.search(r"scheme of arrangement|demerg", sub, re.I):
                    ltype = "Demerger"
                elif re.search(r"migration from sme", sub, re.I):
                    ltype = "SME Migration"
                elif re.search(r"\(\s*IPO\s*\)", sub, re.I):
                    ltype = "IPO"
                elif re.search(r"new listing|direct listing", sub, re.I):
                    ltype = "New Listing"
                else:
                    ltype = "New Listing"
                c_dt = _parse_nse_date(str(x.get("cirDate", "")))
                key = _norm_company_name(comp_name)
                if not key:
                    continue
                prev = by_name.get(key)
                if not prev or prev.get("type") == "New Listing" or ltype in {"Demerger", "IPO", "SME Migration"}:
                    by_name[key] = {
                        "type": ltype,
                        "cir_date": c_dt.isoformat() if c_dt else "",
                        "name": comp_name,
                        "sub": sub,
                    }
            updated = True

        # 2. Corporate Actions -> ex-demerger parent stocks (e.g., KMSUGAR, VERANDA, BHAGYANGR)
        r_ca = sess.get(
            NSE_CORP_ACTIONS_URL,
            params={
                "index": "equities",
                "from_date": ca_from.strftime("%d-%m-%Y"),
                "to_date": today.strftime("%d-%m-%Y"),
            },
            headers=api_hdr,
            timeout=15,
        )
        if r_ca.status_code == 200:
            ca_rows = r_ca.json()
            if isinstance(ca_rows, list):
                for x in ca_rows:
                    subj = str(x.get("subject", "")).strip()
                    if not re.search(r"demerg|spin[- ]?off", subj, re.I):
                        continue
                    sym = str(x.get("symbol", "")).strip().upper()
                    ex_dt = _parse_nse_date(str(x.get("exDate", "")))
                    if sym and ex_dt:
                        ex_demergers[sym] = {
                            "ex_date": ex_dt.isoformat(),
                            "comp": str(x.get("comp", "")).strip(),
                            "subject": subj,
                        }
                updated = True
    except Exception as exc:
        log(f"  Listing types refresh skipped (using cache): {exc}")

    # Prune entries older than 180 days so cache stays tiny
    prune_cut = (today - dt.timedelta(days=180)).isoformat()
    by_name = {k: v for k, v in by_name.items() if not v.get("cir_date") or v["cir_date"] >= prune_cut}
    ex_demergers = {k: v for k, v in ex_demergers.items() if v.get("ex_date", "") >= prune_cut}

    if updated:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        LISTING_TYPES_CACHE_PATH.write_text(
            json.dumps(
                {
                    "last_fetched": today.isoformat(),
                    "by_name": by_name,
                    "ex_demergers": ex_demergers,
                },
                separators=(",", ":"),
                sort_keys=True,
            ),
            encoding="utf-8",
        )
    return by_name, ex_demergers


def load_recent_equity_l(cutoff: dt.date) -> list[dict]:
    """Fetch official NSE EQUITY_L.csv and return EQ/BE listings with DATE OF LISTING >= cutoff."""
    rows: list[dict] = []
    try:
        r = requests.get(EQUITY_L_URL, headers={"User-Agent": UA}, timeout=15)
        if r.status_code == 200 and "DATE OF LISTING" in r.text:
            rdr = csv.DictReader(io.StringIO(r.text))
            for raw in rdr:
                item = {k.strip(): str(v or "").strip() for k, v in raw.items()}
                sym = item.get("SYMBOL", "").upper()
                ser = item.get("SERIES", "").upper()
                comp = item.get("NAME OF COMPANY", "")
                if not sym or ser not in {"EQ", "BE"}:
                    continue
                if re.search(r"-RE\d*$", sym) or comp.endswith("-RE"):
                    continue
                dol = _parse_nse_date(item.get("DATE OF LISTING", ""))
                if dol is None or dol < cutoff:
                    continue
                rows.append({
                    "sym": sym,
                    "company": comp,
                    "series": ser,
                    "list_date": dol.isoformat(),
                })
            if rows:
                CACHE_DIR.mkdir(parents=True, exist_ok=True)
                EQUITY_L_CACHE_PATH.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
                return rows
    except Exception as exc:
        log(f"  EQUITY_L.csv fetch skipped (using cache): {exc}")
    if EQUITY_L_CACHE_PATH.exists():
        try:
            cached = json.loads(EQUITY_L_CACHE_PATH.read_text(encoding="utf-8"))
            return [x for x in cached if str(x.get("list_date", "")) >= cutoff.isoformat()]
        except Exception:
            pass
    return rows


def _classify_listing(comp_name: str, by_name: dict[str, dict]) -> tuple[str, str]:
    key = _norm_company_name(comp_name)
    if key in by_name:
        v = by_name[key]
        return str(v.get("type") or "New Listing"), str(v.get("sub") or "")
    if len(key) >= 6:
        for ck, cv in by_name.items():
            if len(ck) >= 6 and (ck.startswith(key) or key.startswith(ck)):
                return str(cv.get("type") or "New Listing"), str(cv.get("sub") or "")
    return "New Listing", ""


def build_recent_ipo_demerged(
    symbols: list[str],
    dates: list[str],
    O: np.ndarray,
    H: np.ndarray,
    L: np.ndarray,
    C: np.ndarray,
    T: np.ndarray,
    V: np.ndarray,
    sector_map: dict[str, str],
    fno_syms: set[str],
    mcap_map: dict[str, float],
) -> list[dict]:
    """Build recent 3-month (~92 calendar day) IPO, newly listed Demerger, and ex-demerger stock list."""
    as_of_dt = dt.date.fromisoformat(dates[-1])
    ist_today = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date()
    ref_today = max(as_of_dt, ist_today)
    cutoff = ref_today - dt.timedelta(days=92)

    by_name, ex_demergers = load_listing_types_cache(ref_today)
    eq_recent = load_recent_equity_l(cutoff)
    sym_to_idx = {s: idx for idx, s in enumerate(symbols)}

    entries: list[dict] = []
    seen_syms: set[str] = set()
    for item in eq_recent:
        sym = item["sym"]
        ltype, lsub = _classify_listing(item["company"], by_name)
        seen_syms.add(sym)
        entries.append({
            "sym": sym,
            "company": item["company"],
            "list_date": item["list_date"],
            "list_type": ltype,
            "note": lsub,
        })

    for sym, ex_info in ex_demergers.items():
        ex_date = str(ex_info.get("ex_date") or "")
        if not ex_date or ex_date < cutoff.isoformat() or sym in seen_syms:
            continue
        seen_syms.add(sym)
        entries.append({
            "sym": sym,
            "company": str(ex_info.get("comp") or sym),
            "list_date": ex_date,
            "list_type": "Demerger (Ex)",
            "note": str(ex_info.get("subject") or "Demerger"),
        })

    out: list[dict] = []
    for ent in entries:
        sym = ent["sym"]
        ld_iso = ent["list_date"]
        ld_dt = dt.date.fromisoformat(ld_iso)
        days_listed = max((ref_today - ld_dt).days, 0)
        ltype = ent["list_type"]
        idx = sym_to_idx.get(sym)

        mcap_cr = mcap_map.get(sym)
        sec = sector_map.get(sym, "—")
        is_fno = sym in fno_syms

        if idx is None:
            # Newly listed / upcoming before EOD bhavcopy arrived
            tags = [ltype, "Awaiting EOD"]
            out.append({
                "sym": sym,
                "company": ent["company"],
                "list_date": ld_iso,
                "days_listed": days_listed,
                "list_type": ltype,
                "sec": sec,
                "fno": is_fno,
                "mcap_cr": mcap_cr,
                "c": None,
                "o": None,
                "h": None,
                "l": None,
                "pct": None,
                "w5_pct": None,
                "oc_pct": None,
                "gap_pct": None,
                "rpos": None,
                "turn_cr": 0.0,
                "avg_turn_cr": 0.0,
                "vx20": None,
                "vx50": None,
                "ti65": None,
                "dt": None,
                "atr_pct": None,
                "from_list_pct": None,
                "from_high_pct": None,
                "post_high": None,
                "bars": 0,
                "trig": None,
                "stop": None,
                "risk_pct": 0.0,
                "score": 0,
                "max_score": 5,
                "tags": tags,
                "checks": [
                    {"k": "Above listing / ex-date close", "ok": False},
                    {"k": "Near post-list high (within 10%)", "ok": False},
                    {"k": "Strong close (>=70% of range)", "ok": False},
                    {"k": "Liquid (>= Rs 5 Cr avg turn)", "ok": False},
                    {"k": "Up today (1D % > 0)", "ok": False},
                ],
                "spark": [],
            })
            continue

        # Slice bars on/after listing date (small -5d grace for newly listed; exact >= for Ex-demerger)
        start_iso = ld_iso if ltype == "Demerger (Ex)" else (ld_dt - dt.timedelta(days=5)).isoformat()
        valid_mask = np.isfinite(C[:, idx]) & (C[:, idx] > 0) & (T[:, idx] > 0)
        all_valid_idx = np.flatnonzero(valid_mask)
        if all_valid_idx.size == 0:
            continue
        post_idx = np.array([k for k in all_valid_idx if dates[k] >= start_iso], dtype=int)
        if post_idx.size == 0:
            post_idx = all_valid_idx[-1:]

        last_k = int(all_valid_idx[-1])
        c_now = float(C[last_k, idx])
        o_now = float(O[last_k, idx]) if np.isfinite(O[last_k, idx]) else c_now
        h_now = float(H[last_k, idx]) if np.isfinite(H[last_k, idx]) else c_now
        l_now = float(L[last_k, idx]) if np.isfinite(L[last_k, idx]) else c_now
        t_now = float(T[last_k, idx])
        v_now = float(V[last_k, idx])

        # Previous close if available
        pct = None
        gap_pct = None
        if all_valid_idx.size >= 2:
            prev_k = int(all_valid_idx[-2])
            c_prev = float(C[prev_k, idx])
            if c_prev > 0:
                pct = round((c_now / c_prev - 1.0) * 100.0, 2)
                gap_pct = round((o_now / c_prev - 1.0) * 100.0, 2)

        oc_pct = round(((c_now - o_now) / o_now * 100.0), 2) if o_now > 0 else 0.0
        hl_span = h_now - l_now
        rpos = round(((c_now - l_now) / hl_span * 100.0), 1) if hl_span > 0 else 50.0

        w5_pct = None
        if all_valid_idx.size >= 6:
            c_w5 = float(C[int(all_valid_idx[-6]), idx])
            if c_w5 > 0:
                w5_pct = round((c_now / c_w5 - 1.0) * 100.0, 2)

        first_k = int(post_idx[0])
        first_c = float(C[first_k, idx])
        from_list_pct = round((c_now / first_c - 1.0) * 100.0, 2) if (first_c > 0 and post_idx.size >= 1) else 0.0
        post_high_arr = H[post_idx, idx]
        post_high = float(np.nanmax(post_high_arr)) if np.any(np.isfinite(post_high_arr)) else c_now
        post_high = max(post_high, h_now, c_now)
        from_high_pct = round((c_now / post_high - 1.0) * 100.0, 2) if post_high > 0 else 0.0

        t_win = T[all_valid_idx[-20:], idx]
        avg_turn_cr = round(float(np.nanmean(t_win)) / 100.0, 2)
        turn_cr = round(t_now / 100.0, 2)

        vx20 = None
        if all_valid_idx.size >= 2:
            v_prev_win = V[all_valid_idx[-21:-1], idx]
            avgv = float(np.nanmean(v_prev_win)) if v_prev_win.size else 0.0
            if avgv > 0:
                vx20 = round(v_now / avgv, 2)

        ti65 = None
        if all_valid_idx.size >= 65:
            c_slice = C[all_valid_idx[-65:], idx]
            s7 = float(np.nanmean(c_slice[-7:]))
            s65 = float(np.nanmean(c_slice))
            if s65 > 0:
                ti65 = round(s7 / s65, 3)

        stop = l_now
        risk_per_sh = c_now - stop
        if risk_per_sh <= 0:
            risk_per_sh = max(c_now * 0.01, 0.05)
            stop = round(c_now - risk_per_sh, 2)
        risk_pct = round((risk_per_sh / c_now * 100.0), 2) if c_now > 0 else 0.0

        spark = [round(float(C[int(k), idx]), 2) for k in post_idx[-15:]]

        checks = [
            ("Above listing / ex-date close", from_list_pct >= 0.0),
            ("Near post-list high (within 10%)", from_high_pct >= -10.0),
            ("Strong close (>=70% of range)", rpos >= 70.0),
            ("Liquid (>= Rs 5 Cr avg turn)", avg_turn_cr >= 5.0),
            ("Up today (1D % > 0)", pct is not None and pct > 0.0),
        ]
        score = sum(1 for _, ok in checks if ok)

        tags = [ltype]
        if days_listed <= 7:
            tags.append("New <=7D")
        if from_high_pct >= -5.0 and post_idx.size >= 3:
            tags.append("Near High")
        if from_list_pct >= 20.0:
            tags.append(f"List +{from_list_pct:.0f}%")
        elif from_list_pct <= -15.0:
            tags.append(f"List {from_list_pct:.0f}%")
        if vx20 is not None and vx20 >= 1.5:
            tags.append("Vol >=1.5x")

        out.append({
            "sym": sym,
            "company": ent["company"],
            "list_date": ld_iso,
            "days_listed": days_listed,
            "list_type": ltype,
            "sec": sec,
            "fno": is_fno,
            "mcap_cr": mcap_cr,
            "c": round(c_now, 2),
            "o": round(o_now, 2),
            "h": round(h_now, 2),
            "l": round(l_now, 2),
            "pct": pct,
            "w5_pct": w5_pct,
            "oc_pct": oc_pct,
            "gap_pct": gap_pct,
            "rpos": rpos,
            "turn_cr": turn_cr,
            "avg_turn_cr": avg_turn_cr,
            "vx20": vx20,
            "vx50": None,
            "ti65": ti65,
            "dt": None,
            "atr_pct": None,
            "from_list_pct": from_list_pct,
            "from_high_pct": from_high_pct,
            "post_high": round(post_high, 2),
            "bars": int(post_idx.size),
            "trig": round(c_now, 2),
            "stop": round(stop, 2),
            "risk_pct": risk_pct,
            "score": score,
            "max_score": len(checks),
            "tags": tags,
            "checks": [{"k": k, "ok": ok} for k, ok in checks],
            "spark": spark,
        })

    out.sort(key=lambda r: (r["list_date"], r["turn_cr"]), reverse=True)
    return out


def load_recent_sme_equity_l(cutoff: dt.date) -> list[dict]:
    """Fetch official NSE SME_EQUITY_L.csv and return SM/ST/SZ listings with DATE_OF_LISTING >= cutoff."""
    rows: list[dict] = []
    try:
        r = requests.get(SME_EQUITY_L_URL, headers={"User-Agent": UA}, timeout=15)
        if r.status_code == 200 and "DATE_OF_LISTING" in r.text:
            rdr = csv.DictReader(io.StringIO(r.text))
            for raw in rdr:
                item = {str(k).strip(): str(v or "").strip() for k, v in raw.items() if k}
                sym = item.get("SYMBOL", "").upper()
                ser = item.get("SERIES", "").upper()
                comp = item.get("NAME_OF_COMPANY", "")
                if not sym or re.search(r"-RE\d*$", sym) or comp.endswith("-RE"):
                    continue
                dol = _parse_nse_date(item.get("DATE_OF_LISTING", ""))
                if dol is None or dol < cutoff:
                    continue
                rows.append({
                    "sym": sym,
                    "company": comp,
                    "series": ser or "SM",
                    "list_date": dol.isoformat(),
                })
            if rows:
                CACHE_DIR.mkdir(parents=True, exist_ok=True)
                SME_EQUITY_L_CACHE_PATH.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
                return rows
    except Exception as exc:
        log(f"  SME_EQUITY_L.csv fetch skipped (using cache): {exc}")
    if SME_EQUITY_L_CACHE_PATH.exists():
        try:
            cached = json.loads(SME_EQUITY_L_CACHE_PATH.read_text(encoding="utf-8"))
            return [x for x in cached if str(x.get("list_date", "")) >= cutoff.isoformat()]
        except Exception:
            pass
    return rows


def _fetch_sme_bhav_day(day_obj: dt.date, target_syms: set[str]) -> tuple[str, dict[str, list]] | None:
    """Fetch one day's sec_bhavdata_full CSV, verify DATE1, and extract SM/ST/SZ rows for target_syms."""
    url = BHAV_FULL_URL.format(ddmmyyyy=day_obj.strftime("%d%m%Y"))
    try:
        r = requests.get(url, headers={"User-Agent": UA}, timeout=15)
    except requests.RequestException:
        return None
    if r.status_code != 200 or "SYMBOL" not in r.text[:200]:
        return None
    lines = r.text.splitlines()
    if len(lines) < 2:
        return None
    rdr = csv.reader(lines)
    try:
        header = [h.strip().upper() for h in next(rdr)]
        ix = {k: header.index(k) for k in ("SYMBOL", "SERIES", "DATE1", "OPEN_PRICE", "HIGH_PRICE", "LOW_PRICE", "CLOSE_PRICE", "TURNOVER_LACS")}
    except (StopIteration, ValueError):
        return None
    max_ix = max(ix.values())
    date_ok = False
    found: dict[str, list] = {}
    for row in rdr:
        if len(row) <= max_ix:
            continue
        if not date_ok:
            fdt = _parse_nse_date(row[ix["DATE1"]])
            if fdt is None:
                continue
            if fdt != day_obj:
                return None
            date_ok = True
        ser = row[ix["SERIES"]].strip().upper()
        if ser not in {"SM", "ST", "SZ"}:
            continue
        sym = row[ix["SYMBOL"]].strip().upper()
        if sym not in target_syms:
            continue
        try:
            op = float(row[ix["OPEN_PRICE"]].strip())
            hi = float(row[ix["HIGH_PRICE"]].strip())
            lo = float(row[ix["LOW_PRICE"]].strip())
            cl = float(row[ix["CLOSE_PRICE"]].strip())
            tv = float(row[ix["TURNOVER_LACS"]].strip())
        except ValueError:
            continue
        if cl <= 0:
            continue
        found[sym] = [day_obj.isoformat(), round(op, 2), round(hi, 2), round(lo, 2), round(cl, 2), round(tv, 2)]
    return (day_obj.isoformat(), found) if date_ok else None


def sync_sme_history(sme_items: list[dict], dates: list[str], cutoff: dt.date, ref_today: dt.date) -> dict[str, list[list]]:
    """Incrementally cache daily OHLC/Turnover bars for recent SME IPO symbols in data_cache/sme_history.json."""
    target_syms = {x["sym"] for x in sme_items}
    bars_by_sym: dict[str, dict[str, list]] = {}
    last_date_str = ""
    if SME_HISTORY_CACHE_PATH.exists():
        try:
            cached = json.loads(SME_HISTORY_CACHE_PATH.read_text(encoding="utf-8"))
            last_date_str = str(cached.get("last_date") or "")
            raw_syms = cached.get("bars") or {}
            for sym, rows in raw_syms.items():
                if sym in target_syms and isinstance(rows, list):
                    bars_by_sym[sym] = {str(b[0]): b for b in rows if isinstance(b, list) and len(b) >= 6}
        except Exception:
            pass

    missing_syms = [s for s in target_syms if s not in bars_by_sym]
    end_dt = min(dt.date.fromisoformat(dates[-1]), ref_today)
    last_dt = _parse_nse_date(last_date_str) if last_date_str else None
    if last_dt is None or missing_syms or (end_dt - last_dt).days > 45:
        start_dt = cutoff
    else:
        start_dt = last_dt + dt.timedelta(days=1)

    scan_days: list[dt.date] = []
    cur = start_dt
    while cur <= end_dt:
        if cur.weekday() < 5:
            scan_days.append(cur)
        cur += dt.timedelta(days=1)

    if scan_days and target_syms:
        max_dt_seen = last_date_str
        with ThreadPoolExecutor(max_workers=10) as pool:
            futs = [pool.submit(_fetch_sme_bhav_day, d, target_syms) for d in scan_days]
            for fut in as_completed(futs):
                res = fut.result()
                if not res:
                    continue
                d_iso, found = res
                if d_iso > max_dt_seen:
                    max_dt_seen = d_iso
                for sym, bar in found.items():
                    bars_by_sym.setdefault(sym, {})[d_iso] = bar
        last_date_str = max_dt_seen

    out_bars: dict[str, list[list]] = {}
    for sym in sorted(target_syms):
        dmap = bars_by_sym.get(sym)
        if not dmap:
            continue
        out_bars[sym] = [dmap[d] for d in sorted(dmap) if d >= cutoff.isoformat()]

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    SME_HISTORY_CACHE_PATH.write_text(
        json.dumps({"last_date": last_date_str, "bars": out_bars}, separators=(",", ":")),
        encoding="utf-8",
    )
    return out_bars


def build_recent_sme_ipos(
    dates: list[str],
    sector_map: dict[str, str],
    mcap_map: dict[str, float],
) -> list[dict]:
    """Build recent 3-month (~92 calendar day) NSE Emerge SME IPO list with real SM/ST daily OHLC metrics."""
    as_of_dt = dt.date.fromisoformat(dates[-1])
    ist_today = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date()
    ref_today = max(as_of_dt, ist_today)
    cutoff = ref_today - dt.timedelta(days=92)

    sme_items = load_recent_sme_equity_l(cutoff)
    sme_bars = sync_sme_history(sme_items, dates, cutoff, ref_today)

    out: list[dict] = []
    for ent in sme_items:
        sym = ent["sym"]
        ld_iso = ent["list_date"]
        ld_dt = dt.date.fromisoformat(ld_iso)
        days_listed = max((ref_today - ld_dt).days, 0)
        ser = ent.get("series") or "SM"
        bars = sme_bars.get(sym) or []
        mcap_cr = mcap_map.get(sym)
        sec = sector_map.get(sym, "NSE Emerge")

        if not bars:
            tags = ["SME IPO", ser, "Awaiting EOD"]
            out.append({
                "sym": sym,
                "company": ent["company"],
                "series": ser,
                "list_date": ld_iso,
                "days_listed": days_listed,
                "list_type": "SME IPO",
                "sec": sec,
                "fno": False,
                "mcap_cr": mcap_cr,
                "c": None,
                "o": None,
                "h": None,
                "l": None,
                "pct": None,
                "w5_pct": None,
                "oc_pct": None,
                "gap_pct": None,
                "rpos": None,
                "turn_cr": 0.0,
                "avg_turn_cr": 0.0,
                "vx20": None,
                "vx50": None,
                "ti65": None,
                "dt": None,
                "atr_pct": None,
                "from_list_pct": None,
                "from_high_pct": None,
                "post_high": None,
                "bars": 0,
                "trig": None,
                "stop": None,
                "risk_pct": 0.0,
                "score": 0,
                "max_score": 5,
                "tags": tags,
                "checks": [
                    {"k": "Above listing close", "ok": False},
                    {"k": "Near post-list high (within 10%)", "ok": False},
                    {"k": "Strong close (>=70% of range)", "ok": False},
                    {"k": "Liquid (>= Rs 1 Cr avg turn)", "ok": False},
                    {"k": "Up today (1D % > 0)", "ok": False},
                ],
                "spark": [],
            })
            continue

        _, o_now, h_now, l_now, c_now, t_now = bars[-1]
        pct = None
        gap_pct = None
        if len(bars) >= 2:
            c_prev = float(bars[-2][4])
            if c_prev > 0:
                pct = round((c_now / c_prev - 1.0) * 100.0, 2)
                gap_pct = round((o_now / c_prev - 1.0) * 100.0, 2)
        oc_pct = round(((c_now - o_now) / o_now * 100.0), 2) if o_now > 0 else 0.0
        hl_span = h_now - l_now
        rpos = round(((c_now - l_now) / hl_span * 100.0), 1) if hl_span > 0 else 50.0

        w5_pct = None
        if len(bars) >= 6 and float(bars[-6][4]) > 0:
            w5_pct = round((c_now / float(bars[-6][4]) - 1.0) * 100.0, 2)

        first_c = float(bars[0][4])
        from_list_pct = round((c_now / first_c - 1.0) * 100.0, 2) if first_c > 0 else 0.0
        post_high = max(float(b[2]) for b in bars)
        post_high = max(post_high, h_now, c_now)
        from_high_pct = round((c_now / post_high - 1.0) * 100.0, 2) if post_high > 0 else 0.0

        turn_cr = round(float(t_now) / 100.0, 2)
        t_win = [float(b[5]) for b in bars[-20:]]
        avg_turn_cr = round((sum(t_win) / len(t_win)) / 100.0, 2) if t_win else 0.0

        vx20 = None
        if len(bars) >= 2:
            prev_t_win = [float(b[5]) for b in bars[-21:-1]]
            avg_prev_t = (sum(prev_t_win) / len(prev_t_win)) if prev_t_win else 0.0
            if avg_prev_t > 0:
                vx20 = round(float(t_now) / avg_prev_t, 2)

        stop = l_now
        risk_per_sh = c_now - stop
        if risk_per_sh <= 0:
            risk_per_sh = max(c_now * 0.01, 0.05)
            stop = round(c_now - risk_per_sh, 2)
        risk_pct = round((risk_per_sh / c_now * 100.0), 2) if c_now > 0 else 0.0
        spark = [round(float(b[4]), 2) for b in bars[-15:]]

        checks = [
            ("Above listing close", from_list_pct >= 0.0),
            ("Near post-list high (within 10%)", from_high_pct >= -10.0),
            ("Strong close (>=70% of range)", rpos >= 70.0),
            ("Liquid (>= Rs 1 Cr avg turn)", avg_turn_cr >= 1.0),
            ("Up today (1D % > 0)", pct is not None and pct > 0.0),
        ]
        score = sum(1 for _, ok in checks if ok)
        tags = ["SME IPO", ser]
        if days_listed <= 7:
            tags.append("New <=7D")
        if from_high_pct >= -5.0 and len(bars) >= 3:
            tags.append("Near High")
        if from_list_pct >= 20.0:
            tags.append(f"List +{from_list_pct:.0f}%")
        elif from_list_pct <= -15.0:
            tags.append(f"List {from_list_pct:.0f}%")
        if vx20 is not None and vx20 >= 1.5:
            tags.append("Vol >=1.5x")

        out.append({
            "sym": sym,
            "company": ent["company"],
            "series": ser,
            "list_date": ld_iso,
            "days_listed": days_listed,
            "list_type": "SME IPO",
            "sec": sec,
            "fno": False,
            "mcap_cr": mcap_cr,
            "c": round(float(c_now), 2),
            "o": round(float(o_now), 2),
            "h": round(float(h_now), 2),
            "l": round(float(l_now), 2),
            "pct": pct,
            "w5_pct": w5_pct,
            "oc_pct": oc_pct,
            "gap_pct": gap_pct,
            "rpos": rpos,
            "turn_cr": turn_cr,
            "avg_turn_cr": avg_turn_cr,
            "vx20": vx20,
            "vx50": None,
            "ti65": None,
            "dt": None,
            "atr_pct": None,
            "from_list_pct": from_list_pct,
            "from_high_pct": from_high_pct,
            "post_high": round(float(post_high), 2),
            "bars": len(bars),
            "trig": round(float(c_now), 2),
            "stop": round(float(stop), 2),
            "risk_pct": risk_pct,
            "score": score,
            "max_score": len(checks),
            "tags": tags,
            "checks": [{"k": k, "ok": ok} for k, ok in checks],
            "spark": spark,
        })

    out.sort(key=lambda r: (r["list_date"], r["turn_cr"]), reverse=True)
    return out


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
    mcap_map = load_mcap_map(dates)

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
        sma50 = np.nanmean(C[-50:], axis=0)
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
    fno_list: list[dict] = []
    liq_500cr: list[dict] = []
    fno_strong: list[dict] = []
    wk_mover: list[dict] = []

    c_5d = C[-6] if C.shape[0] >= 6 else np.full_like(c_now, np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        w5_arr = np.where((c_5d > 0) & np.isfinite(c_5d) & np.isfinite(c_now), (c_now / c_5d - 1.0) * 100.0, np.nan)
        rpos_arr = np.where(hl_span > 0, (c_now - l_now) / hl_span * 100.0, 50.0)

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
                build_stock_row(i, sym, sector_map, fno_syms, mcap_map, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "long", tags, checks)
            )

        # 2. Bullish Anticipation (+1% / -1% uptrend coils on TI65 >= 1.05 or DT >= 1.8)
        s20 = float(sma20[i]) if np.isfinite(sma20[i]) else 0.0
        s50 = float(sma50[i]) if np.isfinite(sma50[i]) else 0.0
        c_val = float(c_now[i])
        in_uptrend = (t65 >= 1.00) and (s20 > 0) and (c_val >= s20) and (s50 > 0) and (c_val >= s50)
        if (t65 >= 1.05 or dtr >= 1.80) and in_uptrend and (-1.5 <= p_chg <= 1.5) and (float(min_turn3[i]) >= 100.0):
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
                    ("0–10% above 20SMA", s20 <= c_val <= 1.10 * s20),
                ]
                bull_ant.append(
                    build_stock_row(i, sym, sector_map, fno_syms, mcap_map, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "long", tags, checks, trigger_price=trig_px)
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
                build_stock_row(i, sym, sector_map, fno_syms, mcap_map, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "long", tags, checks)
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
                build_stock_row(i, sym, sector_map, fno_syms, mcap_map, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "short", tags, checks)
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
                    build_stock_row(i, sym, sector_map, fno_syms, mcap_map, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "short", tags, checks, trigger_price=trig_px)
                )

    # Broad & Custom Scanners:
    # 1) Complete F&O Stock List
    # 2) Stocks with 20D Avg Turnover >= Rs 5 Cr & Market Cap > Rs 500 Cr
    # 3) F&O Stocks closing in top 30% of intraday range (rpos >= 70%)
    # 4) Weekly Movers: 20D Avg Turnover >= Rs 5 Cr & 5-Session (1W) Move >= +10%
    broad_ok = (
        np.isfinite(c_now)
        & np.isfinite(c_prev)
        & np.isfinite(o_now)
        & (c_now > 0)
        & (c_prev > 0)
    )
    for i in np.flatnonzero(broad_ok):
        sym = symbols[i]
        is_fno = sym in fno_syms
        mcap_cr = mcap_map.get(sym, 0.0)
        at20 = float(avg_turn20[i]) if np.isfinite(avg_turn20[i]) else 0.0
        w5_p = float(w5_arr[i]) if np.isfinite(w5_arr[i]) else None
        is_liq_500 = (at20 >= 500.0) and (mcap_cr > 500.0)
        is_fno_strong = is_fno and (float(hl_span[i]) > 0) and (float(rpos_arr[i]) >= 70.0)
        is_wk_mover = (at20 >= 500.0) and (w5_p is not None) and (w5_p >= 10.0)

        if not (is_fno or is_liq_500 or is_wk_mover):
            continue

        a14 = float(atr14[i]) if np.isfinite(atr14[i]) else float(hl_span[i])
        t65 = float(ti65[i]) if np.isfinite(ti65[i]) else 0.0
        dtr = float(dt_ratio[i]) if np.isfinite(dt_ratio[i]) else 0.0
        av20 = float(avgv20_prev[i]) if np.isfinite(avgv20_prev[i]) else 1.0
        av50 = float(avgv50_prev[i]) if np.isfinite(avgv50_prev[i]) else 1.0
        vn = float(v_now[i])
        vp = float(v_prev[i])
        rp = float(rpos_arr[i])
        oc_p = float(oc_pct[i])
        p_chg = float(pct_chg[i])
        s20 = float(sma20[i]) if np.isfinite(sma20[i]) else 0.0
        m10_prev = float(min_ret_10_prev[i]) if np.isfinite(min_ret_10_prev[i]) else -99.0

        tags = []
        if rp >= 80.0:
            tags.append("Cls >=80%")
        elif rp >= 70.0:
            tags.append("Cls >=70%")
        if p_chg >= 4.0 and vn > vp:
            tags.append("4% BO")
        elif p_chg <= -4.0 and vn > vp:
            tags.append("4% BD")
        if t65 >= 1.05:
            tags.append("TI65+")
        if dtr >= 1.8:
            tags.append("DT")
        if vn >= 1.5 * max(av20, 1.0):
            tags.append("Vol >=1.5x")
        if is_wk_mover and w5_p is not None:
            tags.append(f"1W +{w5_p:.1f}%")

        checks = [
            ("Close in Top 30% of Range (>=70%)", rp >= 70.0),
            ("Strong Close >=80% of Range", rp >= 80.0),
            ("Green Candle (Close >= Open)", oc_p >= 0),
            ("Up Today (1D % > 0)", p_chg > 0),
            ("Volume >= 1.2x 20D Avg", vn >= 1.2 * max(av20, 1.0)),
            ("Above 20D SMA", s20 > 0 and float(c_now[i]) > s20),
            ("TI65 >= 1.03 & No -4% BD 10D", (t65 >= 1.03) and (m10_prev > -4.0)),
        ]
        row_obj = build_stock_row(
            i, sym, sector_map, fno_syms, mcap_map, O, H, L, C, T, V, a14, t65, dtr, av20, av50, at20, "long", tags, checks, w5_pct=w5_p
        )
        if is_fno:
            fno_list.append(row_obj)
        if is_fno_strong:
            fno_strong.append(row_obj)
        if is_liq_500:
            liq_500cr.append(row_obj)
        if is_wk_mover:
            wk_mover.append(row_obj)

    # Stockbee 2017 sorting:
    # Bullish MB sorted by A-score (which penalizes >8% extended candles), non-extended first, then C-O %
    bull_mb.sort(key=lambda r: (-r["score"], r["pct"] > 8.0, -r["oc_pct"], -r["turn_cr"]))
    bull_ant.sort(key=lambda r: (-r["score"], r["atr_pct"], -r["ti65"]))
    ep_shock.sort(key=lambda r: (-r["vx50"], -r["turn_cr"]))
    bear_bd.sort(key=lambda r: (-int(r["fno"]), -r["score"], r["oc_pct"]))
    bear_ant.sort(key=lambda r: (-int(r["fno"]), -r["score"], r["ti65"]))
    fno_list.sort(key=lambda r: (-r["pct"], -r["rpos"], -r["turn_cr"]))
    liq_500cr.sort(key=lambda r: (-r["pct"], -r["turn_cr"], -(r["mcap_cr"] or 0.0)))
    fno_strong.sort(key=lambda r: (-r["rpos"], -r["pct"], -r["vx20"]))
    wk_mover.sort(key=lambda r: (-(r["w5_pct"] or 0.0), -r["avg_turn_cr"], -r["pct"]))
    recent_ipo = build_recent_ipo_demerged(
        symbols, dates, O, H, L, C, T, V, sector_map, fno_syms, mcap_map
    )
    recent_sme = build_recent_sme_ipos(dates, sector_map, mcap_map)

    # Cap signal-burst lists at 120 rows; keep full broad lists (F&O, >=5Cr/>500Cr MCap, F&O Strong Close, Mainboard IPO/Demerged, SME IPOs)
    payload = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date": dates[-1],
        "universe_checked": int(np.sum(base)),
        "fno_count": len(fno_syms),
        "mcap_count": len(mcap_map),
        "verdict": verdict,
        "counts": {
            "bull_mb": len(bull_mb),
            "bull_ant": len(bull_ant),
            "ep_shock": len(ep_shock),
            "bear_bd": len(bear_bd),
            "bear_ant": len(bear_ant),
            "fno_list": len(fno_list),
            "liq_500cr": len(liq_500cr),
            "fno_strong": len(fno_strong),
            "wk_mover": len(wk_mover),
            "recent_ipo": len(recent_ipo),
            "recent_sme": len(recent_sme),
        },
        "scans": {
            "bull_mb": bull_mb[:120],
            "bull_ant": bull_ant[:120],
            "ep_shock": ep_shock[:120],
            "bear_bd": bear_bd[:120],
            "bear_ant": bear_ant[:120],
            "fno_list": fno_list,
            "liq_500cr": liq_500cr,
            "fno_strong": fno_strong,
            "wk_mover": wk_mover,
            "recent_ipo": recent_ipo,
            "recent_sme": recent_sme,
        },
    }
    return payload


HISTORY_FIELDS = [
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


def _daily_rec_to_history_row(rec: dict) -> list:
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
        0,
        0,
    ]


def sync_stockbee_history() -> None:
    """Incrementally merge monitor/daily.json into stockbee/history.json without losing 6Y backfill."""
    if not MONITOR_DAILY_PATH.exists():
        return
    daily_obj = json.loads(MONITOR_DAILY_PATH.read_text(encoding="utf-8"))
    daily_days = daily_obj.get("days") or []
    if not daily_days:
        return

    hist_path = OUT_DIR / "history.json"
    by_date: dict[str, list] = {}
    if hist_path.exists():
        try:
            old = json.loads(hist_path.read_text(encoding="utf-8"))
            if old.get("fields") == HISTORY_FIELDS:
                for row in old.get("rows") or []:
                    if isinstance(row, list) and len(row) == len(HISTORY_FIELDS):
                        by_date[str(row[0])] = row
        except (OSError, ValueError):
            pass

    existing_max = max(by_date) if by_date else ""
    for rec in daily_days:
        d_str = str(rec.get("d") or "")
        if not d_str:
            continue
        if not existing_max or d_str > existing_max:
            by_date[d_str] = _daily_rec_to_history_row(rec)

    rows = [by_date[d] for d in sorted(by_date)]
    b4_idx = HISTORY_FIELDS.index("b4")
    s4_idx = HISTORY_FIELDS.index("s4")
    tup_idx = HISTORY_FIELDS.index("t_up")
    tdn_idx = HISTORY_FIELDS.index("t_dn")
    for i in range(len(rows)):
        tail = rows[max(0, i - 4) : i + 1]
        rows[i][tup_idx] = sum(1 for x in tail if int(x[b4_idx]) >= 120)
        rows[i][tdn_idx] = sum(1 for x in tail if int(x[s4_idx]) >= 120)

    hist_obj = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "start_date": rows[0][0] if rows else "",
        "end_date": rows[-1][0] if rows else "",
        "total_days": len(rows),
        "fields": HISTORY_FIELDS,
        "rows": rows,
    }
    hist_path.write_text(json.dumps(hist_obj, separators=(",", ":")), encoding="utf-8")
    log(
        f"Synced Stockbee history.json: {len(rows)} sessions "
        f"({hist_obj['start_date']} -> {hist_obj['end_date']}, {hist_path.stat().st_size / 1024.0:.1f} KB)"
    )


def main() -> None:
    payload = run_scanners()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = OUT_DIR / "latest.json"
    out_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    sync_stockbee_history()
    sz_kb = out_path.stat().st_size / 1024.0
    c = payload["counts"]
    log(
        f"Stockbee EOD scan complete for {payload['date']} ({payload['universe_checked']} liquid stocks): "
        f"verdict='{payload['verdict']['verdict']}' | "
        f"bull_mb={c['bull_mb']}, bull_ant={c['bull_ant']}, ep={c['ep_shock']}, "
        f"bear_bd={c['bear_bd']}, bear_ant={c['bear_ant']}, "
        f"fno={c['fno_list']}, liq_500cr={c['liq_500cr']}, fno_strong={c['fno_strong']}, wk_mover={c['wk_mover']}, recent_ipo={c['recent_ipo']}, recent_sme={c['recent_sme']} | saved {sz_kb:.1f} KB"
    )


if __name__ == "__main__":
    main()
