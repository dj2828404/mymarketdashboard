"""Immediate F&O Circuit & ±9% Alert Watcher (Pre-Open + Futures Open + Intraday).

Covers 3 phases automatically every NSE trading day (IST):
  1. 09:07:30 - 09:14:55 IST  Pre-Open Cash Auction (NSE API, no token needed)
                              Alerts 7 min before open if indicative equilibrium price
                              is >= +9% / <= -9% or locked (0 sellers / 0 buyers).
  2. 09:15:00 - 09:16:00 IST  Opening Bell (Cash NSE_EQ + Current-Month FUTSTK NSE_FNO)
                              Catches stocks or futures opening in circuit / >= ±9% band.
  3. 09:16:00 - 15:30:00 IST  Live Intraday Monitor (polls every ~1.2s with DhanHQ v2)
                              Alerts immediately on ±9% / ±10% / ±15% / ±20%, exact
                              upper/lower circuit band hits, or locked order books.

Environment variables (NEVER commit secrets to git):
  DHAN_CLIENT_ID        DhanHQ Client ID (optional; required for 1s Futures + depth)
  DHAN_ACCESS_TOKEN     DhanHQ 24h Access Token (optional; falls back to NSE MCP 30s cash)
  TELEGRAM_BOT_TOKEN    Telegram Bot token from @BotFather (optional)
  TELEGRAM_CHAT_ID      Telegram chat/channel ID (optional)
  NTFY_TOPIC            ntfy.sh topic name for free instant phone push (optional)
  ALERT_THRESHOLD_PCT   Early-warning % threshold (default: 9.0)
  ALERT_MIN_TURN_CR     Ignore intraday ticks below this Rs Cr turnover (default: 0.0)

Usage:
  python scripts/fno_circuit_alert.py               # Run all day (auto-waits for market)
  python scripts/fno_circuit_alert.py --once        # Run one live check right now & exit
  python scripts/fno_circuit_alert.py --test-alert  # Send a test notification & exit
  python scripts/fno_circuit_alert.py --no-futures  # Monitor NSE_EQ cash only
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import html
import io
import json
import os
from pathlib import Path
import time
from typing import Any

import requests

ROOT = Path(__file__).resolve().parent.parent
CACHE_DIR = ROOT / "data_cache"
FNO_CACHE_PATH = CACHE_DIR / "fno_symbols.json"
DHAN_EQ_CACHE_PATH = CACHE_DIR / "dhan_eq_ids.json"
SCRIP_CACHE_PATH = CACHE_DIR / "dhan_fno_map.json"
STATE_PATH = CACHE_DIR / "circuit_alerts_state.json"
DHAN_TOKEN_PATH = CACHE_DIR / "dhan_token.json"

DHAN_SCRIP_MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"
DHAN_QUOTE_URL = "https://api.dhan.co/v2/marketfeed/quote"
DHAN_RENEW_URL = "https://api.dhan.co/v2/RenewToken"
NSE_HOME_URL = "https://www.nseindia.com"
NSE_PREOPEN_FO_URL = "https://www.nseindia.com/api/market-data-pre-open?key=FO"
NSE_MCP_URL = "https://mcp.nseindia.in/cmmkt/mcp"

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


def log(*args: object) -> None:
    ts = dt.datetime.now(IST).strftime("%H:%M:%S IST")
    print(f"[{ts}]", *args, flush=True)


def load_fno_symbols() -> list[str]:
    if FNO_CACHE_PATH.exists():
        syms = json.loads(FNO_CACHE_PATH.read_text(encoding="utf-8"))
        return sorted({str(s).strip().upper() for s in syms if str(s).strip()})
    return []


def load_dhan_eq_ids(fno_syms: set[str]) -> dict[str, str]:
    """Load symbol -> NSE_EQ security_id from local cache."""
    if not DHAN_EQ_CACHE_PATH.exists():
        return {}
    raw = json.loads(DHAN_EQ_CACHE_PATH.read_text(encoding="utf-8"))
    out: dict[str, str] = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            sym = str(k).strip().upper()
            if sym in fno_syms and v:
                out[sym] = str(v).strip()
    return out


def refresh_dhan_instruments(fno_syms: set[str], today: dt.date) -> tuple[dict[str, str], dict[str, dict[str, str]]]:
    """Resolve NSE_EQ and nearest active current-month FUTSTK security IDs via Dhan scrip master.

    Caches result per day in data_cache/dhan_fno_map.json so restarts are instant.
    """
    if SCRIP_CACHE_PATH.exists():
        try:
            cached = json.loads(SCRIP_CACHE_PATH.read_text(encoding="utf-8"))
            if cached.get("date") == today.isoformat() and cached.get("fut_map"):
                return dict(cached.get("eq_map") or {}), dict(cached.get("fut_map") or {})
        except Exception:
            pass

    eq_map = load_dhan_eq_ids(fno_syms)
    fut_candidates: dict[str, list[tuple[dt.date, str, str]]] = {}
    today_str = today.isoformat()
    log("Downloading Dhan scrip master to map current-month F&O Futures security IDs...")
    try:
        with requests.get(DHAN_SCRIP_MASTER_URL, headers={"User-Agent": UA}, stream=True, timeout=45) as r:
            r.raise_for_status()
            lines = (raw.decode("utf-8", errors="ignore") for raw in r.iter_lines())
            rdr = csv.DictReader(lines)
            for row in rdr:
                exch = (row.get("SEM_EXM_EXCH_ID") or "").strip().upper()
                if exch != "NSE":
                    continue
                seg = (row.get("SEM_SEGMENT") or "").strip().upper()
                inst = (row.get("SEM_INSTRUMENT_NAME") or "").strip().upper()
                sec_id = (row.get("SEM_SMST_SECURITY_ID") or "").strip()
                tsym = (row.get("SEM_TRADING_SYMBOL") or "").strip().upper()
                if not sec_id or not tsym:
                    continue
                if seg == "E" and inst == "EQUITY":
                    if tsym in fno_syms and tsym not in eq_map:
                        eq_map[tsym] = sec_id
                elif seg == "D" and inst == "FUTSTK":
                    base = tsym.split("-", 1)[0].strip().upper()
                    if base not in fno_syms:
                        continue
                    exp_raw = (row.get("SEM_EXPIRY_DATE") or "").strip().split(" ", 1)[0]
                    try:
                        exp_dt = dt.date.fromisoformat(exp_raw)
                    except ValueError:
                        continue
                    if exp_dt < today:
                        continue
                    fut_candidates.setdefault(base, []).append((exp_dt, sec_id, tsym))
    except Exception as exc:
        log(f"Scrip master download failed (using EQ cache only): {exc}")
        return eq_map, {}

    fut_map: dict[str, dict[str, str]] = {}
    for sym, items in fut_candidates.items():
        items.sort(key=lambda x: x[0])
        exp_dt, sec_id, tsym = items[0]
        fut_map[sym] = {"sec_id": sec_id, "expiry": exp_dt.isoformat(), "tsym": tsym}

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    SCRIP_CACHE_PATH.write_text(
        json.dumps({"date": today_str, "eq_map": eq_map, "fut_map": fut_map}, separators=(",", ":")),
        encoding="utf-8",
    )
    log(f"Mapped {len(eq_map)} NSE_EQ cash + {len(fut_map)} nearest-month NSE_FNO FUTSTK instruments.")
    return eq_map, fut_map


class AlertDeduper:
    """Persists fired alerts for the current IST day so restarts never re-spam."""

    def __init__(self, today_iso: str) -> None:
        self.date = today_iso
        self.sent: set[str] = set()
        if STATE_PATH.exists():
            try:
                data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
                if data.get("date") == today_iso:
                    self.sent = set(data.get("sent") or [])
            except Exception:
                pass

    def reset_if_new_day(self, today_iso: str) -> None:
        if today_iso != self.date:
            self.date = today_iso
            self.sent.clear()
            self.save()

    def should_send(self, key: str) -> bool:
        return key not in self.sent

    def mark_sent(self, key: str) -> None:
        self.sent.add(key)
        self.save()

    def save(self) -> None:
        try:
            CACHE_DIR.mkdir(parents=True, exist_ok=True)
            STATE_PATH.write_text(
                json.dumps({"date": self.date, "sent": sorted(self.sent)}, separators=(",", ":")),
                encoding="utf-8",
            )
        except Exception:
            pass


def send_notifications(title: str, lines: list[str], sym: str | None = None, urgent: bool = True) -> None:
    """Print to console and dispatch to Telegram Bot and/or ntfy.sh if env vars are configured."""
    plain = "\n".join([title] + lines)
    log("ALERT -> " + plain.replace("\n", " | "))

    tg_tok = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if tg_tok and tg_chat:
        msg_lines = [f"<b>{html.escape(title)}</b>"] + [html.escape(x) for x in lines]
        if sym:
            tv_url = f"https://www.tradingview.com/chart/?symbol=NSE:{sym}"
            nse_url = f"https://charting.nseindia.in/?symbol={sym}-EQ&interval=1D"
            msg_lines.append(f'<a href="{tv_url}">TradingView</a> · <a href="{nse_url}">NSE Chart</a>')
        try:
            r = requests.post(
                f"https://api.telegram.org/bot{tg_tok}/sendMessage",
                json={
                    "chat_id": tg_chat,
                    "text": "\n".join(msg_lines),
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
                timeout=8,
            )
            if r.status_code != 200:
                log(f"Telegram send failed: HTTP {r.status_code} {r.text[:160]}")
        except Exception as exc:
            log(f"Telegram error: {exc}")

    ntfy_topic = os.environ.get("NTFY_TOPIC", "").strip()
    if ntfy_topic:
        try:
            hdrs = {
                "Title": title.encode("ascii", errors="ignore").decode("ascii").strip() or "FnO Circuit Alert",
                "Priority": "urgent" if urgent else "high",
                "Tags": "rotating_light,chart_with_upwards_trend",
            }
            if sym:
                hdrs["Click"] = f"https://www.tradingview.com/chart/?symbol=NSE:{sym}"
            r = requests.post(
                f"https://ntfy.sh/{ntfy_topic}",
                data="\n".join(lines).encode("utf-8"),
                headers=hdrs,
                timeout=8,
            )
            if r.status_code >= 300:
                log(f"ntfy send failed: HTTP {r.status_code}")
        except Exception as exc:
            log(f"ntfy error: {exc}")


def tier_for_pct(pct: float, base_thr: float) -> str | None:
    """Return tiered alert bucket so a stock notifies once per milestone instead of spamming."""
    ap = abs(pct)
    if ap < base_thr:
        return None
    sign = "UP" if pct > 0 else "DN"
    if ap >= 20.0:
        return f"{sign}_20"
    if ap >= 15.0:
        return f"{sign}_15"
    if ap >= 10.0:
        return f"{sign}_10"
    return f"{sign}_{int(base_thr)}"


def evaluate_quote_alerts(
    seg_label: str,
    sym: str,
    q: dict[str, Any],
    base_thr: float,
    min_turn_cr: float,
    is_open_window: bool,
    extra_label: str = "",
) -> list[tuple[str, str, list[str]]]:
    """Evaluate one DhanHQ quote packet for opening-in-circuit, band hit, locked book, or ±9/10/15/20%."""
    ltp = float(q.get("last_price") or 0.0)
    ohlc = q.get("ohlc") or {}
    op = float(ohlc.get("open") or 0.0)
    hi = float(ohlc.get("high") or 0.0)
    lo = float(ohlc.get("low") or 0.0)
    pc = float(ohlc.get("close") or 0.0)
    if ltp <= 0 or pc <= 0:
        return []

    vol = int(q.get("volume") or 0)
    avg_px = float(q.get("average_price") or ltp)
    turn_cr = (vol * avg_px) / 1e7 if vol > 0 else 0.0
    if not is_open_window and min_turn_cr > 0 and turn_cr < min_turn_cr:
        return []

    uc = float(q.get("upper_circuit_limit") or 0.0)
    lc = float(q.get("lower_circuit_limit") or 0.0)
    buy_q = int(q.get("buy_quantity") or 0)
    sell_q = int(q.get("sell_quantity") or 0)

    pct = (ltp / pc - 1.0) * 100.0
    open_pct = ((op / pc - 1.0) * 100.0) if op > 0 else pct

    hits: list[tuple[str, str, list[str]]] = []
    suffix = f" ({extra_label})" if extra_label else ""
    vol_line = f"Vol: {vol:,} | Turn: ₹{turn_cr:,.2f} Cr"
    if buy_q > 0 or sell_q > 0:
        vol_line += f" | BidQ: {buy_q:,} | AskQ: {sell_q:,}"
    base_lines = [
        f"Price: ₹{ltp:,.2f} ({pct:+.2f}% vs prev ₹{pc:,.2f})",
        f"Open: ₹{op:,.2f} ({open_pct:+.2f}%) | H: ₹{hi:,.2f} | L: ₹{lo:,.2f}",
        vol_line,
    ]
    if uc > 0 and lc > 0:
        base_lines.append(f"Band: LC ₹{lc:,.2f} .. UC ₹{uc:,.2f}")

    # 1. Opening in circuit / >= ±9% band right after the bell
    if is_open_window and (
        abs(open_pct) >= base_thr
        or (uc > 0 and op >= uc * 0.999)
        or (lc > 0 and op > 0 and op <= lc * 1.001)
    ):
        dir_lbl = "UPPER" if open_pct >= 0 else "LOWER"
        hits.append((
            f"{seg_label}|{sym}|OPEN_{dir_lbl}",
            f"🔓 OPENING IN {dir_lbl} BAND [{seg_label}] {sym}{suffix} {open_pct:+.2f}%",
            base_lines,
        ))

    # 2. Exact dynamic operating band hit (upper/lower circuit limit)
    if uc > 0 and ltp >= uc * 0.9995:
        hits.append((
            f"{seg_label}|{sym}|UC_BAND_{round(uc, 2)}",
            f"🚨 UPPER BAND HIT [{seg_label}] {sym}{suffix} ₹{ltp:,.2f} ({pct:+.2f}%)",
            base_lines + ["Note: F&O dynamic band hit — 15m pause before +5% flex."],
        ))
    elif lc > 0 and ltp <= lc * 1.0005:
        hits.append((
            f"{seg_label}|{sym}|LC_BAND_{round(lc, 2)}",
            f"🚨 LOWER BAND HIT [{seg_label}] {sym}{suffix} ₹{ltp:,.2f} ({pct:+.2f}%)",
            base_lines + ["Note: F&O dynamic band hit — 15m pause before -5% flex."],
        ))

    # 3. Order-book lock check (0 sellers or 0 buyers alongside large move)
    if abs(pct) >= base_thr:
        if sell_q == 0 and buy_q > 0:
            hits.append((
                f"{seg_label}|{sym}|LOCK_UC",
                f"🔒 UC LOCKED (0 Sellers) [{seg_label}] {sym}{suffix} {pct:+.2f}%",
                base_lines,
            ))
        elif buy_q == 0 and sell_q > 0:
            hits.append((
                f"{seg_label}|{sym}|LOCK_LC",
                f"🔒 LC LOCKED (0 Buyers) [{seg_label}] {sym}{suffix} {pct:+.2f}%",
                base_lines,
            ))

    # 4. Tiered % milestone alert (±9%, ±10%, ±15%, ±20%)
    tier = tier_for_pct(pct, base_thr)
    if tier:
        arrow = "▲" if pct > 0 else "▼"
        hits.append((
            f"{seg_label}|{sym}|{tier}",
            f"{arrow} F&O {pct:+.2f}% ALERT [{seg_label}] {sym}{suffix}",
            base_lines,
        ))
    return hits


def evaluate_preopen_item(item: dict[str, Any], base_thr: float) -> list[tuple[str, str, str, list[str]]]:
    """Evaluate one NSE FO pre-open entry (metadata + detail.preOpenMarket)."""
    meta = item.get("metadata") or {}
    sym = str(meta.get("symbol") or "").strip().upper()
    if not sym:
        return []
    po = ((item.get("detail") or {}).get("preOpenMarket")) or {}
    iep = float(po.get("IEP") or meta.get("iep") or 0.0)
    pc = float(po.get("prevClose") or meta.get("previousClose") or 0.0)
    if iep <= 0 or pc <= 0:
        return []
    pchg = (iep / pc - 1.0) * 100.0
    buy_q = int(po.get("totalBuyQuantity") or 0)
    sell_q = int(po.get("totalSellQuantity") or 0)
    final_q = int(po.get("finalQuantity") or meta.get("finalQuantity") or 0)

    hits: list[tuple[str, str, str, list[str]]] = []
    if abs(pchg) < base_thr:
        return hits

    dir_lbl = "UP" if pchg > 0 else "DN"
    locked = ""
    if sell_q == 0 and buy_q > 0:
        locked = "UC LOCK (0 Sellers)"
    elif buy_q == 0 and sell_q > 0:
        locked = "LC LOCK (0 Buyers)"

    lines = [
        f"Indicative Open (IEP): ₹{iep:,.2f} ({pchg:+.2f}% vs prev ₹{pc:,.2f})",
        f"Matched Qty: {final_q:,} | Total BidQ: {buy_q:,} | Total AskQ: {sell_q:,}",
    ]
    if locked:
        lines.append(f"Order Book: {locked}")
        hits.append((
            f"PREOPEN|{sym}|LOCK_{dir_lbl}",
            sym,
            f"🔒 PRE-OPEN {locked} [F&O CASH] {sym} {pchg:+.2f}%",
            lines,
        ))

    tier = tier_for_pct(pchg, base_thr) or f"{dir_lbl}_{int(base_thr)}"
    hits.append((
        f"PREOPEN|{sym}|{tier}",
        sym,
        f"⏰ PRE-OPEN {pchg:+.2f}% [F&O CASH] {sym}",
        lines,
    ))
    return hits


def fetch_nse_preopen_fo(sess: requests.Session) -> list[dict[str, Any]]:
    try:
        r = sess.get(
            NSE_PREOPEN_FO_URL,
            headers={"Referer": "https://www.nseindia.com/market-data/pre-open-market-cm-and-emerge-market"},
            timeout=10,
        )
        if r.status_code == 401 or r.status_code == 403:
            sess.get(NSE_HOME_URL, timeout=8)
            r = sess.get(NSE_PREOPEN_FO_URL, headers={"Referer": NSE_HOME_URL}, timeout=10)
        if r.status_code == 200:
            return list((r.json() or {}).get("data") or [])
    except Exception as exc:
        log(f"Pre-open fetch error: {exc}")
    return []


def fetch_dhan_quotes(
    sess: requests.Session,
    cid: str,
    tok: str,
    eq_map: dict[str, str],
    fut_map: dict[str, dict[str, str]],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Fetch ALL F&O cash + current-month futures in ONE /v2/marketfeed/quote request."""
    body: dict[str, list[int]] = {}
    eq_id_to_sym: dict[str, str] = {}
    fut_id_to_sym: dict[str, str] = {}
    if eq_map:
        body["NSE_EQ"] = [int(v) for v in eq_map.values()]
        eq_id_to_sym = {str(int(v)): k for k, v in eq_map.items()}
    if fut_map:
        body["NSE_FNO"] = [int(v["sec_id"]) for v in fut_map.values()]
        fut_id_to_sym = {str(int(v["sec_id"])): k for k, v in fut_map.items()}
    if not body:
        return {}, {}

    r = sess.post(
        DHAN_QUOTE_URL,
        headers={
            "access-token": tok,
            "client-id": cid,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        json=body,
        timeout=12,
    )
    if r.status_code != 200:
        raise RuntimeError(f"Dhan quote HTTP {r.status_code}: {r.text[:160]}")
    data = (r.json() or {}).get("data") or {}
    eq_quotes: dict[str, dict[str, Any]] = {}
    fut_quotes: dict[str, dict[str, Any]] = {}
    for sid, q in (data.get("NSE_EQ") or {}).items():
        sym = eq_id_to_sym.get(str(sid))
        if sym and isinstance(q, dict):
            eq_quotes[sym] = q
    for sid, q in (data.get("NSE_FNO") or {}).items():
        sym = fut_id_to_sym.get(str(sid))
        if sym and isinstance(q, dict):
            fut_quotes[sym] = q
    return eq_quotes, fut_quotes


def fetch_nse_mcp_fo_cash(fno_syms: set[str]) -> dict[str, dict[str, Any]]:
    """Free ~1 min fallback using NSE CM Market MCP when no DhanHQ token is configured."""
    from concurrent.futures import ThreadPoolExecutor

    prefixes = sorted({s[0] for s in fno_syms if s})
    hdrs = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}

    def _fetch_prefix(pfx: str) -> list[tuple[str, str, dict[str, Any]]]:
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "cm_get_equity_stocks", "arguments": {"limit": 500, "symbolFilter": pfx}},
        }
        for attempt in range(2):
            try:
                r = requests.post(NSE_MCP_URL, json=payload, headers=hdrs, timeout=10)
                if r.status_code != 200:
                    continue
                txt = r.text
                if "data:" in txt:
                    data_lines = [ln[5:].strip() for ln in txt.splitlines() if ln.startswith("data:")]
                    body = json.loads(data_lines[-1])
                else:
                    body = r.json()
                content = ((body.get("result") or {}).get("content")) or []
                if not content:
                    continue
                parsed = json.loads(content[0].get("text") or "{}")
                rows = parsed.get("data") or parsed.get("stocks") or (parsed if isinstance(parsed, list) else [])
                found: list[tuple[str, str, dict[str, Any]]] = []
                for row in rows:
                    sym = str(row.get("symbol") or "").strip().upper()
                    ser = str(row.get("series") or "EQ").strip().upper()
                    if sym not in fno_syms or ser not in {"EQ", "BE"}:
                        continue
                    ltp = float(row.get("lastTradedPrice") or 0.0)
                    pc = float(row.get("preClosePrice") or 0.0)
                    op = float(row.get("openPrice") or ltp)
                    hi = float(row.get("highPrice") or ltp)
                    lo = float(row.get("lowPrice") or ltp)
                    vol = int(row.get("volume") or 0)
                    val_cr = float(row.get("value") or 0.0)
                    avg_px = (val_cr * 1e7 / vol) if (vol > 0 and val_cr > 0) else ltp
                    found.append((sym, ser, {
                        "last_price": ltp,
                        "ohlc": {"open": op, "high": hi, "low": lo, "close": pc},
                        "volume": vol,
                        "average_price": avg_px,
                        "buy_quantity": 0,
                        "sell_quantity": 0,
                        "upper_circuit_limit": 0.0,
                        "lower_circuit_limit": 0.0,
                    }))
                return found
            except Exception:
                if attempt == 0:
                    time.sleep(0.3)
        return []

    out: dict[str, dict[str, Any]] = {}
    seen_ser: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for batch in pool.map(_fetch_prefix, prefixes):
            for sym, ser, q in batch:
                if sym not in out or (ser == "EQ" and seen_ser.get(sym) != "EQ"):
                    out[sym] = q
                    seen_ser[sym] = ser
    return out


def load_dhan_creds() -> tuple[str, str]:
    """Load DhanHQ Client ID & token, preferring saved renewed token over env vars."""
    env_cid = os.environ.get("DHAN_CLIENT_ID", "").strip()
    env_tok = os.environ.get("DHAN_ACCESS_TOKEN", "").strip().replace("Bearer ", "")
    if DHAN_TOKEN_PATH.exists():
        try:
            saved = json.loads(DHAN_TOKEN_PATH.read_text(encoding="utf-8"))
            s_cid = str(saved.get("client_id") or "").strip()
            s_tok = str(saved.get("access_token") or "").strip().replace("Bearer ", "")
            if s_cid and s_tok:
                return s_cid, s_tok
        except Exception:
            pass
    return env_cid, env_tok


def save_dhan_creds(cid: str, tok: str, expiry: str = "") -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    DHAN_TOKEN_PATH.write_text(
        json.dumps(
            {
                "client_id": cid,
                "access_token": tok,
                "expiry": expiry,
                "updated_at": dt.datetime.now(IST).isoformat(),
            },
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    try:
        os.chmod(DHAN_TOKEN_PATH, 0o600)
    except OSError:
        pass


def renew_dhan_token(cid: str, tok: str) -> tuple[str | None, str]:
    """Extend DhanHQ 24h access token via /v2/RenewToken. Returns (new_tok, info_or_error)."""
    if not cid or not tok:
        return None, "Missing Dhan client ID or token"
    try:
        r = requests.get(
            DHAN_RENEW_URL,
            headers={"Accept": "application/json", "access-token": tok, "dhanClientId": cid},
            timeout=15,
        )
        if r.status_code != 200:
            return None, f"HTTP {r.status_code}: {r.text[:160]}"
        out = r.json() or {}
        new_tok = str(out.get("accessToken") or "").strip().replace("Bearer ", "")
        if not new_tok:
            return None, "No accessToken returned by RenewToken"
        expiry = str(out.get("expiryTime") or "")
        save_dhan_creds(cid, new_tok, expiry)
        return new_tok, expiry
    except Exception as exc:
        return None, str(exc)


def run_once(
    fno_syms: list[str],
    eq_map: dict[str, str],
    fut_map: dict[str, dict[str, str]],
    dedup: AlertDeduper,
    base_thr: float,
    min_turn_cr: float,
) -> None:
    cid, tok = load_dhan_creds()
    now_ist = dt.datetime.now(IST)
    mins = now_ist.hour * 60 + now_ist.minute

    if 547 <= mins < 555:  # 09:07 - 09:14 IST
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        s.get(NSE_HOME_URL, timeout=8)
        items = fetch_nse_preopen_fo(s)
        log(f"Pre-open check: {len(items)} F&O stocks scanned.")
        for it in items:
            for key, sym, title, lines in evaluate_preopen_item(it, base_thr):
                if dedup.should_send(key):
                    send_notifications(title, lines, sym=sym)
                    dedup.mark_sent(key)
        return

    if cid and tok:
        s = requests.Session()
        eq_q, fut_q = fetch_dhan_quotes(s, cid, tok, eq_map, fut_map)
        log(f"DhanHQ check: {len(eq_q)} cash + {len(fut_q)} futures scanned.")
        is_open_win = 555 <= mins < 556
        for sym, q in eq_q.items():
            for key, title, lines in evaluate_quote_alerts("CASH", sym, q, base_thr, min_turn_cr, is_open_win):
                if dedup.should_send(key):
                    send_notifications(title, lines, sym=sym)
                    dedup.mark_sent(key)
        for sym, q in fut_q.items():
            exp = fut_map.get(sym, {}).get("expiry", "")
            for key, title, lines in evaluate_quote_alerts("FUT", sym, q, base_thr, min_turn_cr, is_open_win, extra_label=exp):
                if dedup.should_send(key):
                    send_notifications(title, lines, sym=sym)
                    dedup.mark_sent(key)
    else:
        mcp_q = fetch_nse_mcp_fo_cash(set(fno_syms))
        top = sorted(
            (
                (abs((q["last_price"] / q["ohlc"]["close"] - 1.0) * 100.0), (q["last_price"] / q["ohlc"]["close"] - 1.0) * 100.0, sym, q["last_price"])
                for sym, q in mcp_q.items()
                if q["last_price"] > 0 and q["ohlc"]["close"] > 0
            ),
            reverse=True,
        )[:5]
        log(f"NSE MCP fallback check: {len(mcp_q)} F&O cash stocks | top movers: {[(s, f'{p:+.2f}%', lp) for _, p, s, lp in top]}")
        for sym, q in mcp_q.items():
            for key, title, lines in evaluate_quote_alerts("CASH", sym, q, base_thr, min_turn_cr, False, extra_label="MCP ~1m"):
                if dedup.should_send(key):
                    send_notifications(title, lines, sym=sym)
                    dedup.mark_sent(key)


def main() -> None:
    parser = argparse.ArgumentParser(description="Immediate F&O Circuit & ±9% Alert Watcher")
    parser.add_argument("--once", action="store_true", help="Run a single check right now and exit")
    parser.add_argument("--test-alert", action="store_true", help="Send a test alert and exit")
    parser.add_argument("--renew-now", action="store_true", help="Renew DhanHQ token via /v2/RenewToken, save to data_cache/dhan_token.json, and exit")
    parser.add_argument("--auto-renew", action="store_true", help="Auto-renew DhanHQ token daily at ~08:45 IST (enable via DHAN_AUTO_RENEW=1 too)")
    parser.add_argument("--daemon", action="store_true", help="Stay alive 24/7 (sleep overnight/weekends instead of exiting at 15:30 IST)")
    parser.add_argument("--no-futures", action="store_true", help="Monitor NSE_EQ cash only (skip FUTSTK)")
    parser.add_argument("--threshold", type=float, default=float(os.environ.get("ALERT_THRESHOLD_PCT", "9.0")), help="Early warning %% threshold (default 9.0)")
    parser.add_argument("--min-turn-cr", type=float, default=float(os.environ.get("ALERT_MIN_TURN_CR", "0.0")), help="Min intraday turnover Rs Cr (default 0.0)")
    parser.add_argument("--poll-sec", type=float, default=1.2, help="DhanHQ polling interval in seconds (min 1.1s for 1 req/s limit)")
    args = parser.parse_args()

    auto_renew = args.auto_renew or os.environ.get("DHAN_AUTO_RENEW", "").strip() in {"1", "true", "yes"}

    if args.test_alert:
        send_notifications(
            "TEST F&O CIRCUIT ALERT",
            ["Threshold: ±" + f"{args.threshold:.1f}%", "If you received this on Telegram/ntfy, alerts are live!"],
            sym="RELIANCE",
            urgent=False,
        )
        return

    cid, tok = load_dhan_creds()
    if args.renew_now:
        new_tok, info = renew_dhan_token(cid, tok)
        if new_tok:
            log(f"DhanHQ token renewed & saved to {DHAN_TOKEN_PATH} (expiry: {info or '24h'}).")
        else:
            log(f"DhanHQ token renewal FAILED: {info}")
            raise SystemExit(1)
        return

    fno_list = load_fno_symbols()
    fno_set = set(fno_list)
    if not fno_list:
        raise RuntimeError(f"No F&O symbols found at {FNO_CACHE_PATH}")

    today_ist = dt.datetime.now(IST).date()
    dedup = AlertDeduper(today_ist.isoformat())

    eq_map: dict[str, str] = {}
    fut_map: dict[str, dict[str, str]] = {}
    last_map_date = ""
    last_renew_date = ""
    auth_alert_date = ""
    if cid and tok:
        eq_map, fut_map = refresh_dhan_instruments(fno_set, today_ist)
        last_map_date = today_ist.isoformat()
        if args.no_futures:
            fut_map = {}
        log(f"Mode: DhanHQ v2 (~{max(args.poll_sec, 1.1):.1f}s) | {len(eq_map)} cash + {len(fut_map)} futures | thr=±{args.threshold:.1f}% | daemon={args.daemon} | auto_renew={auto_renew}")
    else:
        log(f"Mode: NO DHAN TOKEN — Pre-open NSE (5s) + Intraday NSE MCP cash fallback (30s) | thr=±{args.threshold:.1f}% | daemon={args.daemon}")

    if not os.environ.get("TELEGRAM_BOT_TOKEN") and not os.environ.get("NTFY_TOPIC"):
        log("Note: Neither TELEGRAM_BOT_TOKEN nor NTFY_TOPIC is set — alerts will print to console only.")

    if args.once:
        run_once(fno_list, eq_map, fut_map, dedup, args.threshold, args.min_turn_cr)
        return

    nse_sess = requests.Session()
    nse_sess.headers.update({"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"})
    nse_warmed = False
    dhan_sess = requests.Session()
    poll_sleep = max(args.poll_sec, 1.1)

    while True:
        now_ist = dt.datetime.now(IST)
        today_str = now_ist.date().isoformat()
        dedup.reset_if_new_day(today_str)
        sec_of_day = now_ist.hour * 3600 + now_ist.minute * 60 + now_ist.second

        # Daily 08:45 IST DhanHQ token auto-renewal (runs every day including weekends so 24h token never lapses!)
        if auto_renew and cid and tok and sec_of_day >= (8 * 3600 + 45 * 60) and last_renew_date != today_str:
            last_renew_date = today_str
            new_tok, info = renew_dhan_token(cid, tok)
            if new_tok:
                tok = new_tok
                log(f"Auto-renewed DhanHQ token for 24h (expiry: {info or 'ok'}).")
            else:
                log(f"Auto-renew FAILED: {info}")
                send_notifications(
                    "⚠️ DHAN TOKEN RENEW FAILED",
                    [f"Error: {info}", "Please update DHAN_ACCESS_TOKEN on your VM before 09:15 IST."],
                    urgent=True,
                )

        if now_ist.weekday() >= 5:
            time.sleep(300)
            continue

        # Refresh instrument mapping once each weekday morning from 08:50 IST onward
        if cid and tok and sec_of_day >= (8 * 3600 + 50 * 60) and last_map_date != today_str:
            eq_map, fut_map = refresh_dhan_instruments(fno_set, now_ist.date())
            if args.no_futures:
                fut_map = {}
            last_map_date = today_str

        # Phase 1: 09:07:30 -> 09:14:55 IST (Pre-Open Cash Auction)
        if (9 * 3600 + 7 * 60 + 30) <= sec_of_day < (9 * 3600 + 14 * 60 + 55):
            if not nse_warmed:
                try:
                    nse_sess.get(NSE_HOME_URL, timeout=8)
                    nse_warmed = True
                except Exception:
                    pass
            items = fetch_nse_preopen_fo(nse_sess)
            for it in items:
                for key, sym, title, lines in evaluate_preopen_item(it, args.threshold):
                    if dedup.should_send(key):
                        send_notifications(title, lines, sym=sym)
                        dedup.mark_sent(key)
            time.sleep(5)
            continue

        # Phase 2 & 3: 09:15:00 -> 15:30:30 IST (Opening Bell + Live Intraday)
        if (9 * 3600 + 15 * 60) <= sec_of_day <= (15 * 3600 + 30 * 60 + 30):
            is_open_win = sec_of_day < (9 * 3600 + 16 * 60)
            if cid and tok:
                if not eq_map:
                    eq_map, fut_map = refresh_dhan_instruments(fno_set, now_ist.date())
                    if args.no_futures:
                        fut_map = {}
                    last_map_date = today_str
                t0 = time.monotonic()
                try:
                    eq_q, fut_q = fetch_dhan_quotes(dhan_sess, cid, tok, eq_map, fut_map)
                    for sym, q in eq_q.items():
                        for key, title, lines in evaluate_quote_alerts("CASH", sym, q, args.threshold, args.min_turn_cr, is_open_win):
                            if dedup.should_send(key):
                                send_notifications(title, lines, sym=sym)
                                dedup.mark_sent(key)
                    for sym, q in fut_q.items():
                        exp = fut_map.get(sym, {}).get("expiry", "")
                        for key, title, lines in evaluate_quote_alerts("FUT", sym, q, args.threshold, args.min_turn_cr, is_open_win, extra_label=exp):
                            if dedup.should_send(key):
                                send_notifications(title, lines, sym=sym)
                                dedup.mark_sent(key)
                except Exception as exc:
                    err_txt = str(exc)
                    log(f"DhanHQ poll error: {err_txt}")
                    if ("401" in err_txt or "403" in err_txt) and auth_alert_date != today_str:
                        auth_alert_date = today_str
                        send_notifications(
                            "⚠️ DHAN TOKEN EXPIRED / REJECTED",
                            [err_txt[:180], "Renew token on VM (python3 scripts/fno_circuit_alert.py --renew-now or update env)."],
                            urgent=True,
                        )
                    time.sleep(3)
                elapsed = time.monotonic() - t0
                time.sleep(max(0.2, poll_sleep - elapsed))
            else:
                mcp_q = fetch_nse_mcp_fo_cash(fno_set)
                for sym, q in mcp_q.items():
                    for key, title, lines in evaluate_quote_alerts("CASH", sym, q, args.threshold, args.min_turn_cr, is_open_win, extra_label="MCP ~1m"):
                        if dedup.should_send(key):
                            send_notifications(title, lines, sym=sym)
                            dedup.mark_sent(key)
                time.sleep(30)
            continue

        # Outside market window
        nse_warmed = False
        if sec_of_day < (9 * 3600 + 7 * 60 + 30):
            if args.daemon and sec_of_day < (8 * 3600 + 44 * 60):
                time.sleep(60)
            else:
                wait = min(60, max(5, (9 * 3600 + 7 * 60 + 30) - sec_of_day))
                time.sleep(wait)
        elif args.daemon:
            # Market closed for today; sleep quietly until midnight/next morning
            time.sleep(300)
        else:
            log("Market closed for today — exiting cleanly.")
            return


if __name__ == "__main__":
    main()
