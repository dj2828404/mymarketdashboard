"""Local Live Quote Proxy & CORS Bridge for Live Pulse (DhanHQ v2 + NSE MCP, default 127.0.0.1:8765)."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import datetime as dt
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
import time
import urllib.parse

import requests

ROOT = Path(__file__).resolve().parent.parent
UNIVERSE_PATH = ROOT / "docs" / "data" / "live" / "universe.json"
AUTH_PATH = ROOT / "data_cache" / ".dhan_auth.json"
DHAN_QUOTE_URL = "https://api.dhan.co/v2/marketfeed/quote"
DHAN_RENEW_URL = "https://api.dhan.co/v2/RenewToken"
NSE_MCP_URL = "https://mcp.nseindia.in/cmmkt/mcp"
MCP_CACHE_SEC = 55.0
DHAN_CACHE_SEC = 8.0
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

NSE_MCP_INDEX_MAP = {
    "NIFTY 50": "NIFTY",
    "INDIA VIX": "INDIA VIX",
    "NIFTY BANK": "BANKNIFTY",
    "NIFTY FIN SERVICE": "FINNIFTY",
    "NIFTY MID SELECT": "MIDCPNIFTY",
}
SERIES_PRIORITY = {"EQ": 4, "BE": 3, "BZ": 2, "SM": 1, "ST": 1}

_LOCK = threading.Lock()
_CACHE: dict[str, dict] = {
    "dhan": {"ts": 0.0, "payload": None},
    "mcp": {"ts": 0.0, "payload": None},
}


class DhanAuthError(ValueError):
    """Raised when Dhan credentials are missing or rejected."""


def normalize_source(raw: str) -> str:
    s = (raw or "").strip().lower()
    if s in ("mcp", "nse_mcp", "nse"):
        return "mcp"
    if s in ("dhan", "dhanhq"):
        return "dhan"
    return "auto"


def load_auth() -> tuple[str, str]:
    cid = os.environ.get("DHAN_CLIENT_ID", "").strip()
    tok = os.environ.get("DHAN_ACCESS_TOKEN", "").strip()
    if cid and tok:
        return cid, tok
    if AUTH_PATH.exists():
        try:
            d = json.loads(AUTH_PATH.read_text(encoding="utf-8"))
            return str(d.get("client_id") or "").strip(), str(d.get("access_token") or "").strip()
        except (OSError, ValueError):
            pass
    return "", ""


def save_auth(cid: str, tok: str, expiry: str = "") -> None:
    AUTH_PATH.parent.mkdir(parents=True, exist_ok=True)
    AUTH_PATH.write_text(
        json.dumps({"client_id": cid.strip(), "access_token": tok.strip(), "expiry": expiry}, indent=1),
        encoding="utf-8",
    )


def load_universe() -> dict:
    return json.loads(UNIVERSE_PATH.read_text(encoding="utf-8"))


def ist_clock_info() -> tuple[str, bool, float]:
    now = dt.datetime.now(IST)
    t = now.time()
    is_wd = now.weekday() < 5
    market_open = is_wd and (dt.time(9, 15) <= t <= dt.time(15, 30))
    open_dt = now.replace(hour=9, minute=15, second=0, microsecond=0)
    elapsed_min = (now - open_dt).total_seconds() / 60.0
    if not is_wd or t < dt.time(9, 15):
        frac = 1.0
    elif t >= dt.time(15, 30):
        frac = 1.0
    else:
        frac = max(0.03, min(1.0, elapsed_min / 375.0))
    return now.strftime("%Y-%m-%d %H:%M:%S IST"), market_open, round(frac, 4)


def pack_quote(q: dict) -> list:
    ohlc = q.get("ohlc") or {}
    return [
        round(float(q.get("last_price") or 0.0), 2),
        round(float(ohlc.get("open") or 0.0), 2),
        round(float(ohlc.get("high") or 0.0), 2),
        round(float(ohlc.get("low") or 0.0), 2),
        round(float(ohlc.get("close") or 0.0), 2),
        int(q.get("volume") or 0),
        round(float(q.get("average_price") or 0.0), 2),
        int(q.get("buy_quantity") or 0),
        int(q.get("sell_quantity") or 0),
    ]


def pack_mcp_stock(q: dict) -> list:
    ltp = float(q.get("lastTradedPrice") or 0.0)
    open_p = float(q.get("openPrice") or 0.0)
    high_p = float(q.get("highPrice") or 0.0)
    low_p = float(q.get("lowPrice") or 0.0)
    pc = float(q.get("preClosePrice") or 0.0)
    vol = int(q.get("volume") or 0)
    val_cr = float(q.get("value") or 0.0)
    # NSE MCP reports turnover value in Rs Crores; derive VWAP = (value * 1e7) / volume.
    vwap = ((val_cr * 1e7) / vol) if (vol > 0 and val_cr > 0) else ltp
    return [
        round(ltp, 2),
        round(open_p, 2),
        round(high_p, 2),
        round(low_p, 2),
        round(pc, 2),
        vol,
        round(vwap, 2),
        0,
        0,
    ]


def pack_mcp_index(idx: dict) -> list:
    last = float(idx.get("last") or 0.0)
    return [
        round(last, 2),
        round(float(idx.get("open") or 0.0), 2),
        round(float(idx.get("high") or 0.0), 2),
        round(float(idx.get("low") or 0.0), 2),
        round(float(idx.get("previousClose") or 0.0), 2),
        0,
        round(last, 2),
        0,
        0,
    ]


def _parse_mcp_envelope(raw: str) -> dict:
    trimmed = (raw or "").strip()
    if not trimmed:
        raise RuntimeError("Empty NSE MCP response")
    if trimmed.startswith("{"):
        return json.loads(trimmed)
    for line in reversed(trimmed.splitlines()):
        if line.startswith("data:"):
            payload = line[5:].strip()
            if payload.startswith("{"):
                return json.loads(payload)
    raise RuntimeError(f"Unexpected NSE MCP response: {trimmed[:140]}")


def nse_mcp_call(tool_name: str, args: dict, timeout: int = 20) -> dict:
    r = requests.post(
        NSE_MCP_URL,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": "MyMarketDashboard-Local/1.0",
        },
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": args},
        },
        timeout=timeout,
    )
    if r.status_code != 200:
        raise RuntimeError(f"NSE MCP HTTP {r.status_code}: {r.text[:160]}")
    env = _parse_mcp_envelope(r.text)
    if env.get("error"):
        raise RuntimeError(f"NSE MCP RPC error: {env['error']}")
    result = env.get("result") or {}
    content = result.get("content") or []
    text = (content[0].get("text") if content else "") or ""
    if result.get("isError"):
        raise RuntimeError(f"NSE MCP tool error ({tool_name}): {text[:160]}")
    return json.loads(text)


def fetch_nse_mcp_quotes(force: bool = False) -> dict:
    with _LOCK:
        entry = _CACHE["mcp"]
        age = time.time() - float(entry["ts"] or 0.0)
        if entry["payload"] is not None and ((not force and age < MCP_CACHE_SEC) or age < 5.0):
            return dict(entry["payload"])

        univ = load_universe()
        sym_to_id: dict[str, int] = {}
        prefixes_set: set[str] = set()
        for st in univ.get("stocks", []):
            sym = str(st.get("s") or "").strip().upper()
            sid = int(st.get("id") or 0)
            if not sym or not sid:
                continue
            sym_to_id[sym] = sid
            ch = sym[0]
            if ch.isascii() and ch.isalnum():
                prefixes_set.add(ch)
        prefixes = sorted(prefixes_set)

        def _fetch_bucket(prefix: str) -> tuple[str, dict | None, str]:
            last_err = ""
            for attempt in range(2):
                try:
                    return prefix, nse_mcp_call("cm_get_equity_stocks", {"limit": 500, "symbolFilter": prefix}), ""
                except Exception as ex:
                    last_err = str(ex)
                    if attempt == 0:
                        time.sleep(0.25)
            return prefix, None, last_err

        with ThreadPoolExecutor(max_workers=6) as ex:
            idx_future = ex.submit(nse_mcp_call, "cm_get_live_indices", {"group": ""})
            bucket_results = list(ex.map(_fetch_bucket, prefixes))
            try:
                idx_data = idx_future.result()
            except Exception:
                idx_data = None

        quotes_out: dict[str, list] = {}
        chosen_prio: dict[int, int] = {}
        ok_buckets = 0
        first_err = ""
        mcp_updated_at = ""

        for _prefix, res, err_msg in bucket_results:
            if res is None:
                if not first_err and err_msg:
                    first_err = err_msg
                continue
            ok_buckets += 1
            if not mcp_updated_at and res.get("updatedAt"):
                mcp_updated_at = str(res["updatedAt"])
            for q in res.get("stocks") or []:
                sym = str(q.get("symbol") or "").strip().upper()
                sid = sym_to_id.get(sym)
                if not sid:
                    continue
                prio = SERIES_PRIORITY.get(str(q.get("series") or "").upper(), 0)
                if sid in chosen_prio and prio <= chosen_prio[sid]:
                    continue
                chosen_prio[sid] = prio
                quotes_out[str(sid)] = pack_mcp_stock(q)

        if ok_buckets == 0 or not quotes_out or (prefixes and ok_buckets < max(1, len(prefixes) // 2)):
            raise RuntimeError(first_err or f"NSE MCP returned insufficient data ({ok_buckets}/{len(prefixes)} buckets)")

        indices_out: dict[str, list] = {}
        if isinstance(idx_data, dict):
            if not mcp_updated_at and idx_data.get("updatedAt"):
                mcp_updated_at = str(idx_data["updatedAt"])
            for arr in (idx_data.get("indices") or {}).values():
                if not isinstance(arr, list):
                    continue
                for item in arr:
                    mapped = NSE_MCP_INDEX_MAP.get(str(item.get("indexName") or "").strip().upper())
                    if mapped and mapped not in indices_out:
                        indices_out[mapped] = pack_mcp_index(item)

        ist_str, mkt_open, frac = ist_clock_info()
        payload = {
            "ok": True,
            "source": "nse_mcp",
            "source_label": "NSE MCP · 1m",
            "refresh_sec": 60,
            "has_depth": False,
            "ts": int(time.time()),
            "source_updated_at": mcp_updated_at,
            "ist": ist_str,
            "market_open": mkt_open,
            "elapsed_frac": frac,
            "base_date": univ.get("base_date"),
            "buckets_ok": ok_buckets,
            "buckets_total": len(prefixes),
            "indices": indices_out,
            "quotes": quotes_out,
        }
        entry["ts"] = time.time()
        entry["payload"] = payload
        return dict(payload)


def fetch_dhan_quotes(force: bool = False) -> dict:
    with _LOCK:
        entry = _CACHE["dhan"]
        age = time.time() - float(entry["ts"] or 0.0)
        if entry["payload"] is not None and ((not force and age < DHAN_CACHE_SEC) or age < 3.0):
            return dict(entry["payload"])

        cid, tok = load_auth()
        if not cid or not tok:
            raise DhanAuthError("Missing Dhan Client ID or Access Token. Add them in Live Pulse -> Dhan Connection.")

        univ = load_universe()
        sids = [int(x["id"]) for x in univ.get("stocks", []) if x.get("id")]
        idx_map = univ.get("indices") or {"NIFTY": 13, "INDIA VIX": 21, "BANKNIFTY": 25}
        idx_ids = [int(v) for v in idx_map.values()]

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "client-id": cid,
            "access-token": tok,
        }
        sess = requests.Session()
        quotes_out: dict[str, list] = {}
        indices_out: dict[str, list] = {}

        first_cap = max(1, 1000 - len(idx_ids))
        chunks = [sids[:first_cap]] + [sids[i : i + 1000] for i in range(first_cap, len(sids), 1000)]
        for ci, chunk in enumerate(chunks):
            if ci > 0:
                time.sleep(1.15)  # DhanHQ rate limit: 1 market-quote request/sec
            body: dict[str, list[int]] = {"NSE_EQ": chunk}
            if ci == 0 and idx_ids:
                body["IDX_I"] = idx_ids
            r = sess.post(DHAN_QUOTE_URL, headers=headers, json=body, timeout=20)
            if r.status_code == 429:
                time.sleep(1.2)
                r = sess.post(DHAN_QUOTE_URL, headers=headers, json=body, timeout=20)
            if r.status_code in (401, 403):
                raise DhanAuthError(f"DhanHQ HTTP {r.status_code}: {r.text[:200]}")
            if r.status_code != 200:
                raise RuntimeError(f"DhanHQ HTTP {r.status_code}: {r.text[:260]}")
            res_json = r.json()
            data = res_json.get("data") or {}
            eq_data = data.get("NSE_EQ") or {}
            for sid_str, q in eq_data.items():
                quotes_out[str(sid_str)] = pack_quote(q)
            if ci == 0:
                idx_data = data.get("IDX_I") or {}
                for name, sid in idx_map.items():
                    q = idx_data.get(str(sid))
                    if q:
                        indices_out[name] = pack_quote(q)

        ist_str, mkt_open, frac = ist_clock_info()
        payload = {
            "ok": True,
            "source": "dhan",
            "source_label": "DhanHQ v2",
            "refresh_sec": 10,
            "has_depth": True,
            "ts": int(time.time()),
            "ist": ist_str,
            "market_open": mkt_open,
            "elapsed_frac": frac,
            "base_date": univ.get("base_date"),
            "indices": indices_out,
            "quotes": quotes_out,
        }
        entry["ts"] = time.time()
        entry["payload"] = payload
        return dict(payload)


def fetch_live_quotes(source: str = "auto", force: bool = False) -> dict:
    src = normalize_source(source)
    if src == "mcp":
        return fetch_nse_mcp_quotes(force=force)
    if src == "dhan":
        return fetch_dhan_quotes(force=force)

    cid, tok = load_auth()
    if not cid or not tok:
        data = fetch_nse_mcp_quotes(force=force)
        data["fallback"] = True
        data["fallback_reason"] = "No Dhan token active — using free NSE MCP (1 min)"
        return data

    try:
        return fetch_dhan_quotes(force=force)
    except Exception as dhan_ex:
        reason = (
            "Dhan token expired/invalid — fell back to NSE MCP (1 min)"
            if isinstance(dhan_ex, DhanAuthError)
            else "DhanHQ unavailable — fell back to NSE MCP (1 min)"
        )
        try:
            data = fetch_nse_mcp_quotes(force=force)
            data["fallback"] = True
            data["fallback_reason"] = reason
            data["dhan_error"] = str(dhan_ex)[:180]
            return data
        except Exception as mcp_ex:
            raise RuntimeError(f"DhanHQ failed ({dhan_ex}) and NSE MCP fallback failed ({mcp_ex})") from mcp_ex


class LiveHandler(BaseHTTPRequestHandler):
    def _send_cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Dashboard-Pin")
        self.send_header("Access-Control-Allow-Private-Network", "true")

    def _json(self, code: int, obj: dict) -> None:
        body = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self._send_cors()
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args: object) -> None:
        pass

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self._send_cors()
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/", "/health"):
            cid, tok = load_auth()
            univ = load_universe() if UNIVERSE_PATH.exists() else {}
            ist_str, mkt_open, frac = ist_clock_info()
            masked = (cid[:2] + "***" + cid[-2:]) if len(cid) >= 5 else ("***" if cid else "")
            self._json(200, {
                "ok": True,
                "has_auth": bool(cid and tok),
                "mcp_available": True,
                "sources": ["auto", "mcp", "dhan"],
                "client_id": masked,
                "base_date": univ.get("base_date"),
                "stocks": univ.get("count", 0),
                "ist": ist_str,
                "market_open": mkt_open,
                "elapsed_frac": frac,
            })
            return
        if parsed.path == "/quotes":
            qs = urllib.parse.parse_qs(parsed.query)
            source = qs.get("source", ["auto"])[0]
            force = qs.get("force", ["0"])[0] == "1"
            try:
                self._json(200, fetch_live_quotes(source=source, force=force))
            except DhanAuthError as ex:
                self._json(200, {"ok": False, "source": "dhan", "needs_auth": True, "error": str(ex)})
            except Exception as ex:
                self._json(502, {"ok": False, "error": str(ex)})
            return
        self._json(404, {"ok": False, "error": "Not found"})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(min(length, 65536)) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except ValueError:
            self._json(400, {"ok": False, "error": "Invalid JSON body"})
            return

        if self.path == "/auth":
            cid = str(body.get("client_id") or "").strip()
            tok = str(body.get("access_token") or "").strip()
            if tok.lower().startswith("bearer "):
                tok = tok[7:].strip()
            if not cid:
                saved_cid, _ = load_auth()
                cid = saved_cid
            if not cid or not tok:
                self._json(400, {"ok": False, "error": "access_token required (and Client ID at least once)"})
                return
            # Quick test against NIFTY IDX_I=13 to verify key before saving
            try:
                r = requests.post(
                    DHAN_QUOTE_URL,
                    headers={"Content-Type": "application/json", "Accept": "application/json", "client-id": cid, "access-token": tok},
                    json={"IDX_I": [13]},
                    timeout=15,
                )
                if r.status_code != 200:
                    self._json(401, {"ok": False, "error": f"DhanHQ rejected token (HTTP {r.status_code}): {r.text[:200]}"})
                    return
            except requests.RequestException as ex:
                self._json(502, {"ok": False, "error": f"DhanHQ connection error: {ex}"})
                return
            save_auth(cid, tok)
            with _LOCK:
                _CACHE["dhan"]["ts"] = 0.0
            self._json(200, {"ok": True, "message": "DhanHQ credentials verified and saved locally."})
            return

        if self.path == "/renew":
            cid, tok = load_auth()
            if not cid or not tok:
                self._json(400, {"ok": False, "error": "No saved Dhan credentials to renew"})
                return
            try:
                r = requests.get(
                    DHAN_RENEW_URL,
                    headers={"access-token": tok, "dhanClientId": cid},
                    timeout=15,
                )
                if r.status_code != 200:
                    self._json(400, {"ok": False, "error": f"Renew failed (HTTP {r.status_code}): {r.text[:200]}"})
                    return
                res = r.json()
                new_tok = str(res.get("accessToken") or "").strip()
                if not new_tok:
                    self._json(400, {"ok": False, "error": "No accessToken in RenewToken response"})
                    return
                save_auth(cid, new_tok, str(res.get("expiryTime") or ""))
                with _LOCK:
                    _CACHE["dhan"]["ts"] = 0.0
                self._json(200, {"ok": True, "expiry": res.get("expiryTime", ""), "message": "Dhan token renewed for 24h."})
            except requests.RequestException as ex:
                self._json(502, {"ok": False, "error": f"DhanHQ renew error: {ex}"})
            return

        self._json(404, {"ok": False, "error": "Not found"})


def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    server = ThreadingHTTPServer(("127.0.0.1", port), LiveHandler)
    print(f"Live Pulse server (DhanHQ v2 + NSE MCP fallback) listening on http://127.0.0.1:{port}", flush=True)
    print("Works out-of-the-box via free NSE MCP (1 min refresh), or add Dhan credentials for real-time ticks.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.", flush=True)


if __name__ == "__main__":
    main()
