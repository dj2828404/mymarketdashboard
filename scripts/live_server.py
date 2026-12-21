"""Local DhanHQ v2 Live Quote Proxy & CORS Bridge for Live Pulse (default 127.0.0.1:8765)."""
from __future__ import annotations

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
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

_LOCK = threading.Lock()
_CACHE = {"ts": 0.0, "payload": None}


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


def fetch_dhan_quotes(force: bool = False) -> dict:
    with _LOCK:
        age = time.time() - float(_CACHE["ts"] or 0.0)
        if _CACHE["payload"] is not None and ((not force and age < 8.0) or age < 3.0):
            return _CACHE["payload"]

        cid, tok = load_auth()
        if not cid or not tok:
            raise ValueError("Missing Dhan Client ID or Access Token. Add them in Live Pulse -> Dhan Connection.")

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
            "ts": int(time.time()),
            "ist": ist_str,
            "market_open": mkt_open,
            "elapsed_frac": frac,
            "base_date": univ.get("base_date"),
            "indices": indices_out,
            "quotes": quotes_out,
        }
        _CACHE["ts"] = time.time()
        _CACHE["payload"] = payload
        return payload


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
            force = qs.get("force", ["0"])[0] == "1"
            try:
                self._json(200, fetch_dhan_quotes(force=force))
            except ValueError as ex:
                self._json(200, {"ok": False, "needs_auth": True, "error": str(ex)})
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
                _CACHE["ts"] = 0.0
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
                    _CACHE["ts"] = 0.0
                self._json(200, {"ok": True, "expiry": res.get("expiryTime", ""), "message": "Dhan token renewed for 24h."})
            except requests.RequestException as ex:
                self._json(502, {"ok": False, "error": f"DhanHQ renew error: {ex}"})
            return

        self._json(404, {"ok": False, "error": "Not found"})


def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    server = ThreadingHTTPServer(("127.0.0.1", port), LiveHandler)
    print(f"Live Pulse DhanHQ server listening on http://127.0.0.1:{port}", flush=True)
    print("Keep this running during market hours (9:15 AM - 3:30 PM IST) and open Live Pulse in your dashboard.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.", flush=True)


if __name__ == "__main__":
    main()
