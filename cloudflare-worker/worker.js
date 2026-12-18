/**
 * Cloudflare Worker live quote proxy for MyMarketDashboard (DhanHQ v2).
 * Secrets (set via `npx wrangler secret put`):
 *   DHAN_CLIENT_ID
 *   DHAN_ACCESS_TOKEN
 * Optional KV namespace binding named `LIVE_KV` caches quotes (10s) and renewed tokens.
 */
const DHAN_QUOTE_URL = 'https://api.dhan.co/v2/marketfeed/quote';
const DHAN_RENEW_URL = 'https://api.dhan.co/v2/RenewToken';

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Cache-Control': 'no-store'
};

function jsonResp(code, obj) {
  return new Response(JSON.stringify(obj), {
    status: code,
    headers: { 'Content-Type': 'application/json; charset=utf-8', ...CORS_HEADERS }
  });
}

function istInfo() {
  const now = new Date();
  const istMs = now.getTime() + 5.5 * 3600 * 1000;
  const ist = new Date(istMs);
  const day = ist.getUTCDay();
  const mins = ist.getUTCHours() * 60 + ist.getUTCMinutes();
  const isWd = day >= 1 && day <= 5;
  const marketOpen = isWd && mins >= 555 && mins <= 930; // 09:15..15:30 IST
  const frac = (!isWd || mins < 555 || mins >= 930) ? 1.0 : Math.max(0.03, Math.min(1.0, (mins - 555) / 375));
  const iso = ist.toISOString().replace('T', ' ').slice(0, 19) + ' IST';
  return { ist: iso, market_open: marketOpen, elapsed_frac: Number(frac.toFixed(4)) };
}

function packQuote(q) {
  const ohlc = q.ohlc || {};
  return [
    Number((q.last_price || 0).toFixed(2)),
    Number((ohlc.open || 0).toFixed(2)),
    Number((ohlc.high || 0).toFixed(2)),
    Number((ohlc.low || 0).toFixed(2)),
    Number((ohlc.close || 0).toFixed(2)),
    Math.round(q.volume || 0),
    Number((q.average_price || 0).toFixed(2)),
    Math.round(q.buy_quantity || 0),
    Math.round(q.sell_quantity || 0)
  ];
}

async function getAuth(env) {
  if (env.LIVE_KV) {
    const kvCid = await env.LIVE_KV.get('dhan_client_id');
    const kvTok = await env.LIVE_KV.get('dhan_access_token');
    if (kvCid && kvTok) return { cid: kvCid, tok: kvTok };
  }
  return { cid: (env.DHAN_CLIENT_ID || '').trim(), tok: (env.DHAN_ACCESS_TOKEN || '').trim() };
}

async function fetchUniverse(env) {
  const url = env.UNIVERSE_URL || 'https://dj2828404.github.io/mymarketdashboard/data/live/universe.json';
  const r = await fetch(url, { cf: { cacheTtl: 300, cacheEverything: true } });
  if (!r.ok) throw new Error(`Universe fetch HTTP ${r.status}`);
  return r.json();
}

async function fetchLiveQuotes(env) {
  if (env.LIVE_KV) {
    const cached = await env.LIVE_KV.get('latest_quotes', 'json');
    if (cached && (Math.floor(Date.now() / 1000) - cached.ts) < 10) {
      return cached;
    }
  }
  const { cid, tok } = await getAuth(env);
  if (!cid || !tok) throw new Error('Missing DHAN_CLIENT_ID or DHAN_ACCESS_TOKEN secret');

  const univ = await fetchUniverse(env);
  const sids = (univ.stocks || []).map(x => Number(x.id)).filter(Boolean);
  const idxMap = univ.indices || { NIFTY: 13, 'INDIA VIX': 21, BANKNIFTY: 25 };
  const idxIds = Object.values(idxMap).map(Number);

  const quotes = {};
  const indices = {};
  const headers = {
    'Content-Type': 'application/json',
    'Accept': 'application/json',
    'client-id': cid,
    'access-token': tok
  };

  for (let i = 0; i < sids.length; i += 1000) {
    if (i > 0) await new Promise(res => setTimeout(res, 1050));
    const chunk = sids.slice(i, i + 1000);
    const body = { NSE_EQ: chunk };
    if (i === 0 && idxIds.length) body.IDX_I = idxIds;
    const r = await fetch(DHAN_QUOTE_URL, { method: 'POST', headers, body: JSON.stringify(body) });
    if (!r.ok) {
      const msg = await r.text();
      throw new Error(`DhanHQ HTTP ${r.status}: ${msg.slice(0, 200)}`);
    }
    const json = await r.json();
    const data = json.data || {};
    for (const [sidStr, q] of Object.entries(data.NSE_EQ || {})) {
      quotes[sidStr] = packQuote(q);
    }
    if (i === 0) {
      const idxData = data.IDX_I || {};
      for (const [nm, sid] of Object.entries(idxMap)) {
        if (idxData[String(sid)]) indices[nm] = packQuote(idxData[String(sid)]);
      }
    }
  }

  const clock = istInfo();
  const payload = {
    ok: true,
    ts: Math.floor(Date.now() / 1000),
    ...clock,
    base_date: univ.base_date,
    indices,
    quotes
  };
  if (env.LIVE_KV) {
    await env.LIVE_KV.put('latest_quotes', JSON.stringify(payload), { expirationTtl: 600 });
  }
  return payload;
}

export default {
  async fetch(request, env) {
    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }
    const url = new URL(request.url);
    try {
      if (url.pathname === '/' || url.pathname === '/health') {
        const { cid, tok } = await getAuth(env);
        return jsonResp(200, { ok: true, has_auth: Boolean(cid && tok), ...istInfo() });
      }
      if (url.pathname === '/quotes') {
        const data = await fetchLiveQuotes(env);
        return jsonResp(200, data);
      }
      if (request.method === 'POST' && url.pathname === '/renew') {
        const { cid, tok } = await getAuth(env);
        const r = await fetch(DHAN_RENEW_URL, { headers: { 'access-token': tok, dhanClientId: cid } });
        if (!r.ok) return jsonResp(400, { ok: false, error: `Renew HTTP ${r.status}` });
        const out = await r.json();
        if (env.LIVE_KV && out.accessToken) {
          await env.LIVE_KV.put('dhan_client_id', cid);
          await env.LIVE_KV.put('dhan_access_token', out.accessToken);
        }
        return jsonResp(200, { ok: true, expiry: out.expiryTime || '' });
      }
      return jsonResp(404, { ok: false, error: 'Not found' });
    } catch (err) {
      return jsonResp(502, { ok: false, error: String(err && err.message ? err.message : err) });
    }
  }
};
