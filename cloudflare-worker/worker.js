/**
 * Cloudflare Worker live quote proxy for MyMarketDashboard (DhanHQ v2).
 *
 * Encrypted Secrets (Cloudflare Workers -> Settings -> Variables and Secrets):
 *   DASHBOARD_PIN     (strongly recommended) Passcode sent via X-Dashboard-Pin header
 *   DHAN_CLIENT_ID    Optional initial/locked Dhan Client ID
 *   DHAN_ACCESS_TOKEN Optional initial Dhan JWT token
 *
 * KV Binding (Settings -> Bindings):
 *   LIVE_KV           Stores updated 24h Dhan tokens & 10s cached quotes
 *
 * Cron Trigger (Settings -> Trigger Events):
 *   0 3 * * *         Daily 08:30 IST automatic token renewal via /v2/RenewToken
 */
const DHAN_QUOTE_URL = 'https://api.dhan.co/v2/marketfeed/quote';
const DHAN_RENEW_URL = 'https://api.dhan.co/v2/RenewToken';

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, X-Dashboard-Pin',
  'Cache-Control': 'no-store'
};

function jsonResp(code, obj) {
  return new Response(JSON.stringify(obj), {
    status: code,
    headers: { 'Content-Type': 'application/json; charset=utf-8', ...CORS_HEADERS }
  });
}

function cleanToken(raw) {
  return String(raw || '').trim().replace(/^Bearer\s+/i, '');
}

async function timingSafeMatch(provided, expected) {
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest('SHA-256', enc.encode(String(provided || ''))),
    crypto.subtle.digest('SHA-256', enc.encode(String(expected || '')))
  ]);
  return crypto.subtle.timingSafeEqual(a, b);
}

async function verifyPin(request, env) {
  const expected = String(env.DASHBOARD_PIN || '').trim();
  if (!expected) return true;
  const provided = String(request.headers.get('X-Dashboard-Pin') || '').trim();
  if (!provided) return false;
  return timingSafeMatch(provided, expected);
}

function istInfo() {
  const now = new Date();
  const ist = new Date(now.getTime() + 5.5 * 3600 * 1000);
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
    const [kvCid, kvTok] = await Promise.all([
      env.LIVE_KV.get('dhan_client_id'),
      env.LIVE_KV.get('dhan_access_token')
    ]);
    if (kvCid && kvTok) return { cid: kvCid.trim(), tok: cleanToken(kvTok) };
  }
  return {
    cid: String(env.DHAN_CLIENT_ID || '').trim(),
    tok: cleanToken(env.DHAN_ACCESS_TOKEN)
  };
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
  if (!cid || !tok) {
    return { ok: false, needs_auth: true, error: 'Dhan token not configured yet. Open Dhan Token Setup to connect.' };
  }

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

  const firstCap = Math.max(1, 1000 - idxIds.length);
  for (let i = 0; i < sids.length; ) {
    const isFirst = i === 0;
    const cap = isFirst ? firstCap : 1000;
    if (!isFirst) await new Promise(res => setTimeout(res, 1150));
    const chunk = sids.slice(i, i + cap);
    const body = { NSE_EQ: chunk };
    if (isFirst && idxIds.length) body.IDX_I = idxIds;
    let r = await fetch(DHAN_QUOTE_URL, { method: 'POST', headers, body: JSON.stringify(body) });
    if (r.status === 429) {
      await new Promise(res => setTimeout(res, 1200));
      r = await fetch(DHAN_QUOTE_URL, { method: 'POST', headers, body: JSON.stringify(body) });
    }
    if (!r.ok) {
      const msg = await r.text();
      throw new Error(`DhanHQ HTTP ${r.status}: ${msg.slice(0, 200)}`);
    }
    const json = await r.json();
    const data = json.data || {};
    for (const [sidStr, q] of Object.entries(data.NSE_EQ || {})) {
      quotes[sidStr] = packQuote(q);
    }
    if (isFirst) {
      const idxData = data.IDX_I || {};
      for (const [nm, sid] of Object.entries(idxMap)) {
        if (idxData[String(sid)]) indices[nm] = packQuote(idxData[String(sid)]);
      }
    }
    i += cap;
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

async function handleSaveAuth(request, env) {
  if (!env.LIVE_KV) {
    return jsonResp(400, { ok: false, error: 'Bind a Cloudflare KV namespace named LIVE_KV first (Worker Settings -> Bindings).' });
  }
  let body;
  try {
    body = await request.json();
  } catch {
    return jsonResp(400, { ok: false, error: 'Invalid JSON body' });
  }
  let cid = String((body && body.client_id) || '').trim();
  const tok = cleanToken(body && body.access_token);
  if (!cid) {
    const saved = await getAuth(env);
    cid = String(saved.cid || env.DHAN_CLIENT_ID || '').trim();
  }
  if (!cid || !tok) {
    return jsonResp(400, { ok: false, error: !tok ? 'access_token is required' : 'Client ID not saved yet — enter Dhan Client ID once (or set DHAN_CLIENT_ID secret).' });
  }
  const lockedCid = String(env.DHAN_CLIENT_ID || '').trim();
  if (lockedCid && !(await timingSafeMatch(cid, lockedCid))) {
    return jsonResp(403, { ok: false, error: 'Client ID does not match Worker DHAN_CLIENT_ID secret' });
  }

  const r = await fetch(DHAN_QUOTE_URL, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Accept': 'application/json',
      'client-id': cid,
      'access-token': tok
    },
    body: JSON.stringify({ IDX_I: [13] })
  });
  if (!r.ok) {
    const msg = await r.text();
    return jsonResp(401, { ok: false, error: `DhanHQ rejected token (HTTP ${r.status}): ${msg.slice(0, 180)}` });
  }

  await Promise.all([
    env.LIVE_KV.put('dhan_client_id', cid),
    env.LIVE_KV.put('dhan_access_token', tok),
    env.LIVE_KV.delete('latest_quotes')
  ]);
  console.log(JSON.stringify({ event: 'auth_saved', ok: true }));
  return jsonResp(200, { ok: true, client_id: cid, message: 'Verified and saved to Cloudflare KV.' });
}

async function renewDhanToken(env) {
  const { cid, tok } = await getAuth(env);
  if (!cid || !tok) {
    return { ok: false, status: 400, error: 'No Dhan credentials configured to renew' };
  }
  const r = await fetch(DHAN_RENEW_URL, {
    headers: { 'Accept': 'application/json', 'access-token': tok, dhanClientId: cid }
  });
  if (!r.ok) {
    const msg = await r.text();
    return { ok: false, status: 400, error: `Renew HTTP ${r.status}: ${msg.slice(0, 160)}` };
  }
  const out = await r.json();
  const newTok = cleanToken(out && out.accessToken);
  if (!newTok) {
    return { ok: false, status: 400, error: 'No accessToken returned by DhanHQ RenewToken' };
  }
  if (env.LIVE_KV) {
    await Promise.all([
      env.LIVE_KV.put('dhan_client_id', cid),
      env.LIVE_KV.put('dhan_access_token', newTok)
    ]);
  }
  return { ok: true, status: 200, expiry: out.expiryTime || '' };
}

export default {
  async fetch(request, env) {
    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }
    const url = new URL(request.url);
    try {
      if (!(await verifyPin(request, env))) {
        return jsonResp(401, { ok: false, needs_pin: true, error: 'Invalid or missing Dashboard PIN' });
      }
      if (url.pathname === '/' || url.pathname === '/health') {
        const { cid, tok } = await getAuth(env);
        return jsonResp(200, {
          ok: true,
          has_auth: Boolean(cid && tok),
          pin_protected: Boolean(String(env.DASHBOARD_PIN || '').trim()),
          kv_bound: Boolean(env.LIVE_KV),
          ...istInfo()
        });
      }
      if (url.pathname === '/quotes') {
        const data = await fetchLiveQuotes(env);
        return jsonResp(200, data);
      }
      if (request.method === 'POST' && url.pathname === '/auth') {
        return await handleSaveAuth(request, env);
      }
      if (request.method === 'POST' && url.pathname === '/renew') {
        const res = await renewDhanToken(env);
        console.log(JSON.stringify({ event: 'manual_renew', ok: res.ok, expiry: res.expiry || null }));
        return jsonResp(res.status, res.ok ? { ok: true, expiry: res.expiry } : { ok: false, error: res.error });
      }
      return jsonResp(404, { ok: false, error: 'Not found' });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      console.error(JSON.stringify({ event: 'worker_error', path: url.pathname, error: msg }));
      return jsonResp(502, { ok: false, error: msg });
    }
  },

  async scheduled(_controller, env, ctx) {
    ctx.waitUntil((async () => {
      try {
        const res = await renewDhanToken(env);
        console.log(JSON.stringify({ event: 'cron_renew', ok: res.ok, expiry: res.expiry || null, error: res.error || null }));
      } catch (err) {
        console.error(JSON.stringify({ event: 'cron_renew_error', error: err instanceof Error ? err.message : String(err) }));
      }
    })());
  }
};
