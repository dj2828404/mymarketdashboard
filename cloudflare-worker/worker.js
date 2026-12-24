/**
 * Cloudflare Worker live quote proxy for MyMarketDashboard (DhanHQ v2 + NSE MCP).
 *
 * Live Sources (?source=auto|mcp|dhan):
 *   auto (default)  Uses DhanHQ v2 if a valid token is active; automatically falls
 *                   back to free NSE CM Market MCP (~1 min snapshot, no token needed)
 *   mcp             Always uses NSE CM Market MCP (https://mcp.nseindia.in/cmmkt/mcp)
 *   dhan            Always uses DhanHQ v2 Market Quotes
 *
 * Encrypted Secrets (Cloudflare Workers -> Settings -> Variables and Secrets):
 *   DASHBOARD_PIN     (strongly recommended) Passcode sent via X-Dashboard-Pin header
 *   DHAN_CLIENT_ID    Optional initial/locked Dhan Client ID
 *   DHAN_ACCESS_TOKEN Optional initial Dhan JWT token
 *
 * KV Binding (Settings -> Bindings):
 *   LIVE_KV           Stores updated 24h Dhan tokens & cached live quotes
 *
 * Cron Trigger (Settings -> Trigger Events):
 *   0 3 * * *         Daily 08:30 IST automatic token renewal via /v2/RenewToken
 */
const DHAN_QUOTE_URL = 'https://api.dhan.co/v2/marketfeed/quote';
const DHAN_RENEW_URL = 'https://api.dhan.co/v2/RenewToken';
const NSE_MCP_URL = 'https://mcp.nseindia.in/cmmkt/mcp';
const MCP_CACHE_SEC = 55;
const DHAN_CACHE_SEC = 10;

const NSE_MCP_INDEX_MAP = {
  'NIFTY 50': 'NIFTY',
  'INDIA VIX': 'INDIA VIX',
  'NIFTY BANK': 'BANKNIFTY',
  'NIFTY FIN SERVICE': 'FINNIFTY',
  'NIFTY MID SELECT': 'MIDCPNIFTY'
};

const SERIES_PRIORITY = { EQ: 4, BE: 3, BZ: 2, SM: 1, ST: 1 };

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

function normalizeSource(raw) {
  const s = String(raw || '').trim().toLowerCase();
  if (s === 'mcp' || s === 'nse_mcp' || s === 'nse') return 'mcp';
  if (s === 'dhan' || s === 'dhanhq') return 'dhan';
  return 'auto';
}

function round2(n) {
  return Number((Number(n) || 0).toFixed(2));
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
    round2(q.last_price),
    round2(ohlc.open),
    round2(ohlc.high),
    round2(ohlc.low),
    round2(ohlc.close),
    Math.round(q.volume || 0),
    round2(q.average_price),
    Math.round(q.buy_quantity || 0),
    Math.round(q.sell_quantity || 0)
  ];
}

function packMcpStock(q) {
  const ltp = Number(q.lastTradedPrice || 0);
  const open = Number(q.openPrice || 0);
  const high = Number(q.highPrice || 0);
  const low = Number(q.lowPrice || 0);
  const pc = Number(q.preClosePrice || 0);
  const vol = Math.round(Number(q.volume || 0));
  const valCr = Number(q.value || 0);
  // NSE MCP reports turnover value in Rs Crores; derive VWAP = (value * 1e7) / volume.
  const vwap = (vol > 0 && valCr > 0) ? ((valCr * 1e7) / vol) : ltp;
  return [
    round2(ltp),
    round2(open),
    round2(high),
    round2(low),
    round2(pc),
    vol,
    round2(vwap),
    0,
    0
  ];
}

function packMcpIndex(idx) {
  const last = Number(idx.last || 0);
  return [
    round2(last),
    round2(idx.open),
    round2(idx.high),
    round2(idx.low),
    round2(idx.previousClose),
    0,
    round2(last),
    0,
    0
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

function parseMcpEnvelope(text) {
  const trimmed = String(text || '').trim();
  if (!trimmed) throw new Error('Empty NSE MCP response');
  if (trimmed.startsWith('{')) return JSON.parse(trimmed);
  // Handle Streamable HTTP SSE framing if returned.
  const lines = trimmed.split(/\r?\n/);
  for (let i = lines.length - 1; i >= 0; i--) {
    if (lines[i].startsWith('data:')) {
      const payload = lines[i].slice(5).trim();
      if (payload && payload.startsWith('{')) return JSON.parse(payload);
    }
  }
  throw new Error(`Unexpected NSE MCP response: ${trimmed.slice(0, 140)}`);
}

async function nseMcpCall(toolName, args, env) {
  const url = (env && env.NSE_MCP_URL) || NSE_MCP_URL;
  const r = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Accept': 'application/json, text/event-stream',
      'User-Agent': 'MyMarketDashboard-Worker/1.0'
    },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method: 'tools/call',
      params: { name: toolName, arguments: args }
    })
  });
  const raw = await r.text();
  if (!r.ok) {
    throw new Error(`NSE MCP HTTP ${r.status}: ${raw.slice(0, 160)}`);
  }
  const envObj = parseMcpEnvelope(raw);
  if (envObj.error) {
    throw new Error(`NSE MCP RPC error: ${envObj.error.message || JSON.stringify(envObj.error).slice(0, 160)}`);
  }
  const result = envObj.result || {};
  const content = Array.isArray(result.content) ? result.content : [];
  const text = (content[0] && content[0].text) || '';
  if (result.isError) {
    throw new Error(`NSE MCP tool error (${toolName}): ${String(text).slice(0, 160)}`);
  }
  return JSON.parse(text);
}

async function mapPool(items, concurrency, fn) {
  const results = new Array(items.length);
  let idx = 0;
  const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (idx < items.length) {
      const cur = idx++;
      results[cur] = await fn(items[cur], cur);
    }
  });
  await Promise.all(workers);
  return results;
}

async function fetchNseMcpQuotes(env, univ, opts = {}) {
  const force = Boolean(opts.force);
  const nowSec = Math.floor(Date.now() / 1000);
  if (env.LIVE_KV && !force) {
    const cached = await env.LIVE_KV.get('latest_mcp_quotes', 'json');
    if (cached && cached.ok && (nowSec - cached.ts) < MCP_CACHE_SEC) {
      return cached;
    }
  }

  const u = univ || await fetchUniverse(env);
  const symToId = Object.create(null);
  const prefixSet = new Set();
  for (const st of (u.stocks || [])) {
    const sym = String(st.s || '').trim().toUpperCase();
    const sid = Number(st.id);
    if (!sym || !sid) continue;
    symToId[sym] = sid;
    const ch = sym.charAt(0);
    if (/^[A-Z0-9]$/.test(ch)) prefixSet.add(ch);
  }
  // cm_get_equity_stocks caps each response at 500 rows; splitting by first char
  // keeps every bucket under 500 (~30 subrequests + 1 indices + 1 universe < 50 limit).
  const prefixes = Array.from(prefixSet).sort().slice(0, 44);

  const idxPromise = nseMcpCall('cm_get_live_indices', { group: '' }, env).catch(err => ({ _err: err }));
  const eqResults = await mapPool(prefixes, 6, async (prefix) => {
    try {
      return await nseMcpCall('cm_get_equity_stocks', { limit: 500, symbolFilter: prefix }, env);
    } catch (firstErr) {
      try {
        await new Promise(res => setTimeout(res, 250));
        return await nseMcpCall('cm_get_equity_stocks', { limit: 500, symbolFilter: prefix }, env);
      } catch (retryErr) {
        return { _err: retryErr || firstErr, _prefix: prefix };
      }
    }
  });

  const idxData = await idxPromise;
  const quotes = {};
  const chosenPrio = Object.create(null);
  let okBuckets = 0;
  let firstErrMsg = '';
  let mcpUpdatedAt = '';

  for (const res of eqResults) {
    if (!res || res._err) {
      if (!firstErrMsg && res && res._err) {
        firstErrMsg = res._err instanceof Error ? res._err.message : String(res._err);
      }
      continue;
    }
    okBuckets++;
    if (!mcpUpdatedAt && res.updatedAt) mcpUpdatedAt = String(res.updatedAt);
    const list = Array.isArray(res.stocks) ? res.stocks : [];
    for (const q of list) {
      const sym = String(q.symbol || '').trim().toUpperCase();
      const sid = symToId[sym];
      if (!sid) continue;
      const prio = SERIES_PRIORITY[String(q.series || '').toUpperCase()] || 0;
      if (chosenPrio[sid] != null && prio <= chosenPrio[sid]) continue;
      chosenPrio[sid] = prio;
      quotes[String(sid)] = packMcpStock(q);
    }
  }

  const quoteCount = Object.keys(quotes).length;
  if (okBuckets === 0 || quoteCount === 0 || (prefixes.length > 0 && okBuckets < Math.ceil(prefixes.length * 0.5))) {
    throw new Error(firstErrMsg || `NSE MCP returned insufficient data (${okBuckets}/${prefixes.length} buckets, ${quoteCount} quotes)`);
  }

  const indices = {};
  if (idxData && !idxData._err && idxData.indices && typeof idxData.indices === 'object') {
    if (!mcpUpdatedAt && idxData.updatedAt) mcpUpdatedAt = String(idxData.updatedAt);
    for (const arr of Object.values(idxData.indices)) {
      if (!Array.isArray(arr)) continue;
      for (const item of arr) {
        const mappedName = NSE_MCP_INDEX_MAP[String(item.indexName || '').trim().toUpperCase()];
        if (mappedName && !indices[mappedName]) {
          indices[mappedName] = packMcpIndex(item);
        }
      }
    }
  }

  const clock = istInfo();
  const payload = {
    ok: true,
    source: 'nse_mcp',
    source_label: 'NSE MCP · 1m',
    refresh_sec: 60,
    has_depth: false,
    ts: Math.floor(Date.now() / 1000),
    source_updated_at: mcpUpdatedAt || '',
    ...clock,
    base_date: u.base_date,
    buckets_ok: okBuckets,
    buckets_total: prefixes.length,
    indices,
    quotes
  };
  if (env.LIVE_KV) {
    await env.LIVE_KV.put('latest_mcp_quotes', JSON.stringify(payload), { expirationTtl: 600 });
  }
  return payload;
}

async function fetchDhanQuotes(env, univ, opts = {}) {
  const force = Boolean(opts.force);
  if (env.LIVE_KV && !force) {
    const cached = await env.LIVE_KV.get('latest_quotes', 'json');
    if (cached && cached.ok && (Math.floor(Date.now() / 1000) - cached.ts) < DHAN_CACHE_SEC) {
      return cached;
    }
  }
  const { cid, tok } = await getAuth(env);
  if (!cid || !tok) {
    const err = new Error('Dhan token not configured yet. Open Dhan Token Setup to connect.');
    err.needs_auth = true;
    throw err;
  }

  const u = univ || await fetchUniverse(env);
  const sids = (u.stocks || []).map(x => Number(x.id)).filter(Boolean);
  const idxMap = u.indices || { NIFTY: 13, 'INDIA VIX': 21, BANKNIFTY: 25 };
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
      const err = new Error(`DhanHQ HTTP ${r.status}: ${msg.slice(0, 200)}`);
      err.status = r.status;
      throw err;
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
    source: 'dhan',
    source_label: 'DhanHQ v2',
    refresh_sec: 10,
    has_depth: true,
    ts: Math.floor(Date.now() / 1000),
    ...clock,
    base_date: u.base_date,
    indices,
    quotes
  };
  if (env.LIVE_KV) {
    await env.LIVE_KV.put('latest_quotes', JSON.stringify(payload), { expirationTtl: 600 });
  }
  return payload;
}

async function fetchLiveQuotes(env, requestedSource = 'auto', force = false) {
  const src = normalizeSource(requestedSource);
  const univ = await fetchUniverse(env);

  if (src === 'mcp') {
    return await fetchNseMcpQuotes(env, univ, { force });
  }

  if (src === 'dhan') {
    try {
      return await fetchDhanQuotes(env, univ, { force });
    } catch (err) {
      if (err && err.needs_auth) {
        return {
          ok: false,
          source: 'dhan',
          needs_auth: true,
          error: 'Dhan token not configured yet. Open Dhan Token Setup to connect (or switch Live Source to NSE MCP).'
        };
      }
      throw err;
    }
  }

  // auto mode: prefer DhanHQ when configured and valid; fall back seamlessly to NSE MCP.
  const { cid, tok } = await getAuth(env);
  if (!cid || !tok) {
    const mcpData = await fetchNseMcpQuotes(env, univ, { force });
    return {
      ...mcpData,
      fallback: true,
      fallback_reason: 'No Dhan token active — using free NSE MCP (1 min)'
    };
  }

  try {
    return await fetchDhanQuotes(env, univ, { force });
  } catch (dhanErr) {
    const dhanMsg = dhanErr instanceof Error ? dhanErr.message : String(dhanErr);
    const reason = (dhanErr && (dhanErr.status === 401 || dhanErr.status === 403 || dhanErr.needs_auth))
      ? 'Dhan token expired/invalid — fell back to NSE MCP (1 min)'
      : `DhanHQ unavailable — fell back to NSE MCP (1 min)`;
    try {
      const mcpData = await fetchNseMcpQuotes(env, univ, { force });
      return {
        ...mcpData,
        fallback: true,
        fallback_reason: reason,
        dhan_error: dhanMsg.slice(0, 180)
      };
    } catch (mcpErr) {
      const mcpMsg = mcpErr instanceof Error ? mcpErr.message : String(mcpErr);
      throw new Error(`DhanHQ failed (${dhanMsg}) and NSE MCP fallback failed (${mcpMsg})`);
    }
  }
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
          mcp_available: true,
          sources: ['auto', 'mcp', 'dhan'],
          pin_protected: Boolean(String(env.DASHBOARD_PIN || '').trim()),
          kv_bound: Boolean(env.LIVE_KV),
          ...istInfo()
        });
      }
      if (url.pathname === '/quotes') {
        const source = url.searchParams.get('source') || 'auto';
        const force = url.searchParams.get('force') === '1';
        const data = await fetchLiveQuotes(env, source, force);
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
