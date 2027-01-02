// ai-boat: Upstox Market Data Feed V3 -> Cloudflare Durable Object -> dashboard WebSocket.
// READ-ONLY market data. This Worker contains no order-placement code at all.
import { DurableObject } from 'cloudflare:workers';
import { decodeFeedResponse, normalize, selfTest, INSTRUMENT_KEY_RE } from './proto.js';
import fixtures from './fixtures.js';
import { fetchHistory } from './history.js';
import { PaperHub } from './paper-hub.js';
import { evaluateAnalyzer } from './analyzer.js';
import { run13Tools } from './analyzer-tools.js';
import { isIndiaMarketWindow, filterKeysForOpenExchanges } from './analyzer-scheduler.js';
import { fetchAnalyzerProviderData, getUpstoxExchangeStatus } from './analyzer-providers.js';
import { persistPerformanceRun, summarizePerformanceRows } from './performance.js';
import { fetchOfficialUniverse } from './market-universe.js';
import { chunks, normalizeQuoteMap, buildOperatorCandidates, calculateMarketMood, classifyOperatorPattern, MARKET_INDEX_KEYS } from './market-discovery.js';
import { fetchHistoricalCandlesV3, evaluateMultiTimeframeConfirmation, quoteForAnalyzer, mapMarketToolBucket } from './historical-analysis.js';

const AUTH_URL = 'https://api.upstox.com/v3/feed/market-data-feed/authorize';
const RANK = { ltpc: 0, option_greeks: 1, full: 2, full_d30: 3 };
const MAX_CLIENTS = 5, MAX_KEYS_PER_CLIENT = 200, MAX_HUB_KEYS = 1000, MAX_HUB_FULL = 300, MAX_D30 = 50;
const validPaperKey = k => typeof k === 'string' && INSTRUMENT_KEY_RE.test(k);
const errMsg = e => String((e && e.message) || e).slice(0, 200);
const json = (o, s = 200, h = {}) => new Response(JSON.stringify(o), { status: s, headers: { 'content-type': 'application/json', 'cache-control': 'no-store', ...h } });

function cors(req, env) {
  const o = req.headers.get('Origin');
  return o && env.ALLOWED_ORIGIN && o === env.ALLOWED_ORIGIN ? { 'access-control-allow-origin': o, 'access-control-allow-headers': 'x-app-key,content-type,authorization', 'access-control-allow-methods': 'GET,POST,PUT,DELETE,OPTIONS', vary: 'Origin' } : {};
}
async function sameKey(a, b) {
  const e = new TextEncoder(), x = e.encode(String(a)), y = e.encode(String(b));
  return x.length === y.length && crypto.subtle.timingSafeEqual(x, y);
}
async function authorized(req, url, env) {
  const k = req.headers.get('x-app-key') || url.searchParams.get('key') || '';
  return typeof env.CLIENT_KEY === 'string' && env.CLIENT_KEY.length >= 16 && k.length > 0 && await sameKey(k, env.CLIENT_KEY);
}
export async function upstoxAuthorize(env) {
  const t = String(env.AI_BOAT_UPSTOX_ANALYTICS_TOKEN || '').trim();
  if (!t) return { ok: false, kind: 'config', message: 'AI_BOAT_UPSTOX_ANALYTICS_TOKEN secret is not set on this Worker' };
  let r;
  try { r = await fetch(AUTH_URL, { headers: { Authorization: 'Bearer ' + t, Accept: 'application/json' }, signal: AbortSignal.timeout(10000) }); }
  catch (e) { return { ok: false, kind: 'net', message: 'cannot reach Upstox: ' + errMsg(e) }; }
  if (r.status === 401 || r.status === 403) return { ok: false, kind: 'auth', message: 'Upstox rejected the token (HTTP ' + r.status + '). It may be wrong, expired, or replaced by a newly generated token.' };
  if (r.status === 429) return { ok: false, kind: 'rate', message: 'Upstox rate limit reached (HTTP 429)' };
  if (!r.ok) return { ok: false, kind: 'net', message: 'Upstox authorize failed (HTTP ' + r.status + ')' };
  let j; try { j = await r.json(); } catch (e) { return { ok: false, kind: 'net', message: 'authorize response was not JSON' }; }
  const u = j && j.status === 'success' && j.data && j.data.authorized_redirect_uri;
  let host = ''; try { host = new URL(u).hostname; } catch (e) { /* invalid */ }
  if (typeof u !== 'string' || !u.startsWith('wss://') || !host.endsWith('upstox.com')) return { ok: false, kind: 'net', message: 'authorize response had no valid authorized_redirect_uri' };
  return { ok: true, uri: u };
}

// GET /api/history - READ-ONLY candles. Runs only after CLIENT_KEY authentication (see the fetch handler below).
// Instrument parameter is `instrument_key` (the query parameter `key` belongs to CLIENT_KEY and is never read as an instrument).
// `ik` is accepted only as a backward-compatible alias for the AI-BOAT index.html that was already delivered.
async function handleHistory(req, url, env, h) {
  const hh = { ...h, 'cache-control': 'no-store' };
  try {
    if (req.method !== 'GET') return json({ ok: false, kind: 'method_not_allowed', error: 'method not allowed; use GET' }, 405, { ...hh, allow: 'GET, OPTIONS' });
    const sp = url.searchParams, a = sp.getAll('instrument_key'), b = sp.getAll('ik');
    if (a.length > 1 || b.length > 1) return json({ ok: false, kind: 'duplicate_parameter', error: 'send each query parameter only once' }, 400, hh);
    if (a.length && b.length && a[0] !== b[0]) return json({ ok: false, kind: 'ambiguous_parameter', error: 'send instrument_key only (ik is a deprecated alias)' }, 400, hh);
    if (sp.getAll('tf').length > 1 || sp.getAll('days').length > 1) return json({ ok: false, kind: 'duplicate_parameter', error: 'send each query parameter only once' }, 400, hh);
    const r = await fetchHistory(env, { instrument_key: a.length ? a[0] : b.length ? b[0] : null, tf: sp.get('tf'), days: sp.get('days') });
    return json(r.body, r.status, { ...hh, ...(r.headers || {}) });
  } catch (e) {
    return json({ ok: false, kind: 'internal', error: 'internal error', retryable: false }, 500, hh);   // no exception text: it must never reach a client
  }
}


// Google owner authentication + D1 Cloud Sync. Kept separate from the read-only Upstox feed auth.
let GOOGLE_JWKS_CACHE = null, GOOGLE_JWKS_AT = 0;
const CLOUD_KEYS = new Set(['aiBoatSharedPrefs','paperbot_lv','paperbot_cs','paperbot_hs','paperbot_ui','ab_recent','ab_custom_theme','paperbot_cal','paperbot_livecfg']);
const b64u = s => { const x = String(s).replace(/-/g, '+').replace(/_/g, '/'); return atob(x + '='.repeat((4 - x.length % 4) % 4)); };
async function googleKeys(force = false) {
  if (!force && GOOGLE_JWKS_CACHE && Date.now() - GOOGLE_JWKS_AT < 300000) return GOOGLE_JWKS_CACHE;
  const r = await fetch('https://www.googleapis.com/oauth2/v3/certs');
  if (!r.ok) throw new Error('Google signing keys unavailable');
  const j = await r.json();
  if (!Array.isArray(j.keys) || !j.keys.length) throw new Error('Google signing keys invalid');
  GOOGLE_JWKS_CACHE = j.keys; GOOGLE_JWKS_AT = Date.now();
  return GOOGLE_JWKS_CACHE;
}
async function verifyGoogle(req, env) {
  const auth = req.headers.get('Authorization') || '';
  const m = auth.match(/^Bearer\s+(.+)$/i);
  if (!m || m[1].length > 12000) return { ok: false, status: 401, error: 'Google sign-in required', code: 'MISSING_OR_OVERSIZE_TOKEN' };

  const clientId = String(env.GOOGLE_CLIENT_ID || '').trim();
  const ownerEmail = String(env.AI_BOAT_OWNER_EMAIL || '').trim().toLowerCase();
  if (!clientId || !ownerEmail) {
    console.error('[AI-BOAT AUTH] config_missing', { googleClientIdPresent: !!clientId, ownerEmailPresent: !!ownerEmail });
    return { ok: false, status: 503, error: 'Google Login is not configured on this Worker', code: 'AUTH_CONFIG_MISSING' };
  }

  let stage = 'token_parse';
  try {
    const parts = m[1].split('.');
    if (parts.length !== 3 || parts.some(x => !x)) throw Object.assign(new Error('JWT must have 3 non-empty parts'), { code: 'TOKEN_FORMAT_INVALID' });
    const header = JSON.parse(b64u(parts[0]));
    const claims = JSON.parse(b64u(parts[1]));

    stage = 'header';
    if (header.alg !== 'RS256' || typeof header.kid !== 'string' || !header.kid)
      throw Object.assign(new Error('Unexpected JWT algorithm or missing key id'), { code: 'TOKEN_HEADER_INVALID' });

    stage = 'google_jwks';
    let keys = await googleKeys(false);
    let jwk = keys.find(k => k.kid === header.kid);
    if (!jwk) { keys = await googleKeys(true); jwk = keys.find(k => k.kid === header.kid); }
    if (!jwk || jwk.kty !== 'RSA' || (jwk.use && jwk.use !== 'sig'))
      throw Object.assign(new Error('Matching Google RSA signing key not found'), { code: 'GOOGLE_SIGNING_KEY_NOT_FOUND' });

    stage = 'signature';
    const key = await crypto.subtle.importKey('jwk', jwk, { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, false, ['verify']);
    const data = new TextEncoder().encode(parts[0] + '.' + parts[1]);
    const sig = Uint8Array.from(b64u(parts[2]), c => c.charCodeAt(0));
    if (!await crypto.subtle.verify('RSASSA-PKCS1-v1_5', key, sig, data))
      throw Object.assign(new Error('Google JWT signature did not verify'), { code: 'SIGNATURE_INVALID' });

    const now = Math.floor(Date.now() / 1000);
    const email = String(claims.email || '').trim().toLowerCase();

    stage = 'issuer';
    if (!['accounts.google.com', 'https://accounts.google.com'].includes(claims.iss))
      throw Object.assign(new Error('Unexpected token issuer'), { code: 'ISSUER_MISMATCH' });

    stage = 'audience';
    const audOk = claims.aud === clientId || (Array.isArray(claims.aud) && claims.aud.includes(clientId));
    if (!audOk) throw Object.assign(new Error('Token audience does not match GOOGLE_CLIENT_ID'), { code: 'AUDIENCE_MISMATCH' });
    if (claims.azp && claims.azp !== clientId)
      throw Object.assign(new Error('Authorized party does not match GOOGLE_CLIENT_ID'), { code: 'AUTHORIZED_PARTY_MISMATCH' });
    if (Array.isArray(claims.aud) && claims.azp !== clientId)
      throw Object.assign(new Error('Multiple audiences require matching azp'), { code: 'AUTHORIZED_PARTY_REQUIRED' });

    stage = 'time_claims';
    if (typeof claims.sub !== 'string' || !claims.sub || claims.sub.length > 255)
      throw Object.assign(new Error('Missing or invalid subject'), { code: 'SUBJECT_INVALID' });
    if (!Number.isFinite(claims.exp) || claims.exp <= now)
      throw Object.assign(new Error('Token is expired or has invalid exp'), { code: 'TOKEN_EXPIRED_OR_BAD_EXP' });
    if (!Number.isFinite(claims.iat) || claims.iat > now + 60)
      throw Object.assign(new Error('Token has invalid or future iat'), { code: 'TOKEN_IAT_INVALID' });
    if (claims.nbf !== undefined && (!Number.isFinite(claims.nbf) || claims.nbf > now))
      throw Object.assign(new Error('Token is not yet valid'), { code: 'TOKEN_NOT_YET_VALID' });

    stage = 'email_verification';
    if (claims.email_verified !== true)
      throw Object.assign(new Error('Google email_verified claim is not true'), { code: 'EMAIL_NOT_VERIFIED' });

    stage = 'owner_allowlist';
    if (!email || email !== ownerEmail) {
      const masked = email ? email.replace(/^(.).+(@.*)$/, '$1***$2') : '(missing)';
      console.error('[AI-BOAT AUTH] owner_allowlist_mismatch', { tokenEmail: masked, configuredOwnerPresent: !!ownerEmail });
      throw Object.assign(new Error('Google account email is not in the owner allowlist'), { code: 'OWNER_EMAIL_MISMATCH' });
    }

    return { ok: true, sub: claims.sub, email };
  } catch (e) {
    const code = (e && e.code) || 'TOKEN_VERIFICATION_INTERNAL_ERROR';
    console.error('[AI-BOAT AUTH] verification_failed', {
      stage, code, message: String((e && e.message) || e).slice(0, 180)
    });
    return {
      ok: false,
      status: code === 'TOKEN_VERIFICATION_INTERNAL_ERROR' ? 503 : 401,
      error: 'Google account could not be verified or is not authorized',
      code
    };
  }
}
function cloudDb(env) {
  if (!env.AI_BOAT_DB) throw new Error('D1 binding AI_BOAT_DB is missing');
  return env.AI_BOAT_DB;
}
async function cloudRoute(req, env, p, h) {
  const who = await verifyGoogle(req, env);
  if (!who.ok) return json({ ok: false, error: who.error, code: who.code || 'AUTH_FAILED' }, who.status, h);
  if (p === '/api/auth/google' && req.method === 'POST') return json({ ok: true, email: who.email, provider: 'google' }, 200, h);
  let db;
  try { db = cloudDb(env); } catch (e) { return json({ ok: false, error: 'Cloud database is not configured' }, 503, h); }
  try {
    if (p === '/api/cloud/snapshot' && req.method === 'GET') {
      const row = await db.prepare('SELECT payload_json, version, updated_at FROM cloud_state WHERE google_sub=?').bind(who.sub).first();
      if (!row) return json({ ok: true, exists: false, version: 0, snapshot: null }, 200, h);
      let snapshot;
      try { snapshot = JSON.parse(row.payload_json); } catch (e) { return json({ ok: false, error: 'Stored cloud data is unreadable' }, 500, h); }
      return json({ ok: true, exists: true, version: row.version, updated_at: row.updated_at, snapshot }, 200, h);
    }
    if (p === '/api/cloud/snapshot' && req.method === 'PUT') {
      const len = Number(req.headers.get('content-length') || 0);
      if (len > 750000) return json({ ok: false, error: 'Request is too large' }, 413, h);
      let body;
      try { const raw = await req.text(); if (new TextEncoder().encode(raw).byteLength > 750000) return json({ ok: false, error: 'Request is too large' }, 413, h); body = JSON.parse(raw); }
      catch (e) { return json({ ok: false, error: 'Invalid JSON' }, 400, h); }
      const snap = body && body.snapshot, expected = Number(body && body.version);
      if (!snap || typeof snap !== 'object' || Array.isArray(snap) || !Number.isInteger(expected) || expected < 0) return json({ ok: false, error: 'Invalid snapshot or version' }, 400, h);
      const clean = Object.create(null);
      for (const [k, v] of Object.entries(snap)) if (CLOUD_KEYS.has(k)) clean[k] = v;
      // API definitions may contain credentials. Never persist them in cloud snapshots.
      if (clean.paperbot_v1 && typeof clean.paperbot_v1 === 'object' && !Array.isArray(clean.paperbot_v1)) clean.paperbot_v1 = { ...clean.paperbot_v1, apis: [] };
      const payload = JSON.stringify(clean);
      if (new TextEncoder().encode(payload).byteLength > 700000) return json({ ok: false, error: 'Snapshot is too large (700 KB limit)' }, 413, h);
      const now = new Date().toISOString();
      // Compare-and-swap: reject stale devices instead of silently allowing an
      // older phone to overwrite newer settings. Replace the whole filtered
      // snapshot so explicit removals (JSON null) are respected.
      let result;
      if (expected === 0) {
        result = await db.prepare('INSERT INTO cloud_state (google_sub, owner_email, payload_json, version, updated_at) VALUES (?, ?, ?, 1, ?) ON CONFLICT(google_sub) DO NOTHING').bind(who.sub, who.email, payload, now).run();
      } else {
        result = await db.prepare('UPDATE cloud_state SET owner_email=?, payload_json=?, version=version+1, updated_at=? WHERE google_sub=? AND version=?').bind(who.email, payload, now, who.sub, expected).run();
      }
      const changed = Number(result && result.meta && result.meta.changes) || 0;
      if (!changed) {
        const current = await db.prepare('SELECT version FROM cloud_state WHERE google_sub=?').bind(who.sub).first();
        return json({ ok: false, conflict: true, version: Number(current && current.version) || 0, error: 'Cloud data was updated by another device. Fetch latest version and merge changed settings.' }, 409, h);
      }
      const row = await db.prepare('SELECT version FROM cloud_state WHERE google_sub=?').bind(who.sub).first();
      return json({ ok: true, version: Number(row && row.version) || expected + 1, updated_at: now }, 200, h);
    }
    if (p === '/api/cloud/clear' && req.method === 'DELETE') {
      if (env.FEED_HUB) {
        const clearResp = await env.FEED_HUB.getByName('main').fetch(new Request('https://hub/analyzer-clear', { method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify({ownerSub:who.sub}) }));
        if (!clearResp.ok) return json({ ok:false, error:'Analyzer background data could not be cleared; Cloud settings were retained.' }, 503, h);
      }
      await db.prepare('DELETE FROM cloud_state WHERE google_sub=?').bind(who.sub).run();
      return json({ ok: true, cleared: true }, 200, h);
    }
    return json({ ok: false, error: 'Method not allowed' }, 405, { ...h, allow: 'GET, PUT, DELETE, POST, OPTIONS' });
  } catch (e) {
    return json({ ok: false, error: 'Cloud operation failed' }, 500, h);
  }
}


// Encrypted, Google-account-bound storage for the Worker CLIENT_KEY.
// The encryption key is a separate Cloudflare Secret; the plaintext is never written to D1.
function b64(bytes) { let bin=''; for (const b of bytes) bin += String.fromCharCode(b); return btoa(bin); }
function unb64(value) { return Uint8Array.from(atob(value), c => c.charCodeAt(0)); }
async function clientKeyAes(env) {
  const secret = String(env.AI_BOAT_CLIENT_KEY_ENCRYPTION_SECRET || '');
  if (secret.length < 32) throw new Error('AI_BOAT_CLIENT_KEY_ENCRYPTION_SECRET must be set to at least 32 characters');
  const raw = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(secret));
  return crypto.subtle.importKey('raw', raw, { name: 'AES-GCM' }, false, ['encrypt', 'decrypt']);
}
async function clientKeyRoute(req, env, h) {
  const who = await verifyGoogle(req, env);
  if (!who.ok) return json({ ok: false, error: who.error, code: who.code || 'AUTH_FAILED' }, who.status, h);

  // Give configuration failures their own stable codes instead of hiding every cause
  // behind the same generic vault error.
  if (!env.AI_BOAT_DB) {
    return json({ ok: false, code: 'VAULT_D1_BINDING_MISSING', error: 'Cloudflare D1 binding AI_BOAT_DB is missing.' }, 503, h);
  }
  if (req.method !== 'GET' && !String(env.AI_BOAT_CLIENT_KEY_ENCRYPTION_SECRET || '').trim()) {
    return json({ ok: false, code: 'VAULT_ENCRYPTION_SECRET_MISSING', error: 'Worker Secret AI_BOAT_CLIENT_KEY_ENCRYPTION_SECRET is missing.' }, 503, h);
  }
  if (req.method !== 'GET' && String(env.AI_BOAT_CLIENT_KEY_ENCRYPTION_SECRET || '').trim().length < 32) {
    return json({ ok: false, code: 'VAULT_ENCRYPTION_SECRET_TOO_SHORT', error: 'Worker Secret AI_BOAT_CLIENT_KEY_ENCRYPTION_SECRET must contain at least 32 characters.' }, 503, h);
  }

  let operation = req.method === 'GET' ? 'load' : req.method === 'PUT' ? 'save' : req.method === 'DELETE' ? 'delete' : 'method';
  try {
    // Self-heal the common missing-migration case. CREATE IF NOT EXISTS is safe
    // when the migration has already been run and avoids a manual SQL step.
    await env.AI_BOAT_DB.prepare(`CREATE TABLE IF NOT EXISTS client_key_vault (
      google_sub TEXT PRIMARY KEY NOT NULL,
      iv_b64 TEXT NOT NULL,
      cipher_b64 TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )`).run();

    if (req.method === 'GET') {
      const row = await env.AI_BOAT_DB.prepare('SELECT iv_b64, cipher_b64 FROM client_key_vault WHERE google_sub=?').bind(who.sub).first();
      if (!row) return json({ ok: true, saved: false }, 200, h);
      let key;
      try { key = await clientKeyAes(env); }
      catch (e) { return json({ ok: false, code: 'VAULT_ENCRYPTION_SECRET_INVALID', error: 'Saved key exists, but the Worker encryption Secret is missing or too short.' }, 503, h); }
      try {
        const plain = await crypto.subtle.decrypt({ name: 'AES-GCM', iv: unb64(row.iv_b64) }, key, unb64(row.cipher_b64));
        const clientKey = new TextDecoder().decode(plain);
        return json({ ok: true, saved: true, clientKey }, 200, h);
      } catch (e) {
        console.error('[AI-BOAT CLIENT KEY VAULT] decrypt_failed', String(e && e.message || e).slice(0, 160));
        return json({ ok: false, code: 'VAULT_DECRYPT_FAILED', error: 'Saved key could not be decrypted. The encryption Secret may have changed; delete the old saved key and save it again.' }, 500, h);
      }
    }

    if (req.method === 'PUT') {
      const raw = await req.text();
      if (new TextEncoder().encode(raw).byteLength > 2048) return json({ ok: false, code: 'VAULT_REQUEST_TOO_LARGE', error: 'Request too large' }, 413, h);
      let body; try { body = JSON.parse(raw); } catch (_) { return json({ ok: false, code: 'VAULT_INVALID_JSON', error: 'Invalid JSON' }, 400, h); }
      const clientKey = String(body && body.clientKey || '').trim();
      if (clientKey.length < 16 || clientKey.length > 512) return json({ ok: false, code: 'VAULT_KEY_LENGTH_INVALID', error: 'CLIENT_KEY must be 16–512 characters' }, 400, h);
      if (typeof env.CLIENT_KEY !== 'string' || !await sameKey(clientKey, env.CLIENT_KEY)) return json({ ok: false, code: 'VAULT_KEY_MISMATCH', error: 'Entered CLIENT_KEY does not match this Worker’s configured CLIENT_KEY secret' }, 400, h);
      const key = await clientKeyAes(env), iv = crypto.getRandomValues(new Uint8Array(12));
      const cipher = await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, new TextEncoder().encode(clientKey));
      await env.AI_BOAT_DB.prepare('INSERT INTO client_key_vault (google_sub, iv_b64, cipher_b64, updated_at) VALUES (?, ?, ?, ?) ON CONFLICT(google_sub) DO UPDATE SET iv_b64=excluded.iv_b64, cipher_b64=excluded.cipher_b64, updated_at=excluded.updated_at')
        .bind(who.sub, b64(iv), b64(new Uint8Array(cipher)), new Date().toISOString()).run();
      return json({ ok: true, saved: true }, 200, h);
    }

    if (req.method === 'DELETE') {
      await env.AI_BOAT_DB.prepare('DELETE FROM client_key_vault WHERE google_sub=?').bind(who.sub).run();
      return json({ ok: true, deleted: true }, 200, h);
    }
    return json({ ok: false, code: 'VAULT_METHOD_NOT_ALLOWED', error: 'Method not allowed' }, 405, { ...h, allow: 'GET, PUT, DELETE, OPTIONS' });
  } catch (e) {
    const msg = String(e && e.message || e).slice(0, 180);
    const code = /no such table|does not exist/i.test(msg) ? 'VAULT_TABLE_MISSING' : /no such column|has no column/i.test(msg) ? 'VAULT_SCHEMA_MISMATCH' : operation === 'save' ? 'VAULT_SAVE_FAILED' : operation === 'load' ? 'VAULT_LOAD_FAILED' : 'VAULT_DELETE_FAILED';
    console.error('[AI-BOAT CLIENT KEY VAULT]', { operation, code, message: msg });
    return json({ ok: false, code, error: code === 'VAULT_TABLE_MISSING' ? 'CLIENT_KEY vault table is missing. Worker could not create it; check D1 permissions.' : code === 'VAULT_SCHEMA_MISMATCH' ? 'CLIENT_KEY vault table has an old or incorrect schema.' : 'CLIENT_KEY vault ' + operation + ' failed. Check the Worker log for the matching error code.' }, 503, h);
  }
}


// Google-ID-token protected central Paper Engine routes.
// These routes must run BEFORE the legacy CLIENT_KEY gate used by the read-only feed.
async function paperRoute(req, env, url, h) {
  const who = await verifyGoogle(req, env);
  if (!who.ok) return json({ ok: false, error: who.error, code: who.code || 'AUTH_FAILED' }, who.status, h);
  if (!env.PAPER_HUB) return json({ ok: false, error: 'PAPER_HUB Durable Object binding is missing' }, 503, h);
  const stub = env.PAPER_HUB.getByName('owner-' + who.sub);
  const p = url.pathname;

  if (p === '/api/paper/ws') {
    if (req.headers.get('Upgrade') !== 'websocket') return json({ ok: false, error: 'WebSocket upgrade required' }, 426, h);
    const origin = req.headers.get('Origin');
    if (origin && origin !== env.ALLOWED_ORIGIN) return json({ ok: false, error: 'origin not allowed' }, 403, h);
    const ticket = url.searchParams.get('ticket') || '';
    if (!/^[A-Za-z0-9_-]{32,100}$/.test(ticket)) return json({ ok: false, error: 'invalid or missing WebSocket ticket' }, 401, h);
    return stub.fetch(new Request('https://paper/ws?ticket=' + encodeURIComponent(ticket), { headers: { Upgrade: 'websocket', 'x-ai-boat-owner-sub': who.sub } }));
  }

  if (p === '/api/paper/ws-ticket' && req.method === 'POST') {
    const bytes = new Uint8Array(32);
    crypto.getRandomValues(bytes);
    const ticket = btoa(String.fromCharCode(...bytes)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/g, '');
    const saved = await stub.fetch('https://paper/ticket', {
      method: 'POST', headers: { 'content-type': 'application/json', 'x-ai-boat-owner-sub': who.sub }, body: JSON.stringify({ ticket })
    });
    if (!saved.ok) return json({ ok: false, error: 'Could not create Paper WebSocket ticket' }, 503, h);
    return json({ ok: true, ticket }, 200, h);
  }

  const allowed = new Set([
    '/api/paper/state', '/api/paper/command', '/api/paper/chat'
  ]);
  if (!allowed.has(p)) return json({ ok: false, error: 'not found' }, 404, h);
  if (p === '/api/paper/state' && req.method !== 'GET') return json({ ok: false, error: 'method not allowed' }, 405, h);
  if (p === '/api/paper/command' && req.method !== 'POST') return json({ ok: false, error: 'method not allowed' }, 405, h);
  if (p === '/api/paper/chat' && !['GET', 'POST', 'DELETE'].includes(req.method)) return json({ ok: false, error: 'method not allowed' }, 405, h);

  const internalPath = p.slice('/api/paper'.length) || '/';
  const forwarded = new Request('https://paper' + internalPath + url.search, req);
  const forwardedHeaders = new Headers(forwarded.headers);
  forwardedHeaders.set('x-ai-boat-owner-sub', who.sub);
  const upstreamReq = new Request(forwarded, { headers: forwardedHeaders });
  const upstream = await stub.fetch(upstreamReq);
  const headers = new Headers(upstream.headers);
  for (const [k, v] of Object.entries(h)) headers.set(k, v);
  return new Response(upstream.body, { status: upstream.status, statusText: upstream.statusText, headers });
}

async function analyzerPerformanceRoute(req, env, url, h) {
  if (req.method !== 'GET') return json({ ok:false, error:'method not allowed' },405,{...h,allow:'GET'});
  const who = await verifyGoogle(req, env);
  if (!who.ok) return json({ ok:false, error:who.error, code:who.code||'AUTH_FAILED' },who.status,h);
  if (!env.AI_BOAT_DB) return json({ ok:false, error:'D1 binding AI_BOAT_DB is missing' },503,h);
  const limitRaw = Number(url.searchParams.get('limit') || 100);
  const limit = Number.isInteger(limitRaw) ? Math.max(1,Math.min(500,limitRaw)) : 100;
  const tool = url.searchParams.get('tool');
  const instrumentKey = url.searchParams.get('instrument_key');
  if (tool && (tool.length > 64 || !/^[A-Za-z0-9 _-]+$/.test(tool))) return json({ok:false,error:'invalid tool filter'},400,h);
  if (instrumentKey && (instrumentKey.length > 160 || !validPaperKey(instrumentKey))) return json({ok:false,error:'invalid instrument_key filter'},400,h);
  try {
    let sql = 'SELECT id, run_id, instrument_key, tool_name, tool_index, status, bucket, checked_at, mode, result_json FROM analyzer_performance WHERE google_sub=?';
    const args = [who.sub];
    if (tool) { sql += ' AND tool_name=?'; args.push(tool); }
    if (instrumentKey) { sql += ' AND instrument_key=?'; args.push(instrumentKey); }
    sql += ' ORDER BY checked_at DESC, id DESC LIMIT ?'; args.push(limit);
    const result = await env.AI_BOAT_DB.prepare(sql).bind(...args).all();
    const rows = Array.isArray(result?.results) ? result.results : [];
    const records = rows.map(row => ({ id:row.id, runId:row.run_id, instrumentKey:row.instrument_key, tool:row.tool_name, status:row.status, bucket:row.bucket, checkedAt:row.checked_at, mode:row.mode, result:(()=>{try{return JSON.parse(row.result_json)}catch{return {unreadable:true}}})() }));
    return json({ok:true,records,summary:summarizePerformanceRows(rows),limit,hasMore:rows.length===limit,source:'CLOUDFLARE_D1',note:'Counts represent unique per-run, per-instrument, per-tool ledger rows; DATA_READY is counted separately from PASS.'},200,h);
  } catch (e) {
    console.error('[AI-BOAT PERFORMANCE] read_failed',{message:errMsg(e)});
    return json({ok:false,error:'Performance Ledger unavailable. Confirm migration 0002_analyzer_performance.sql has been applied.'},503,h);
  }
}

async function analyzerRoute(req, env, url, h) {
  if (req.method !== 'GET') return json({ok:false,error:'method not allowed'},405,{...h,allow:'GET'});
  const who=await verifyGoogle(req,env);
  if(!who.ok)return json({ok:false,error:who.error,code:who.code||'AUTH_FAILED'},who.status,h);
  const key=url.searchParams.get('instrument_key')||'',tf=Number(url.searchParams.get('tf')||5),days=Number(url.searchParams.get('days')||5);
  if(!validPaperKey(key)||![1,5,15,60].includes(tf)||!Number.isInteger(days)||days<1||days>10)return json({ok:false,error:'invalid instrument_key, timeframe (1/5/15/60 minutes), or days (1-10)'},400,h);
  try{
    const feed=env.FEED_HUB.getByName('main');
    const qr=await feed.fetch('https://hub/quote?instrument_key='+encodeURIComponent(key));
    const quoteBody=await qr.json().catch(()=>({}));
    const hist=await fetchHistory(env,{instrument_key:key,tf,days});
    if(!hist.body||!hist.body.ok)return json({ok:false,status:'WAIT',error:'Upstox candle history unavailable',history:hist.body||null},200,h);
    const paperStub=env.PAPER_HUB.getByName('owner-'+who.sub);
    const stateResp=await paperStub.fetch(new Request('https://paper/state',{headers:{'x-ai-boat-owner-sub':who.sub}}));
    const paperState=stateResp.ok?(await stateResp.json()).state:null;
    const minRR=Math.max(2,Number(paperState&&paperState.cfg&&paperState.cfg.rr)||2);
    const result=evaluateAnalyzer({instrumentKey:key,candles:hist.body.candles,quote:quoteBody.quote||null,timeframe:tf,now:Date.now(),minRR});
    const cfg=paperState&&paperState.cfg||{};const avail=Number(paperState&&paperState.avail)||0;const riskBudget=avail*(Number(cfg.riskPct)||0)/100;
    const riskPerShare=result.entry&&result.stopLoss?Math.abs(result.entry-result.stopLoss):0;const qtyByRisk=riskPerShare>0?Math.floor(riskBudget/riskPerShare):0;const qtyByCash=result.entry>0?Math.floor(avail/result.entry):0;
    const positions=paperState&&Array.isArray(paperState.positions)?paperState.positions:[];const equity=avail+positions.reduce((a,p)=>a+Number(p.notional||0)+(Number(p.last||p.entry)-Number(p.entry))*Number(p.qty||0)*Number(p.dir||1),0);
    const exposure=positions.reduce((a,p)=>a+Number(p.notional||0),0);const exposureRoom=Math.max(0,equity*(Number(cfg.maxExposurePct)||0)/100-exposure);const qtyByExposure=result.entry>0?Math.floor(exposureRoom/result.entry):0;
    const suggestedQty=result.status==='PASS'?Math.max(0,Math.min(qtyByRisk,qtyByCash,qtyByExposure)):0;
    result.riskReview={paperEngineRunning:!!(paperState&&paperState.running&&!paperState.paused),riskBudgetINR:Math.round(riskBudget*100)/100,estimatedRiskPerShare:Math.round(riskPerShare*100)/100,suggestedMaxQty:suggestedQty,estimatedNotional:Math.round(suggestedQty*(result.entry||0)*100)/100,availableCapitalINR:avail,openPositions:positions.length,maxPositions:Number(cfg.maxPositions)||0,remainingTrades:Math.max(0,(Number(cfg.maxTrades)||0)-(Number(paperState&&paperState.dayN)||0)),eligibleToSubmit:!!(result.status==='PASS'&&paperState&&paperState.running&&!paperState.paused&&suggestedQty>0&&positions.length<(Number(cfg.maxPositions)||0)&&(Number(paperState.dayN)||0)<(Number(cfg.maxTrades)||0)),note:'Indicative sizing only. PaperHub independently revalidates every limit and live quote.'};
    result.history={source:hist.body.source,partial:!!hist.body.partial,counts:hist.body.counts,fetchedAt:hist.body.fetchedAt};
    const providerData=await getCachedAnalyzerProviderData(feed,env,who.sub,[key]);
    const stack=run13Tools({instrumentKey:key,candles:hist.body.candles,quote:quoteBody.quote||null,technical:result,paperState,disclosures:{...providerData,shareholding:providerData.shareholding[key]||[]},now:Date.now()});
    const runId=crypto.randomUUID();
    const analysisResult={...stack,technical:result,history:result.history,riskReview:result.riskReview,runId};
    let performanceLedger={ok:false,error:'D1 binding AI_BOAT_DB is missing'};
    try { if(env.AI_BOAT_DB) performanceLedger={ok:true,runId,...await persistPerformanceRun(env.AI_BOAT_DB,{ownerSub:who.sub,runId,instrumentKey:key,results:stack.tools,checkedAt:Date.now(),mode:'MANUAL'})}; }
    catch(e){ console.error('[AI-BOAT PERFORMANCE] manual_write_failed',{message:errMsg(e)}); performanceLedger={ok:false,runId,error:'Ledger migration missing or D1 write failed'}; }
    return json({ok:true,result:analysisResult,performanceLedger},200,h);
  }catch(e){console.error('[AI-BOAT ANALYZER] evaluate_failed',{message:String(e&&e.message||e).slice(0,140)});return json({ok:false,status:'ERROR',error:'Analyzer could not complete; no trade decision was produced.'},503,h);}
}


// Authenticated automatic scan of a bounded list of already-subscribed, verified instruments.
// This runs while the dashboard requests it; it is not a background scheduler.
async function analyzerAutoScanRoute(req, env, h) {
  if (req.method !== 'POST') return json({ ok:false, error:'method not allowed' },405,{...h,allow:'POST'});
  const who=await verifyGoogle(req,env);
  if(!who.ok)return json({ok:false,error:who.error,code:who.code||'AUTH_FAILED'},who.status,h);
  let body; try { body=await req.json(); } catch { return json({ok:false,error:'invalid JSON'},400,h); }
  const keys=body&&body.instrumentKeys, tf=Number(body&&body.timeframe||5), days=Number(body&&body.days||5);
  if(!Array.isArray(keys)||!keys.length||keys.length>12||keys.some(k=>!validPaperKey(k))||new Set(keys).size!==keys.length||![1,5,15,60].includes(tf)||!Number.isInteger(days)||days<1||days>10)
    return json({ok:false,error:'send 1-12 unique verified instrument keys; timeframe 1/5/15/60; days 1-10'},400,h);
  const runId = crypto.randomUUID();
  try {
    const feed=env.FEED_HUB.getByName('main');
    const savedKeys = await feed.fetch(new Request('https://hub/analyzer-keys', { method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify({ownerSub:who.sub,keys}) }));
    if (!savedKeys.ok) return json({ok:false,error:'Could not persist verified Analyzer watchlist for background scanning'},503,h);
    const paperStub=env.PAPER_HUB.getByName('owner-'+who.sub);
    const stateResp=await paperStub.fetch(new Request('https://paper/state',{headers:{'x-ai-boat-owner-sub':who.sub}}));
    const paperState=stateResp.ok?(await stateResp.json()).state:null;
    const minRR=Math.max(2,Number(paperState&&paperState.cfg&&paperState.cfg.rr)||2);
    const providerData=await getCachedAnalyzerProviderData(feed,env,who.sub,keys);
    const results=[];
    const scanOne=async key=>{
      try {
        const qr=await feed.fetch('https://hub/quote?instrument_key='+encodeURIComponent(key));
        const quoteBody=await qr.json().catch(()=>({}));
        const hist=await fetchHistory(env,{instrument_key:key,tf,days});
        if(!hist.body||!hist.body.ok){const technical={status:'WAIT',direction:'NONE',reasons:['Historical candles unavailable']};const stack=run13Tools({instrumentKey:key,candles:[],quote:quoteBody.quote||null,technical,paperState,disclosures:{...providerData,shareholding:providerData.shareholding[key]||[]},now:Date.now()});return {...stack,score:0,status:'WAIT',reason:'Historical candles unavailable',technical,tradeExecution:false};}
        const now=Date.now();
        const technical=evaluateAnalyzer({instrumentKey:key,candles:hist.body.candles,quote:quoteBody.quote||null,timeframe:tf,now,minRR});
        const stack=run13Tools({instrumentKey:key,candles:hist.body.candles,quote:quoteBody.quote||null,technical,paperState,disclosures:{...providerData,shareholding:providerData.shareholding[key]||[]},now});
        return {...stack,technical,history:{source:hist.body.source,partial:!!hist.body.partial,counts:hist.body.counts,fetchedAt:hist.body.fetchedAt}};
      } catch (e) {
        const technical={status:'WAIT',direction:'NONE',reasons:['Instrument scan failed safely']};const stack=run13Tools({instrumentKey:key,candles:[],quote:null,technical,paperState,disclosures:{...providerData,shareholding:providerData.shareholding[key]||[]},now:Date.now()});return {...stack,score:0,status:'WAIT',reason:'This instrument scan failed safely: '+String(e&&e.message||e).slice(0,100),technical,tradeExecution:false};
      }
    };
    // Small batches avoid a burst against the historical-data endpoint.
    for(let i=0;i<keys.length;i+=3){
      const batch=await Promise.all(keys.slice(i,i+3).map(scanOne));
      results.push(...batch);
    }
    results.sort((a,b)=>(b.score||0)-(a.score||0));
    const candidates=results.filter(x=>x.status==='CANDIDATE').slice(0,10);
    let performanceLedger = { ok:false, error:'D1 binding AI_BOAT_DB is missing' };
    try {
      if (env.AI_BOAT_DB) {
        const checkedAt = Date.now();
        let inserted = 0, attempted = 0;
        for (const item of results) {
          const saved = await persistPerformanceRun(env.AI_BOAT_DB,{ownerSub:who.sub,runId,instrumentKey:item.instrumentKey,results:Array.isArray(item.tools)?item.tools:[],checkedAt,mode:'DASHBOARD'});
          inserted += saved.inserted; attempted += saved.attempted || 0;
        }
        performanceLedger = {ok:true,runId,inserted,attempted,duplicateSafe:true};
      }
    } catch (e) {
      console.error('[AI-BOAT PERFORMANCE] write_failed',{message:errMsg(e)});
      performanceLedger = {ok:false,runId,error:'Ledger migration missing or D1 write failed'};
    }
    return json({ok:true,runId,performanceLedger,mode:'DASHBOARD_SCAN_AND_CLOUDFLARE_BACKGROUND',timeframe:tf,checkedAt:Date.now(),scanned:results.length,candidateCount:candidates.length,candidates,results,limits:{maxInstruments:12,autoOrderExecution:false,backgroundWhenDashboardClosed:true,cronEveryMinutes:2},note:'The first successful scan saves the selected watchlist for scheduled Cloudflare background scans. Candidates are research outputs only; no trade is opened. PaperHub remains the only authority for every Paper entry.'},200,h);
  } catch(e) {
    console.error('[AI-BOAT AUTO ANALYZER] scan_failed',{message:String(e&&e.message||e).slice(0,140)});
    return json({ok:false,error:'Automatic Analyzer scan failed safely; no trade was proposed.'},503,h);
  }
}


async function getCachedAnalyzerProviderData(feed, env, ownerSub, keys) {
  const cacheUrl = 'https://hub/provider-cache?ownerSub=' + encodeURIComponent(ownerSub);
  const cachedResp = await feed.fetch(cacheUrl);
  const cachedBody = await cachedResp.json().catch(() => ({}));
  const keysSignature = [...new Set(keys)].sort().join('|');
  if (cachedBody?.cache && cachedBody.cache.keysSignature === keysSignature && Date.now() - Number(cachedBody.cache.checkedAt || 0) < 15 * 60 * 1000) return cachedBody.cache.data;
  const data = await fetchAnalyzerProviderData(env, keys);
  await feed.fetch(new Request('https://hub/provider-cache', { method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify({ ownerSub, cache:{ checkedAt:Date.now(), keysSignature, data } }) }));
  return data;
}

async function runOwnerBackgroundScan(env, ownerSub, keys, feed) {
  const paperStub = env.PAPER_HUB.getByName('owner-' + ownerSub);
  const stateResp = await paperStub.fetch(new Request('https://paper/state', { headers: { 'x-ai-boat-owner-sub': ownerSub } }));
  const paperState = stateResp.ok ? (await stateResp.json()).state : null;
  const minRR = Math.max(2, Number(paperState?.cfg?.rr) || 2);
  const providerData = await getCachedAnalyzerProviderData(feed, env, ownerSub, keys.slice(0,12));
  const results = [];
  for (let i = 0; i < Math.min(keys.length, 12); i += 2) {
    const batch = await Promise.all(keys.slice(i, i + 2).map(async key => {
      try {
        const qr = await feed.fetch('https://hub/quote?instrument_key=' + encodeURIComponent(key));
        const quoteBody = await qr.json().catch(() => ({}));
        const hist = await fetchHistory(env, { instrument_key: key, tf: 5, days: 5 });
        if (!hist.body?.ok) {
          const technical = { status: 'WAIT', direction: 'NONE', reasons: ['Historical candles unavailable'] };
          const stack = run13Tools({ instrumentKey: key, candles: [], quote: quoteBody.quote || null, technical, paperState, disclosures: { ...providerData, shareholding: providerData.shareholding[key] || [] }, now: Date.now() });
          return { ...stack, status: 'WAIT', score: 0, technical, reason: 'Historical candles unavailable' };
        }
        const now = Date.now();
        const technical = evaluateAnalyzer({ instrumentKey: key, candles: hist.body.candles, quote: quoteBody.quote || null, timeframe: 5, now, minRR });
        const stack = run13Tools({ instrumentKey: key, candles: hist.body.candles, quote: quoteBody.quote || null, technical, paperState, disclosures: { ...providerData, shareholding: providerData.shareholding[key] || [] }, now });
        return { ...stack, technical, history: { source: hist.body.source, partial: !!hist.body.partial, fetchedAt: hist.body.fetchedAt } };
      } catch (e) {
        const technical = { status: 'WAIT', direction: 'NONE', reasons: ['Background scan failed safely'] };
        return { instrumentKey: key, status: 'WAIT', score: 0, technical, error: 'Scan failed safely' };
      }
    }));
    results.push(...batch);
  }
  results.sort((a, b) => (b.score || 0) - (a.score || 0));
  const snapshot = { mode: 'CLOUDFLARE_BACKGROUND', ownerSub, checkedAt: Date.now(), scanned: results.length, candidateCount: results.filter(x => x.status === 'CANDIDATE').length, results, candidates: results.filter(x => x.status === 'CANDIDATE').slice(0, 10), limits: { maxInstruments: 12, autoOrderExecution: false }, note: 'Background research only. No Paper position is opened; PaperHub remains authoritative.' };
  const runId = crypto.randomUUID();
  snapshot.runId = runId;
  try {
    if (env.AI_BOAT_DB) for (const item of results) if (Array.isArray(item.tools)) await persistPerformanceRun(env.AI_BOAT_DB,{ownerSub,runId,instrumentKey:item.instrumentKey,results:item.tools,checkedAt:snapshot.checkedAt,mode:'BACKGROUND'});
  } catch (e) { console.error('[AI-BOAT PERFORMANCE] background_write_failed',{message:errMsg(e)}); snapshot.performanceLedger = {ok:false,error:'D1 ledger write failed'}; }
  await feed.fetch(new Request('https://hub/analyzer-results', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ ownerSub, snapshot }) }));
  return snapshot;
}

async function refreshMarketUniverse(db, now) {
  const state = await db.prepare('SELECT master_updated_at FROM market_scan_state WHERE id=1').first();
  if (Number(state?.master_updated_at||0) > now - 24*60*60*1000) return { refreshed:false };
  const universe = await fetchOfficialUniverse(fetch, now);
  if (!universe.cash.length) throw new Error('official master contained no eligible NSE/BSE cash equities');
  // Upsert first; stale rows are deleted only after every insert batch succeeds.
  for (const batch of chunks(universe.cash,500)) {
    await db.batch(batch.map(x=>db.prepare('INSERT INTO market_universe(instrument_key,exchange,symbol,name,isin,underlying_key,updated_at) VALUES(?,?,?,?,?,?,?) ON CONFLICT(instrument_key) DO UPDATE SET exchange=excluded.exchange,symbol=excluded.symbol,name=excluded.name,isin=excluded.isin,underlying_key=excluded.underlying_key,updated_at=excluded.updated_at').bind(x.instrumentKey,x.exchange,x.symbol,x.name,x.isin,x.underlyingKey,now)));
  }
  for (const batch of chunks(universe.futures,500)) {
    await db.batch(batch.map(x=>db.prepare('INSERT INTO market_futures(instrument_key,underlying_key,expiry,exchange,symbol,updated_at) VALUES(?,?,?,?,?,?) ON CONFLICT(instrument_key) DO UPDATE SET underlying_key=excluded.underlying_key,expiry=excluded.expiry,exchange=excluded.exchange,symbol=excluded.symbol,updated_at=excluded.updated_at').bind(x.instrumentKey,x.underlyingKey,x.expiry,x.exchange,x.symbol,now)));
  }
  await db.batch([
    db.prepare('DELETE FROM market_universe WHERE updated_at < ?').bind(now),
    db.prepare('DELETE FROM market_futures WHERE updated_at < ?').bind(now),
    db.prepare('UPDATE market_scan_state SET cursor=0,universe_count=?,master_updated_at=?,last_error=? WHERE id=1').bind(universe.cash.length,now,'')
  ]);
  return { refreshed:true,cashCount:universe.cash.length,futureCount:universe.futures.length };
}

async function fetchUpstoxFullQuotes(env, keys) {
  if (!keys.length) return new Map();
  const token=String(env.AI_BOAT_UPSTOX_ANALYTICS_TOKEN||'').trim();
  if(!token) throw new Error('Upstox analytics token is not configured');
  const url='https://api.upstox.com/v3/market-quote/quotes?instrument_key='+encodeURIComponent(keys.join(','));
  const r=await fetch(url,{headers:{Authorization:'Bearer '+token,Accept:'application/json'},signal:AbortSignal.timeout(12000)});
  if(r.status===429)throw new Error('Upstox quote rate limit reached');
  if(!r.ok)throw new Error('Upstox full quote request failed: HTTP '+r.status);
  const j=await r.json();
  if(j.status!=='success'||!j.data||typeof j.data!=='object')throw new Error('Upstox full quote response was invalid');
  return normalizeQuoteMap(j.data);
}

export async function runFullMarketDiscovery(env) {
  const db=env.AI_BOAT_DB, now=Date.now();
  if(!db)return {skipped:'D1_BINDING_MISSING'};

  // Instrument metadata is a static reference dataset, not a live-market quote.
  // Import/refresh it even on weekends, holidays and outside trading hours so the
  // first Cron after deployment can populate the universe without waiting for Monday.
  const master=await refreshMarketUniverse(db,now);
  if(!isIndiaMarketWindow(now)){
    const reason='SKIPPED: OUTSIDE_IST_MARKET_WINDOW; instrument master refresh checked';
    await db.prepare('UPDATE market_scan_state SET last_error=? WHERE id=1').bind(reason).run();
    return {skipped:'OUTSIDE_IST_MARKET_WINDOW',master};
  }
  const marketStatuses=await getUpstoxExchangeStatus(env);
  if(!marketStatuses||!Object.values(marketStatuses).some(x=>x==='NORMAL_OPEN')){
    const reason='SKIPPED: UPSTOX_EXCHANGE_MARKET_CLOSED_OR_STATUS_UNAVAILABLE';
    await db.prepare('UPDATE market_scan_state SET last_error=? WHERE id=1').bind(reason).run();
    return {skipped:'UPSTOX_EXCHANGE_MARKET_CLOSED_OR_STATUS_UNAVAILABLE',master};
  }
  const state=await db.prepare('SELECT cursor,universe_count,cycle_number FROM market_scan_state WHERE id=1').first();
  const total=Number(state?.universe_count||0);
  if(!total)return {skipped:'UNIVERSE_EMPTY'};
  const cursor=Number(state?.cursor||0);
  const page=await db.prepare('SELECT instrument_key,symbol,exchange,underlying_key FROM market_universe ORDER BY instrument_key LIMIT 500 OFFSET ?').bind(cursor).all();
  const cashRows=page.results||[];
  if(!cashRows.length){await db.prepare('UPDATE market_scan_state SET cursor=0,cycle_number=cycle_number+1,last_cycle_completed_at=? WHERE id=1').bind(now).run();return {scanned:0,cycleCompleted:true};}
  const underlying=[...new Set(cashRows.map(x=>x.underlying_key))];
  const futures=[];
  for(const group of chunks(underlying,90)){
    const marks=group.map(()=>'?').join(',');
    const q=await db.prepare(`SELECT instrument_key,underlying_key FROM market_futures WHERE expiry>? AND underlying_key IN (${marks}) ORDER BY expiry`).bind(now,...group).all();
    futures.push(...(q.results||[]));
  }
  const futureByUnderlying=new Map();
  for(const f of futures)if(!futureByUnderlying.has(f.underlying_key))futureByUnderlying.set(f.underlying_key,f.instrument_key);
  const futureKeys=[...new Set([...futureByUnderlying.values()])];
  const quoteKeys=[...cashRows.map(x=>x.instrument_key),...futureKeys,...MARKET_INDEX_KEYS];
  const quoteMap=new Map();
  for(const group of chunks([...new Set(quoteKeys)],500)){
    const got=await fetchUpstoxFullQuotes(env,group);for(const [k,v] of got)quoteMap.set(k,v);
  }
  const combined=cashRows.map(row=>({cash:{...(quoteMap.get(row.instrument_key)||{}),instrumentKey:row.instrument_key,symbol:row.symbol,exchange:row.exchange},future:quoteMap.get(futureByUnderlying.get(row.underlying_key))||null}));
  const candidates=buildOperatorCandidates(combined);
  const statements=[];
  for(const row of cashRows){
    const q=quoteMap.get(row.instrument_key);if(!q)continue;
    const f=quoteMap.get(futureByUnderlying.get(row.underlying_key))||null;
    statements.push(db.prepare('INSERT INTO market_scan_quotes(instrument_key,symbol,exchange,last_price,prev_close,volume,oi,previous_oi,future_oi,future_previous_oi,quote_timestamp,scanned_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(instrument_key) DO UPDATE SET symbol=excluded.symbol,exchange=excluded.exchange,last_price=excluded.last_price,prev_close=excluded.prev_close,volume=excluded.volume,oi=excluded.oi,previous_oi=excluded.previous_oi,future_oi=excluded.future_oi,future_previous_oi=excluded.future_previous_oi,quote_timestamp=excluded.quote_timestamp,scanned_at=excluded.scanned_at').bind(row.instrument_key,row.symbol,row.exchange,q.lastPrice,q.prevClose,q.volume,q.oi,q.previousOi,f?.oi??null,f?.previousOi??null,q.timestamp,now));
  }
  for(const group of chunks(statements,100))await db.batch(group);
  const next=cursor+cashRows.length;
  const wrapped=next>=total;
  await db.prepare('UPDATE market_scan_state SET cursor=?,last_batch_at=?,last_cycle_completed_at=CASE WHEN ?=1 THEN ? ELSE last_cycle_completed_at END,cycle_number=cycle_number+? ,last_error=? WHERE id=1').bind(wrapped?0:next,now,wrapped?1:0,now,wrapped?1:0,'').run();
  const istNow=new Date(now+19800000);const sessionStart=Date.UTC(istNow.getUTCFullYear(),istNow.getUTCMonth(),istNow.getUTCDate())-19800000;
  // Build a true whole-universe turnover percentile only after every cash-equity page has been scanned.
  let cycleCandidates=[];
  if(wrapped){
    const all=await db.prepare('SELECT instrument_key,symbol,exchange,last_price,prev_close,volume,future_oi,future_previous_oi FROM market_scan_quotes WHERE scanned_at>=?').bind(sessionStart).all();
    const fullRows=(all.results||[]).map(x=>({cash:{instrumentKey:x.instrument_key,symbol:x.symbol,exchange:x.exchange,lastPrice:x.last_price,prevClose:x.prev_close,volume:x.volume},future:x.future_oi!==null&&x.future_previous_oi!==null?{oi:x.future_oi,previousOi:x.future_previous_oi}:null}));
    cycleCandidates=buildOperatorCandidates(fullRows).filter(x=>x.status==='CANDIDATE').slice(0,100);
    const writes=[db.prepare('DELETE FROM market_shortlist')];
    for(const c of cycleCandidates)writes.push(db.prepare('INSERT INTO market_shortlist(instrument_key,symbol,exchange,score,status,pattern,price_change_pct,oi_change_pct,turnover,reasons_json,last_price,volume,future_oi,future_previous_oi,quote_at,updated_at,expires_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)').bind(c.instrumentKey,c.symbol,c.exchange,c.score,c.status,c.operator.pattern,c.operator.priceChangePct,c.operator.oiChangePct,c.turnover,JSON.stringify([c.liquid?'TOP_30_PERCENT_TURNOVER':'TURNOVER_RANK',c.operator.pattern]),c.lastPrice,c.volume,fullRows.find(x=>x.cash.instrumentKey===c.instrumentKey)?.future?.oi??null,fullRows.find(x=>x.cash.instrumentKey===c.instrumentKey)?.future?.previousOi??null,null,now,now+60*60*1000));
    for(const group of chunks(writes,100))await db.batch(group);
  }
  // Keep the selected candidates fresh every Cron run; do not rescan the whole universe for monitoring.
  const watch=await db.prepare('SELECT s.instrument_key,s.symbol,s.exchange,u.underlying_key FROM market_shortlist s JOIN market_universe u ON u.instrument_key=s.instrument_key WHERE s.expires_at>? ORDER BY s.score DESC LIMIT 100').bind(now).all();
  const watchRows=watch.results||[];
  if(watchRows.length){
    const under=[...new Set(watchRows.map(x=>x.underlying_key))], fMap=new Map();
    for(const group of chunks(under,90)){const q=await db.prepare(`SELECT instrument_key,underlying_key FROM market_futures WHERE expiry>? AND underlying_key IN (${group.map(()=>'?').join(',')}) ORDER BY expiry`).bind(now,...group).all();for(const f of q.results||[])if(!fMap.has(f.underlying_key))fMap.set(f.underlying_key,f.instrument_key)}
    const keys=[...new Set([...watchRows.map(x=>x.instrument_key),...fMap.values()])];const fresh=new Map();for(const group of chunks(keys,500)){const got=await fetchUpstoxFullQuotes(env,group);for(const [k,v] of got)fresh.set(k,v)}
    const monitorRows=watchRows.map(w=>({w,c:fresh.get(w.instrument_key),f:fresh.get(fMap.get(w.underlying_key))})).filter(x=>x.c);
    const ranked=buildOperatorCandidates(monitorRows.map(x=>({cash:{...x.c,instrumentKey:x.w.instrument_key,symbol:x.w.symbol,exchange:x.w.exchange},future:x.f})));
    const rankByKey=new Map(ranked.map(x=>[x.instrumentKey,x]));const updates=[];
    for(const x of monitorRows){const c=x.c,f=x.f,rank=rankByKey.get(x.w.instrument_key);if(!rank)continue;const op=rank.operator;const nextStatus=rank.status==='CANDIDATE'?'CANDIDATE':(op.status==='N/A'?'WAIT':'DATA_READY');updates.push(db.prepare('UPDATE market_shortlist SET score=?,last_price=?,volume=?,future_oi=?,future_previous_oi=?,quote_at=?,price_change_pct=?,oi_change_pct=?,pattern=?,status=?,turnover=?,updated_at=?,expires_at=? WHERE instrument_key=?').bind(rank.score,c.lastPrice,c.volume,f?.oi??null,f?.previousOi??null,c.timestamp,op.priceChangePct,op.oiChangePct,op.pattern,nextStatus,rank.turnover,now,now+60*60*1000,x.w.instrument_key));}
    for(const group of chunks(updates,100))await db.batch(group);
  }
  // Breadth is calculated over quotes refreshed in today's IST session, not yesterday's cached rows.
  const all=await db.prepare('SELECT instrument_key,last_price,prev_close FROM market_scan_quotes WHERE scanned_at>=?').bind(sessionStart).all();
  const breadthRows=(all.results||[]).map(x=>({lastPrice:x.last_price,prevClose:x.prev_close}));
  const indexQuotes=new Map(MARKET_INDEX_KEYS.map(k=>[k,quoteMap.get(k)]).filter(x=>x[1]));
  if(indexQuotes.size<2){const extra=await fetchUpstoxFullQuotes(env,MARKET_INDEX_KEYS);for(const [k,v] of extra)indexQuotes.set(k,v);}
  const mood=calculateMarketMood(indexQuotes,breadthRows);
  await db.prepare('INSERT INTO market_mood(id,mood,score,details_json,checked_at) VALUES(1,?,?,?,?) ON CONFLICT(id) DO UPDATE SET mood=excluded.mood,score=excluded.score,details_json=excluded.details_json,checked_at=excluded.checked_at').bind(mood.mood,mood.score,JSON.stringify(mood),now).run();
  await db.prepare('DELETE FROM market_shortlist WHERE expires_at<?').bind(now).run();
  return {scanned:cashRows.length,universeCount:total,cursor:wrapped?0:next,cycleCompleted:wrapped,candidateCount:cycleCandidates.length,monitored:watchRows.length,mood:mood.mood,master,...(wrapped?{cycleNumber:Number(state?.cycle_number||0)+1}:{})};
}

async function marketDiscoveryStatusRoute(req,env,h){
  if(req.method!=='GET')return json({ok:false,error:'method not allowed'},405,{...h,allow:'GET'});
  const who=await verifyGoogle(req,env);if(!who.ok)return json({ok:false,error:who.error,code:who.code||'AUTH_FAILED'},who.status,h);
  try{
    const db=env.AI_BOAT_DB;if(!db)return json({ok:false,error:'D1 binding missing'},503,h);
    const state=await db.prepare('SELECT cursor,universe_count,master_updated_at,last_batch_at,last_cycle_completed_at,cycle_number,last_error FROM market_scan_state WHERE id=1').first();
    const mood=await db.prepare('SELECT mood,score,details_json,checked_at FROM market_mood WHERE id=1').first();
    const shortlist=await db.prepare("SELECT instrument_key,symbol,exchange,score,status,pattern,price_change_pct,oi_change_pct,turnover,last_price,volume,future_oi,future_previous_oi,quote_at,updated_at FROM market_shortlist WHERE expires_at>? AND status='CANDIDATE' ORDER BY score DESC LIMIT 100").bind(Date.now()).all();
    return json({ok:true,source:'UPSTOX_FULL_MARKET_QUOTES_V3',state:state||null,mood:mood?{...mood,details:(()=>{try{return JSON.parse(mood.details_json)}catch{return {}}})()}:null,shortlist:shortlist.results||[],limits:{quoteBatchSize:500,oneBatchPerCron:true,autoOrderExecution:false,liveTrading:'LOCKED'},note:'Market discovery scans one 500-instrument cash-equity batch per Cron run. It does not place orders. OI is N/A when no valid nearest futures quote is available.'},200,h);
  }catch(e){console.error('[AI-BOAT MARKET] status_failed',{message:errMsg(e)});return json({ok:false,error:'Market discovery status unavailable; apply migration 0003 and retry'},503,h);}
}


export async function runFullMarketHistoricalAnalysis(env) {
  const db=env.AI_BOAT_DB, now=Date.now();
  if(!db)return {skipped:'D1_BINDING_MISSING'};
  if(!isIndiaMarketWindow(now)){
    const reason='SKIPPED: OUTSIDE_IST_MARKET_WINDOW';
    await db.prepare('UPDATE market_analysis_state SET last_error=? WHERE id=1').bind(reason).run();
    return {skipped:'OUTSIDE_IST_MARKET_WINDOW'};
  }
  const marketStatuses=await getUpstoxExchangeStatus(env);
  if(!marketStatuses||!Object.values(marketStatuses).some(x=>x==='NORMAL_OPEN')){
    const reason='SKIPPED: UPSTOX_EXCHANGE_MARKET_CLOSED_OR_STATUS_UNAVAILABLE';
    await db.prepare('UPDATE market_analysis_state SET last_error=? WHERE id=1').bind(reason).run();
    return {skipped:'UPSTOX_EXCHANGE_MARKET_CLOSED_OR_STATUS_UNAVAILABLE'};
  }
  const batch=await db.prepare(`SELECT s.instrument_key,s.symbol,s.exchange,s.score FROM market_shortlist s LEFT JOIN market_analysis_results r ON r.instrument_key=s.instrument_key WHERE s.expires_at>? AND s.status='CANDIDATE' AND (r.checked_at IS NULL OR r.checked_at<?) ORDER BY CASE WHEN r.checked_at IS NULL THEN 0 ELSE 1 END ASC,r.checked_at ASC,s.score DESC LIMIT 5`).bind(now,now-15*60*1000).all();
  const candidates=batch.results||[];
  if(!candidates.length)return {analyzed:0,skipped:'NO_DUE_SHORTLIST_CANDIDATES'};
  const keys=candidates.map(x=>x.instrument_key);
  const provider=await fetchAnalyzerProviderData(env,keys).catch(()=>({news:{},earnings:{},shareholding:{},newsError:'Provider request failed',fundamentalsError:'Provider request failed'}));
  const quotes=await fetchUpstoxFullQuotes(env,keys).catch(()=>new Map());
  let analyzed=0;
  for(const item of candidates){
    const key=item.instrument_key, quote=quoteForAnalyzer(quotes.get(key),now);
    const settled=await Promise.allSettled([
      fetchHistoricalCandlesV3(env,key,'minutes',5,now),
      fetchHistoricalCandlesV3(env,key,'minutes',15,now),
      fetchHistoricalCandlesV3(env,key,'hours',1,now)
    ]);
    const candles5m=settled[0].status==='fulfilled'?settled[0].value:[];
    const candles15m=settled[1].status==='fulfilled'?settled[1].value:[];
    const candles1h=settled[2].status==='fulfilled'?settled[2].value:[];
    const symbol=item.symbol||key;
    const technical=evaluateAnalyzer({instrumentKey:key,symbol,candles:candles5m,quote,timeframe:5,now});
    const confirmation=evaluateMultiTimeframeConfirmation({candles5m,candles15m,candles1h,technicalStatus:technical.status,technicalDirection:technical.direction});
    const disclosures={
      news:provider.news||{}, earnings:provider.earnings||{},
      shareholding:provider.shareholding?.[key]||[], insider:[],
      newsError:provider.newsError, fundamentalsError:provider.fundamentalsError
    };
    const tools=run13Tools({instrumentKey:key,candles:candles5m,quote,technical,paperState:null,disclosures,timeframeConfirmation:confirmation,now});
    const fetchErrors=settled.map((x,i)=>x.status==='rejected'?['5m','15m','1H'][i]+': '+errMsg(x.reason):null).filter(Boolean);
    const result={...tools,technical,marketDiscovery:{score:item.score,source:'UPSTOX_FULL_MARKET_QUOTES_V3'},historical:{source:'UPSTOX_HISTORICAL_CANDLE_V3',timeframes:{'5m':{count:candles5m.length,error:fetchErrors.find(x=>x.startsWith('5m'))||null},'15m':{count:candles15m.length,error:fetchErrors.find(x=>x.startsWith('15m'))||null},'1H':{count:candles1h.length,error:fetchErrors.find(x=>x.startsWith('1H'))||null}},partialCandlesExcluded:true},checkedAt:now};
    const status=confirmation.status==='PASS'&&tools.status==='CANDIDATE'?'CANDIDATE':'WAIT';
    await db.prepare(`INSERT INTO market_analysis_results(instrument_key,symbol,exchange,score,status,direction,confirmation_status,result_json,checked_at,source) VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(instrument_key) DO UPDATE SET symbol=excluded.symbol,exchange=excluded.exchange,score=excluded.score,status=excluded.status,direction=excluded.direction,confirmation_status=excluded.confirmation_status,result_json=excluded.result_json,checked_at=excluded.checked_at,source=excluded.source`).bind(key,symbol,item.exchange,item.score,status,status==='CANDIDATE'?tools.direction:'NONE',confirmation.status,JSON.stringify(result),now,'UPSTOX_V3_HISTORICAL').run();
    const runId='FM2-'+now+'-'+key.replace('|','-');
    const toolWrites=(tools.tools||[]).map((tool,index)=>db.prepare(`INSERT OR IGNORE INTO market_tool_results(run_id,instrument_key,symbol,tool_name,tool_index,status,bucket,checked_at,mode,result_json) VALUES(?,?,?,?,?,?,?,?,?,?)`).bind(runId,key,symbol,String(tool.name||'Unknown Tool'),index+1,String(tool.status||'OTHER'),mapMarketToolBucket(tool.status),now,'FULL_MARKET_PHASE_2',JSON.stringify(tool)));
    for(const group of chunks(toolWrites,100)) if(group.length) await db.batch(group);
    analyzed++;
  }
  await db.prepare('UPDATE market_analysis_state SET last_batch_at=?,last_error=?,analyzed_count=analyzed_count+? WHERE id=1').bind(now,'',analyzed).run();
  return {analyzed,requested:candidates.length,maxPerCron:5,source:'UPSTOX_HISTORICAL_CANDLE_V3',liveTrading:'OFF_LOCKED'};
}

async function marketAnalysisStatusRoute(req,env,h){
  if(req.method!=='GET')return json({ok:false,error:'method not allowed'},405,{...h,allow:'GET'});
  const who=await verifyGoogle(req,env);if(!who.ok)return json({ok:false,error:who.error,code:who.code||'AUTH_FAILED'},who.status,h);
  try{
    const db=env.AI_BOAT_DB;if(!db)return json({ok:false,error:'D1 binding missing'},503,h);
    const state=await db.prepare('SELECT last_batch_at,last_error,analyzed_count FROM market_analysis_state WHERE id=1').first();
    const rows=await db.prepare('SELECT r.instrument_key,r.symbol,r.exchange,r.score,r.status,r.direction,r.confirmation_status,r.result_json,r.checked_at,r.source FROM market_analysis_results r JOIN market_shortlist s ON s.instrument_key=r.instrument_key WHERE s.expires_at>? ORDER BY r.score DESC,r.checked_at DESC LIMIT 100').bind(Date.now()).all();
    return json({ok:true,state:state||null,results:(rows.results||[]).map(x=>({...x,result:(()=>{try{return JSON.parse(x.result_json)}catch{return null}})()})),limits:{maxInstrumentsPerCron:5,liveTrading:'OFF_LOCKED',ordersPlaced:false},note:'Only completed 5m/15m/1H candles are used. Any missing/stale quote or unconfirmed timeframe remains WAIT.'},200,h);
  }catch(e){console.error('[AI-BOAT ANALYSIS] status_failed',{message:errMsg(e)});return json({ok:false,error:'Market analysis status unavailable; apply migration 0004'},503,h);}
}

async function runBackgroundScheduler(env) {
  const now = Date.now();
  if (!isIndiaMarketWindow(now)) return { skipped: 'OUTSIDE_IST_MARKET_WINDOW' };
  if (!env.FEED_HUB || !env.PAPER_HUB) return { skipped: 'REQUIRED_BINDING_MISSING' };
  const marketStatuses = await getUpstoxExchangeStatus(env);
  if (!marketStatuses || !Object.values(marketStatuses).some(status => status === 'NORMAL_OPEN')) return { skipped: 'UPSTOX_EXCHANGE_MARKET_CLOSED_OR_STATUS_UNAVAILABLE' };
  const feed = env.FEED_HUB.getByName('main');
  const subsResp = await feed.fetch('https://hub/analyzer-snapshot');
  if (!subsResp.ok) return { skipped: 'FEED_SUBSCRIPTIONS_UNAVAILABLE' };
  const subs = await subsResp.json();
  const owners = Array.isArray(subs.owners) ? subs.owners : [];
  const scanned = [];
  for (const owner of owners) {
    const ownerSub = String(owner.ownerSub || '');
    if (!ownerSub || ownerSub.length > 255) continue;
    const keys = filterKeysForOpenExchanges((Array.isArray(owner.keys) ? owner.keys : []).filter(validPaperKey), marketStatuses).slice(0, 12);
    if (!keys.length) continue;
    scanned.push(await runOwnerBackgroundScan(env, ownerSub, keys, feed));
  }
  return { scannedOwners: scanned.length, scannedInstruments: scanned.reduce((n, x) => n + x.scanned, 0), at: now };
}


export default {
  async scheduled(controller, env, ctx) {
    const startedAt=Date.now();
    const marketTask=runFullMarketDiscovery(env).catch(async e=>{try{if(env.AI_BOAT_DB)await env.AI_BOAT_DB.prepare('UPDATE market_scan_state SET last_error=? WHERE id=1').bind(errMsg(e)).run();}catch(_){}throw e;});
    const analysisTask=runFullMarketHistoricalAnalysis(env).catch(async e=>{try{if(env.AI_BOAT_DB)await env.AI_BOAT_DB.prepare('UPDATE market_analysis_state SET last_error=? WHERE id=1').bind(errMsg(e)).run();}catch(_){}throw e;});
    const tasks=[['legacy_background',()=>runBackgroundScheduler(env)],['full_market_discovery',()=>marketTask],['historical_13_tools',()=>analysisTask]];
    ctx.waitUntil(Promise.allSettled(tasks.map(([,run])=>run())).then(results=>{
      const summary=results.map((r,i)=>({task:tasks[i][0],status:r.status,result:r.status==='fulfilled'?r.value?.skipped||r.value?.scanned||r.value?.analyzed||'completed':undefined,error:r.status==='rejected'?errMsg(r.reason):undefined}));
      for(const x of results)if(x.status==='rejected')console.error('[AI-BOAT CRON] task failed safely',{message:errMsg(x.reason)});
      console.log('[AI-BOAT CRON] invocation completed',{durationMs:Date.now()-startedAt,tasks:summary,liveTrading:'OFF_LOCKED',ordersPlaced:false});
    }));
  },
  async fetch(req, env) {
    const url = new URL(req.url), p = url.pathname, h = cors(req, env);
    try {
      if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers: h });
      if (p === '/health') return json({ ok: true, worker: 'ai-boat', time: new Date().toISOString() }, 200, h);
      if (p === '/test') return new Response(TEST_PAGE, { headers: { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'content-security-policy': "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self' wss:" } });
      if (p === '/api/auth/google' || p === '/api/cloud/snapshot' || p === '/api/cloud/clear') return cloudRoute(req, env, p, h);
      if (p === '/api/market/discovery/status') return marketDiscoveryStatusRoute(req,env,h);
      if (p === '/api/market/analysis/status') return marketAnalysisStatusRoute(req,env,h);
      if (p === '/api/analyzer/performance') return analyzerPerformanceRoute(req, env, url, h);
      if (p === '/api/analyzer/evaluate') return analyzerRoute(req, env, url, h);
      if (p === '/api/analyzer/auto-scan') return analyzerAutoScanRoute(req, env, h);
      if (p === '/api/analyzer/background-results') {
        if (req.method !== 'GET') return json({ ok:false, error:'method not allowed' },405,{...h,allow:'GET'});
        const who = await verifyGoogle(req, env); if (!who.ok) return json({ok:false,error:who.error,code:who.code||'AUTH_FAILED'},who.status,h);
        const feed = env.FEED_HUB.getByName('main'); const r = await feed.fetch('https://hub/analyzer-results?ownerSub='+encodeURIComponent(who.sub));
        return new Response(r.body,{status:r.status,headers:{...Object.fromEntries(r.headers),...h}});
      }
      if (p === '/api/user/client-key') return clientKeyRoute(req, env, h);
      if (p.startsWith('/api/paper/')) return paperRoute(req, env, url, h);
      if (!env.CLIENT_KEY || env.CLIENT_KEY.length < 16) return json({ error: 'CLIENT_KEY secret is missing or shorter than 16 characters; refusing all protected routes' }, 503, h);
      if (!await authorized(req, url, env)) return json({ error: 'unauthorized' }, 401, h);
      const hub = env.FEED_HUB.getByName('main');
      if (p === '/ws') {
        if (req.headers.get('Upgrade') !== 'websocket') return new Response('expected websocket upgrade', { status: 426 });
        const o = req.headers.get('Origin');
        if (o && o !== url.origin && o !== env.ALLOWED_ORIGIN) return new Response('origin not allowed', { status: 403 });
        return hub.fetch(new Request('https://hub/ws', { headers: { Upgrade: 'websocket' } }));
      }
      if (p === '/api/secret-check') return json({ upstoxAnalyticsTokenPresent: Boolean(String(env.AI_BOAT_UPSTOX_ANALYTICS_TOKEN || '').trim()), clientKeyPresent: true, allowedOriginSet: Boolean(env.ALLOWED_ORIGIN) }, 200, h);
      if (p === '/api/status') return hub.fetch('https://hub/status');
      if (p === '/api/history') return handleHistory(req, url, env, h);
      if (p === '/api/test/authorize') { const a = await upstoxAuthorize(env); return json({ ok: a.ok, kind: a.kind || null, message: a.ok ? 'Upstox accepted the Analytics Token (authorized URL received; not shown because it is single-use)' : a.message }, a.ok ? 200 : 502, h); }
      if (p === '/api/test/connect' && req.method === 'POST') return hub.fetch(new Request('https://hub/connect', { method: 'POST' }));
      if (p === '/api/test/reconnect' && req.method === 'POST') return hub.fetch(new Request('https://hub/reconnect', { method: 'POST' }));
      if (p === '/api/test/decode') { const r = selfTest(fixtures); return json({ pass: r.every(x => x.pass), results: r }, 200, h); }
      return json({ error: 'not found' }, 404, h);
    } catch (e) { return json({ error: 'internal error' }, 500, h); }
  },
};

export { PaperHub };

export class FeedHub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.up = null; this.state = 'DISCONNECTED'; this.err = null; this.attempt = 0; this.nextAt = 0; this.lastMsg = 0; this.idleSince = 0;
    this.connecting = null; this.upKeys = new Map(); this.segments = {}; this.closing = new WeakSet();
    this.paperSubs = new Map(); this.analyzerSubs = new Map(); this.tickCache = new Map();
    this.ready = this.ctx.blockConcurrencyWhile(async () => {
      const saved = await this.ctx.storage.get('paper_subscriptions');
      if (Array.isArray(saved)) this.paperSubs = new Map(saved.filter(x => Array.isArray(x) && typeof x[0] === 'string' && Array.isArray(x[1])).map(([owner, keys]) => [owner, new Set(keys.filter(k => typeof k === 'string' && INSTRUMENT_KEY_RE.test(k)))]).filter(([, keys]) => keys.size));
      const analyzerSaved = await this.ctx.storage.get('analyzer_subscriptions');
      if (Array.isArray(analyzerSaved)) this.analyzerSubs = new Map(analyzerSaved.filter(x => Array.isArray(x) && typeof x[0] === 'string' && Array.isArray(x[1])).map(([owner, keys]) => [owner, keys.filter(k => typeof k === 'string' && INSTRUMENT_KEY_RE.test(k)).slice(0,12)]).filter(([, keys]) => keys.length));
    });
    this.stats = { frames: 0, ticks: 0, paperTickBatches: 0, dropped: 0, decodeErrors: 0, consecutive: 0 };
  }
  status() {
    const now = Date.now();
    return { state: this.state, live: this.state === 'LIVE', clients: this.ctx.getWebSockets().length, paperAccounts: this.paperSubs.size, paperKeys: [...this.paperSubs.values()].reduce((n, keys) => n + keys.size, 0), analyzerAccounts: this.analyzerSubs.size, analyzerKeys: [...this.analyzerSubs.values()].reduce((n, keys) => n + keys.length, 0), upstreamKeys: this.upKeys.size, segments: this.segments, lastMessageAgeMs: this.lastMsg ? now - this.lastMsg : null, reconnectAttempts: this.attempt, nextRetryInMs: this.nextAt > now ? this.nextAt - now : 0, lastError: this.err, stats: this.stats, note: 'LIVE means a real Upstox frame was decoded recently. It does not mean the market is open; see segments.' };
  }
  setState(s) { if (this.state !== s) { this.state = s; this.broadcast({ type: 'status', status: this.status() }); } }

  async fetch(req) {
    await this.ready;
    const p = new URL(req.url).pathname;
    if (p === '/paper-keys') return this.updatePaperKeys(req);
    if (p === '/paper-snapshot') return json({ owners: [...this.paperSubs.entries()].map(([ownerSub, keys]) => ({ ownerSub, keys: [...keys] })) });
    if (p === '/analyzer-keys') return this.updateAnalyzerKeys(req);
    if (p === '/analyzer-clear') return this.clearAnalyzerData(req);
    if (p === '/analyzer-snapshot') return json({ owners: [...this.analyzerSubs.entries()].map(([ownerSub, keys]) => ({ ownerSub, keys })) });
    if (p === '/provider-cache') return this.providerCache(req);
    if (p === '/analyzer-results') return this.analyzerResults(req);
    if (p === '/ws') return this.acceptClient();
    if (p === '/status') return json(this.status());
    if (p === '/quote') { const key=new URL(req.url).searchParams.get('instrument_key')||''; if(!INSTRUMENT_KEY_RE.test(key))return json({ok:false,error:'invalid instrument key'},400); const hit=this.tickCache.get(key); if(!hit)return json({ok:false,error:'no validated tick for this instrument',quote:null},404); return json({ok:true,quote:hit}); }
    if (p === '/connect') { if (!this.up) { this.nextAt = 0; await this.connect(); } await this.waitFor(s => s === 'LIVE' || s === 'AUTH_FAILED' || s === 'DISCONNECTED', 12000); this.touchIdle(); return json(this.status()); }
    if (p === '/reconnect') { const before = this.attempt; this.restart('manual reconnect test'); await this.waitFor(s => s === 'LIVE' || s === 'AUTH_FAILED', 15000); this.touchIdle(); return json({ reconnected: this.state === 'LIVE', attemptsBefore: before, status: this.status() }); }
    return json({ error: 'not found' }, 404);
  }
  async clearAnalyzerData(req) {
    if (req.method !== 'POST') return json({ ok: false, error: 'method not allowed' }, 405);
    let body; try { body = await req.json(); } catch { return json({ ok: false, error: 'invalid JSON' }, 400); }
    const ownerSub = String(body?.ownerSub || '');
    if (!ownerSub || ownerSub.length > 255) return json({ ok: false, error: 'invalid owner' }, 400);
    this.analyzerSubs.delete(ownerSub);
    await this.ctx.storage.delete('analyzer_provider_cache:' + ownerSub);
    await this.ctx.storage.delete('analyzer_results:' + ownerSub);
    await this.ctx.storage.put('analyzer_subscriptions', [...this.analyzerSubs.entries()]);
    this.syncUpstream();
    this.armAlarm();
    return json({ ok: true, cleared: true });
  }
  async providerCache(req) {
    const url = new URL(req.url);
    if (req.method === 'GET') {
      const ownerSub = url.searchParams.get('ownerSub') || '';
      if (!ownerSub || ownerSub.length > 255) return json({ ok: false, error: 'invalid owner' }, 400);
      return json({ ok: true, cache: await this.ctx.storage.get('analyzer_provider_cache:' + ownerSub) || null });
    }
    if (req.method === 'POST') {
      let body; try { body = await req.json(); } catch { return json({ ok: false, error: 'invalid JSON' }, 400); }
      const ownerSub = String(body?.ownerSub || ''), cache = body?.cache;
      if (!ownerSub || ownerSub.length > 255 || !cache || !Number.isFinite(cache.checkedAt) || !cache.data || typeof cache.data !== 'object') return json({ ok: false, error: 'invalid provider cache' }, 400);
      await this.ctx.storage.put('analyzer_provider_cache:' + ownerSub, cache);
      return json({ ok: true });
    }
    return json({ ok: false, error: 'method not allowed' }, 405);
  }
  async updateAnalyzerKeys(req) {
    if (req.method !== 'POST') return json({ ok: false, error: 'method not allowed' }, 405);
    let body; try { body = await req.json(); } catch { return json({ ok: false, error: 'invalid JSON' }, 400); }
    const ownerSub = String(body?.ownerSub || ''), keys = body?.keys;
    if (!ownerSub || ownerSub.length > 255 || !Array.isArray(keys) || !keys.length || keys.length > 12 || keys.some(k => !validPaperKey(k)) || new Set(keys).size !== keys.length) return json({ ok: false, error: 'expected 1-12 unique verified instrument keys' }, 400);
    this.analyzerSubs.set(ownerSub, [...keys]);
    await this.ctx.storage.put('analyzer_subscriptions', [...this.analyzerSubs.entries()]);
    this.syncUpstream();
    if (isIndiaMarketWindow(Date.now()) && !this.up && !this.connecting && Date.now() >= this.nextAt) this.ensureUpstream();
    this.armAlarm();
    return json({ ok: true, keys: keys.length });
  }
  async analyzerResults(req) {
    const url = new URL(req.url);
    if (req.method === 'GET') {
      const ownerSub = url.searchParams.get('ownerSub') || '';
      if (!ownerSub || ownerSub.length > 255) return json({ ok: false, error: 'invalid owner' }, 400);
      const snapshot = await this.ctx.storage.get('analyzer_results:' + ownerSub);
      return json({ ok: true, snapshot: snapshot || null });
    }
    if (req.method === 'POST') {
      let body; try { body = await req.json(); } catch { return json({ ok: false, error: 'invalid JSON' }, 400); }
      const ownerSub = String(body?.ownerSub || ''), snapshot = body?.snapshot;
      if (!ownerSub || ownerSub.length > 255 || !snapshot || snapshot.ownerSub !== ownerSub || !Array.isArray(snapshot.results) || snapshot.results.length > 12) return json({ ok: false, error: 'invalid analyzer snapshot' }, 400);
      await this.ctx.storage.put('analyzer_results:' + ownerSub, snapshot);
      return json({ ok: true, checkedAt: snapshot.checkedAt });
    }
    return json({ ok: false, error: 'method not allowed' }, 405);
  }
  async updatePaperKeys(req) {
    if (req.method !== 'POST') return json({ ok: false, error: 'method not allowed' }, 405, { allow: 'POST' });
    let body; try { body = await req.json(); } catch (_) { return json({ ok: false, error: 'invalid JSON' }, 400); }
    const owner = String(body && body.ownerSub || '');
    const keys = body && body.keys;
    if (!owner || owner.length > 255 || !Array.isArray(keys) || keys.length > MAX_KEYS_PER_CLIENT || keys.some(k => !validPaperKey(k)))
      return json({ ok: false, error: 'invalid owner or paper instrument keys' }, 400);
    const unique = [...new Set(keys)];
    const previous = this.paperSubs.get(owner);
    if (unique.length) this.paperSubs.set(owner, new Set(unique)); else this.paperSubs.delete(owner);
    const desired = this.desired(), modes = [...desired.values()];
    if (desired.size > MAX_HUB_KEYS || modes.filter(mode => RANK[mode] >= RANK.full).length > MAX_HUB_FULL) {
      if (previous) this.paperSubs.set(owner, previous); else this.paperSubs.delete(owner);
      return json({ ok: false, error: 'paper subscriptions exceed shared Upstox feed limits' }, 429);
    }
    await this.ctx.storage.put('paper_subscriptions', [...this.paperSubs.entries()].map(([sub, set]) => [sub, [...set]]));
    this.syncUpstream();
    if (this.paperSubs.size && !this.up && !this.connecting && Date.now() >= this.nextAt) this.ensureUpstream();
    this.armAlarm();
    return json({ ok: true, keys: unique.length, accounts: this.paperSubs.size, upstreamKeys: this.desired().size });
  }
  async waitFor(pred, ms) { const end = Date.now() + ms; while (Date.now() < end) { await new Promise(r => setTimeout(r, 250)); if (pred(this.state) && this.state !== 'CONNECTING') return; } }
  touchIdle() { if (!this.ctx.getWebSockets().length && !this.idleSince) this.idleSince = Date.now(); this.armAlarm(); }

  acceptClient() {
    if (this.ctx.getWebSockets().length >= MAX_CLIENTS) return new Response('too many clients', { status: 503 });
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ keys: {} });
    this.idleSince = 0;
    this.ensureUpstream(); this.armAlarm();
    server.send(JSON.stringify({ type: 'hello', status: this.status() }));
    return new Response(null, { status: 101, webSocket: client });
  }
  async webSocketMessage(ws, msg) {
    this.ensureUpstream(); this.armAlarm();
    let m; try { if (typeof msg !== 'string' || msg.length > 20000) throw 0; m = JSON.parse(msg); } catch (e) { return this.reply(ws, { type: 'error', error: 'send small JSON text messages' }); }
    if (m.op === 'ping') return this.reply(ws, { type: 'pong', ts: Date.now() });
    if (m.op === 'status') return this.reply(ws, { type: 'status', status: this.status() });
    if (m.op === 'subscribe' || m.op === 'unsubscribe') return this.changeSubs(ws, m);
    this.reply(ws, { type: 'error', error: 'unknown op' });
  }
  async webSocketClose(ws, code) { try { ws.close(code >= 1000 && code < 5000 && ![1004, 1005, 1006, 1015].includes(code) ? code : 1000); } catch (e) { /* already closed */ } this.syncUpstream(); this.touchIdle(); }
  async webSocketError(ws) { try { ws.close(1011, 'error'); } catch (e) { /* ignore */ } this.syncUpstream(); this.touchIdle(); }
  reply(ws, o) { try { ws.send(JSON.stringify(o)); } catch (e) { /* closed */ } }

  clientKeys() { return this.ctx.getWebSockets().map(w => [w, (w.deserializeAttachment() || {}).keys || {}]); }
  desired(skip) {
    const d = new Map();
    for (const [w, ks] of this.clientKeys()) { if (w === skip) continue; for (const [k, mode] of Object.entries(ks)) if (!d.has(k) || RANK[mode] > RANK[d.get(k)]) d.set(k, mode); }
    for (const keys of this.paperSubs.values()) for (const k of keys) if (!d.has(k) || RANK.full > RANK[d.get(k)]) d.set(k, 'full');
    if (isIndiaMarketWindow(Date.now())) for (const keys of this.analyzerSubs.values()) for (const k of keys) if (!d.has(k)) d.set(k, 'ltpc');
    return d;
  }
  changeSubs(ws, m) {
    const keys = Array.isArray(m.instrumentKeys) ? m.instrumentKeys.slice(0, 500) : null;
    if (!keys || !keys.length) return this.reply(ws, { type: 'error', error: 'instrumentKeys must be a non-empty array' });
    const att = ws.deserializeAttachment() || { keys: {} }, cur = { ...att.keys }, accepted = [], rejected = [];
    if (m.op === 'unsubscribe') { for (const k of keys) if (k in cur) { delete cur[k]; accepted.push(k); } }
    else {
      const mode = m.mode || 'ltpc';
      if (!(mode in RANK) || (mode === 'full_d30' && this.env.UPSTOX_PLUS !== 'true')) return this.reply(ws, { type: 'error', error: 'mode must be ltpc, option_greeks or full (full_d30 needs Upstox Plus and UPSTOX_PLUS=true)' });
      const others = this.desired(ws);
      for (const k of keys) {
        if (typeof k !== 'string' || !INSTRUMENT_KEY_RE.test(k)) { rejected.push({ key: String(k).slice(0, 60), reason: 'invalid instrument key' }); continue; }
        const next = { ...cur, [k]: mode }, merged = new Map(others); for (const [kk, mm] of Object.entries(next)) if (!merged.has(kk) || RANK[mm] > RANK[merged.get(kk)]) merged.set(kk, mm);
        const vals = [...merged.values()];
        if (Object.keys(next).length > MAX_KEYS_PER_CLIENT) { rejected.push({ key: k, reason: 'per-client limit ' + MAX_KEYS_PER_CLIENT }); continue; }
        if (merged.size > MAX_HUB_KEYS || vals.filter(v => RANK[v] >= 2).length > MAX_HUB_FULL || vals.filter(v => v === 'full_d30').length > MAX_D30) { rejected.push({ key: k, reason: 'subscription limit reached' }); continue; }
        cur[k] = mode; accepted.push(k);
      }
    }
    att.keys = cur; ws.serializeAttachment(att);
    this.syncUpstream();
    this.reply(ws, { type: m.op === 'subscribe' ? 'subscribed' : 'unsubscribed', mode: m.mode || 'ltpc', accepted, rejected, total: Object.keys(cur).length });
  }
  send(o) { if (this.up) { try { this.up.send(new TextEncoder().encode(JSON.stringify(o))); return true; } catch (e) { this.err = 'send failed: ' + errMsg(e); } } return false; }
  syncUpstream() {
    if (!this.up) return;
    const want = this.desired(), add = {}, chg = {}, rem = [];
    for (const [k, mode] of want) { if (!this.upKeys.has(k)) (add[mode] = add[mode] || []).push(k); else if (this.upKeys.get(k) !== mode) (chg[mode] = chg[mode] || []).push(k); }
    for (const k of this.upKeys.keys()) if (!want.has(k)) rem.push(k);
    const batch = (method, mode, ks) => { for (let i = 0; i < ks.length; i += 100) { const part = ks.slice(i, i + 100); if (this.send({ guid: crypto.randomUUID().replace(/-/g, '').slice(0, 20), method, data: mode ? { mode, instrumentKeys: part } : { instrumentKeys: part } })) for (const k of part) { if (method === 'unsub') this.upKeys.delete(k); else this.upKeys.set(k, mode); } } };
    if (rem.length) batch('unsub', null, rem);
    for (const [mode, ks] of Object.entries(add)) batch('sub', mode, ks);
    for (const [mode, ks] of Object.entries(chg)) batch('change_mode', mode, ks);
  }

  ensureUpstream() { if (!this.up && !this.connecting && Date.now() >= this.nextAt) this.connect(); }
  connect() { if (!this.connecting) this.connecting = this.doConnect().finally(() => { this.connecting = null; }); return this.connecting; }
  async doConnect() {
    this.setState('CONNECTING');
    const a = await upstoxAuthorize(this.env);
    if (!a.ok) return this.fail(a.kind, a.message);
    try {
      const resp = await fetch(a.uri.replace(/^wss:/, 'https:'), { headers: { Upgrade: 'websocket' } });
      const ws = resp.webSocket;
      if (!ws) throw new Error('Upstox did not upgrade the connection (HTTP ' + resp.status + ')');
      ws.binaryType = 'arraybuffer'; ws.accept();
      this.up = ws; this.upKeys.clear(); this.lastMsg = 0; this.stats.consecutive = 0;
      ws.addEventListener('message', ev => this.onUpstream(ev.data));
      ws.addEventListener('close', ev => { if (this.up !== ws) return; this.up = null; this.upKeys.clear(); const why=this.closing.has(ws)?null:('upstream closed · code '+ev.code+' · '+String(ev.reason||'no reason').slice(0,120)+(ev.wasClean?' · clean':' · unclean')); if(why)console.warn('[AI-BOAT FEED] upstream_close', {code:ev.code,reason:String(ev.reason||'').slice(0,120),wasClean:!!ev.wasClean,attempt:this.attempt,upstreamKeys:this.upKeys.size}); this.fail('net',why); });
      ws.addEventListener('error', ev => { this.err = 'upstream socket error'; console.error('[AI-BOAT FEED] upstream_error', {state:this.state,attempt:this.attempt,upstreamKeys:this.upKeys.size,eventType:ev&&ev.type||'error'}); });
      this.setState('CONNECTED'); this.err = null;
      this.syncUpstream();
    } catch (e) { this.fail('net', 'upstream connect failed: ' + errMsg(e)); }
  }
  fail(kind, message) {
    if (message) this.err = message;
    this.up = null;
    this.setState(kind === 'auth' ? 'AUTH_FAILED' : 'DISCONNECTED');
    this.attempt++;
    let d = Math.min(300000, 2000 * 2 ** Math.min(this.attempt, 8));
    if (kind === 'auth' || kind === 'config') d = 600000; else if (kind === 'rate') d = Math.max(d, 60000);
    this.nextAt = Date.now() + d * (0.85 + Math.random() * 0.3);
    this.armAlarm();
  }
  closeUp(reason) { const ws = this.up; this.up = null; this.upKeys.clear(); if (ws) { this.closing.add(ws); try { ws.close(1000, reason); } catch (e) { /* ignore */ } } }
  restart(reason) { this.closeUp(reason); this.nextAt = 0; this.setState('DISCONNECTED'); this.connect(); }

  onUpstream(data) {
    if (typeof data === 'string') { this.err = 'unexpected text frame from upstream'; return; }
    let resp;
    try { resp = decodeFeedResponse(new Uint8Array(data)); }
    catch (e) { this.stats.decodeErrors++; this.stats.consecutive++; this.err = 'decode error: ' + errMsg(e); if (this.stats.consecutive >= 10) this.restart('too many decode errors'); return; }
    this.stats.consecutive = 0; this.stats.frames++; this.lastMsg = Date.now();
    if (this.state !== 'LIVE') { this.attempt = 0; this.setState('LIVE'); }
    const n = normalize(resp); this.stats.dropped += n.dropped;
    for (const [key,tick] of Object.entries(n.ticks||{})) { if (Number.isFinite(tick.ltp)&&tick.ltp>0&&Number.isFinite(tick.ltt)&&tick.ltt>0) { this.tickCache.set(key,{...tick,receivedAt:Date.now()}); } }
    while(this.tickCache.size>2000)this.tickCache.delete(this.tickCache.keys().next().value);
    if (n.type === 'market_info') { this.segments = n.segments; this.broadcast({ type: 'market_info', ts: n.ts, segments: n.segments, source: 'UPSTOX_V3' }); return; }
    if (!n.count) return;
    this.stats.ticks += n.count;
    for (const [w, ks] of this.clientKeys()) {
      const data = {}; let c = 0; for (const k of Object.keys(n.ticks)) if (k in ks) { data[k] = n.ticks[k]; c++; }
      if (c) this.reply(w, { type: 'tick', source: 'UPSTOX_V3', ts: n.ts, receivedAt: Date.now(), data });
    }
    // Server-side PaperHub receives the same validated Upstox ticks even when no
    // dashboard WebSocket is open. Never forward unrequested instruments.
    for (const [ownerSub, keys] of this.paperSubs) {
      const data = {}; for (const k of Object.keys(n.ticks)) if (keys.has(k)) data[k] = n.ticks[k];
      if (!Object.keys(data).length) continue;
      const stub = this.env.PAPER_HUB.getByName('owner-' + ownerSub);
      const work = stub.fetch(new Request('https://paper/ticks', {
        method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ data, source: 'UPSTOX_V3', receivedAt: Date.now() })
      })).then(r => { if (!r.ok) console.error('[AI-BOAT PAPER] tick_forward_failed', { status: r.status, keys: Object.keys(data).length }); else this.stats.paperTickBatches++; })
        .catch(e => console.error('[AI-BOAT PAPER] tick_forward_error', { message: errMsg(e), keys: Object.keys(data).length }));
      if (this.ctx.waitUntil) this.ctx.waitUntil(work); else work.catch(() => {});
    }
  }
  broadcast(o) { const s = JSON.stringify(o); for (const w of this.ctx.getWebSockets()) { try { w.send(s); } catch (e) { /* closed */ } } }
  armAlarm() { if (this.ctx.getWebSockets().length || this.paperSubs.size || (this.analyzerSubs.size && isIndiaMarketWindow(Date.now())) || this.up || this.connecting || this.nextAt > Date.now()) this.ctx.storage.setAlarm(Date.now() + 20000).catch(() => {}); }
  async alarm() {
    await this.ready;
    const now = Date.now(), clients = this.ctx.getWebSockets().length, paperActive = this.paperSubs.size > 0, analyzerActive = this.analyzerSubs.size > 0 && isIndiaMarketWindow(now);
    if (!clients && !paperActive && !analyzerActive) { if (!this.idleSince) this.idleSince = now; if (now - this.idleSince > 60000) { this.closeUp('no dashboard clients, paper positions or Analyzer watchlists'); this.setState('DISCONNECTED'); this.attempt = 0; this.nextAt = 0; return; } } else this.idleSince = 0;
    if (this.up && this.lastMsg && now - this.lastMsg > 180000) this.restart('no data for 180s');
    else if (this.state === 'LIVE' && now - this.lastMsg > 60000) this.setState('STALE');
    else if (this.state === 'STALE' && now - this.lastMsg <= 60000) this.setState('LIVE');
    if (!this.up && (clients || paperActive || analyzerActive) && now >= this.nextAt) this.connect();
    if (clients) this.broadcast({ type: 'status', status: this.status() });
    this.armAlarm();
  }
}

const TEST_PAGE = `<!doctype html><meta name=viewport content="width=device-width,initial-scale=1"><title>ai-boat tests</title>
<style>body{font:15px system-ui;margin:12px;background:#0c1118;color:#e6edf5}button,input{font:inherit;padding:10px;margin:3px 0;width:100%;border-radius:8px;border:1px solid #333;background:#141b26;color:#e6edf5}
.p{color:#22c58b}.f{color:#f0566b}pre{white-space:pre-wrap;font-size:12px;background:#141b26;padding:8px;border-radius:8px}</style>
<h3>ai-boat Worker tests</h3><input id=k type=password placeholder="App key (CLIENT_KEY)"><div id=b></div><pre id=o>Enter the key, then tap a test. Nothing here shows secret values.</pre>
<script>
const $=s=>document.querySelector(s),out=$('#o'),log=(n,ok,d)=>{out.textContent=(ok?'PASS ':'FAIL ')+n+'\\n'+(d===undefined?'':typeof d=='string'?d:JSON.stringify(d,null,1))+'\\n\\n'+out.textContent};
const H=()=>({'x-app-key':$('#k').value});
const api=async(p,m='GET')=>{const r=await fetch(p,{method:m,headers:H()});return[r.status,await r.json().catch(()=>({}))]};
const wsOpen=()=>new Promise((res,rej)=>{const w=new WebSocket((location.protocol=='https:'?'wss://':'ws://')+location.host+'/ws?key='+encodeURIComponent($('#k').value));const q=[],wait=[];w.onmessage=e=>{const m=JSON.parse(e.data);const i=wait.findIndex(x=>x.f(m));if(i>=0)wait.splice(i,1)[0].r(m);else q.push(m)};
 w.next=(f,ms=20000)=>new Promise((r,j)=>{const i=q.findIndex(f);if(i>=0)return r(q.splice(i,1)[0]);const t=setTimeout(()=>j(new Error('timeout')),ms);wait.push({f,r:m=>{clearTimeout(t);r(m)}})});w.onopen=()=>res(w);w.onerror=()=>rej(new Error('websocket failed (wrong key or origin?)'))});
const T={
 '1 Health':async()=>{const[s,j]=await api('/health');return[s==200&&j.ok,j]},
 '2 Secret present?':async()=>{const[s,j]=await api('/api/secret-check');return[s==200&&j.upstoxAnalyticsTokenPresent,j]},
 '3 Upstox authorize':async()=>{const[s,j]=await api('/api/test/authorize');return[s==200&&j.ok,j]},
 '4 Upstox WebSocket connect':async()=>{const[s,j]=await api('/api/test/connect','POST');return[j.state=='LIVE',j]},
 '5 Dashboard WebSocket client':async()=>{const w=await wsOpen();await w.next(m=>m.type=='hello');w.send('{"op":"ping"}');const m=await w.next(m=>m.type=='pong',5000);w.close();return[true,m]},
 '6 Subscribe / unsubscribe':async()=>{const w=await wsOpen();w.send(JSON.stringify({op:'subscribe',instrumentKeys:['NSE_INDEX|Nifty 50'],mode:'ltpc'}));const a=await w.next(m=>m.type=='subscribed',8000);let t=null;try{t=await w.next(m=>m.type=='tick',20000)}catch(e){}w.send(JSON.stringify({op:'unsubscribe',instrumentKeys:['NSE_INDEX|Nifty 50']}));const u=await w.next(m=>m.type=='unsubscribed',8000);w.close();return[a.accepted.length==1&&u.accepted.length==1&&!!t,{subscribed:a,firstTick:t,unsub:u}]},
 '7 Protobuf decode':async()=>{const[s,j]=await api('/api/test/decode');return[j.pass,j.results]},
 '8 Reconnect':async()=>{const[s,j]=await api('/api/test/reconnect','POST');return[j.reconnected,j]},
 '9 Status':async()=>{const[s,j]=await api('/api/status');return[s==200,j]}};
for(const n in T){const b=document.createElement('button');b.textContent=n;b.onclick=async()=>{try{const[ok,d]=await T[n]();log(n,ok,d)}catch(e){log(n,false,String(e.message))}};$('#b').append(b)}
</script>`;
