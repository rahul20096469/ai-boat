// AI-BOAT Worker - READ-ONLY historical candle proxy (Upstox Historical Candle Data V3).
//
// * Market data only: this file performs HTTP GET requests to api.upstox.com/v3/historical-candle/... and nothing else.
//   There is no order, trading, funds or broker code anywhere in this Worker.
// * The Upstox Analytics Token is read from the existing Worker secret AI_BOAT_UPSTOX_ANALYTICS_TOKEN and is sent only as an
//   Authorization header to Upstox. It never appears in a response body, an error message or a log line.
// * Pure module (no 'cloudflare:workers' import) so it can be unit-tested in plain Node with a mocked fetch.

export const SUPPORTED_TF = [1, 5, 15, 60];         // minutes; 60-minute context candles
export const MIN_DAYS = 1, MAX_DAYS = 10, DEFAULT_DAYS = 5;
export const SOURCE = 'UPSTOX_HISTORICAL_V3';

const BASE = 'https://api.upstox.com/v3/historical-candle';
const IST_MS = 330 * 60000;                         // India Standard Time = UTC+05:30, no daylight saving
const DAY_MS = 86400000;
const TIMEOUT_MS = 12000;
const MAX_BODY_CHARS = 8 * 1024 * 1024;
const CACHE_TTL_MS = 20000, CACHE_MAX = 64;         // tiny success-only cache + in-flight de-duplication (per isolate, best effort)

// ---- instrument keys -------------------------------------------------------------------------------------------------
// Equity:  NSE_EQ|INE002A01018, BSE_EQ|INE002A01018   (12-character ISIN: 2 letters + 9 letters/digits + 1 check digit)
// Index:   NSE_INDEX|Nifty 50, NSE_INDEX|Nifty Bank, NSE_INDEX|India VIX, BSE_INDEX|SENSEX
const EQ_RE = /^(NSE_EQ|BSE_EQ)\|[A-Z]{2}[A-Z0-9]{9}[0-9]$/;
const IDX_RE = /^(NSE_INDEX|BSE_INDEX)\|[A-Za-z0-9](?:[A-Za-z0-9 &._:()-]{0,38}[A-Za-z0-9)])?$/;
export function validateInstrumentKey(k) {
  if (k === undefined || k === null || k === '') return { ok: false, kind: 'missing_instrument_key', error: 'instrument_key is required (the query parameter "key" is the CLIENT_KEY and is never used as an instrument)' };
  if (typeof k !== 'string') return { ok: false, kind: 'invalid_instrument_key', error: 'instrument_key must be a string' };
  if (k.length > 60) return { ok: false, kind: 'invalid_instrument_key', error: 'instrument_key is too long' };
  if (EQ_RE.test(k)) return { ok: true, isIndex: false, segment: k.split('|')[0] };
  if (IDX_RE.test(k) && !k.includes('..')) return { ok: true, isIndex: true, segment: k.split('|')[0] };
  return { ok: false, kind: 'invalid_instrument_key', error: 'instrument_key must be an NSE/BSE equity key (e.g. NSE_EQ|INE002A01018) or an NSE/BSE index key (e.g. NSE_INDEX|Nifty 50)' };
}

// ---- IST helpers -----------------------------------------------------------------------------------------------------
export const istDate = ms => new Date(ms + IST_MS).toISOString().slice(0, 10);            // YYYY-MM-DD in IST
const istMidnightMs = ymd => Date.parse(ymd + 'T00:00:00+05:30');
const HAS_ZONE = /(Z|[+-]\d{2}:?\d{2})$/i;
const strictInt = v => (typeof v === 'number' && Number.isInteger(v)) || (typeof v === 'string' && /^[0-9]{1,3}$/.test(v));

export function validateParams(q) {
  const ik = validateInstrumentKey(q && q.instrument_key);
  if (!ik.ok) return ik;
  if (q.tf === undefined || q.tf === null || q.tf === '') return { ok: false, kind: 'invalid_tf', error: 'tf is required: 1, 5, 15 or 60 (minutes)' };
  const tf = strictInt(q.tf) ? Number(q.tf) : NaN;
  if (!SUPPORTED_TF.includes(tf)) return { ok: false, kind: 'invalid_tf', error: 'tf must be 1, 5, 15 or 60 (minutes)' };
  let days = DEFAULT_DAYS;
  if (q.days !== undefined && q.days !== null && q.days !== '') {
    days = strictInt(q.days) ? Number(q.days) : NaN;
    if (!(days >= MIN_DAYS && days <= MAX_DAYS)) return { ok: false, kind: 'invalid_days', error: 'days must be a whole number from ' + MIN_DAYS + ' to ' + MAX_DAYS };
  }
  return { ok: true, instrumentKey: q.instrument_key, isIndex: ik.isIndex, tf, days };
}

// ---- candle parsing / validation -------------------------------------------------------------------------------------
// Upstox row: [ISO timestamp with +05:30 offset = candle START, open, high, low, close, volume, openInterest]
const num = v => (typeof v === 'number' && Number.isFinite(v) ? v : null);
export function parseCandles(rows, tfMin, isIndex, now, rangeStartMs = -Infinity) {
  const ms = tfMin * 60000, seen = new Set(), out = [];
  const stat = { received: 0, dropped: 0, duplicates: 0, reasons: {} };
  const drop = r => { stat.dropped++; stat.reasons[r] = (stat.reasons[r] || 0) + 1; };
  for (const r of Array.isArray(rows) ? rows : []) {
    stat.received++;
    if (!Array.isArray(r) || r.length < 5) { drop('bad_row'); continue; }
    if (typeof r[0] !== 'string' || !HAS_ZONE.test(r[0])) { drop('bad_timestamp'); continue; }   // a timestamp without a zone would be read in the wrong timezone
    const t = Date.parse(r[0]);
    if (!Number.isFinite(t)) { drop('bad_timestamp'); continue; }
    if ((t / 60000 + 330) % tfMin !== 0) { drop('misaligned_timestamp'); continue; }              // must sit on an IST tf-minute boundary
    if (t < rangeStartMs) { drop('out_of_range'); continue; }
    const o = num(r[1]), h = num(r[2]), l = num(r[3]), c = num(r[4]);
    if (o === null || h === null || l === null || c === null || o <= 0 || h <= 0 || l <= 0 || c <= 0) { drop('bad_price'); continue; }
    if (h < Math.max(o, c, l) || l > Math.min(o, c, h)) { drop('ohlc_relation'); continue; }
    if (t + ms > now) { drop('future_or_incomplete'); continue; }                                // forming / future candle is never "completed"
    let v = null;
    if (!isIndex && r[5] !== undefined && r[5] !== null) {
      if (num(r[5]) === null || r[5] < 0) { drop('bad_volume'); continue; }
      v = r[5];
    }
    if (seen.has(t)) { stat.duplicates++; continue; }
    seen.add(t);
    out.push({ t, o, h, l, c, v });
  }
  out.sort((a, b) => a.t - b.t);
  return { candles: out, ...stat };
}

// ---- Upstox call -----------------------------------------------------------------------------------------------------
async function getRows(f, url, token, timeoutMs) {
  let r;
  try {
    r = await f(url, { headers: { Accept: 'application/json', Authorization: 'Bearer ' + token }, signal: AbortSignal.timeout(timeoutMs) });
  } catch (e) {
    const timeout = e && (e.name === 'TimeoutError' || e.name === 'AbortError');
    return { ok: false, kind: timeout ? 'timeout' : 'net', message: timeout ? 'Upstox did not answer in time' : 'could not reach Upstox' };
  }
  const st = r.status;
  if (st === 401 || st === 403) return { ok: false, kind: 'auth', message: 'Upstox refused the request (HTTP ' + st + '); the Analytics Token may be expired or not allowed for this API' };
  if (st === 429) return { ok: false, kind: 'rate', message: 'Upstox rate limit reached (HTTP 429)', retryAfter: r.headers && r.headers.get ? r.headers.get('retry-after') : null };
  if (st === 400) return { ok: false, kind: 'bad_request', message: 'Upstox rejected the request (HTTP 400): unknown instrument or unsupported range' };
  if (!r.ok) return { ok: false, kind: 'upstream', message: 'Upstox error (HTTP ' + st + ')' };
  let text; try { text = await r.text(); } catch (e) { return { ok: false, kind: 'bad_response', message: 'Upstox response could not be read' }; }
  if (typeof text !== 'string' || text.length > MAX_BODY_CHARS) return { ok: false, kind: 'bad_response', message: 'Upstox response was too large' };
  let j; try { j = JSON.parse(text); } catch (e) { return { ok: false, kind: 'bad_response', message: 'Upstox response was not valid JSON' }; }
  if (!j || j.status !== 'success') return { ok: false, kind: 'bad_response', message: 'Upstox response did not report success' };
  if (!j.data || !Array.isArray(j.data.candles)) return { ok: false, kind: 'bad_response', message: 'Upstox response had no candles array' };
  return { ok: true, rows: j.data.candles };
}

const KIND_ORDER = ['auth', 'rate', 'bad_request', 'timeout', 'net', 'upstream', 'bad_response'];
const STATUS_FOR = { auth: 502, rate: 429, bad_request: 502, timeout: 504, net: 502, upstream: 502, bad_response: 502, config: 503, internal: 500 };
const fail = (kind, error, extra = {}) => ({ status: STATUS_FOR[kind] || 400, body: { ok: false, kind, error, retryable: ['rate', 'timeout', 'net', 'upstream'].includes(kind), ...extra } });

// ---- main entry ------------------------------------------------------------------------------------------------------
const cache = new Map(), inflight = new Map();
export function __resetHistoryCache() { cache.clear(); inflight.clear(); }

export async function fetchHistory(env, q, f = fetch, now = Date.now(), opts = {}) {
  try {
    const p = validateParams(q);
    if (!p.ok) return { status: 400, body: { ok: false, kind: p.kind, error: p.error, retryable: false } };
    const token = String((env && env.AI_BOAT_UPSTOX_ANALYTICS_TOKEN) || '').trim();
    if (!token) return fail('config', 'The Upstox Analytics Token is not configured on the Worker', { retryable: false });
    const ck = p.instrumentKey + '|' + p.tf + '|' + p.days;
    const hit = cache.get(ck);
    if (hit && now >= hit.at && now - hit.at < CACHE_TTL_MS) return { status: 200, body: { ...hit.body, cached: true } };
    if (inflight.has(ck)) return await inflight.get(ck);
    const job = compute(token, p, f, now, opts.timeoutMs || TIMEOUT_MS).then(res => {
      if (res.status === 200 && res.body.ok) { cache.set(ck, { at: now, body: res.body }); while (cache.size > CACHE_MAX) cache.delete(cache.keys().next().value); }
      return res;
    }).finally(() => inflight.delete(ck));
    inflight.set(ck, job);
    return await job;
  } catch (e) {
    return fail('internal', 'internal error', { retryable: false });       // never include e.message: it could contain anything
  }
}

async function compute(token, p, f, now, timeoutMs) {
  const { instrumentKey, isIndex, tf, days } = p, enc = encodeURIComponent(instrumentKey);
  const today = istDate(now), from = istDate(now - (days - 1) * DAY_MS), rangeStart = istMidnightMs(from);
  const [hist, intr] = await Promise.all([
    getRows(f, `${BASE}/${enc}/minutes/${tf}/${today}/${from}`, token, timeoutMs),
    getRows(f, `${BASE}/intraday/${enc}/minutes/${tf}`, token, timeoutMs),
  ]);
  if (!hist.ok && !intr.ok) {
    const kinds = [hist.kind, intr.kind], kind = KIND_ORDER.find(k => kinds.includes(k)) || 'upstream';
    const first = kind === hist.kind ? hist : intr, extra = { notes: ['historical: ' + hist.message, 'intraday: ' + intr.message] };
    if (kind === 'rate') { const ra = hist.retryAfter || intr.retryAfter; return { ...fail('rate', first.message, extra), headers: ra ? { 'retry-after': String(ra) } : undefined }; }
    return fail(kind, first.message, extra);
  }
  const H = hist.ok ? parseCandles(hist.rows, tf, isIndex, now, rangeStart) : null;
  const I = intr.ok ? parseCandles(intr.rows, tf, isIndex, now, rangeStart) : null;
  // merge: for today's IST date the intraday feed is authoritative, for earlier dates the historical feed is
  const m = new Map(); let overlap = 0, conflicts = 0;
  for (const c of H ? H.candles : []) m.set(c.t, c);
  for (const c of I ? I.candles : []) {
    const old = m.get(c.t);
    if (old) { overlap++; if (old.o !== c.o || old.h !== c.h || old.l !== c.l || old.c !== c.c) conflicts++; if (istDate(c.t) === today) m.set(c.t, c); }
    else m.set(c.t, c);
  }
  const candles = [...m.values()].sort((a, b) => a.t - b.t);
  const notes = [];
  if (!hist.ok) notes.push('historical: ' + hist.message);
  if (!intr.ok) notes.push('intraday: ' + intr.message);
  if (conflicts) notes.push(conflicts + ' overlapping candle(s) differed between the two feeds; kept intraday values for today and historical values for earlier days');
  if (!candles.length) notes.push('no completed candles in the requested range (market closed, holiday, or nothing traded)');
  const dropped = (H ? H.dropped : 0) + (I ? I.dropped : 0), duplicates = (H ? H.duplicates : 0) + (I ? I.duplicates : 0) + overlap;
  const reasons = {}; for (const S of [H, I]) if (S) for (const [k, v] of Object.entries(S.reasons)) reasons[k] = (reasons[k] || 0) + v;
  return { status: 200, body: {
    ok: true, source: SOURCE, instrument_key: instrumentKey, tf, days, from, to: today, fetchedAt: now,
    timestampMeaning: 'candle start, epoch milliseconds (UTC); dates are India Standard Time',
    partial: !(hist.ok && intr.ok), empty: candles.length === 0, notes, dropped, droppedReasons: reasons, duplicates,
    counts: { historical: H ? H.candles.length : null, intraday: I ? I.candles.length : null, merged: candles.length },
    candles,
  } };
}
