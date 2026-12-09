// Dependency-free decoder for the Upstox Market Data Feed V3 protobuf (FeedResponse).
// Field numbers come from Upstox's MarketDataFeedV3.proto. Unknown fields are skipped,
// so newer Upstox fields never break decoding. Truncated/corrupt frames throw.

export const INSTRUMENT_KEY_RE = /^[A-Z_]{3,12}\|[A-Za-z0-9 &_.:-]{1,60}$/;
export const MARKET_STATUS = ['PRE_OPEN_START', 'PRE_OPEN_END', 'NORMAL_OPEN', 'NORMAL_CLOSE', 'CLOSING_START', 'CLOSING_END'];
const TYPES = ['initial_feed', 'live_feed', 'market_info'];
const MODES = ['ltpc', 'full_d5', 'option_greeks', 'full_d30'];
const TD = new TextDecoder('utf-8', { fatal: true });

class Reader {
  constructor(b, s = 0, e = b.length) { this.b = b; this.o = s; this.e = e; this.dv = new DataView(b.buffer, b.byteOffset, b.byteLength); }
  more() { return this.o < this.e; }
  varint() {
    let r = 0, m = 1;
    for (let n = 0; n < 10; n++) {
      if (this.o >= this.e) throw new Error('truncated varint');
      const c = this.b[this.o++];
      r += (c & 127) * m;
      if (r > Number.MAX_SAFE_INTEGER) throw new Error('varint exceeds safe integer');
      if (!(c & 128)) return r;
      m *= 128;
    }
    throw new Error('varint too long');
  }
  tag() { const t = this.varint(); return [Math.floor(t / 8), t % 8]; }
  adv(n) { if (this.o + n > this.e) throw new Error('truncated field'); const s = this.o; this.o += n; return s; }
  f64() { const s = this.adv(8); return this.dv.getFloat64(s, true); }
  range() { const n = this.varint(); const s = this.adv(n); return [s, s + n]; }
  sub() { const [s, e] = this.range(); return new Reader(this.b, s, e); }
  str() { const [s, e] = this.range(); return TD.decode(this.b.subarray(s, e)); }
  skip(w) {
    if (w === 0) this.varint(); else if (w === 1) this.adv(8); else if (w === 2) this.range(); else if (w === 5) this.adv(4);
    else throw new Error('unsupported wire type ' + w);
  }
}
const D = f => ({ w: 1, f }), V = f => ({ w: 0, f }), L = f => ({ w: 2, f });
function walk(r, h) { while (r.more()) { const [f, w] = r.tag(); const x = h[f]; if (x && x.w === w) x.f(r); else r.skip(w); } }

const ltpc = r => { const x = { ltp: 0, ltt: 0, ltq: 0, cp: 0 }; walk(r, { 1: D(r => x.ltp = r.f64()), 2: V(r => x.ltt = r.varint()), 3: V(r => x.ltq = r.varint()), 4: D(r => x.cp = r.f64()) }); return x; };
const quote = r => { const x = { bidQ: 0, bidP: 0, askQ: 0, askP: 0 }; walk(r, { 1: V(r => x.bidQ = r.varint()), 2: D(r => x.bidP = r.f64()), 3: V(r => x.askQ = r.varint()), 4: D(r => x.askP = r.f64()) }); return x; };
const ohlc = r => { const x = { interval: '', open: 0, high: 0, low: 0, close: 0, vol: 0, ts: 0 }; walk(r, { 1: L(r => x.interval = r.str()), 2: D(r => x.open = r.f64()), 3: D(r => x.high = r.f64()), 4: D(r => x.low = r.f64()), 5: D(r => x.close = r.f64()), 6: V(r => x.vol = r.varint()), 7: V(r => x.ts = r.varint()) }); return x; };
const greeks = r => { const x = { delta: 0, theta: 0, gamma: 0, vega: 0, rho: 0 }; walk(r, { 1: D(r => x.delta = r.f64()), 2: D(r => x.theta = r.f64()), 3: D(r => x.gamma = r.f64()), 4: D(r => x.vega = r.f64()), 5: D(r => x.rho = r.f64()) }); return x; };
const level = r => { const q = []; walk(r, { 1: L(r => q.push(quote(r.sub()))) }); return q; };
const mohlc = r => { const q = []; walk(r, { 1: L(r => q.push(ohlc(r.sub()))) }); return q; };
const marketFF = r => { const x = { atp: 0, vtt: 0, oi: 0, iv: 0, tbq: 0, tsq: 0 }; walk(r, { 1: L(r => x.ltpc = ltpc(r.sub())), 2: L(r => x.depth = level(r.sub())), 3: L(r => x.greeks = greeks(r.sub())), 4: L(r => x.ohlc = mohlc(r.sub())), 5: D(r => x.atp = r.f64()), 6: V(r => x.vtt = r.varint()), 7: D(r => x.oi = r.f64()), 8: D(r => x.iv = r.f64()), 9: D(r => x.tbq = r.f64()), 10: D(r => x.tsq = r.f64()) }); return x; };
const indexFF = r => { const x = {}; walk(r, { 1: L(r => x.ltpc = ltpc(r.sub())), 2: L(r => x.ohlc = mohlc(r.sub())) }); return x; };
const fullFeed = r => { const x = {}; walk(r, { 1: L(r => x.marketFF = marketFF(r.sub())), 2: L(r => x.indexFF = indexFF(r.sub())) }); return x; };
const firstLevel = r => { const x = { vtt: 0, oi: 0, iv: 0 }; walk(r, { 1: L(r => x.ltpc = ltpc(r.sub())), 2: L(r => x.firstDepth = quote(r.sub())), 3: L(r => x.greeks = greeks(r.sub())), 4: V(r => x.vtt = r.varint()), 5: D(r => x.oi = r.f64()), 6: D(r => x.iv = r.f64()) }); return x; };
const feed = r => { const x = { requestMode: 0 }; walk(r, { 1: L(r => x.ltpc = ltpc(r.sub())), 2: L(r => x.fullFeed = fullFeed(r.sub())), 3: L(r => x.firstLevel = firstLevel(r.sub())), 4: V(r => x.requestMode = r.varint()) }); return x; };
function mapEntry(r, valueDecoder) {
  let k = null, v; walk(r, { 1: L(r => k = r.str()), 2: valueDecoder(x => v = x) });
  if (k === null) throw new Error('map entry without key');
  return [k, v];
}
export function decodeFeedResponse(bytes) {
  if (!(bytes instanceof Uint8Array) || bytes.length === 0) throw new Error('empty frame');
  const out = { type: 0, feeds: Object.create(null), currentTs: 0, segmentStatus: Object.create(null) };
  walk(new Reader(bytes), {
    1: V(r => out.type = r.varint()),
    2: L(r => { const [k, v] = mapEntry(r.sub(), set => L(r => set(feed(r.sub())))); out.feeds[k] = v || { requestMode: 0 }; }),
    3: V(r => out.currentTs = r.varint()),
    4: L(r => walk(r.sub(), { 1: L(r => { const [k, v] = mapEntry(r.sub(), set => V(r => set(r.varint()))); out.segmentStatus[k] = MARKET_STATUS[v || 0] || 'UNKNOWN_' + v; }) })),
  });
  if (out.type > 2) throw new Error('unknown message type ' + out.type);
  out.type = TYPES[out.type];
  return out;
}

const fin = x => typeof x === 'number' && Number.isFinite(x);
const isFO = k => /^[A-Z]{3,4}_FO\|/.test(k);
function pickLtpc(f) { return f.ltpc || (f.fullFeed && ((f.fullFeed.marketFF || {}).ltpc || (f.fullFeed.indexFF || {}).ltpc)) || (f.firstLevel && f.firstLevel.ltpc) || null; }
function ohlcMap(list) {
  const m = {};
  for (const o of list || []) if (o.interval && [o.open, o.high, o.low, o.close].every(fin)) m[o.interval === '1d' ? 'day' : o.interval] = { open: o.open, high: o.high, low: o.low, close: o.close, volume: o.vol, ts: o.ts };
  return m;
}
// Returns a dashboard-friendly tick, or null when the data is invalid/incomplete (never forwarded).
export function tickOf(key, f) {
  const l = pickLtpc(f);
  if (!l || !fin(l.ltp) || l.ltp <= 0 || !fin(l.cp) || l.cp < 0) return null;
  const t = { ltp: l.ltp, ltt: l.ltt, ltq: l.ltq, cp: l.cp, change: Math.round((l.ltp - l.cp) * 1e4) / 1e4, changePct: l.cp > 0 ? Math.round((l.ltp - l.cp) / l.cp * 1e6) / 1e4 : null, mode: MODES[f.requestMode] || null };
  const ff = f.fullFeed && f.fullFeed.marketFF, ix = f.fullFeed && f.fullFeed.indexFF, fl = f.firstLevel;
  if (ix) { t.kind = 'index'; t.ohlc = ohlcMap(ix.ohlc); }
  else if (ff) {
    t.kind = 'full'; t.ohlc = ohlcMap(ff.ohlc); t.volume = ff.vtt; t.atp = ff.atp; t.totalBuyQty = ff.tbq; t.totalSellQty = ff.tsq;
    t.depth = (ff.depth || []).filter(q => [q.bidP, q.askP].every(fin));
    if (t.depth.length) t.bid = { price: t.depth[0].bidP, qty: t.depth[0].bidQ }, t.ask = { price: t.depth[0].askP, qty: t.depth[0].askQ };
    if (isFO(key)) { t.oi = ff.oi; t.iv = ff.iv; }
    if (ff.greeks && isFO(key)) t.greeks = ff.greeks;
  } else if (fl) {
    t.kind = 'first_level'; t.volume = fl.vtt;
    if (fl.firstDepth && fin(fl.firstDepth.bidP) && fin(fl.firstDepth.askP)) t.bid = { price: fl.firstDepth.bidP, qty: fl.firstDepth.bidQ }, t.ask = { price: fl.firstDepth.askP, qty: fl.firstDepth.askQ };
    if (isFO(key)) { t.oi = fl.oi; t.iv = fl.iv; }
    if (fl.greeks) t.greeks = fl.greeks;
  } else t.kind = 'ltpc';
  return t;
}
export function normalize(resp) {
  const out = { type: resp.type, ts: resp.currentTs, ticks: {}, count: 0, dropped: 0, segments: { ...resp.segmentStatus } };
  for (const [k, f] of Object.entries(resp.feeds)) {
    const t = INSTRUMENT_KEY_RE.test(k) ? tickOf(k, f) : null;
    if (t) { out.ticks[k] = t; out.count++; } else out.dropped++;
  }
  return out;
}

export function selfTest(fx) {
  const hex = h => Uint8Array.from(h.match(/../g).map(x => parseInt(x, 16)));
  const R = [], T = (name, fn) => { try { const d = fn(); R.push({ name, pass: d === true, detail: d === true ? undefined : String(d) }); } catch (e) { R.push({ name, pass: false, detail: e.message }); } };
  T('market_info decodes segment names', () => { const r = decodeFeedResponse(hex(fx.market_info)); return r.type === 'market_info' && r.segmentStatus.NSE_EQ === 'NORMAL_OPEN' && r.segmentStatus.NSE_INDEX === 'NORMAL_CLOSE' || JSON.stringify(r); });
  T('ltpc tick decodes exactly; unknown field skipped', () => { const n = normalize(decodeFeedResponse(hex(fx.ltpc))); const t = n.ticks['NSE_FO|45450']; return t && t.ltp === 219.3 && t.ltt === 1740729552723 && t.ltq === 75 && t.cp === 494.05 && n.count === 2 || JSON.stringify(n); });
  T('full feed: 5 depth levels, ohlc, volume, OI, greeks', () => { const t = normalize(decodeFeedResponse(hex(fx.full))).ticks['NSE_FO|45450']; return t && t.depth.length === 5 && t.bid.price === 213.45 && t.ask.price === 213.9 && t.ohlc.day.high === 400 && t.ohlc.I1.close === 212.15 && t.volume === 779625 && t.oi === 210000 && t.greeks.delta === 0.4952 || JSON.stringify(t); });
  T('index feed decodes', () => { const t = normalize(decodeFeedResponse(hex(fx.index))).ticks['NSE_INDEX|Nifty Bank']; return t && t.kind === 'index' && t.ltp === 52000.5 && t.ohlc.day.open === 51900 || JSON.stringify(t); });
  T('first-level + greeks decodes', () => { const t = normalize(decodeFeedResponse(hex(fx.greeks))).ticks['NSE_FO|45450']; return t && t.bid.price === 225.4 && t.oi === 256800 && t.greeks.delta === 0.5078 || JSON.stringify(t); });
  T('invalid price (ltp=0) is dropped, not forwarded', () => { const n = normalize(decodeFeedResponse(hex(fx.zero_ltp))); return n.count === 0 && n.dropped === 1 || JSON.stringify(n); });
  T('truncated frame throws instead of returning partial data', () => { try { decodeFeedResponse(hex(fx.truncated)); return 'did not throw'; } catch (e) { return true; } });
  T('garbage bytes never crash the decoder', () => { let s = 12345; for (let i = 0; i < 500; i++) { const b = new Uint8Array(1 + (i % 80)); for (let j = 0; j < b.length; j++) { s = (s * 1103515245 + 12345) & 0x7fffffff; b[j] = s >> 8; } try { decodeFeedResponse(b); } catch (e) { /* expected */ } } return true; });
  return R;
                                                                 }
