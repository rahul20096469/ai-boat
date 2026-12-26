// Runs the real Worker + Durable Object code in Node against FAKE Cloudflare/Upstox objects.
// It proves the logic (auth, state machine, subscriptions, filtering, reconnect, cleanup).
// It cannot prove the real Cloudflare runtime or the real Upstox server; use /test on the deployed Worker for that.
import test from 'node:test';
import assert from 'node:assert/strict';
import { register } from 'node:module';
import nodeCrypto from 'node:crypto';

const hook = `export async function resolve(s,c,n){if(s==='cloudflare:workers')return{url:'data:text/javascript,'+encodeURIComponent('export class DurableObject{constructor(c,e){this.ctx=c;this.env=e}}'),shortCircuit:true};return n(s,c)}`;
register('data:text/javascript,' + encodeURIComponent(hook));
import fx from '../fixtures.js';
const buf = h => Uint8Array.from(Buffer.from(h, 'hex')).buffer;
const tick = () => new Promise(r => setTimeout(r, 15));

class FakeWS {
  constructor() { this.sent = []; this.L = {}; this.att = null; this.dead = false; this.closed = null; }
  accept() {} send(d) { if (this.dead) throw new Error('closed'); this.sent.push(d); }
  close(c, r) { this.closed = [c, r]; this.dead = true; this.emit('close', { code: c, reason: r }); }
  addEventListener(t, f) { (this.L[t] ||= []).push(f); } emit(t, e) { (this.L[t] || []).forEach(f => f(e)); }
  serializeAttachment(v) { this.att = structuredClone(v); } deserializeAttachment() { return this.att; }
  json() { return this.sent.filter(x => typeof x === 'string').map(x => JSON.parse(x)); }
  frames() { return this.sent.filter(x => typeof x !== 'string').map(x => JSON.parse(new TextDecoder().decode(x))); }
}
globalThis.WebSocketPair = function () { this[0] = new FakeWS(); this[1] = new FakeWS(); };
const RR = Response;
globalThis.Response = class extends RR { constructor(b, i) { if (i && i.status === 101) { super(null, { status: 200 }); this.webSocket = i.webSocket; Object.defineProperty(this, 'status', { value: 101 }); } else super(b, i); } };
crypto.subtle.timingSafeEqual = (a, b) => nodeCrypto.timingSafeEqual(a, b);

const TOKEN = 'SECRET-TOKEN-123456789';
let auth, upstream, calls;
const reset = () => { auth = { status: 200, body: { status: 'success', data: { authorized_redirect_uri: 'wss://x.upstox.com/feeds?code=one-time' } } }; upstream = new FakeWS(); calls = { auth: [], ws: 0 }; };
globalThis.fetch = async (u, o) => {
  if (String(u).startsWith('https://api.upstox.com/v3/feed/market-data-feed/authorize')) { calls.auth.push(o.headers.Authorization); return { ok: auth.status < 400, status: auth.status, json: async () => auth.body }; }
  if (String(u).startsWith('https://x.upstox.com/')) { calls.ws++; return { ok: true, status: 101, webSocket: upstream }; }
  throw new Error('unexpected fetch ' + u);
};
const { default: worker, FeedHub } = await import('../index.js');
const mk = () => { const ctx = { sockets: [], alarm: null, storage: { async setAlarm(t) { ctx.alarm = t; }, async deleteAlarm() { ctx.alarm = null; } }, acceptWebSocket(w) { ctx.sockets.push(w); }, getWebSockets() { return ctx.sockets.filter(s => !s.dead); } }; const hub = new FeedHub(ctx, { AI_BOAT_UPSTOX_ANALYTICS_TOKEN: TOKEN }); return { ctx, hub }; };
const join = async hub => { const r = await hub.fetch(new Request('https://hub/ws', { headers: { Upgrade: 'websocket' } })); assert.equal(r.status, 101); await tick(); };
const msg = (hub, ws, o) => hub.webSocketMessage(ws, JSON.stringify(o));

test('LIVE only after a real decoded Upstox frame; Bearer token used only for Upstox', async () => {
  reset(); const { ctx, hub } = mk(); await join(hub);
  assert.equal(hub.state, 'CONNECTED'); assert.equal(hub.status().live, false);
  assert.deepEqual(calls.auth, ['Bearer ' + TOKEN]);
  upstream.emit('message', { data: buf(fx.market_info) });
  assert.equal(hub.state, 'LIVE'); assert.equal(hub.status().segments.NSE_EQ, 'NORMAL_OPEN');
  assert.ok(ctx.sockets[0].json().some(m => m.type === 'market_info'));
  assert.ok(!JSON.stringify(ctx.sockets[0].sent).includes(TOKEN));
});
test('subscriptions are shared (no duplicates) and validated; unsub only when last client leaves', async () => {
  reset(); const { ctx, hub } = mk(); await join(hub); await join(hub);
  const [a, b] = ctx.sockets;
  await msg(hub, a, { op: 'subscribe', instrumentKeys: ['NSE_FO|45450', 'bad;key'], mode: 'ltpc' });
  assert.deepEqual(a.json().at(-1).rejected.map(x => x.key), ['bad;key']);
  assert.deepEqual(upstream.frames().filter(f => f.method === 'sub').map(f => f.data), [{ mode: 'ltpc', instrumentKeys: ['NSE_FO|45450'] }]);
  await msg(hub, b, { op: 'subscribe', instrumentKeys: ['NSE_FO|45450'], mode: 'ltpc' });
  assert.equal(upstream.frames().filter(f => f.method === 'sub').length, 1);
  await msg(hub, a, { op: 'unsubscribe', instrumentKeys: ['NSE_FO|45450'] });
  assert.equal(upstream.frames().filter(f => f.method === 'unsub').length, 0);
  await msg(hub, b, { op: 'unsubscribe', instrumentKeys: ['NSE_FO|45450'] });
  assert.equal(upstream.frames().filter(f => f.method === 'unsub').length, 1);
  await msg(hub, a, { op: 'subscribe', instrumentKeys: ['NSE_FO|45450'], mode: 'full_d30' });
  assert.equal(a.json().at(-1).type, 'error');
  await msg(hub, a, { op: 'subscribe', instrumentKeys: ['NSE_FO|45450'], mode: 'full' });
  await msg(hub, b, { op: 'subscribe', instrumentKeys: ['NSE_FO|45450'], mode: 'ltpc' });
  const subs = upstream.frames().filter(f => f.method === 'sub');
  assert.equal(subs.length, 2); assert.equal(subs.at(-1).data.mode, 'full'); // higher mode wins; second client adds no duplicate frame
});
test('ticks are filtered per client; invalid and corrupt frames are never forwarded', async () => {
  reset(); const { ctx, hub } = mk(); await join(hub); const a = ctx.sockets[0];
  upstream.emit('message', { data: buf(fx.market_info) });
  await msg(hub, a, { op: 'subscribe', instrumentKeys: ['NSE_FO|45450'], mode: 'ltpc' });
  upstream.emit('message', { data: buf(fx.ltpc) });
  const t = a.json().filter(m => m.type === 'tick'); assert.equal(t.length, 1);
  assert.deepEqual(Object.keys(t[0].data), ['NSE_FO|45450']); assert.equal(t[0].data['NSE_FO|45450'].ltp, 219.3); assert.equal(t[0].source, 'UPSTOX_V3');
  upstream.emit('message', { data: buf(fx.zero_ltp) }); upstream.emit('message', { data: buf(fx.truncated) }); upstream.emit('message', { data: new Uint8Array([255, 255, 255]).buffer });
  assert.equal(a.json().filter(m => m.type === 'tick').length, 1);
  assert.equal(hub.stats.decodeErrors, 2); assert.equal(hub.stats.dropped, 1);
});
test('upstream drop -> backoff -> automatic reconnect -> resubscribe', async () => {
  reset(); const { ctx, hub } = mk(); await join(hub); const a = ctx.sockets[0];
  upstream.emit('message', { data: buf(fx.market_info) });
  await msg(hub, a, { op: 'subscribe', instrumentKeys: ['NSE_INDEX|Nifty 50'], mode: 'ltpc' });
  upstream.emit('close', { code: 1006 });
  assert.equal(hub.state, 'DISCONNECTED'); assert.match(hub.err, /closed/); assert.ok(hub.nextAt > Date.now());
  const old = upstream; upstream = new FakeWS(); hub.nextAt = 0; await hub.alarm(); await tick();
  assert.notEqual(old, upstream); assert.equal(hub.state, 'CONNECTED');
  assert.deepEqual(upstream.frames()[0].data.instrumentKeys, ['NSE_INDEX|Nifty 50']);
  upstream.emit('message', { data: buf(fx.market_info) }); assert.equal(hub.state, 'LIVE'); assert.equal(hub.attempt, 0);
});
test('bad token -> AUTH_FAILED, long backoff, no websocket attempt, token never leaked', async () => {
  reset(); auth.status = 401; auth.body = { error: 'bad' }; const { ctx, hub } = mk(); await join(hub);
  assert.equal(hub.state, 'AUTH_FAILED'); assert.equal(calls.ws, 0); assert.ok(hub.nextAt - Date.now() > 300000);
  assert.ok(!JSON.stringify(hub.status()).includes(TOKEN)); assert.ok(!JSON.stringify(ctx.sockets[0].sent).includes(TOKEN));
});
test('missing token is reported as a config problem, not as connected', async () => {
  reset(); const { ctx } = mk(); const hub = new FeedHub(ctx, {}); await join(hub);
  assert.equal(hub.state, 'DISCONNECTED'); assert.match(hub.err, /not set/); assert.equal(hub.status().live, false);
});
test('no dashboard clients -> upstream closed after idle period and not reopened', async () => {
  reset(); const { ctx, hub } = mk(); await join(hub); upstream.emit('message', { data: buf(fx.market_info) });
  await hub.webSocketClose(ctx.sockets[0], 1000);
  assert.equal(ctx.getWebSockets().length, 0); hub.idleSince = Date.now() - 61000; await hub.alarm();
  assert.equal(upstream.closed[0], 1000); assert.equal(hub.state, 'DISCONNECTED'); assert.ok(hub.nextAt <= Date.now());
});
test('Worker routes: key required, CLIENT_KEY fail-closed, origin check, secret never echoed', async () => {
  reset(); const { hub } = mk(); const KEY = 'k'.repeat(20);
  const env = { CLIENT_KEY: KEY, AI_BOAT_UPSTOX_ANALYTICS_TOKEN: TOKEN, ALLOWED_ORIGIN: 'https://me.github.io', FEED_HUB: { getByName: () => ({ fetch: r => hub.fetch(typeof r === 'string' ? new Request(r) : r) }) } };
  const call = (p, h = {}, e = env) => worker.fetch(new Request('https://w.example' + p, { headers: h }), e);
  assert.equal((await call('/health')).status, 200);
  assert.equal((await call('/api/status')).status, 401);
  assert.equal((await call('/api/status', { 'x-app-key': 'wrong' })).status, 401);
  assert.equal((await call('/api/status', { 'x-app-key': KEY })).status, 200);
  assert.equal((await call('/api/status', { 'x-app-key': KEY }, { ...env, CLIENT_KEY: undefined })).status, 503);
  const sc = await call('/api/secret-check?key=' + KEY); const txt = await sc.text();
  assert.ok(!txt.includes(TOKEN)); assert.equal(JSON.parse(txt).upstoxAnalyticsTokenPresent, true);
  assert.equal(JSON.parse(await (await call('/api/secret-check?key=' + KEY, {}, { ...env, AI_BOAT_UPSTOX_ANALYTICS_TOKEN: '' })).text()).upstoxAnalyticsTokenPresent, false);
  assert.equal((await call('/ws?key=' + KEY, { Upgrade: 'websocket', Origin: 'https://evil.example' })).status, 403);
  assert.equal((await call('/ws?key=' + KEY, { Upgrade: 'websocket', Origin: 'https://me.github.io' })).status, 101);
  const az = await (await call('/api/test/authorize?key=' + KEY)).text(); assert.ok(!az.includes('one-time') && !az.includes(TOKEN));
  assert.equal((await (await call('/api/test/decode?key=' + KEY)).json()).pass, true);
});
test('active PaperHub instrument keys are added to feed subscription and validated ticks are bridged to PaperHub', async () => {
  reset();let forwarded=null;const {ctx}=mk();const env={AI_BOAT_UPSTOX_ANALYTICS_TOKEN:TOKEN,PAPER_HUB:{getByName:n=>{assert.equal(n,'owner:shared');return{fetch:async req=>{forwarded=await req.json();return new Response('{}')}}}}};const hub=new FeedHub(ctx,env);await hub.init;hub.paperKeys=new Set(['NSE_FO|45450']);assert.equal(hub.desired().has('NSE_FO|45450'),true);assert.equal(hub.desired().get('NSE_FO|45450'),'full');hub.onUpstream(buf(fx.full));await tick();assert.ok(forwarded);assert.equal(forwarded.data['NSE_FO|45450'].ltp,213.75);assert.equal(forwarded.data['NSE_FO|45450'].volume,779625);
});
