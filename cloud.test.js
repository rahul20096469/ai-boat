// Cloud Sync route tests: signed Google ID token + in-memory D1 contract.
// Uses a generated test key only; no real Google account or Cloudflare database is contacted.
import test from 'node:test';
import assert from 'node:assert/strict';
import { register } from 'node:module';
const hook = `export async function resolve(s,c,n){if(s==='cloudflare:workers')return{url:'data:text/javascript,'+encodeURIComponent('export class DurableObject{constructor(c,e){this.ctx=c;this.env=e}}'),shortCircuit:true};return n(s,c)}`;
register('data:text/javascript,' + encodeURIComponent(hook));

const { publicKey, privateKey } = await crypto.subtle.generateKey({ name: 'RSASSA-PKCS1-v1_5', modulusLength: 2048, publicExponent: new Uint8Array([1,0,1]), hash: 'SHA-256' }, true, ['sign','verify']);
const jwk = await crypto.subtle.exportKey('jwk', publicKey);
jwk.kid = 'cloud-sync-test-key'; jwk.alg = 'RS256'; jwk.use = 'sig';
const b64 = x => Buffer.from(x).toString('base64url');
const CLIENT = 'test-client.apps.googleusercontent.com', OWNER = 'vikassingh16245@gmail.com';
async function token(email = OWNER) {
  const now = Math.floor(Date.now()/1000);
  const h = b64(JSON.stringify({alg:'RS256',kid:jwk.kid,typ:'JWT'}));
  const p = b64(JSON.stringify({iss:'https://accounts.google.com',aud:CLIENT,sub:'owner-google-sub',email,email_verified:true,iat:now,exp:now+3600}));
  const input = h+'.'+p;
  const sig = await crypto.subtle.sign('RSASSA-PKCS1-v1_5', privateKey, new TextEncoder().encode(input));
  return input+'.'+b64(new Uint8Array(sig));
}

class FakeD1 {
  row = null;
  prepare(sql) {
    const db = this;
    return { bind(...args) {
      return {
        async first() { return db.row ? {...db.row} : null; },
        async run() {
          if (sql.startsWith('INSERT INTO cloud_state')) {
            const [google_sub,owner_email,payload_json,updated_at,expected] = args;
            if (!db.row) {
              if (expected !== 0) return {meta:{changes:0}};
              db.row = {google_sub,owner_email,payload_json,version:1,updated_at};
              return {meta:{changes:1}};
            }
            if (db.row.version !== expected) return {meta:{changes:0}};
            db.row = {google_sub,owner_email,payload_json,version:db.row.version+1,updated_at};
            return {meta:{changes:1}};
          }
          if (sql.startsWith('DELETE FROM cloud_state')) {
            if (db.row && db.row.google_sub === args[0]) db.row = null;
            return {meta:{changes:1}};
          }
          throw new Error('unexpected SQL');
        }
      };
    }};
  }
}

const { default: worker } = await import('../index.js');
const db = new FakeD1();
const paperCalls=[];const paperStub={async fetch(req){const u=new URL(req.url);paperCalls.push(u.pathname);if(u.pathname==='/state')return new Response(JSON.stringify({ok:true,state:{running:false,positions:[]}}));if(u.pathname==='/ticket')return new Response(JSON.stringify({ok:true}));return new Response(JSON.stringify({ok:true}));}};
const env = { GOOGLE_CLIENT_ID:CLIENT, AI_BOAT_OWNER_EMAIL:OWNER, AI_BOAT_DB:db, PAPER_HUB:{getByName:n=>{assert.equal(n,'owner:shared');return paperStub}}, ALLOWED_ORIGIN:'https://rahul20096469.github.io' };
const req = async (path, method='GET', jwt='', body=null) => worker.fetch(new Request('https://worker.test'+path,{method,headers:{Origin:env.ALLOWED_ORIGIN,...(jwt?{Authorization:'Bearer '+jwt}:{}),...(body?{'Content-Type':'application/json'}:{})},body:body?JSON.stringify(body):undefined}),env);

// Replace outbound fetch only for the Google public signing-key endpoint.
globalThis.fetch = async url => {
  assert.equal(String(url),'https://www.googleapis.com/oauth2/v3/certs');
  return new Response(JSON.stringify({keys:[jwk]}),{status:200,headers:{'content-type':'application/json'}});
};

let ownerToken;
test('CORS preflight explicitly permits Authorization header', async () => {
  const r = await req('/api/cloud/snapshot','OPTIONS');
  assert.equal(r.status,204);
  assert.match(r.headers.get('access-control-allow-headers')||'',/authorization/i);
  assert.match(r.headers.get('access-control-allow-methods')||'',/PUT/i);
  assert.match(r.headers.get('access-control-allow-methods')||'',/DELETE/i);
});
test('cloud routes require Google ID token and do not rely on CLIENT_KEY', async () => {
  const r = await req('/api/auth/google','POST');
  assert.equal(r.status,401);
});
test('verified owner Google token authenticates', async () => {
  ownerToken = await token();
  const r = await req('/api/auth/google','POST',ownerToken,{});
  assert.equal(r.status,200);
  assert.equal((await r.json()).provider,'google');
});
test('non-owner Google account is rejected', async () => {
  const r = await req('/api/auth/google','POST',await token('someone-else@gmail.com'),{});
  assert.equal(r.status,401);
});
test('versioned D1 snapshot saves, strips API credentials, conflicts safely, and clears', async () => {
  let r = await req('/api/cloud/snapshot','GET',ownerToken);
  assert.equal((await r.json()).exists,false);
  r = await req('/api/cloud/snapshot','PUT',ownerToken,{version:0,snapshot:{paperbot_v1:{trades:[1],apis:[{secret:'do-not-save'}]},paperbot_lv:{cash:1000},paperbot_chat:[{m:'chat stays in PaperHub'}],paperbot_set:{token:'never'},CLIENT_KEY:'never'}});
  assert.equal(r.status,200);
  const saved = JSON.parse(db.row.payload_json);
  assert.equal('paperbot_v1' in saved,false);
  assert.deepEqual(saved.paperbot_lv,{cash:1000});
  assert.equal('paperbot_set' in saved,false);assert.equal('paperbot_chat' in saved,false);
  assert.equal('CLIENT_KEY' in saved,false);
  r = await req('/api/cloud/snapshot','PUT',ownerToken,{version:0,snapshot:{paperbot_lv:{cash:999}}});
  assert.equal(r.status,409);
  r = await req('/api/cloud/clear','DELETE',ownerToken);
  assert.equal(r.status,200);
  r = await req('/api/cloud/snapshot','GET',ownerToken);
  assert.equal((await r.json()).exists,false);
});

test('central paper endpoints require owner Google token and issue one-time WebSocket ticket', async () => {
  let r=await req('/api/paper/state');assert.equal(r.status,401);
  r=await req('/api/paper/state','GET',ownerToken);assert.equal(r.status,200);assert.equal((await r.json()).state.running,false);
  r=await req('/api/paper/ws-ticket','POST',ownerToken,{});assert.equal(r.status,200);const j=await r.json();assert.equal(j.ok,true);assert.match(j.ticket,/^[a-f0-9]{48}$/);assert.ok(paperCalls.includes('/ticket'));
});


test('shared chat endpoint requires owner auth and returns CORS headers for GitHub Pages', async () => {
  let r=await req('/api/paper/chat','GET');assert.equal(r.status,401);
  r=await req('/api/paper/chat','GET',ownerToken);assert.equal(r.status,200);assert.equal(r.headers.get('access-control-allow-origin'),env.ALLOWED_ORIGIN);
  r=await req('/api/paper/chat','POST',ownerToken,{clientMessageId:'chat_route_test_01',message:'hello'});assert.equal(r.status,200);
});
