// Downloads official Upstox instrument masters. No credentials are sent to these public static URLs.
import { normalizeUniverseRows } from './market-discovery.js';
const URLS=['https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz','https://assets.upstox.com/market-quote/instruments/exchange/BSE.json.gz'];
async function bytesToText(response){
  const bytes=await response.arrayBuffer();
  if(bytes.byteLength>35*1024*1024)throw new Error('instrument master exceeds safe size limit');
  const u=new Uint8Array(bytes), gzip=u[0]===0x1f&&u[1]===0x8b;
  if(!gzip)return new TextDecoder().decode(u);
  if(typeof DecompressionStream!=='function')throw new Error('gzip decompression is unavailable in this Worker runtime');
  const stream=new Blob([u]).stream().pipeThrough(new DecompressionStream('gzip'));
  const text=await new Response(stream).text();
  if(text.length>100*1024*1024)throw new Error('decompressed instrument master exceeds safe size limit');
  return text;
}
export async function fetchOfficialUniverse(fetchImpl=fetch,now=Date.now()){
  const all=[];
  for(const url of URLS){
    const r=await fetchImpl(url,{headers:{accept:'application/json'},signal:AbortSignal.timeout(20000)});
    if(!r.ok)throw new Error('official instrument master fetch failed: HTTP '+r.status);
    const j=JSON.parse(await bytesToText(r));
    if(!Array.isArray(j))throw new Error('official instrument master is not a JSON array');
    all.push(...j);
  }
  return normalizeUniverseRows(all,now);
}
