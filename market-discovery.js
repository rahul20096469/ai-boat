// AI-BOAT Full Market Discovery primitives. Pure functions only; no orders or simulated prices.
export const MARKET_INDEX_KEYS = ['NSE_INDEX|Nifty 50','NSE_INDEX|Nifty Bank','NSE_INDEX|India VIX'];
const validKey = x => typeof x === 'string' && /^(NSE_EQ|BSE_EQ|NSE_FO|BSE_FO|NSE_INDEX)\|[A-Za-z0-9_ .&-]{1,100}$/.test(x);
const finite = x => Number.isFinite(Number(x)) ? Number(x) : null;

export function normalizeUniverseRows(rows, now = Date.now()) {
  if (!Array.isArray(rows)) throw new TypeError('instrument master must be an array');
  const cash = new Map(), futures = [];
  for (const r of rows) {
    if (!r || typeof r !== 'object' || !validKey(r.instrument_key)) continue;
    const seg = String(r.segment || '');
    const typ = String(r.instrument_type || '').toUpperCase();
    if ((seg === 'NSE_EQ' || seg === 'BSE_EQ') && typ === 'EQ' && r.isin && /^[A-Z0-9]{12}$/.test(String(r.isin))) {
      const item = { instrumentKey:r.instrument_key, exchange:seg.slice(0,3), symbol:String(r.trading_symbol||'').slice(0,40), name:String(r.name||'').slice(0,120), isin:String(r.isin), underlyingKey:r.instrument_key };
      if (!item.symbol) continue;
      const prev = cash.get(item.isin);
      // Prefer NSE listing when the same ISIN is listed on both exchanges; keep BSE-only securities.
      if (!prev || (prev.exchange === 'BSE' && item.exchange === 'NSE')) cash.set(item.isin,item);
    } else if ((seg === 'NSE_FO' || seg === 'BSE_FO') && typ === 'FUT' && validKey(r.underlying_key)) {
      const expiry = finite(r.expiry);
      if (expiry && expiry >= now) futures.push({instrumentKey:r.instrument_key,underlyingKey:r.underlying_key,expiry,exchange:seg.slice(0,3),symbol:String(r.trading_symbol||'').slice(0,60)});
    }
  }
  const ordered = [...cash.values()].sort((a,b)=>a.instrumentKey.localeCompare(b.instrumentKey));
  const nearest = new Map();
  for (const f of futures.sort((a,b)=>a.expiry-b.expiry)) if (!nearest.has(f.underlyingKey)) nearest.set(f.underlyingKey,f);
  return { cash:ordered, futures:[...nearest.values()], cashCount:ordered.length, futureCount:nearest.size, fetchedAt:now };
}

export function chunks(items, size=500) {
  if (!Array.isArray(items) || !Number.isInteger(size) || size<1 || size>500) throw new TypeError('invalid batch input');
  const out=[]; for(let i=0;i<items.length;i+=size) out.push(items.slice(i,i+size)); return out;
}

export function normalizeQuoteMap(data) {
  const out = new Map();
  if (!data || typeof data !== 'object' || Array.isArray(data)) return out;
  for (const [key,q] of Object.entries(data)) {
    if (!q || typeof q !== 'object') continue;
    const instrumentKey = validKey(q.instrument_token) ? q.instrument_token : (validKey(key) ? key : null);
    if (!instrumentKey) continue;
    out.set(instrumentKey,{instrumentKey,lastPrice:finite(q.last_price),prevClose:finite(q.prev_close_price),volume:finite(q.volume ?? q.ohlc?.volume),oi:finite(q.oi),previousOi:finite(q.previous_oi),timestamp:q.timestamp||q.ohlc?.ts||null,symbol:String(q.symbol||'').slice(0,60)});
  }
  return out;
}

export function classifyOperatorPattern(cash, future) {
  if (!cash || !future || cash.lastPrice===null || cash.prevClose===null || future.oi===null || future.previousOi===null || future.previousOi<=0) return {status:'N/A',pattern:'OI_DATA_UNAVAILABLE',priceChangePct:null,oiChangePct:null};
  const priceChangePct=(cash.lastPrice-cash.prevClose)/cash.prevClose*100;
  const oiChangePct=(future.oi-future.previousOi)/future.previousOi*100;
  const eps=0.05;
  let pattern='NO_CLEAR_BUILDUP';
  if(priceChangePct>eps&&oiChangePct>eps)pattern='LONG_BUILDUP';
  else if(priceChangePct< -eps&&oiChangePct>eps)pattern='SHORT_BUILDUP';
  else if(priceChangePct>eps&&oiChangePct< -eps)pattern='SHORT_COVERING';
  else if(priceChangePct< -eps&&oiChangePct< -eps)pattern='LONG_UNWINDING';
  return {status:'DATA_READY',pattern,priceChangePct,oiChangePct};
}

export function buildOperatorCandidates(rows) {
  const usable=rows.filter(x=>x && x.cash && x.cash.lastPrice>0 && x.cash.volume>0);
  const turnovers=usable.map(x=>x.cash.lastPrice*x.cash.volume).sort((a,b)=>a-b);
  const threshold=turnovers.length?turnovers[Math.floor((turnovers.length-1)*0.70)]:Infinity;
  return usable.map(x=>{
    const turnover=x.cash.lastPrice*x.cash.volume;
    const op=classifyOperatorPattern(x.cash,x.future);
    const liquid=turnover>=threshold;
    const directional=['LONG_BUILDUP','SHORT_BUILDUP','SHORT_COVERING','LONG_UNWINDING'].includes(op.pattern);
    const score=(liquid?35:0)+(directional?35:0)+Math.min(30,Math.abs(op.priceChangePct||0)*3+Math.abs(op.oiChangePct||0)*0.5);
    return {instrumentKey:x.cash.instrumentKey,symbol:x.cash.symbol,exchange:x.cash.exchange,lastPrice:x.cash.lastPrice,volume:x.cash.volume,turnover,liquid,operator:op,score:Number(score.toFixed(2)),status:op.status==='N/A'?'WAIT':(liquid&&directional?'CANDIDATE':'DATA_READY')};
  }).sort((a,b)=>b.score-a.score);
}

export function calculateMarketMood(indexQuotes, breadthRows) {
  const q=indexQuotes instanceof Map?indexQuotes:new Map();
  const nifty=q.get('NSE_INDEX|Nifty 50'), bank=q.get('NSE_INDEX|Nifty Bank'), vix=q.get('NSE_INDEX|India VIX');
  const valid=breadthRows.filter(x=>x && x.lastPrice>0 && x.prevClose>0);
  const advances=valid.filter(x=>x.lastPrice>x.prevClose).length, declines=valid.filter(x=>x.lastPrice<x.prevClose).length;
  const breadth=valid.length?(advances-declines)/valid.length:null;
  const idx=(x)=>x&&x.prevClose>0?((x.lastPrice-x.prevClose)/x.prevClose*100):null;
  const n=idx(nifty), b=idx(bank);
  let score=0,signals=0;
  for(const v of [n,b])if(v!==null){score+=Math.sign(v);signals++;}
  if(breadth!==null){score+=Math.sign(breadth);signals++;}
  const mood=signals<2?'NEUTRAL':score>=2?'BULLISH':score<=-2?'BEARISH':'NEUTRAL';
  return {mood,score,signals,niftyChangePct:n,bankNiftyChangePct:b,breadth,advances,declines,covered:valid.length,indiaVix:vix?.lastPrice??null,source:'UPSTOX_VERIFIED_QUOTES',checkedAt:Date.now()};
}
