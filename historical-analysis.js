// AI-BOAT Phase 2: verified Upstox V3 historical candles and strict multi-timeframe confirmation.
// No synthetic candles, no order placement, no incomplete-candle confirmation.
const finite = n => typeof n === 'number' && Number.isFinite(n);
const IST_OFFSET_MS = 330 * 60 * 1000;

export function normalizeHistoricalCandles(raw, now = Date.now(), intervalMinutes = 5) {
  if (!Array.isArray(raw)) return [];
  const rows = [];
  for (const row of raw) {
    if (!Array.isArray(row) || row.length < 6) continue;
    const t = typeof row[0] === 'number' ? row[0] : Date.parse(row[0]);
    const [o,h,l,c,v] = row.slice(1,6).map(Number);
    if (!Number.isFinite(t) || ![o,h,l,c,v].every(Number.isFinite) || o<=0 || c<=0 || h<Math.max(o,c) || l>Math.min(o,c) || h<l || v<0) continue;
    // Candle timestamps are candle-start timestamps. Keep only candles whose full interval has ended.
    if (t + intervalMinutes*60000 > now) continue;
    rows.push({t,o,h,l,c,v});
  }
  rows.sort((a,b)=>a.t-b.t);
  const unique=[];
  for(const c of rows) { if(unique.length && unique[unique.length-1].t===c.t) unique[unique.length-1]=c; else unique.push(c); }
  return unique;
}

export function timeframeTrend(candles, timeframe, minCandles = 50) {
  if (!Array.isArray(candles) || candles.length < minCandles) return {timeframe,status:'WAIT',direction:'NONE',candles:Array.isArray(candles)?candles.length:0,reason:`${timeframe}: at least ${minCandles} completed valid candles required.`};
  const closes=candles.map(x=>x.c);
  const ema=(period)=>{if(closes.length<period)return null;let v=closes.slice(0,period).reduce((a,b)=>a+b,0)/period;const k=2/(period+1);for(let i=period;i<closes.length;i++)v=closes[i]*k+v*(1-k);return v;};
  const e20=ema(20),e50=ema(50),last=closes.at(-1);
  let direction='NONE';
  if(last>e20 && e20>e50) direction='BUY';
  else if(last<e20 && e20<e50) direction='SELL';
  return {timeframe,status:direction==='NONE'?'WAIT':'DATA_READY',direction,candles:candles.length,lastClose:last,ema20:e20,ema50:e50,reason:direction==='NONE'?`${timeframe}: price and EMA trend are not aligned.`:'Completed-candle EMA trend aligned.'};
}

export function evaluateMultiTimeframeConfirmation({candles5m=[],candles15m=[],candles1h=[],technicalStatus='WAIT',technicalDirection='NONE'}={}) {
  const frames=[timeframeTrend(candles5m,'5m'),timeframeTrend(candles15m,'15m'),timeframeTrend(candles1h,'1H')];
  const directions=frames.map(x=>x.direction);
  const allReady=frames.every(x=>x.status==='DATA_READY');
  const aligned=allReady && directions.every(x=>x===directions[0]) && directions[0]!=='NONE' && directions[0]===technicalDirection;
  const status=aligned && technicalStatus==='PASS' ? 'PASS' : 'WAIT';
  const reasons=[];
  if(!allReady) reasons.push('एक या अधिक timeframe में पर्याप्त completed historical candles उपलब्ध नहीं हैं।');
  else if(!aligned) reasons.push('5m, 15m और 1H trend तथा 5m technical direction एक ही दिशा में confirm नहीं कर रहे हैं।');
  if(technicalStatus!=='PASS') reasons.push('5m technical setup स्वयं PASS नहीं हुआ।');
  return {status,direction:aligned?directions[0]:'NONE',frames,reasons,completedCandlesOnly:true,partialCandlesUsed:false};
}

export async function fetchHistoricalCandlesV3(env, instrumentKey, unit, interval, now=Date.now()) {
  if (!/^(NSE_EQ|BSE_EQ)\|[A-Z0-9]{12}$/.test(String(instrumentKey))) throw new Error('Invalid verified cash-equity instrument key');
  if (!['minutes','hours'].includes(unit)) throw new Error('Unsupported candle unit');
  const n=Number(interval); if(!Number.isInteger(n)||n<1||n>(unit==='minutes'?15:1)) throw new Error('Unsupported candle interval');
  const token=String(env.AI_BOAT_UPSTOX_ANALYTICS_TOKEN||'').trim(); if(!token) throw new Error('Upstox analytics token is not configured');
  const ist=new Date(now+IST_OFFSET_MS); const to=ist.toISOString().slice(0,10);
  const days=unit==='hours'?90:30; const fromDate=new Date(now-days*86400000+IST_OFFSET_MS).toISOString().slice(0,10);
  const encoded=encodeURIComponent(instrumentKey);
  const historical=`https://api.upstox.com/v3/historical-candle/${encoded}/${unit}/${n}/${to}/${fromDate}`;
  const intraday=`https://api.upstox.com/v3/historical-candle/intraday/${encoded}/${unit}/${n}`;
  const headers={Authorization:'Bearer '+token,Accept:'application/json'};
  const [histResp,dayResp]=await Promise.all([
    fetch(historical,{headers,signal:AbortSignal.timeout(10000)}),
    fetch(intraday,{headers,signal:AbortSignal.timeout(10000)})
  ]);
  if(histResp.status===429||dayResp.status===429) throw new Error('Upstox historical candle rate limit reached');
  if(!histResp.ok||!dayResp.ok) throw new Error(`Upstox candle request failed: historical HTTP ${histResp.status}, intraday HTTP ${dayResp.status}`);
  const [hist,day]=await Promise.all([histResp.json(),dayResp.json()]);
  if(hist?.status!=='success'||!Array.isArray(hist?.data?.candles)||day?.status!=='success'||!Array.isArray(day?.data?.candles)) throw new Error('Upstox historical/intraday candle response was invalid');
  return normalizeHistoricalCandles([...hist.data.candles,...day.data.candles],now,unit==='hours'?n*60:n);
}

export function quoteForAnalyzer(q, now=Date.now()) {
  if(!q || !finite(q.lastPrice) || q.lastPrice<=0 || typeof q.timestamp!=='string') return null;
  const ltt=typeof q.timestamp==='number'?q.timestamp:Date.parse(q.timestamp);
  if(!Number.isFinite(ltt) || now-ltt>10000 || ltt>now+60000) return null;
  return {ltp:q.lastPrice,receivedAt:now,ltt};
}

export function mapMarketToolBucket(status) {
  const s=String(status||'').toUpperCase();
  if(s==='PASS') return 'PASS';
  if(s==='DATA_READY'||s==='READY') return 'READY';
  if(s==='WAIT'||s==='BLOCK') return 'WAIT';
  if(s==='ERROR'||s==='SOURCE_ERROR') return 'ERROR';
  if(s==='N/A'||s==='NA'||s.startsWith('NO_')||s.startsWith('AWAITING_')||s==='RECORD_ONLY') return 'N_A';
  return 'OTHER';
}
