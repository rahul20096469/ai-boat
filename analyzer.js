// AI-BOAT isolated Analyzer Layer. Deterministic rules only; no order execution.
const finite = x => typeof x === 'number' && Number.isFinite(x);
const mean = xs => xs.length ? xs.reduce((a,b)=>a+b,0)/xs.length : null;
function ema(xs, period) { if(xs.length<period)return null; let v=mean(xs.slice(0,period)); const k=2/(period+1); for(let i=period;i<xs.length;i++)v=xs[i]*k+v*(1-k); return v; }
function rsi(xs, period=14) { if(xs.length<=period)return null; let up=0,dn=0; for(let i=xs.length-period;i<xs.length;i++){const d=xs[i]-xs[i-1];if(d>0)up+=d;else dn-=d;} if(dn===0)return 100; const rs=(up/period)/(dn/period);return 100-100/(1+rs); }
export function evaluateAnalyzer({instrumentKey, symbol, candles, quote, timeframe=5, now=Date.now(), minRR=2}) {
 const reasons=[]; const codes=[]; const status=(s)=>({tool:'ai-boat-analyzer',version:1,status:s,symbol:symbol||instrumentKey,instrumentKey,timeframe,checkedAt:now,dataAsOf:quote&&quote.ltt||null,source:'UPSTOX_V3',method:'RULE_BASED_NOT_AI',reasons,codes});
 if(typeof instrumentKey!=='string'||!instrumentKey.includes('|')){reasons.push('Instrument key is not verified/valid.');codes.push('INVALID_INSTRUMENT');return status('BLOCK');}
 if(!quote||!finite(quote.ltp)||quote.ltp<=0||!finite(quote.receivedAt)||!finite(quote.ltt)||now-quote.receivedAt>10000||now-quote.ltt>10000||quote.ltt>now+60000){reasons.push('This instrument has no fresh validated Upstox tick (10-second limit).');codes.push('STALE_OR_MISSING_QUOTE');return status('WAIT');}
 if(!Array.isArray(candles)){reasons.push('Historical candles are unavailable.');codes.push('CANDLES_UNAVAILABLE');return status('WAIT');}
 const rows=candles.filter(c=>c&&[c.t,c.o,c.h,c.l,c.c].every(finite)&&c.c>0&&c.h>=Math.max(c.o,c.c)&&c.l<=Math.min(c.o,c.c)&&c.h>=c.l).sort((a,b)=>a.t-b.t);
 const uniq=[];for(const c of rows)if(!uniq.length||uniq[uniq.length-1].t!==c.t)uniq.push(c);
 if(uniq.length<60){reasons.push('At least 60 completed, valid candles are required; found '+uniq.length+'.');codes.push('INSUFFICIENT_CANDLES');return status('WAIT');}
 const closes=uniq.map(c=>c.c), last=closes.at(-1), e20=ema(closes,20), e50=ema(closes,50), rv=rsi(closes,14);
 const tr=[];for(let i=1;i<uniq.length;i++){const c=uniq[i],p=uniq[i-1];tr.push(Math.max(c.h-c.l,Math.abs(c.h-p.c),Math.abs(c.l-p.c)));}
 const atr=mean(tr.slice(-14));const vols=uniq.slice(-21,-1).map(c=>Number(c.v)).filter(finite);const curVol=Number(uniq.at(-1).v);const avgVol=mean(vols);const volOK=finite(curVol)&&finite(avgVol)&&avgVol>0?curVol>=avgVol*1.1:null;
 const prior=uniq.slice(-21,-1),high=Math.max(...prior.map(c=>c.h)),low=Math.min(...prior.map(c=>c.l));
 const up=last>e20&&e20>e50&&last>high&&rv>=50&&rv<=75;const down=last<e20&&e20<e50&&last<low&&rv<=50&&rv>=25;
 let direction='NONE',decision='WAIT';
 if(up&&volOK!==false){direction='BUY';decision='PASS';} else if(down&&volOK!==false){direction='SELL';decision='PASS';}
 if(volOK===null){reasons.push('Reliable volume is unavailable; volume confirmation cannot pass.');codes.push('VOLUME_UNAVAILABLE');decision='WAIT';direction='NONE';}
 else if(volOK===false){reasons.push('Latest completed candle volume is below 1.1× the prior 20-candle average.');codes.push('VOLUME_NOT_CONFIRMED');decision='WAIT';direction='NONE';}
 if(decision==='WAIT'&&reasons.length===0){reasons.push('Trend, breakout and RSI conditions are not aligned.');codes.push('NO_VALID_SETUP');}
 const entry=decision==='PASS'?quote.ltp:null, stop=decision==='PASS'?atr:null;
 let sl=null,target=null,rr=null;
 if(decision==='PASS'&&finite(atr)&&atr>0){sl=direction==='BUY'?entry-1.5*atr:entry+1.5*atr;target=direction==='BUY'?entry+3*atr:entry-3*atr;rr=Math.abs(target-entry)/Math.abs(entry-sl);if(!finite(rr)||rr<Math.max(2,minRR)){decision='BLOCK';direction='NONE';sl=null;target=null;rr=null;reasons.push('Calculated risk/reward is below configured minimum.');codes.push('RR_BELOW_MINIMUM');}}
 const out=status(decision);Object.assign(out,{direction,entry,stopLoss:sl,target,riskReward:rr,indicators:{ema20:e20,ema50:e50,rsi14:rv,atr14:atr,volumeRatio:finite(avgVol)&&avgVol>0&&finite(curVol)?curVol/avgVol:null,breakoutHigh:high,breakoutLow:low,candles:uniq.length},checks:{quoteFresh:true,candlesReady:true,volumeConfirmed:volOK===true,ruleSetup:decision==='PASS',paperEngineIndependent:true}});
 if(decision==='PASS')out.reasons.push('Rule conditions aligned. This is an analysis candidate, not a trade instruction; PaperHub must independently validate any proposed paper entry.');
 return out;
}
