import { DurableObject } from 'cloudflare:workers';
import { INSTRUMENT_KEY_RE } from './proto.js';

const j = (o, status=200) => new Response(JSON.stringify(o), {status, headers:{'content-type':'application/json','cache-control':'no-store'}});
const validKey = s => typeof s === 'string' && INSTRUMENT_KEY_RE.test(s);
const num = (v,min=0,max=1e12) => Number.isFinite(v) && v>=min && v<=max;
const clone = x => JSON.parse(JSON.stringify(x));
const istParts = () => Object.fromEntries(new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kolkata',weekday:'short',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(new Date()).map(x=>[x.type,x.value]));
const pastSquareOff = time => { const v=istParts(); return !['Sat','Sun'].includes(v.weekday) && (v.hour+':'+v.minute)>=(time||'15:15'); };

// One owner-scoped authoritative paper account. All commands are serialized by this DO.
export class PaperHub extends DurableObject {
  constructor(ctx, env) {
    super(ctx,env); this.env=env; this.ctx=ctx; this.clients=new Set(); this.serialTail=Promise.resolve(); this.ownerSub=''; this.feedSyncReady=false; this.lastTickPersistAt=0;
    this.ready=ctx.blockConcurrencyWhile(async()=>{this.ownerSub=String(await ctx.storage.get('ownerSub')||'');const saved=await ctx.storage.get('paper');const base=this.initial();this.s=saved?{...base,...saved,cfg:{...base.cfg,...(saved.cfg||{})},chatMessages:Array.isArray(saved.chatMessages)?saved.chatMessages:[],chatSeen:Array.isArray(saved.chatSeen)?saved.chatSeen:[],chatRate:Array.isArray(saved.chatRate)?saved.chatRate:[]}:base;});
  }
  initial(){return {schema:1,configSchemaVersion:0,seq:0,running:false,paused:false,avail:10000,dayStart:10000,dayN:0,day:'',cfg:{capital:10000,maxPositions:3,maxTrades:5,riskPct:.5,maxDailyLossPct:2,maxConsecutiveLosses:3,cooldownMinutes:5,maxExposurePct:60,trailingEnabled:true,targetExtensionEnabled:true,maxTargetExtensions:2,strategy:'auto',timeframe:1,slT:'atr',slV:1.5,tpT:'rr',tpV:2,rr:2,wa:true},positions:[],history:[],seen:[],chatMessages:[],chatSeen:[],chatRate:[],sqPending:false,riskHalt:null,squareOff:'15:15',updatedAt:Date.now()};}
  todayKey(){return new Date().toLocaleDateString('en-CA',{timeZone:'Asia/Kolkata'});}
  rollDay(){
    const today=this.todayKey();
    if(this.s.day!==today){
      this.s.day=today;this.s.dayN=0;
      this.s.dayStart=this.s.avail+this.s.positions.reduce((a,p)=>a+p.notional+(p.last-p.entry)*p.qty*p.dir,0);
      if(this.s.riskHalt&&this.s.riskHalt.day!==today)this.s.riskHalt=null;
    }
    return today;
  }
  dailyNet(){
    const today=this.s.day||this.todayKey();
    const realized=this.s.history.filter(x=>x.day===today).reduce((a,x)=>a+Number(x.net||0),0);
    const unrealized=this.s.positions.reduce((a,p)=>a+(Number(p.last||p.entry)-p.entry)*p.qty*p.dir,0);
    return Math.round((realized+unrealized)*100)/100;
  }
  applyDailyLossGuard(){
    const limit=Math.max(1,Number(this.s.dayStart||this.s.cfg.capital)*Number(this.s.cfg.maxDailyLossPct||0)/100);
    const net=this.dailyNet();
    if(net<=-limit&&!this.s.riskHalt){
      this.s.running=false;this.s.paused=true;
      this.s.riskHalt={day:this.s.day||this.todayKey(),at:Date.now(),net,limit,reason:'DAILY_LOSS_LIMIT'};
      return true;
    }
    return false;
  }
  async feedIsFresh(){
    try{
      const stub=this.env.FEED_HUB.getByName('main');
      const r=await stub.fetch('https://hub/status');
      if(!r.ok)return false;
      const s=await r.json();
      return s.state==='LIVE'&&Number.isFinite(s.lastMessageAgeMs)&&s.lastMessageAgeMs<=10000;
    }catch(e){return false;}
  }
  serial(fn){const next=this.serialTail.then(fn,fn);this.serialTail=next.catch(()=>{});return next;}
  async fetch(req){await this.ready;const owner=String(req.headers.get('x-ai-boat-owner-sub')||'');if(owner&&owner.length<=255){this.ownerSub=owner;await this.ctx.storage.put('ownerSub',owner);if(!this.feedSyncReady){const ok=await this.syncFeedKeys();this.feedSyncReady=!!ok;}}const u=new URL(req.url),p=u.pathname;
    if(p==='/ticket'&&req.method==='POST')return this.serial(async()=>{let b={};try{b=await req.json()}catch{}if(typeof b.ticket!=='string'||!/^[A-Za-z0-9_-]{32,100}$/.test(b.ticket))return j({ok:false},400);await this.ctx.storage.put('ws_ticket:'+b.ticket,Date.now()+60000);return j({ok:true});});
    if(p==='/ws')return this.serial(()=>this.ws(req));
    if(p==='/state')return this.serial(()=>j({ok:true,state:this.publicState()}));
    if(p==='/command'&&req.method==='POST'){let b;try{b=await req.json()}catch{return j({ok:false,error:'invalid JSON'},400)}return this.serial(()=>this.command(b));}
    if(p==='/ticks'&&req.method==='POST') {let b;try{b=await req.json()}catch{return j({ok:false,error:'invalid JSON'},400)}return this.serial(()=>this.ticks(b));}
    if(p==='/chat')return this.serial(async()=>{if(req.method==='GET')return j({ok:true,messages:clone(this.s.chatMessages||[])});if(req.method==='DELETE'){this.s.chatMessages=[];this.s.chatSeen=[];await this.save();this.broadcast({type:'paper_chat',messages:[]});return j({ok:true,messages:[]});}if(req.method==='POST'){let b={};try{b=await req.json()}catch{return j({ok:false,error:'invalid JSON'},400)}return this.chatSend(b);}return j({ok:false,error:'method not allowed'},405);});
    if(p==='/paper-keys')return this.serial(()=>j({ok:true,keys:this.s.positions.map(x=>x.key)}));
    return j({ok:false,error:'not found'},404);
  }
  publicState(){const {seen,chatSeen,chatRate,chatMessages,...safe}=this.s;safe.positions=(safe.positions||[]).map(p=>{const {samples,...visible}=p;return visible});return clone(safe)}
  async save(){this.s.seq++;this.s.updatedAt=Date.now();await this.ctx.storage.put('paper',this.s);this.broadcast({type:'paper_state',state:this.publicState()});}
  async chatSend(b){
    const message=String(b&&b.message||'').replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/g,'').trim();
    const clientMessageId=String(b&&b.clientMessageId||'');
    if(!/^[A-Za-z0-9_-]{8,100}$/.test(clientMessageId)||!message||message.length>1200)return j({ok:false,error:'message (1–1200 chars) and clientMessageId are required'},400);
    this.s.chatSeen=this.s.chatSeen||[];if(this.s.chatSeen.includes(clientMessageId))return j({ok:true,duplicate:true,messages:clone(this.s.chatMessages||[])});
    const now=Date.now();this.s.chatRate=(this.s.chatRate||[]).filter(t=>now-t<60000);if(this.s.chatRate.length>=12)return j({ok:false,error:'Chat rate limit: maximum 12 messages per minute'},429);
    const item={id:clientMessageId,role:'user',text:message,at:now,device:'Signed-in phone'};this.s.chatMessages=this.s.chatMessages||[];this.s.chatMessages.push(item);this.s.chatMessages=this.s.chatMessages.slice(-200);this.s.chatSeen.push(clientMessageId);this.s.chatSeen=this.s.chatSeen.slice(-300);this.s.chatRate.push(now);await this.save();this.broadcast({type:'paper_chat',messages:clone(this.s.chatMessages)});return j({ok:true,messages:clone(this.s.chatMessages)});
  }
  async command(b){
    if(!b||typeof b!=='object'||Array.isArray(b))return j({ok:false,error:'invalid command'},400);
    const id=String(b.commandId||'');if(!/^[A-Za-z0-9_-]{8,100}$/.test(id))return j({ok:false,error:'commandId required'},400);
    if(this.s.seen.includes(id))return j({ok:true,duplicate:true,state:this.publicState()});
    const op=b.op;let result={ok:true};
    const today=this.rollDay();
    if(op==='start'){if(this.applyDailyLossGuard()){await this.save();return j({ok:false,error:'Daily loss limit reached; Paper Engine has been locked for the rest of today.',riskHalt:this.s.riskHalt},409);}if(this.s.riskHalt&&this.s.riskHalt.day===today)return j({ok:false,error:'Daily loss kill-switch is active for today. New entries remain locked until the next IST trading day.',riskHalt:this.s.riskHalt},409);this.s.running=true;this.s.paused=false;}
    else if(op==='pause'){this.s.paused=true;}
    else if(op==='stop'){this.s.running=false;this.s.paused=false;result.note='New entries stopped; open positions remain managed.';}
    else if(op==='open'){
      if(!this.s.running||this.s.paused)return j({ok:false,error:'paper engine is not accepting entries'},409);
      if(this.s.riskHalt&&this.s.riskHalt.day===today)return j({ok:false,error:'Daily loss kill-switch is active for today.',riskHalt:this.s.riskHalt},409);
      if(this.applyDailyLossGuard()){await this.save();return j({ok:false,error:'Daily loss limit reached; Paper Engine has been locked for the rest of today.',riskHalt:this.s.riskHalt},409);}
      if(!await this.feedIsFresh())return j({ok:false,error:'Fresh Upstox feed is not LIVE (last valid frame must be within 10 seconds). Entry blocked.'},409);
      const p=b.position||{};
      if(!validKey(p.key)||typeof p.symbol!=='string'||!/^[A-Z0-9._& -]{1,40}$/.test(p.symbol)||!['BUY','SELL'].includes(p.side)||!num(p.qty,1,100000)||!Number.isInteger(p.qty)||!num(p.entry,0.01,1e8)||!num(p.sl,0.01,1e8)||!num(p.target,0.01,1e8)||!num(p.notional,0.01,1e12)||Math.abs(p.notional-p.qty*p.entry)>Math.max(.02,p.qty*.01))return j({ok:false,error:'invalid position proposal'},400);
      // P0: independently verify the submitted entry against this exact instrument's latest Upstox tick.
      let quote;
      try{const stub=this.env.FEED_HUB.getByName('main');const qr=await stub.fetch('https://hub/quote?instrument_key='+encodeURIComponent(p.key));if(!qr.ok)return j({ok:false,error:'No fresh validated Upstox quote exists for this exact instrument. Entry blocked.'},409);const qb=await qr.json();quote=qb.quote;}catch(e){return j({ok:false,error:'Could not verify this instrument quote. Entry blocked.'},503);}
      const quoteNow=Date.now();
      if(!quote||!num(quote.ltp,.01,1e8)||!num(quote.receivedAt,1,quoteNow)||!num(quote.ltt,1,quoteNow+60000)||quoteNow-quote.receivedAt>10000||quoteNow-quote.ltt>10000||quote.ltt>quoteNow+60000)return j({ok:false,error:'This instrument quote is stale or invalid (maximum age 10 seconds). Entry blocked.'},409);
      const quoteDrift=Math.abs(p.entry-quote.ltp)/quote.ltp;
      if(quoteDrift>0.0015)return j({ok:false,error:'Submitted entry differs from the exact instrument live quote by more than 0.15%. Refresh the signal and try again.',quote:{ltp:quote.ltp,receivedAt:quote.receivedAt}},409);
      // Use server-observed quote as authoritative entry; never trust the browser's submitted price.
      p.entry=quote.ltp;p.notional=Math.round(p.qty*p.entry*100)/100;
      if(Math.abs(Number(b.position.notional)-p.notional)>Math.max(.02,p.notional*.0015))return j({ok:false,error:'Position notional changed with the verified live quote. Recalculate quantity and retry.'},409);
      const stopRisk=p.side==='BUY'?p.entry-p.sl:p.sl-p.entry;
      const targetReward=p.side==='BUY'?p.target-p.entry:p.entry-p.target;
      const actualRR=stopRisk>0?targetReward/stopRisk:0;
      const requiredRR=Math.max(2,Number(this.s.cfg.rr)||2);
      if(!(stopRisk>0)||!(targetReward>0)||!Number.isFinite(actualRR)||actualRR+1e-9<requiredRR)return j({ok:false,error:'Trade rejected by server Risk Gate: actual Risk-Reward '+(Number.isFinite(actualRR)?actualRR.toFixed(2):'invalid')+' is below required 1:'+requiredRR.toFixed(2)},409);
      if(this.s.positions.some(x=>x.key===p.key||x.symbol===p.symbol))return j({ok:false,error:'duplicate position'},409);
      if(this.applyDailyLossGuard()){await this.save();return j({ok:false,error:'Daily loss limit reached; Paper Engine has been locked for today.',riskHalt:this.s.riskHalt},409);}
      if(this.s.positions.length>=this.s.cfg.maxPositions||this.s.dayN>=this.s.cfg.maxTrades)return j({ok:false,error:'paper risk limit reached'},409);
      const todayLosses=this.s.history.filter(x=>x.day===today).sort((a,b)=>b.closedAt-a.closedAt);let streak=0;for(const h of todayLosses){if(h.net>=0)break;streak++;}if(streak>=this.s.cfg.maxConsecutiveLosses)return j({ok:false,error:'consecutive-loss limit reached'},409);
      const last=this.s.history[0];if(last&&last.net<0&&Date.now()-last.closedAt<this.s.cfg.cooldownMinutes*60000)return j({ok:false,error:'cooldown after loss'},409);
      const equity=this.s.avail+this.s.positions.reduce((a,x)=>a+x.notional+(x.last-x.entry)*x.qty*x.dir,0);if(this.s.positions.reduce((a,x)=>a+x.notional,0)+p.notional>equity*this.s.cfg.maxExposurePct/100)return j({ok:false,error:'maximum capital allocation reached'},409);
      if(p.notional>this.s.avail||Math.abs(p.entry-p.sl)*p.qty>this.s.avail*this.s.cfg.riskPct/100+0.01)return j({ok:false,error:'capital or risk limit exceeded'},409);
      if((p.side==='BUY'&&p.sl>=p.entry)||(p.side==='BUY'&&p.target<=p.entry)||(p.side==='SELL'&&p.sl<=p.entry)||(p.side==='SELL'&&p.target>=p.entry))return j({ok:false,error:'SL/target direction invalid'},400);
      const pos={id:id,key:p.key,symbol:p.symbol,side:p.side,dir:p.side==='BUY'?1:-1,qty:p.qty,entry:p.entry,sl:p.sl,target:p.target,notional:p.notional,initialRisk:Math.abs(p.entry-p.sl),openedAt:Date.now(),last:p.entry,trail:false,reason:String(p.reason||'').slice(0,300),quoteVerifiedAt:quote.receivedAt,quoteLtt:quote.ltt};
      this.s.avail-=pos.notional;this.s.dayN++;this.s.positions.push(pos);result.positionId=pos.id;
    } else if(op==='close'){
      const pos=this.s.positions.find(x=>x.id===b.positionId);if(!pos)return j({ok:false,error:'position not found'},404);
      const px=Number(pos.last);if(!num(px,0.01,1e8)||!pos.lastAt||Date.now()-pos.lastAt<0||Date.now()-pos.lastAt>10000)return j({ok:false,error:'no recent validated market tick (maximum age 10 seconds); position remains open'},409);
      this.finish(pos,px,String(b.reason||'Manual close').slice(0,80));
    } else if(op==='close_all'){
      const before=this.s.positions.length;let closed=0;
      for(const pos of [...this.s.positions]){const px=Number(pos.last);if(num(px,0.01,1e8)&&pos.lastAt&&Date.now()-pos.lastAt>=0&&Date.now()-pos.lastAt<=10000){this.finish(pos,px,'Close all');closed++;}}
      const remaining=this.s.positions.map(p=>({id:p.id,symbol:p.symbol,lastAt:p.lastAt||null}));
      result.closed=closed;result.remaining=remaining;
      if(remaining.length){result.error='Some positions were NOT closed because their market ticks were stale. They remain open and monitored when valid ticks return.';result.status=409;}
    } else if(op==='clear_all'){
      if(this.s.running)return j({ok:false,error:'Stop the Paper Engine before Clear All'},409);
      const activeHalt=this.s.riskHalt&&this.s.riskHalt.day===today?this.s.riskHalt:null;
      const dayStart=this.s.dayStart,day=this.s.day;
      this.s=this.initial();this.s.day=day;this.s.dayStart=dayStart||this.s.dayStart;this.s.riskHalt=activeHalt;
      if(activeHalt){this.s.running=false;this.s.paused=true;}
      this.s.seen=[id];result.cleared=true;
    } else if(op==='configure'){
      const c=b.config||{};const mp=Number(c.maxPositions??this.s.cfg.maxPositions),mt=Number(c.maxTrades??this.s.cfg.maxTrades),cap=Number(c.capital??this.s.cfg.capital),risk=Number(c.riskPct??this.s.cfg.riskPct),dl=Number(c.maxDailyLossPct??this.s.cfg.maxDailyLossPct),mcl=Number(c.maxConsecutiveLosses??this.s.cfg.maxConsecutiveLosses),cool=Number(c.cooldownMinutes??this.s.cfg.cooldownMinutes),mexp=Number(c.maxExposurePct??this.s.cfg.maxExposurePct),trailing=(c.trailingEnabled===undefined?this.s.cfg.trailingEnabled:c.trailingEnabled),targetExtension=(c.targetExtensionEnabled===undefined?this.s.cfg.targetExtensionEnabled:c.targetExtensionEnabled),maxExt=Number(c.maxTargetExtensions??this.s.cfg.maxTargetExtensions),strategy=String(c.strategy??this.s.cfg.strategy??'auto'),timeframe=Number(c.timeframe??this.s.cfg.timeframe??1),sq=String(c.squareOff||this.s.squareOff||'15:15'),slT=String(c.slT??this.s.cfg.slT??'atr'),slV=Number(c.slV??this.s.cfg.slV??1.5),tpT=String(c.tpT??this.s.cfg.tpT??'rr'),tpV=Number(c.tpV??this.s.cfg.tpV??2),rr=Number(c.rr??this.s.cfg.rr??2),wa=(c.wa===undefined?this.s.cfg.wa:c.wa);
      if(!Number.isInteger(mp)||mp<1||mp>10||!Number.isInteger(mt)||mt<1||mt>30||!num(cap,1000,1e9)||!num(risk,.1,5)||!num(dl,.1,5)||!Number.isInteger(mcl)||mcl<1||mcl>10||!num(cool,0,120)||!num(mexp,10,100)||typeof trailing!=='boolean'||typeof targetExtension!=='boolean'||!Number.isInteger(maxExt)||maxExt<0||maxExt>5||!['auto','scalp','intraday'].includes(strategy)||![1,5,15].includes(timeframe)||!['atr','fixed','pct','swing'].includes(slT)||!num(slV,.01,1000000)||!['rr','fixed','pct'].includes(tpT)||!num(tpV,.01,1000000)||!num(rr,2,100)||typeof wa!=='boolean'||!/^([01]\d|2[0-3]):[0-5]\d$/.test(sq))return j({ok:false,error:'invalid risk settings'},400);
      const delta=Math.round((cap-this.s.cfg.capital)*100)/100;if(this.s.avail+delta<0)return j({ok:false,error:'capital cannot be lowered below invested amount'},409);this.s.avail=Math.round((this.s.avail+delta)*100)/100;this.s.dayStart=Math.max(1,Math.round((this.s.dayStart+delta)*100)/100);this.s.cfg={capital:cap,maxPositions:mp,maxTrades:mt,riskPct:risk,maxDailyLossPct:dl,maxConsecutiveLosses:mcl,cooldownMinutes:cool,maxExposurePct:mexp,trailingEnabled:trailing,targetExtensionEnabled:targetExtension,maxTargetExtensions:maxExt,strategy,timeframe,slT,slV,tpT,tpV,rr,wa};this.s.squareOff=sq;this.s.configSchemaVersion=1;
    } else return j({ok:false,error:'unsupported command'},400);
    this.s.seen.push(id);if(this.s.seen.length>500)this.s.seen=this.s.seen.slice(-500);
    await this.save();await this.syncFeedKeys();const responseStatus=Number(result.status)||200;delete result.status;return j({...result,state:this.publicState()},responseStatus);
  }
  finish(p,px,reason){const gross=Math.round((px-p.entry)*p.qty*p.dir*100)/100;const buy=p.dir>0?p.entry*p.qty:px*p.qty,sell=p.dir>0?px*p.qty:p.entry*p.qty,total=p.entry*p.qty+px*p.qty,brokerage=Math.min(20,.0003*p.entry*p.qty)+Math.min(20,.0003*px*p.qty),exchange=total*.0000297,cost=brokerage+sell*.00025+exchange+.18*(brokerage+exchange)+total*.000001+buy*.00003+total*.0002,net=Math.round((gross-cost)*100)/100;this.s.avail=Math.round((this.s.avail+p.notional+net)*100)/100;this.s.positions=this.s.positions.filter(x=>x.id!==p.id);const {samples,lastTargetExtendAt,...record}=p;this.s.history.unshift({...record,exit:px,gross,cost,net,reason,day:this.s.day,closedAt:Date.now()});this.s.history=this.s.history.slice(0,5000);}
  async ticks(body){if(!body||!body.data||typeof body.data!=='object')return j({ok:false,error:'invalid ticks'},400);this.rollDay();let changed=false;const beforeCount=this.s.positions.length;if(pastSquareOff(this.s.squareOff))this.s.sqPending=true;
    for(const p of [...this.s.positions]){const t=body.data[p.key],px=Number(t&&t.ltp),ltt=Number(t&&t.ltt),vol=Number(t&&t.volume);if(!num(px,.01,1e8)||!Number.isFinite(ltt)||ltt<=0||Date.now()-ltt>300000||ltt>Date.now()+60000||(p.lastAt&&(ltt<p.lastAt||(ltt===p.lastAt&&px===p.last))))continue;p.last=px;p.lastAt=ltt;
      p.samples=p.samples||[];p.samples.push({px,vol:Number.isFinite(vol)&&vol>=0?vol:null,at:ltt});if(p.samples.length>24)p.samples=p.samples.slice(-24);
      if(this.s.sqPending){this.finish(p,px,'Auto square-off');changed=true;continue;}
      const gain=(px-p.entry)*p.dir;
      // Protective stop: only ratchets in the profitable direction.
      if(this.s.cfg.trailingEnabled&&gain>=p.initialRisk){const r=p.initialRisk,next=p.dir>0?Math.max(p.sl,p.entry+.3*r,px-r):Math.min(p.sl,p.entry-.3*r,px+r);if((p.dir>0&&next>p.sl)||(p.dir<0&&next<p.sl)){p.sl=Math.round(next*100)/100;p.trail=true;changed=true;}}
      // Server-side momentum + volume confirmation. Requires full Upstox feed volume,
      // a profit-locked stop, >=80% progress to current target, and 5-sample volume expansion.
      const sm=p.samples,canExtend=this.s.cfg.targetExtensionEnabled&&this.s.cfg.maxTargetExtensions>0&&(p.ext||0)<this.s.cfg.maxTargetExtensions&&p.trail&&p.dir*(p.sl-p.entry)>0&&gain>0&&Math.abs(p.target-p.entry)>0&&gain/Math.abs(p.target-p.entry)>=.8&&Date.now()-(p.lastTargetExtendAt||0)>=30000&&sm.length>=11;
      if(canExtend){const base=sm[sm.length-11],recent=sm[sm.length-1],prevVol=sm.slice(1,6),recentVol=sm.slice(6,11);const validVol=[base,...prevVol,...recentVol].every(x=>Number.isFinite(x.vol));let prev=0,latest=0;if(validVol){for(let i=1;i<6;i++)prev+=Math.max(0,sm[i].vol-sm[i-1].vol);for(let i=6;i<11;i++)latest+=Math.max(0,sm[i].vol-sm[i-1].vol);}const momentum=base.px>0?(recent.px-base.px)/base.px*p.dir:0;const volumeRatio=prev>0?latest/prev:0;if(momentum>=.0005&&volumeRatio>=1.1){p.target=Math.round((p.target+p.dir*p.initialRisk)*100)/100;p.ext=(p.ext||0)+1;p.lastTargetExtendAt=Date.now();p.lastExtensionReason='momentum '+(momentum*100).toFixed(2)+'%, volume '+volumeRatio.toFixed(2)+'x';changed=true;}}
      if((p.dir>0&&px<=p.sl)||(p.dir<0&&px>=p.sl)) {this.finish(p,px,p.trail?'Trailing stop':'Stop-loss');changed=true;}
      else if((p.dir>0&&px>=p.target)||(p.dir<0&&px<=p.target)){this.finish(p,px,'Target achieved');changed=true;}
    }
    if(this.applyDailyLossGuard())changed=true;
    if(changed){await this.save();if(this.s.positions.length!==beforeCount)await this.syncFeedKeys();else await this.armAlarm();}
    else if(this.s.positions.length){this.s.updatedAt=Date.now();const now=Date.now();if(now-this.lastTickPersistAt>=1000){await this.ctx.storage.put('paper',this.s);this.lastTickPersistAt=now;}this.broadcast({type:'paper_tick',updates:this.s.positions.map(p=>({id:p.id,last:p.last,lastAt:p.lastAt,sl:p.sl,target:p.target,trail:p.trail,ext:p.ext||0,lastExtensionReason:p.lastExtensionReason||''}))});}
    return j({ok:true,changed});
  }
  async syncFeedKeys(){let ok=false;try{if(!this.ownerSub)throw new Error('Google owner identity is not attached to PaperHub request');const stub=this.env.FEED_HUB.getByName('main');const r=await stub.fetch('https://hub/paper-keys',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({ownerSub:this.ownerSub,keys:[...new Set(this.s.positions.map(p=>p.key))]})});if(!r.ok)throw new Error('FeedHub rejected paper subscriptions (HTTP '+r.status+')');ok=true;}catch(e){console.error('[AI-BOAT PAPER] feed_subscription_sync_failed',{message:String(e&&e.message||e).slice(0,160),positions:this.s.positions.length});}await this.armAlarm();return ok;}
  async armAlarm(){if(this.s.positions.length&&this.ctx.storage.setAlarm)await this.ctx.storage.setAlarm(Date.now()+60000);else if(!this.s.positions.length&&this.ctx.storage.deleteAlarm)await this.ctx.storage.deleteAlarm();}
  async alarm(){await this.ready;return this.serial(()=>this.alarmSerial());}
  async alarmSerial(){const today=this.rollDay();if(!this.s.positions.length){if(this.ctx.storage.deleteAlarm)await this.ctx.storage.deleteAlarm();return;}if(pastSquareOff(this.s.squareOff))this.s.sqPending=true;let changed=false;if(this.s.sqPending){for(const p of [...this.s.positions])if(p.lastAt&&Date.now()-p.lastAt<=300000){this.finish(p,p.last,'Auto square-off');changed=true;}}if(changed){await this.save();await this.syncFeedKeys();}else{await this.ctx.storage.put('paper',this.s);if(this.ctx.storage.setAlarm)await this.ctx.storage.setAlarm(Date.now()+60000);}}
  async ws(req){if(req.headers.get('Upgrade')!=='websocket')return new Response('expected websocket',{status:426});const ticket=new URL(req.url).searchParams.get('ticket')||'';const expiry=await this.ctx.storage.get('ws_ticket:'+ticket);if(!expiry||expiry<Date.now())return new Response('unauthorized',{status:401});await this.ctx.storage.delete('ws_ticket:'+ticket);const pair=new WebSocketPair(),client=pair[0],server=pair[1];this.ctx.acceptWebSocket(server);server.serializeAttachment({paper:true});this.clients.add(server);server.send(JSON.stringify({type:'paper_state',state:this.publicState()}));return new Response(null,{status:101,webSocket:client});}
  broadcast(o){const s=JSON.stringify(o);for(const w of this.ctx.getWebSockets()){try{w.send(s)}catch{}}}
}
