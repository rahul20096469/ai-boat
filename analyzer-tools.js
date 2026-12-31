// AI-BOAT India-adapted 13-tool analysis layer. Pure, deterministic, no order execution.
// Exchange/SEBI disclosure adapters accept verified public filing records; they never invent data.
export const INDIA_DISCLOSURE_SOURCES = Object.freeze({
  sebiCorporateFilings: 'https://www.sebi.gov.in/curation/corporate_filings.html',
  nseShareholding: 'https://www.nseindia.com/companies-listing/corporate-filings-shareholding-pattern',
  nseInsiderTrading: 'https://www.nseindia.com/companies-listing/corporate-filings-insider-trading-archive-data',
  bseShareholding: 'https://www.bseindia.com/corporates/Sharehold_Searchnew.aspx',
  bseInsiderTrading: 'https://www.bseindia.com/corporates/xbrldetails.aspx',
  upstoxShareholding: 'https://upstox.com/developer/api-documentation/get-share-holdings/',
  upstoxIncomeStatement: 'https://upstox.com/developer/api-documentation/get-income-statement/',
  upstoxNews: 'https://upstox.com/developer/api-documentation/get-news/'
});
const finite = n => typeof n === 'number' && Number.isFinite(n);
const safeNum = v => { const n = Number(v); return Number.isFinite(n) ? n : null; };
const report = (name, status, details = {}) => ({ name, status, ...details });

// Accepts normalized rows extracted from NSE/BSE Regulation 31 shareholding filings.
export function analyzeIndiaShareholding(records = []) {
  if (!Array.isArray(records) || records.length < 2) return report('Copycat', 'AWAITING_DISCLOSURE_DATA', { source: 'NSE/BSE Regulation 31 shareholding pattern', sourceUrls: [INDIA_DISCLOSURE_SOURCES.nseShareholding, INDIA_DISCLOSURE_SOURCES.bseShareholding], reason: 'At least two dated, verified filing periods are required; no institutional-following signal is inferred.' });
  const rows = records.filter(r => r && typeof r.asOfDate === 'string' && ['NSE','BSE'].includes(String(r.exchange || '').toUpperCase()) && [r.promoterPct,r.fiiPct,r.diiPct].every(v => safeNum(v) !== null) && (r.provider === 'UPSTOX_FUNDAMENTALS' || r.verifiedExchangeFiling === true)).sort((a,b)=>a.asOfDate.localeCompare(b.asOfDate));
  if (rows.length < 2) return report('Copycat', 'AWAITING_DISCLOSURE_DATA', { reason: 'Records are incomplete or lack exchange/date/promoter/FII/DII fields.' });
  const a=rows.at(-2), b=rows.at(-1);
  const delta = k => Math.round((Number(b[k])-Number(a[k]))*100)/100;
  return report('Copycat', 'DATA_READY', { exchange: b.exchange, asOfDate: b.asOfDate, previousAsOfDate: a.asOfDate, promoterChangePct: delta('promoterPct'), fiiChangePct: delta('fiiPct'), diiChangePct: delta('diiPct'), encumbranceChangePct: safeNum(a.encumbrancePct)===null||safeNum(b.encumbrancePct)===null?null:Math.round((Number(b.encumbrancePct)-Number(a.encumbrancePct))*100)/100, source: b.provider === 'UPSTOX_FUNDAMENTALS' ? 'Upstox Fundamentals API quarterly shareholding data; delayed periodic disclosure, not live flow' : 'NSE/BSE Regulation 31 verified filing; delayed periodic disclosure, not live flow', sourceUrls: b.provider === 'UPSTOX_FUNDAMENTALS' ? [INDIA_DISCLOSURE_SOURCES.upstoxShareholding] : [INDIA_DISCLOSURE_SOURCES.nseShareholding, INDIA_DISCLOSURE_SOURCES.bseShareholding] });
}

// India adaptation of the Pelosi-style public-disclosure watcher: only exchange-filed PIT disclosures.
export function analyzeIndiaInsiderDisclosures(records = []) {
  if (!Array.isArray(records) || !records.length) return report('Pelosi', 'AWAITING_DISCLOSURE_DATA', { source: 'SEBI PIT Regulation 7(2)/7(3) exchange disclosures', sourceUrls: [INDIA_DISCLOSURE_SOURCES.nseInsiderTrading, INDIA_DISCLOSURE_SOURCES.bseInsiderTrading, INDIA_DISCLOSURE_SOURCES.sebiCorporateFilings], reason: 'No verified filing supplied. This does not track US politicians or infer unreported trades.' });
  const rows = records.filter(r => r && ['NSE','BSE'].includes(String(r.exchange||'').toUpperCase()) && typeof r.filingDate==='string' && typeof r.transactionDate==='string' && typeof r.personCategory==='string' && ['BUY','SELL','ACQUISITION','DISPOSAL'].includes(String(r.transaction||'').toUpperCase()) && safeNum(r.quantity)>0);
  if (!rows.length) return report('Pelosi', 'AWAITING_DISCLOSURE_DATA', { reason: 'No records passed the exchange, date, transaction and quantity validation.' });
  return report('Pelosi', 'DATA_READY', { count: rows.length, disclosures: rows.slice(-50).map(r=>({exchange:String(r.exchange).toUpperCase(),filingDate:r.filingDate,transactionDate:r.transactionDate,personCategory:r.personCategory,transaction:String(r.transaction).toUpperCase(),quantity:Number(r.quantity),valueINR:safeNum(r.valueINR)})), source:'SEBI PIT Regulation 7(2)/7(3); public filing date may lag transaction date', sourceUrls:[INDIA_DISCLOSURE_SOURCES.nseInsiderTrading,INDIA_DISCLOSURE_SOURCES.bseInsiderTrading] });
}

export function run13Tools({ instrumentKey, candles = [], quote = null, technical = {}, paperState = null, disclosures = {}, timeframeConfirmation = null, now = Date.now() } = {}) {
  const validCandles = Array.isArray(candles) ? candles.filter(c=>c&&[c.t,c.o,c.h,c.l,c.c].every(finite)&&c.h>=c.l&&c.c>0) : [];
  const closes=validCandles.map(c=>c.c), last=closes.at(-1), prev=closes.at(-2);
  const quoteFresh=!!(quote&&finite(quote.ltp)&&quote.ltp>0&&finite(quote.receivedAt)&&finite(quote.ltt)&&now-quote.receivedAt<=10000&&now-quote.ltt<=10000);
  const volume=validCandles.at(-1)?.v, priorVol=validCandles.slice(-21,-1).map(c=>Number(c.v)).filter(Number.isFinite);
  const avgVol=priorVol.length?priorVol.reduce((a,b)=>a+b,0)/priorVol.length:null;
  const volumeRatio=avgVol>0&&Number.isFinite(Number(volume))?Number(volume)/avgVol:null;
  const atr=technical.indicators?.atr14;
  const riskPct=Number(paperState?.cfg?.riskPct||0), capital=Number(paperState?.avail||0);
  const reports=[];
  // 1 Scanner
  const scannerScore=(technical.status==='PASS'?40:0)+(quoteFresh?20:0)+(volumeRatio!==null&&volumeRatio>=1.1?15:0)+(validCandles.length>=60?15:0)+(Number.isFinite(atr)&&atr>0?10:0);
  reports.push(report('Scanner',quoteFresh&&validCandles.length>=60&&(!timeframeConfirmation||timeframeConfirmation.status==='PASS')?'DATA_READY':'WAIT',{score:scannerScore,reason:!quoteFresh?'Fresh exact-instrument quote is missing.':timeframeConfirmation&&timeframeConfirmation.status!=='PASS'?'5m/15m/1H confirmation is not PASS.':'Scored only from this exact instrument tick and completed candles.',timeframeConfirmation:timeframeConfirmation||null}));
  // 2 Entry Timer
  reports.push(report('Entry Timer',quoteFresh&&last>0?'DATA_READY':'WAIT',{lastCompletedClose:last??null,livePrice:quoteFresh?quote.ltp:null,extensionPct:last&&quoteFresh?Math.round((quote.ltp/last-1)*10000)/100:null,rule:'No chase entry; compare live price with last completed candle.'}));
  // 3 Exit Planner
  reports.push(report('Exit Planner',Number.isFinite(atr)&&atr>0?'DATA_READY':'WAIT',{atr14:Number.isFinite(atr)?atr:null,stopDistance:Number.isFinite(atr)?Math.round(atr*1.5*100)/100:null,targetDistance:Number.isFinite(atr)?Math.round(atr*3*100)/100:null,mode:'Indicative only; PaperHub owns actual SL/target management.'}));
  // 4 Time Machine
  reports.push(report('Time Machine',validCandles.length>=60?'DATA_READY':'WAIT',{candles:validCandles.length,returnLast5Pct:closes.length>=6?Math.round((last/closes.at(-6)-1)*10000)/100:null,disclaimer:'Historical descriptive statistics, not a backtest or forecast.'}));
  // 5 Risk
  reports.push(report('Risk Manager',paperState?'DATA_READY':'NO_PAPER_STATE',{riskPct:Number.isFinite(riskPct)?riskPct:null,availableCapitalINR:Number.isFinite(capital)?capital:null,openPositions:Array.isArray(paperState?.positions)?paperState.positions.length:null,finalAuthority:'PaperHub only'}));
  // 6 Budget
  reports.push(report('Budget Manager',paperState?'DATA_READY':'NO_PAPER_STATE',{riskBudgetINR:Math.round(capital*riskPct/100*100)/100,availableCapitalINR:capital}));
  // 7 News
  const newsRows = disclosures.news && Array.isArray(disclosures.news[instrumentKey]) ? disclosures.news[instrumentKey] : [];
  reports.push(newsRows.length ? report('News Monitor','DATA_READY',{provider:'Upstox News API',sourceUrl:INDIA_DISCLOSURE_SOURCES.upstoxNews,count:newsRows.length,articles:newsRows.slice(0,5).map(x=>({heading:x.heading,summary:x.summary,articleLink:x.article_link,publishedAt:Number(x.published_time)||null}))}) : report('News Monitor',disclosures.newsError?'SOURCE_ERROR':'NO_RECENT_NEWS',{provider:'Upstox News API',reason:disclosures.newsError||'No instrument-specific news returned in the provider 7-day window.'}));
  // 8 Earnings Analyst
  const earnings = disclosures.earnings && disclosures.earnings[instrumentKey];
  reports.push(earnings && Array.isArray(earnings.incomeStatement) && earnings.incomeStatement.length ? report('Earnings Analyst','DATA_READY',{provider:'Upstox Fundamentals API',sourceUrl:INDIA_DISCLOSURE_SOURCES.upstoxIncomeStatement,isin:earnings.isin,timePeriod:earnings.timePeriod,units:earnings.units,metrics:earnings.incomeStatement}) : report('Earnings Analyst',disclosures.fundamentalsError?'SOURCE_ERROR':'NO_FUNDAMENTALS_DATA',{provider:'Upstox Fundamentals API',reason:disclosures.fundamentalsError||'No quarterly income statement returned for this ISIN.'}));
  // 9 Price Alerts
  reports.push(report('Price Alerts',quoteFresh?'DATA_READY':'WAIT',{lastPrice:quoteFresh?quote.ltp:null,armed:false,reason:'Alert evaluation only; notifications are not armed by this analysis endpoint.'}));
  // 10 Tax
  reports.push(report('Tax','RECORD_ONLY',{reason:'No tax liability is calculated; preserve actual trade ledger for qualified tax computation.'}));
  // 11 Rebalance
  reports.push(report('Rebalance',paperState?'DATA_READY':'NO_PAPER_STATE',{openPositions:Array.isArray(paperState?.positions)?paperState.positions.length:null,action:'No portfolio changes are made by Analyzer.'}));
  // 12 Copycat (India shareholding patterns)
  reports.push(analyzeIndiaShareholding(disclosures.shareholding||[]));
  // 13 Pelosi-style India public insider disclosure watcher
  reports.push(analyzeIndiaInsiderDisclosures(disclosures.insider||[]));
  const actionable = technical.status==='PASS' && quoteFresh && scannerScore>=75 && (!timeframeConfirmation || timeframeConfirmation.status==='PASS');
  return { toolCount:13, instrumentKey, score:scannerScore, status: actionable?'CANDIDATE':'WAIT', direction: actionable?technical.direction:'NONE', timeframeConfirmation:timeframeConfirmation||{status:'NOT_REQUESTED'}, tools:reports, dataCoverage:{marketData:quoteFresh?'FRESH':'STALE_OR_MISSING',historicalCandles:validCandles.length,news:newsRows.length?'UPSTOX_API':disclosures.newsError?'SOURCE_ERROR':'NO_RECENT_NEWS',fundamentals:earnings?'UPSTOX_API':disclosures.fundamentalsError?'SOURCE_ERROR':'NO_DATA',shareholding:reports[11].status,insiderDisclosures:reports[12].status}, tradeExecution:false, paperHubIsFinalRiskAuthority:true };
}
