// Verified Upstox read-only provider adapters for AI-BOAT Analyzer.
export function periodToIso(period) {
  const m = String(period || '').match(/^([A-Za-z]{3})\s+(\d{4})$/);
  if (!m) return null;
  const months = { Jan:'01', Feb:'02', Mar:'03', Apr:'04', May:'05', Jun:'06', Jul:'07', Aug:'08', Sep:'09', Oct:'10', Nov:'11', Dec:'12' };
  return months[m[1]] ? `${m[2]}-${months[m[1]]}-01` : null;
}

export async function fetchAnalyzerProviderData(env, keys) {
  const token = String(env.AI_BOAT_UPSTOX_ANALYTICS_TOKEN || '').trim();
  const output = { news: {}, earnings: {}, shareholding: {} };
  if (!token) return { ...output, newsError: 'Upstox Analytics Token is not configured', fundamentalsError: 'Upstox Analytics Token is not configured' };
  const headers = { Authorization: 'Bearer ' + token, Accept: 'application/json' };
  const uniqueKeys = [...new Set(keys)].filter(k => typeof k === 'string' && k.length <= 160).slice(0, 12);
  const isins = uniqueKeys.map(key => ({ key, match: key.match(/^(NSE_EQ|BSE_EQ)\|([A-Z0-9]{12})$/) })).filter(x => x.match);
  try {
    const url = new URL('https://api.upstox.com/v2/news');
    url.searchParams.set('category', 'instrument_keys');
    url.searchParams.set('instrument_keys', uniqueKeys.join(','));
    url.searchParams.set('page_number', '1'); url.searchParams.set('page_size', '20');
    const r = await fetch(url, { headers, signal: AbortSignal.timeout(9000) });
    const j = r.ok ? await r.json() : null;
    if (j?.status === 'success' && j.data && typeof j.data === 'object') output.news = j.data;
    else output.newsError = `Upstox News API HTTP ${r.status || 'invalid response'}`;
  } catch (_) { output.newsError = 'Upstox News API request failed'; }
  let failures = 0;
  for (const item of isins) {
    const [, exchange, isin] = item.match;
    try {
      const [shResp, isResp] = await Promise.all([
        fetch(`https://api.upstox.com/v2/fundamentals/${isin}/share-holdings`, { headers, signal: AbortSignal.timeout(9000) }),
        fetch(`https://api.upstox.com/v2/fundamentals/${isin}/income-statement?type=consolidated&time_period=quarterly`, { headers, signal: AbortSignal.timeout(9000) })
      ]);
      const [sh, inc] = await Promise.all([shResp.ok ? shResp.json() : null, isResp.ok ? isResp.json() : null]);
      if (sh?.status === 'success' && Array.isArray(sh.data)) {
        const cats = new Map(sh.data.map(x => [String(x.category || '').toLowerCase(), Array.isArray(x.history) ? x.history : []]));
        const periods = [...new Set([...cats.values()].flat().map(x => x.period).filter(Boolean))];
        const rows = periods.map(period => {
          const value = cat => { const row = (cats.get(cat) || []).find(x => x.period === period); return Number.isFinite(Number(row?.value)) ? Number(row.value) : null; };
          const promoterPct = value('promoters'), fiiPct = value('fii'), diiA = value('other_dii'), diiB = value('mutual_funds');
          if ([promoterPct, fiiPct].some(x => x === null) || diiA === null && diiB === null) return null;
          return { exchange, asOfDate: periodToIso(period), promoterPct, fiiPct, diiPct: (diiA || 0) + (diiB || 0), provider: 'UPSTOX_FUNDAMENTALS' };
        }).filter(x => x && x.asOfDate).sort((a,b) => a.asOfDate.localeCompare(b.asOfDate));
        output.shareholding[item.key] = rows;
      } else failures++;
      if (inc?.status === 'success' && Array.isArray(inc.data?.income_statement)) {
        output.earnings[item.key] = { isin, timePeriod: inc.data.time_period || 'quarterly', units: inc.data.units_in || 'crore', incomeStatement: inc.data.income_statement.filter(x => ['revenue','operating_profit','net_profit'].includes(x.category)).map(x => ({ category:x.category, history:(x.history || []).slice(0,4).filter(y => Number.isFinite(Number(y.value))).map(y => ({ period:y.period, value:Number(y.value), change:y.change || null })) })) };
      } else failures++;
    } catch (_) { failures++; }
  }
  if (failures) output.fundamentalsError = 'One or more Upstox Fundamentals API requests did not return verified data';
  return output;
}



export async function getUpstoxExchangeStatus(env) {
  const token = String(env.AI_BOAT_UPSTOX_ANALYTICS_TOKEN || '').trim();
  if (!token) return null;
  const headers = { Authorization: 'Bearer ' + token, Accept: 'application/json' };
  const pairs = await Promise.all(['NSE','BSE'].map(async exchange => {
    try {
      const r = await fetch('https://api.upstox.com/v2/market/status/' + exchange, { headers, signal: AbortSignal.timeout(7000) });
      const j = r.ok ? await r.json() : null;
      return [exchange, j?.status === 'success' && typeof j.data?.status === 'string' ? j.data.status : null];
    } catch (_) { return [exchange, null]; }
  }));
  if (pairs.every(([, status]) => status === null)) return null;
  return Object.fromEntries(pairs);
}

