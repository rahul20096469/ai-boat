// Indian cash-market session gate. Cloudflare Cron is UTC; this converts to IST explicitly.
export function isIndiaMarketWindow(ms = Date.now()) {
  if (!Number.isFinite(ms)) return false;
  const d = new Date(ms + 330 * 60 * 1000);
  const day = d.getUTCDay();
  const minutes = d.getUTCHours() * 60 + d.getUTCMinutes();
  return day >= 1 && day <= 5 && minutes >= 555 && minutes <= 930;
}

export function filterKeysForOpenExchanges(keys, statuses) {
  if (!Array.isArray(keys) || !statuses || typeof statuses !== 'object') return [];
  return keys.filter(key => {
    const exchange = String(key || '').split('_', 1)[0];
    return (exchange === 'NSE' || exchange === 'BSE') && statuses[exchange] === 'NORMAL_OPEN';
  });
}
