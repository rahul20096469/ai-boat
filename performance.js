// AI-BOAT Analyzer Performance Ledger helpers. No credentials or raw market payloads are stored.
const SAFE_STATUS = /^[A-Z0-9_ -]{1,48}$/;
const SAFE_TOOL = /^[A-Za-z0-9 _-]{1,64}$/;
const safeJson = value => {
  try {
    const text = JSON.stringify(value);
    return text && text.length <= 24000 ? text : JSON.stringify({ truncated: true, note: 'Tool result exceeded ledger limit' });
  } catch { return JSON.stringify({ unavailable: true }); }
};
export function normalizePerformanceRows({ ownerSub, runId, instrumentKey, results, checkedAt = Date.now(), mode = 'DASHBOARD' } = {}) {
  if (typeof ownerSub !== 'string' || !ownerSub || ownerSub.length > 255) throw new TypeError('invalid owner');
  if (typeof runId !== 'string' || !/^[a-f0-9-]{16,64}$/i.test(runId)) throw new TypeError('invalid run id');
  if (typeof instrumentKey !== 'string' || instrumentKey.length > 160 || !instrumentKey.includes('|')) throw new TypeError('invalid instrument key');
  if (!Array.isArray(results) || results.length > 13) throw new TypeError('invalid tool results');
  if (!Number.isFinite(checkedAt) || checkedAt < 0) throw new TypeError('invalid checkedAt');
  const seen = new Set();
  return results.flatMap((tool, index) => {
    const name = String(tool?.name || tool?.tool || '').trim();
    const status = String(tool?.status || 'UNKNOWN').trim().toUpperCase().replace(/[^A-Z0-9_ -]/g, '').slice(0,48);
    if (!SAFE_TOOL.test(name) || !SAFE_STATUS.test(status) || seen.has(name)) return [];
    seen.add(name);
    const bucket = status === 'PASS' ? 'PASS'
      : status === 'DATA_READY' ? 'READY'
      : status === 'WAIT' ? 'WAIT'
      : status === 'ERROR' || status === 'SOURCE_ERROR' ? 'ERROR'
      : ['RECORD_ONLY','AWAITING_DISCLOSURE_DATA','NO_RECENT_NEWS','NO_FUNDAMENTALS_DATA','NOT_APPLICABLE','N_A'].includes(status) ? 'N_A'
      : 'OTHER';
    return [{ ownerSub, runId, instrumentKey, toolName: name, toolIndex: index, status, bucket,
      checkedAt: Math.trunc(checkedAt), mode: String(mode).slice(0,24), resultJson: safeJson(tool) }];
  });
}
export function summarizePerformanceRows(rows = []) {
  const out = { records: rows.length, tools: new Set(rows.map(r => r.tool_name || r.toolName)).size, PASS:0, READY:0, WAIT:0, ERROR:0, N_A:0, OTHER:0 };
  for (const row of rows) { const key = row.bucket; if (Object.hasOwn(out,key) && typeof out[key] === 'number') out[key]++; }
  return out;
}
export async function persistPerformanceRun(db, input) {
  if (!db || typeof db.batch !== 'function') throw new Error('D1 batch API unavailable');
  const rows = normalizePerformanceRows(input);
  if (!rows.length) return { inserted: 0, duplicateSafe: true };
  const statements = rows.map(r => db.prepare(`INSERT OR IGNORE INTO analyzer_performance
    (google_sub, run_id, instrument_key, tool_name, tool_index, status, bucket, checked_at, mode, result_json)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
    .bind(r.ownerSub,r.runId,r.instrumentKey,r.toolName,r.toolIndex,r.status,r.bucket,r.checkedAt,r.mode,r.resultJson));
  const results = await db.batch(statements);
  const inserted = results.reduce((n,r) => n + (Number(r?.meta?.changes) || 0), 0);
  return { inserted, duplicateSafe: true, attempted: rows.length };
}
