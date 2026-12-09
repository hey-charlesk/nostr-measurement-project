// Retention scans: the oldest kind-1 post each relay still serves (section 5.3).
//   node retention.mjs scan thresholds|oldest relays.txt out.jsonl   CONTACTS RELAYS: one socket per relay, queries with limit 1
//   node retention.mjs                                               analysis -> results/retention.json
import fs from 'node:fs';
import { lines, save } from './lib.mjs';

const now = Math.floor(Date.now() / 1000);
const FLOOR = Date.UTC(2020, 10, 1) / 1000;   // Nostr did not exist before November 2020; earlier timestamps are forged

// created_at of the newest post matching the filter, null if the relay has none, or the reason no answer came
let subscriptions = 0;
const ask = (ws, filter, timeoutMs) => new Promise(done => {
  const sub = 'q' + subscriptions++;
  const finish = v => { clearTimeout(timer); ws.removeEventListener('message', onMessage); done(v); };
  const onMessage = m => {
    let a; try { a = JSON.parse(m.data); } catch { return; }
    if (a[1] !== sub) return;
    if (a[0] == 'EVENT') { finish(a[2].created_at); ws.send(JSON.stringify(['CLOSE', sub])); }
    else if (a[0] == 'EOSE') finish(null);
    else if (a[0] == 'CLOSED') finish('closed');
  };
  const timer = setTimeout(finish, timeoutMs, 'timeout');
  ws.addEventListener('message', onMessage);
  ws.send(JSON.stringify(['REQ', sub, { kinds: [1], limit: 1, ...filter }]));
});
// 13 Oct, 24 Nov, 1 Dec: the deepest of eight ages at which the relay still returns a post
const thresholds = async ws => {
  let oldest = null, horizon = 0, status = 'ok';
  for (const days of [1, 7, 30, 90, 180, 365, 730, 1095]) {
    const r = await ask(ws, { until: now - days * 86400 }, 8000);
    if (r == 'timeout') status = 'query_timeout@' + days;
    if (typeof r != 'number') break;
    oldest = r; horizon = days;
  }
  return { status, horizon, oldestCreatedAt: oldest, oldestAgeDays: oldest ? Math.round((now - oldest) / 86400) : 0 };
};
// 24 Nov, 1 Dec: the oldest post to within an hour, by binary search on `until`
const oldest = async ws => {
  let queries = 1, lo = FLOOR;
  const newest = await ask(ws, { since: FLOOR, until: now + 3600 }, 10000);
  if (typeof newest == 'string') return { status: newest, queries };
  if (newest === null) return { status: 'ok', empty: true, queries };
  let hi = newest;
  while (hi - lo > 3600) {
    const mid = Math.floor((lo + hi) / 2), r = await ask(ws, { since: FLOOR, until: mid }, 10000);
    queries++;
    if (typeof r == 'string') return { status: 'partial:' + r, newest, oldestAtMost: hi, queries };
    if (r === null) lo = mid + 1; else hi = Math.min(mid, r);
  }
  return { status: 'ok', newest, oldest: hi, oldestAgeDays: Math.round((now - hi) / 86400), queries };
};
const scan = (url, method, limitMs) => new Promise(done => {
  let ws;
  const finish = r => { clearTimeout(timer); try { ws?.close(); } catch {} done({ scannedAt: now, url, ...r }); };
  const timer = setTimeout(finish, limitMs, { status: 'timeout' });
  try { ws = new WebSocket(url); } catch { return finish({ status: 'connect_error' }); }
  ws.onerror = () => finish({ status: 'connect_error' });
  ws.onclose = () => finish({ status: 'closed_early' });
  ws.onopen = async () => finish(await method(ws));
});

if (process.argv[2] == 'scan') {
  const [method, limitMs, parallel] = process.argv[3] == 'oldest' ? [oldest, 150000, 30] : [thresholds, 70000, 40];
  const urls = fs.readFileSync(process.argv[4], 'utf8').split('\n').filter(Boolean);
  await Promise.all(Array.from({ length: parallel }, async () => {
    while (urls.length) fs.appendFileSync(process.argv[5], JSON.stringify(await scan(urls.shift(), method, limitMs)) + '\n');
  }));
  process.exit(0);
}

const DATES = ['2026-11-24', '2026-12-01'];
const jsonl = file => lines(file).map(l => JSON.parse(l));
const pct = (a, b) => +(100 * a / b).toFixed(1);

// Threshold scans of the relays that answered on 13 Oct. That day's raw file was not kept; its counts are from the scan log.
const AGES = ['under 1 day', '1-29 days', '30-89 days', '90-364 days', '1-2 years', '2-3 years', '3 years or more'];
const ageClass = days => [1, 30, 90, 365, 730, 1095].filter(limit => days >= limit).length;
const cohort = new Set(lines('cohort-day0.txt'));
const scans = [{ date: '2026-10-13', relays: cohort.size, measured: 905, counts: [132, 16, 17, 123, 77, 77, 463] }];
for (const date of DATES) {
  const measured = jsonl(`retention-${date}.jsonl`).filter(r => cohort.has(r.url) && (r.status == 'ok' || r.status.startsWith('query_timeout')));
  scans.push({ date, relays: cohort.size, measured: measured.length, counts: AGES.map((_, i) => measured.filter(r => ageClass(r.horizon) == i).length) });
}
for (const s of scans) s.pct = s.counts.map(c => pct(c, s.measured));

// Binary-search scans a week apart: how far the oldest post of each relay moved.
const [before, after] = DATES.map(date => Object.fromEntries(jsonl(`oldest-${date}-merged.jsonl`).map(r => [r.url, r])));
const hasPosts = r => r?.status == 'ok' && !r.empty;
const weekDays = (Object.values(after)[0].scannedAt - Object.values(before)[0].scannedAt) / 86400;
const moved = Object.keys(before).filter(u => hasPosts(before[u]) && hasPosts(after[u])).map(u => {
  const a = before[u].oldest, b = after[u].oldest, shift = (b - a) / 86400;
  const change = a - FLOOR < 3 * 86400 && b - FLOOR < 3 * 86400 ? 'at the search floor'
    : Math.abs(shift) <= 0.25 ? 'same oldest post'
    : shift < 0 ? 'older posts appeared'
    : Math.abs(shift - weekDays) <= 1 ? 'moved with the calendar' : 'lost old posts';
  return { host: u.replace(/^wss?:\/\//, ''), shift, change, ageDays: after[u].oldestAgeDays };
});
const changes = Object.fromEntries(Object.entries(Object.groupBy(moved, m => m.change)).map(([k, v]) => [k, v.length]));
const older = moved.filter(m => m.change == 'older posts appeared').map(m => -m.shift).sort((x, y) => x - y);
const out = {
  relays_scanned: Object.keys(after).length,
  threshold_scans: { ages: AGES, scans },
  oldest_post: {
    days_between_scans: +weekDays.toFixed(2), relays_with_posts_both_times: moved.length, changes,
    unchanged_pct: pct(changes['same oldest post'] + changes['at the search floor'], moved.length),
    older_posts_median_days: Math.round(older[Math.floor(older.length / 2)]),
    rolling_windows: moved.filter(m => m.change == 'moved with the calendar').map(m => [m.host, m.ageDays]).sort((x, y) => x[1] - y[1]),
  },
};
save('retention.json', out);
console.log(JSON.stringify(out, null, 1));
