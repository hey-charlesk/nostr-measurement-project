// Relay-level results of the main scan: section 4.1 (relay counts, hosting, uptime), appendix B.1 (how long each
// subscription was listening) and appendix B.3 (hostnames that are one server).
import { csv, gzLines, json, lines, save } from './lib.mjs';

const CUT = 1795564800000, TOP_RELAY = 'nostr.dler.com';
const pct = (a, b) => +(100 * a / b).toFixed(1);
const top = (rows, key, n) => Object.entries(Object.groupBy(rows, r => r[key])).map(([k, v]) => [k, pct(v.length, rows.length)]).sort((a, b) => b[1] - a[1]).slice(0, n);
const relays = csv('relays.csv'), hostOf = Object.fromEntries(relays.map(r => [r.id, r.host]));

// ---- prober: one row per relay (one relay per host), 15-minute rounds inside the main scan ----
const probed = csv('uptime_relay_core.csv').map(r => ({ id: r.relay_id, rounds: +r.ticks, up: +r.ws / +r.ticks }));
const reachable = new Set(probed.filter(r => r.up > 0).map(r => r.id));
const week = probed.filter(r => r.rounds >= 7 * 96).map(r => r.up);
const hosted = csv('hosting.csv').filter(h => reachable.has(h.relay_id) && h.asn);
const documents = csv('relay_sw.csv').filter(d => reachable.has(d.relay_id));
const outages = csv('outages.csv').map(o => ({ bucket: o.bucket, n: +o.n, rounds: +o.ticks }));
const sum = (rows, f) => rows.reduce((a, r) => a + f(r), 0);
const out = {
  relays: {
    probed: probed.length, connected: reachable.size,
    rounds: Math.max(...probed.map(r => r.rounds)), probes: sum(probed, r => r.rounds),
    with_a_week_of_probes: week.length, never_up: week.filter(u => u == 0).length,
    up_99_pct: pct(week.filter(u => u >= 0.99).length, week.length),
    down_over_40_pct: pct(week.filter(u => u < 0.6).length, week.length),
    top_relay_uptime_pct: pct(probed.find(r => hostOf[r.id] == TOP_RELAY).up, 1),
    uptime_cdf: Array.from({ length: 101 }, (_, i) => [i, +(100 * week.filter(u => u * 100 <= i).length / week.length).toFixed(2)]),
  },
  hosting: {
    relays: hosted.length, countries: new Set(hosted.map(h => h.country)).size, networks: new Set(hosted.map(h => h.asn)).size,
    top_networks_pct: top(hosted, 'as_name', 5), top_countries_pct: top(hosted, 'country', 3),
  },
  documents: { relays: documents.length, paid: documents.filter(d => d.paid == '1').length },
  outages: {
    single_probe_pct: pct(outages.find(o => o.bucket == '15m').n, sum(outages, o => o.n)),
    over_a_week_pct: +(100 * outages.find(o => o.bucket == '>7d').n / sum(outages, o => o.n)).toFixed(2),
    over_a_week_pct_of_downtime: pct(outages.find(o => o.bucket == '>7d').rounds, sum(outages, o => o.rounds)),
  },
};

// ---- appendix B.1: census sessions. A relay is listening from the end of stored events (EOSE) until its socket ends ----
const sessions = gzLines('mon_sessions.csv.gz').map(l => {
  const [relay, started, connected, eose, ended, cls, , live] = l.split(',');
  return { relay, started: +started, connected: +connected || null, eose: +eose || null, ended: +ended || null, cls, live: +live };
});
const T0 = sessions.reduce((m, s) => Math.min(m, s.connected ?? m), Infinity), W = CUT - T0;
// The monitor restarted where sessions were left without an end and their relays began new ones in the same minute;
// it went down at the last timestamp before that. Sessions cut off by a restart end there.
const stamps = sessions.flatMap(s => [s.started, s.connected, s.eose, s.ended].filter(Boolean)).sort((a, b) => a - b);
const restartMinutes = new Map();
sessions.forEach((s, i) => {
  const next = sessions[i + 1];
  if (!s.connected || s.ended || next?.relay != s.relay) return;
  const minute = Math.floor(next.started / 60000);
  restartMinutes.set(minute, Math.min(restartMinutes.get(minute) ?? Infinity, next.started));
});
const restarts = [...restartMinutes.values()].sort((a, b) => a - b).map(up => ({ down: stamps.findLast(t => t < up), up })).filter(r => r.down < CUT);
const reasonOf = cls => /^(DNS|CONNECT|TLS|HTTP|NOT_CONNECTED)/.test(cls) ? 'unreachable' : /^(AUTH|REQ_REJECTED|RATE)/.test(cls) ? 'refused'
  : /^(EOSE_TIMEOUT|WS_CLOSED_EARLY|STOPPED)/.test(cls) ? 'no_answer' : null;
const flaggedRelay = new Set(relays.filter(r => r.flags).map(r => r.id));
const listened = [];
for (const [id, own] of Object.entries(Object.groupBy(sessions.filter(s => s.started < CUT), s => s.relay))) {
  const time = { listening: 0, not_discovered: 0, unreachable: 0, refused: 0, no_answer: 0, reconnecting: 0 };
  const add = (state, a, b) => { time[state] += Math.max(0, Math.min(b, CUT) - Math.max(a, T0)); };
  // time between two listening periods goes to the most frequent failure among the attempts in between
  let failures = {}, cursor = Math.max(T0, own[0].started), connected = 0, live = 0;
  const fail = reason => { if (reason) failures[reason] = (failures[reason] || 0) + 1; };
  const gapState = () => Object.entries(failures).sort((a, b) => b[1] - a[1])[0]?.[0] ?? 'reconnecting';
  add('not_discovered', T0, own[0].started);
  own.forEach((s, i) => {
    if (!s.connected) return fail(reasonOf(s.cls));
    connected++;
    const end = s.ended ?? Math.min(own[i + 1]?.started ?? Infinity, restarts.find(r => r.down >= s.connected)?.down ?? Infinity);
    if (Math.min(end, CUT) <= Math.max(s.connected, T0)) return;
    live += s.live;
    if (!s.eose || end <= s.eose) return fail(reasonOf(s.cls) ?? 'no_answer');
    add(gapState(), cursor, s.eose);
    add('listening', s.eose, end);
    cursor = Math.max(cursor, end); failures = {};
  });
  add(gapState(), cursor, CUT);
  if (connected && !flaggedRelay.has(id)) listened.push({ id, host: hostOf[id], live, time, pct: 100 * time.listening / W });
}
listened.sort((a, b) => b.live - a.live);
out.listening = {
  sessions_with_subscription: sessions.filter(s => s.eose && s.started < CUT && !flaggedRelay.has(s.relay)).length,
  relays: listened.length, answered: listened.filter(r => r.pct > 0).length,
  relay_time_pct: Object.fromEntries(Object.keys(listened[0].time).map(k => [k, pct(sum(listened, r => r.time[k]), W * listened.length)])),
  listening_99_pct: listened.filter(r => r.pct >= 99).length, listening_under_10_pct: listened.filter(r => r.pct < 10).length,
  weighted_by_live_events_pct: pct(sum(listened, r => r.live * r.pct), 100 * sum(listened, r => r.live)),
  top30_median_pct: +listened.slice(0, 30).map(r => r.pct).sort((a, b) => a - b)[15].toFixed(1),
  monitor_restarts: restarts.length, monitor_down_s: +(sum(restarts, r => r.up - r.down) / 1000).toFixed(1),
};
const mainReason = r => Object.entries(r.time).filter(([state, ms]) => state != 'listening' && ms > 0).sort((a, b) => b[1] - a[1])[0]?.[0] ?? '';
save('listening_by_relay.csv', 'relay_id,host,pct_of_main_scan,live_events,main_reason_not_listening\n'
  + listened.map(r => [r.id, r.host, r.pct.toFixed(2), r.live, mainReason(r)].join(',') + '\n').join(''));

// ---- appendix B.3: two hostnames are one server when they deliver the same sampled events at the same instant ----
const CDN = new Set(['13335', '209242', '54113', '16509', '14618', '15169', '396982', '8075', '20940', '16625']);
const byEvent = new Map(), delivered = {};
for (const l of lines('s_sight.csv').slice(1)) {
  const [eid, relay, dt, live] = l.split(',');
  (byEvent.get(eid) ?? byEvent.set(eid, []).get(eid)).push({ relay: +relay, dt: +dt, live: live == '1' });
  delivered[relay] = (delivered[relay] || 0) + 1;
}
const pairs = function* (list) { for (let i = 0; i < list.length; i++) for (let j = i + 1; j < list.length; j++) yield [list[i], list[j]]; };
const pairKey = (a, b) => a.relay * 16384 + b.relay, together = new Map();
for (const list of byEvent.values()) {
  list.sort((a, b) => a.relay - b.relay);
  for (const [a, b] of pairs(list)) together.set(pairKey(a, b), (together.get(pairKey(a, b)) || 0) + 1);
}
const gaps = new Map();
for (const [key, n] of together) {
  const a = Math.floor(key / 16384), b = key % 16384;
  if (Math.min(delivered[a], delivered[b]) >= 40 && n / (delivered[a] + delivered[b] - n) >= 0.85) gaps.set(key, []);
}
for (const list of byEvent.values()) for (const [a, b] of pairs(list)) if (a.live && b.live) gaps.get(pairKey(a, b))?.push(Math.abs(a.dt - b.dt));
// confirmations: the same relay document, a shared address outside the CDNs, or the same stored posts in the look-ups by id
const documentOf = Object.fromEntries(lines('alias_nip11.jsonl').map(l => JSON.parse(l)).map(d => [d.relay_id, JSON.stringify([d.name, d.pubkey, d.version, d.desc, d.len])]));
const asnOfIp = Object.fromEntries(lines('alias_ipinfo.csv').map(l => l.split(',')));
const ipsOf = Object.fromEntries(csv('alias_ip.csv').map(r => [r.relay_id, r.ips.split(',')]));
const held = {};
for (const f of ['requery_result.json', 'requery2_result.json']) {
  for (const [id, holders] of Object.entries(json(f).holdings)) for (const r of holders) (held[r] ??= new Set()).add(id);
}
const sameStored = (a, b) => {
  if (!held[a] || !held[b] || Math.min(held[a].size, held[b].size) < 10) return false;
  const both = [...held[a]].filter(id => held[b].has(id)).length;
  return both / (held[a].size + held[b].size - both) >= 0.85;
};
const parent = {}, find = h => (parent[h] ??= h) == h ? h : (parent[h] = find(parent[h]));
const join = (a, b) => { parent[find(b)] = find(a); };
for (const [key, gap] of gaps) {
  const a = Math.floor(key / 16384), b = key % 16384;
  if (hostOf[a] == hostOf[b] || gap.length < 30 || gap.sort((x, y) => x - y)[Math.floor(gap.length / 2)] > 15) continue;
  const sharedIp = (ipsOf[a] || []).some(ip => (ipsOf[b] || []).includes(ip) && !CDN.has(asnOfIp[ip]));
  if (documentOf[a] && documentOf[a] == documentOf[b] || sharedIp || sameStored(a, b)) join(hostOf[a], hostOf[b]);
}
// the write test returned the same 13 notes from every name of this family, which joins its bare and relay.* halves
join('plebchain.club', 'relay.plebchain.club');
const groups = Object.values(Object.groupBy(Object.keys(parent), find)).sort((a, b) => b.length - a.length);
out.aliases = { hostnames: groups.flat().length, groups };
save('uptime.json', out);
console.log(JSON.stringify({ ...out, relays: { ...out.relays, uptime_cdf: undefined }, aliases: { hostnames: groups.flat().length, groups: groups.length } }, null, 1));
