// Write test of 1-2 Dec 2026 (section 5.2, table "tab:write"): which relays accepted one note from an unknown key,
// and where each accepted note was found 10 minutes and 24 hours later. The test itself is `nostr-measure mirror-scan`.
// Run uptime.mjs first (alias groups, census events per relay).
import { R, csv, save, servers } from './lib.mjs';

const pct = (a, b) => +(100 * a / b).toFixed(1);
const median = a => [...a].sort((x, y) => x - y)[a.length >> 1];

const posts = csv('write_posts.csv'), connected = posts.filter(p => p.connect_class == 'OK'), accepted = connected.filter(p => p.accepted == '1');
const censusEvents = Object.fromEntries(csv('listening_by_relay.csv', R).map(r => [r.relay_id, +r.live_events]));
const eventsOf = p => censusEvents[p.relay_id] || 0;
const software = p => (p.software || '').toLowerCase().replace(/\/$/, '').split('/').pop().replace(/\.git$/, '');
const restricted = p => p.pay == '1' || p.auth == '1' || p.restr == '1';
const busiest = posts.filter(p => p.relay_id in censusEvents).sort((a, b) => eventsOf(b) - eventsOf(a)).slice(0, 30);
const rate = keep => {
  const rows = connected.filter(keep), n = rows.filter(p => p.accepted == '1').length;
  return { accepted: n, of: rows.length, pct: pct(n, rows.length) };
};
const out = {
  relays: {
    tried: posts.length, not_reached: posts.length - connected.length, connected: connected.length,
    accepted: accepted.length, refused: connected.filter(p => p.accepted == '0').length, no_answer: connected.filter(p => p.accepted == '').length,
  },
  accepted: {
    all: rate(() => true),
    'state no restriction in their relay document': rate(p => p.nip11 == '1' && !restricted(p)),
    'state login, payment or restricted writes': rate(restricted),
    'run strfry or nostr-rs-relay': rate(p => ['strfry', 'nostr-rs-relay'].includes(software(p))),
    'run personal or invite-only software': rate(p => ['haven', 'pyramid', 'wot-relay'].includes(software(p))),
    'among the 30 busiest relays of the census': rate(p => busiest.includes(p)),
  },
  census_events_median: { accepted: median(accepted.map(eventsOf)), not_accepted: median(connected.filter(p => p.accepted != '1').map(eventsOf)) },
};

// Where the accepted notes were found. A server is a group of hostnames that are one relay (uptime.mjs).
const serverOf = servers();
// these two names returned the same test notes as the other names of their family
for (const h of ['relay.nostrcheck.me', 'relay.npubhaus.com']) serverOf[h] = serverOf['nostrcheck.me'];
const server = host => serverOf[host] ?? host;
const holdings = csv('write_holdings.csv'), checks = csv('write_checks.csv');
const found = round => {
  const holders = Object.groupBy(holdings.filter(h => h.round == round), h => h.event_id);
  return accepted.map(p => {
    const hosts = (holders[p.event_id] ?? []).map(h => h.host), servers = [...new Set(hosts.map(server))];
    return { host: p.host, addresses: hosts.length, servers: servers.length, others: servers.filter(s => s != server(p.host)) };
  });
};
const spread = (notes, unit) => ({
  '0': notes.filter(n => n[unit] == 0).length, '1': notes.filter(n => n[unit] == 1).length, '2': notes.filter(n => n[unit] == 2).length,
  '3-9': notes.filter(n => n[unit] >= 3 && n[unit] < 10).length, '10+': notes.filter(n => n[unit] >= 10).length,
  median: median(notes.map(n => n[unit])), mean: +(notes.reduce((a, n) => a + n[unit], 0) / notes.length).toFixed(2),
  more_than_one: notes.filter(n => n[unit] > 1).length, more_than_one_pct: pct(notes.filter(n => n[unit] > 1).length, notes.length),
});
const asked = round => {
  const rows = checks.filter(c => c.round == round);
  return { relays: rows.reduce((a, c) => a + +c.n, 0), answered: +rows.find(c => c.status == 'done').n };
};
const after10m = found('full-10m'), copy = h => h.event_id + ' ' + h.relay_id;
const at24h = new Set(holdings.filter(h => h.round == 'full-24h').map(copy));
out.after_10_minutes = {
  asked: asked('full-10m'), by_address: spread(after10m, 'addresses'), by_server: spread(after10m, 'servers'),
  on_two_or_more_servers_one_being_nostr_dler_com: after10m.filter(n => n.servers > 1 && n.others.includes('nostr.dler.com')).length,
  most_servers: after10m.sort((a, b) => b.servers - a.servers).slice(0, 3).map(n => [n.host, n.servers]),
};
out.after_24_hours = {
  asked: asked('full-24h'), by_address: spread(found('full-24h'), 'addresses'),
  copies_of_10_minutes_still_in_place: holdings.filter(h => h.round == 'full-10m' && at24h.has(copy(h))).length,
};
save('write_test.json', out);
console.log(JSON.stringify(out, null, 1));
