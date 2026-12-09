// Relays and post types (section 10, tables "tab:profile" and "tab:decomp"): what each relay delivered, the twelve relay
// classes, and where each post type is held. A relay is a hostname; a server is a group of hostnames that are one machine.
// Run uptime.mjs first (alias groups, listening time).
import { R, csv, json, lines, sample, save } from './lib.mjs';
import { FAMILIES, family, subfamily } from './classify.mjs';

const MIN_POSTS = 50, PURE = 0.9, BRIDGE = 0.5, AGGREGATOR_SHARE = 0.05, AGGREGATOR_FIRST = 0.1, LARGE_SHARE = 0.01;
const COPIER_START = Date.UTC(2026, 10, 1), SECOND_STREAM_START = Date.UTC(2026, 10, 6);
const GROUPS = ['Copied tweets', 'Machine payloads', 'Bridged', 'Text'];
const COLUMNS = ['copied_tweets', 'encoded', 'structured', 'bridged', 'text_bulk', 'text_ordinary'];
const columnOf = Object.fromEntries(FAMILIES.map((f, i) => [f, [0, 3, 1, 2, 2, 4, 4, 5][i]])), groupOfColumn = [0, 1, 1, 2, 3, 3];
const CLASSES = [
  'Tweet-copy relay', 'Machine-payload relay', 'Bridge relay', 'Aggregator, mirror or proxy', 'Large general relay', 'Small general relay',
  'Personal, invite-only or web-of-trust relay', 'Paid relay', 'Special-purpose relay (refuses kind 1)', 'Near-empty relay', 'Silent relay', 'Unreachable relay',
];
const PERSONAL_SOFTWARE = new Set(['haven', 'wot-relay', 'pyramid', 'khatru-pyramid', 'chorus']);
const PROXY_SOFTWARE = new Set(['bostr', 'bostr2', 'saint-michaels-mirror', 'cloudflare-worker-websocket-proxy', 'nostr-relay-proxy']);
const add = (m, k, v = 1) => m.set(k, (m.get(k) || 0) + v);
const pct = (a, b, d = 1) => +(100 * a / b).toFixed(d);
const sum = (rows, f) => rows.reduce((a, r) => a + f(r), 0);
const ranked = m => [...m].sort((a, b) => b[1] - a[1]);
const softwareName = v => { const t = String(v || '').trim().toLowerCase(); return (t.match(/([^\/]+)\/?$/)?.[1] || t).replace(/\.git$/, ''); };
// Sorts the answer of a relay that did not accept the test post. The order matters: payment, preconditions, kind or content rules, allow-lists.
function refusalCategory(message) {
  const m = String(message || '').toLowerCase();
  if (!m) return 'no message';
  if (/^ok_timeout|ws_closed_early|not_connected/.test(m)) return 'no answer';
  if (/\bpay|paid|subscription|premium|admission fee|top-up|sign up at https:\/\/nostr\.wine|insufficient balance|relay pago/.test(m)) return 'payment';
  if (/\bpow\b|bits of work|difficulty|rate-limited|country|only access from|kind 0 event|nip-05 profile \(kind 0\)|compte trop récent/.test(m)) return 'precondition';
  if (/pubkey not admitted|owner key only|only stores loomnode/.test(m)) return 'allow-list';
  if (/\bkind|microblogging|type de message|unsupported event|only carries|only stores|only accepts noms|accepted repository|missing group|protected with the nip|allowed filters|message envelopes|relay lists; blossom|not writable|root-marked|nip \d+ is not allowed|trading post|external publishes|through the nymchat api|via events|client tag/.test(m)) return 'kind or content rule';
  if (/read-only|writes disabled|temporarily disabled|is forbidden|only wiki events|gift wraps|nip-78|bitchat|must be a mention|keeps kefli|calendars|scoped to|not o_gits traffic|이야기/.test(m)) return 'kind or content rule';
  if (/whitelist|white-list|allowlist|allow-list|allowlisted|web of trust|web-of-trust|trust network|social circle|not allowed|not authorized|not admitted|not registered|unregistered|registered|member|owner|operator|author-only|auth-required|authed|authenticate|restricted|permission|team|privado|private|tenants|nip-\d+ verification|nip-?05|write capability|flagged as bot|may not write|not known|push a note from you|its own users|linked to|only certain pubkeys|pubkey [0-9a-f]{8}|event rejected|event not allowed|accès refusé|only keeps events|accepts events from|identity first|pikasi|events from its|authorized authors|approved|invite-only|names can write|crew only|own events|issued|allowed publisher|accounts$|no permitido|related to its use/.test(m)) return 'allow-list';
  return /error|exceeded|econnrefused/.test(m) ? 'relay error' : 'reason not stated';
}

const relays = csv('relays.csv'), hostOf = new Map(relays.map(r => [r.id, r.host]));
const posts = new Map();
for (const r of sample()) {
  posts.set(String(r.eid), {
    fam: family(r), sub: subfamily(r), pk: r.pk, af: r.af, fs: r.fs, list: r.al > 0, first: hostOf.get(String(r.fr)),
    hosts: new Set(), ids: new Set(),
  });
}
const everDelivered = new Set();
for (const l of lines('sight_core.csv').slice(1)) {
  const [eid, id, , , cls] = l.split(','), p = posts.get(eid);
  everDelivered.add(hostOf.get(id));
  if (cls == '0' && p) { p.ids.add(id); p.hosts.add(hostOf.get(id)); }
}
const all = [...posts.values()].filter(p => p.hosts.size), N = all.length;

// A server is named after its hostname with the most sampled posts.
const volume = new Map(), serverOf = new Map();
for (const p of all) for (const h of p.hosts) add(volume, h);
for (const group of json('uptime.json', R).aliases.groups) {
  const label = group.toSorted((a, b) => (volume.get(b) || 0) - (volume.get(a) || 0) || a.localeCompare(b))[0];
  for (const h of group) serverOf.set(h, label);
}
const server = h => serverOf.get(h) ?? h;
const stat = new Map(relays.map(r => [r.host, { host: r.host, server: server(r.host), V: 0, mix: [0, 0, 0, 0, 0, 0], groups: [0, 0, 0, 0], first: 0 }]));
const serverPosts = new Map(), serverFirst = new Map();
for (const p of all) {
  const column = columnOf[p.fam];
  for (const h of p.hosts) { const s = stat.get(h); s.V++; s.mix[column]++; s.groups[groupOfColumn[column]]++; }
  for (const u of new Set([...p.hosts].map(server))) add(serverPosts, u);
  stat.get(p.first).first++; add(serverFirst, server(p.first));
}

// Relay documents, probes, subscription time and the write test, by hostname. A hostname can have several relay ids (path variants);
// the id without a path is asked first.
const byId = rows => new Map(rows.map(r => [String(r.relay_id), r]));
const documents = byId(csv('relay_sw.csv')), probes = byId(csv('uptime_relay_core.csv')), listening = byId(csv('listening_by_relay.csv', R));
const laterDocuments = byId(lines('alias_nip11.jsonl').map(l => JSON.parse(l)));
const writeTest = new Map();
for (const r of csv('write_posts.csv')) if (!writeTest.has(r.host) || r.connect_class == 'OK') writeTest.set(r.host, r);
for (const [host, rows] of Map.groupBy(relays, r => r.host)) {
  const base = rows.find(r => r.flags != 'path-variant') ?? rows[0], ids = [base, ...rows.filter(r => r != base)].map(r => r.id);
  const first = m => m.get(ids.find(i => m.has(i))), best = (m, key) => ids.map(i => m.get(i)).filter(Boolean).sort((a, b) => b[key] - a[key])[0];
  const doc = first(documents), w = writeTest.get(host), listened = best(listening, 'pct_of_main_scan'), answered = w?.connect_class == 'OK';
  const flags = doc ?? (w?.nip11 == '1' ? { paid: w.pay, auth: w.auth, restricted: w.restr } : {});
  Object.assign(stat.get(host), {
    software: doc?.sw || softwareName(first(laterDocuments)?.software) || softwareName(w?.software),
    paid: flags.paid == '1', closed: flags.auth == '1' || flags.restricted == '1',
    accepted: answered && w.accepted == '1', refusal: answered && w.accepted != '1' ? refusalCategory(w.msg) : '',
    subscriptionRefused: !!listened && +listened.pct_of_main_scan == 0 && listened.main_reason_not_listening == 'refused',
    reached: +listened?.pct_of_main_scan > 0 || answered || +best(probes, 'ticks')?.ws > 0 || everDelivered.has(host),
  });
}
// Content rules need MIN_POSTS sampled posts; the rules on documents and on the write test apply at any volume.
function relayClass(s) {
  const share = i => s.groups[i] / s.V;
  if (s.V >= MIN_POSTS) {
    if (share(0) >= PURE) return CLASSES[0];
    if (share(1) >= PURE) return CLASSES[1];
    if (share(2) >= BRIDGE) return CLASSES[2];
    if (s.V / N >= AGGREGATOR_SHARE && serverFirst.get(s.server) / serverPosts.get(s.server) < AGGREGATOR_FIRST) return CLASSES[3];
  }
  if (PROXY_SOFTWARE.has(s.software)) return CLASSES[3];
  if (s.refusal == 'kind or content rule') return CLASSES[8];
  if (s.paid || s.refusal == 'payment') return CLASSES[7];
  if (s.refusal == 'allow-list' || s.refusal == 'reason not stated' || PERSONAL_SOFTWARE.has(s.software)) return CLASSES[6];
  if (!s.accepted && (s.closed || s.subscriptionRefused)) return CLASSES[6];
  if (s.V >= MIN_POSTS) return s.V / N >= LARGE_SHARE ? CLASSES[4] : CLASSES[5];
  return s.V ? CLASSES[9] : s.reached ? CLASSES[10] : CLASSES[11];
}
const hosts = [...stat.values()].sort((a, b) => b.V - a.V || a.host.localeCompare(b.host));
for (const s of hosts) s.class = relayClass(s);
const deliveries = sum(hosts, s => s.V), mixed = hosts.filter(s => s.V >= MIN_POSTS);

// Relays are counted by relay id, as in strata.mjs; the 30 largest are the type's own.
function describe(set) {
  const entry = new Map(), held = new Map(), heldById = new Map(), copies = set.map(p => p.ids.size).sort((a, b) => a - b);
  for (const p of set) { add(entry, server(p.first)); for (const h of p.hosts) add(held, h); for (const i of p.ids) add(heldById, i); }
  const largest = new Set(ranked(heldById).slice(0, 30).map(x => x[0]));
  return {
    posts: set.length, share_of_fresh_pct: pct(set.length, N),
    keys_estimate: Math.round(sum([...new Map(set.map(p => [p.pk, p.af])).values()], af => 1 / (1 - 0.99 ** Math.max(1, af)))),
    relays_mean: +(sum(copies, n => n) / set.length).toFixed(2), relays_median: copies[(set.length - 1) >> 1], on_one_relay_pct: pct(copies.lastIndexOf(1) + 1, set.length),
    first_delivered_by_pct: Object.fromEntries(ranked(entry).slice(0, 5).map(([s, n]) => [s, pct(n, set.length)])),
    relays_first_for_a_post: new Set(set.map(p => p.first)).size, relay_holding_most: ranked(held)[0][0], it_holds_pct: pct(ranked(held)[0][1], set.length),
    left_without_its_30_largest_relays_pct: pct(set.filter(p => [...p.ids].some(i => !largest.has(i))).length, set.length),
  };
}
const ORDINARY = 'Text, ordinary keys', byType = [...Map.groupBy(all, p => p.fam), ...Map.groupBy(all.filter(p => p.sub != p.fam), p => p.sub)];
const mix = set => ({
  posts: set.length, drift_pct: pct(sum(set, p => p.sub == 'Encoded: drift.gits.net names'), set.length), xvd_stat_pct: pct(sum(set, p => p.sub == 'Encoded: xvd-stat blobs'), set.length),
  machine_pct: pct(sum(set, p => groupOfColumn[columnOf[p.fam]] == 1), set.length), ordinary_text_pct: pct(sum(set, p => p.fam == ORDINARY), set.length),
});
const perPost = all.map(p => p.hosts.size).sort((a, b) => a - b);
const out = {
  sample: {
    fresh_posts_with_deliveries: N, deliveries, deliveries_by_server: sum([...serverPosts.values()], v => v),
    hostnames: hosts.length, servers: new Set(hosts.map(s => s.server)).size, hostnames_delivering: hosts.filter(s => s.V).length,
    hostnames_with_50_posts: mixed.length, servers_with_50_posts: new Set(mixed.map(s => s.server)).size, hostnames_with_1_to_49_posts: hosts.filter(s => s.V && s.V < MIN_POSTS).length,
    hostnames_per_post_mean: +(deliveries / N).toFixed(2), hostnames_per_post_median: perPost[N >> 1], on_one_hostname_pct: pct(perPost.lastIndexOf(1) + 1, N),
    servers_per_post_mean: +(sum([...serverPosts.values()], v => v) / N).toFixed(2),
    posts_by_group_pct: Object.fromEntries(GROUPS.map((g, i) => [g, pct(sum(all, p => groupOfColumn[columnOf[p.fam]] == i), N)])),
    largest_servers_pct_of_posts: Object.fromEntries(ranked(serverPosts).slice(0, 6).map(([s, n]) => [s, pct(n, N)])),
  },
  mix_of_relays_with_50_posts: {
    relays: mixed.length, without_machine_payloads: mixed.filter(s => !s.groups[1]).length, without_copied_tweets: mixed.filter(s => !s.groups[0]).length,
    one_group_at_least_90_pct: mixed.filter(s => Math.max(...s.groups) / s.V >= PURE).length,
  },
  classes: CLASSES.map(c => {
    const own = hosts.filter(s => s.class == c);
    return {
      class: c, hostnames: own.length, servers: new Set(own.map(s => s.server)).size, with_50_posts: own.filter(s => s.V >= MIN_POSTS).length,
      share_of_deliveries_pct: pct(sum(own, s => s.V), deliveries), share_first_delivered_pct: pct(sum(own, s => s.first), N),
    };
  }),
  members: Object.fromEntries(CLASSES.slice(0, 5).map(c => [c, hosts.filter(s => s.class == c).map(s => s.host)])),
  by_type: Object.fromEntries([
    ['All fresh posts', all], ...byType.sort((a, b) => b[1].length - a[1].length),
    [ORDINARY + ', key has a relay list', all.filter(p => p.fam == ORDINARY && p.list)], [ORDINARY + ', key has no relay list', all.filter(p => p.fam == ORDINARY && !p.list)],
  ].map(([name, set]) => [name, describe(set)])),
  large_general_relays_by_period: hosts.filter(s => s.class == CLASSES[4]).map(s => {
    const own = all.filter(p => p.hosts.has(s.host));
    return {
      relay: s.host, whole_scan: mix(own),
      before_1_nov: mix(own.filter(p => p.fs < COPIER_START)), from_6_nov: mix(own.filter(p => p.fs >= SECOND_STREAM_START)),
    };
  }),
};
save('relays.json', out);
save('relay_classes.csv', `host,server,class,sampled_posts,${COLUMNS},first_delivered\n`
  + hosts.map(s => [s.host, s.server, `"${s.class}"`, s.V, ...s.mix, s.first].join(',')).join('\n') + '\n');
console.log(out.classes.map(c => `${String(c.hostnames).padStart(5)} hostnames ${String(c.servers).padStart(5)} servers ${String(c.share_of_deliveries_pct).padStart(6)}% of deliveries  ${c.class}`).join('\n'));
