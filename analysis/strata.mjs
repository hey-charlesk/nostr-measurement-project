// Tables "tab:compare", "tab:olddef" and the census rows of "tab:alias": copies per post, concentration and removal
// for each population of fresh posts, from the 1-in-100 sample and every delivery of its posts in the main scan.
// Run template-rules.mjs and uptime.mjs first (text_flags.jsonl, results/uptime.json).
import { csv, lines, sample, save, servers } from './lib.mjs';
import { family } from './classify.mjs';

const SCAN_DAYS = (1795564800000 - Date.UTC(2026, 9, 23, 7, 21)) / 864e5;
const hosting = csv('hosting.csv');
// hosting.csv has no row for a path-variant address of a relay: such an address is on the network of its hostname.
const asOf = Object.fromEntries(hosting.map(r => [r.relay_id, r.asn])), asOfHost = Object.fromEntries(hosting.filter(r => r.asn).map(r => [r.host, r.asn]));
const net = r => asOf[r] || asOfHost[hostOf[r]] || '?';
const asName = Object.fromEntries(hosting.map(r => [r.asn || '?', r.as_name || '?']));
const hostOf = Object.fromEntries(csv('relays.csv').map(r => [r.id, r.host]));
const serverOf = servers();
const flagged = new Set(lines('text_flags.jsonl').map(l => JSON.parse(l)).filter(f => f.auto).map(f => f.eid));

const posts = new Map();
for (const r of sample()) {
  posts.set(r.eid, {
    pk: r.pk, af: r.af, fam: family(r), list: r.al > 0, flagged: flagged.has(r.eid),
    nonce: r.tags.some(t => t[0] == 'nonce'), relays: [],
  });
}
for (const l of lines('sight_core.csv').slice(1)) {
  const [eid, relay] = l.split(',');
  posts.get(+eid)?.relays.push(relay);
}
const all = [...posts.values()].filter(p => p.relays.length);
const ordinary = all.filter(p => p.fam == 'Text, ordinary keys');
const strata = {
  'all fresh posts': all,
  'text, ordinary keys': ordinary,
  'text, ordinary keys, not template-flagged': ordinary.filter(p => !p.flagged),
  'text, ordinary keys, with a relay list': ordinary.filter(p => p.list),
  'text, ordinary keys, no relay list': ordinary.filter(p => !p.list),
  'earlier tag-only definition': all.filter(p => p.af < 1000 && !p.nonce && !['Copied tweets', 'Bridged'].includes(p.fam)),
};
const COLUMNS = ['all fresh posts', 'text, ordinary keys', 'text, ordinary keys, not template-flagged'];

const mean = a => a.reduce((x, y) => x + y, 0) / a.length;
const median = a => [...a].sort((x, y) => x - y)[Math.floor((a.length - 1) / 2)];
const pct = v => (100 * v).toFixed(1);
const rankBy = (set, keyOf) => {
  const count = {};
  for (const p of set) for (const k of new Set(p.relays.map(keyOf))) count[k] = (count[k] || 0) + 1;
  return Object.entries(count).sort((a, b) => b[1] - a[1]);
};
const leftAfter = (set, keyOf, x) => {
  const gone = new Set(rankBy(set, keyOf).slice(0, x).map(e => e[0]));
  return set.filter(p => p.relays.some(r => !gone.has(keyOf(r)))).length / set.length;
};
// Keys behind a set of sampled posts: each key weighted by the inverse probability that a 1-in-100 sample holds one of its posts.
const keysEstimate = set => Math.round([...new Map(set.map(p => [p.pk, p.af])).values()]
  .reduce((a, af) => a + 1 / (1 - 0.99 ** Math.max(1, af)), 0));

const out = {};
for (const [name, set] of Object.entries(strata)) {
  const n = set.map(p => p.relays.length), byRelay = rankBy(set, r => r);
  out[name] = {
    posts: set.length,
    share_of_fresh: pct(set.length / all.length),
    from_keys_with_a_relay_list: pct(set.filter(p => p.list).length / set.length),
    posts_per_day_estimate: Math.round(100 * set.length / SCAN_DAYS),
    keys_estimate: keysEstimate(set),
    mean: mean(n).toFixed(2), median: median(n),
    networks_mean: mean(set.map(p => new Set(p.relays.map(net)).size)).toFixed(2),
    single_relay: pct(n.filter(x => x == 1).length / n.length),
    top_relay: hostOf[byRelay[0][0]], top_relay_share: pct(byRelay[0][1] / set.length),
    relays_over_5_6: byRelay.filter(e => e[1] / set.length > 0.056).length,
    left_top30_relays: pct(leftAfter(set, r => r, 30)),
    left_top10_networks: pct(leftAfter(set, net, 10)),
    repeat_deliveries: pct(1 - set.length / n.reduce((x, y) => x + y, 0)),
  };
}
const exact = column => csv('keys_hist.csv').reduce((a, r) => a + +r[column], 0);
out['all fresh posts'].exact = { posts: exact('posts'), keys: exact('authors'), deliveries: exact('copies'), mean: (exact('copies') / exact('posts')).toFixed(2) };
const copies = {};
for (const p of all) for (const r of p.relays) copies[net(r)] = (copies[net(r)] || 0) + 1;
out['all fresh posts'].copies_by_network = Object.entries(copies).sort((a, b) => b[1] - a[1]).slice(0, 5)
  .map(([asn, c]) => [asName[asn], pct(c / all.reduce((a, p) => a + p.relays.length, 0))]);

// Cap each post at N relays (random, or spread over networks first), then remove the 30 largest relays.
const capped = (set, N, spread) => {
  let seed = 7;
  const random = () => (seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648;
  const top30 = new Set(rankBy(set, r => r).slice(0, 30).map(e => e[0]));
  let left = 0;
  for (const p of set) {
    let keep = [...p.relays];
    for (let i = keep.length - 1; i > 0; i--) { const j = Math.floor(random() * (i + 1)); [keep[i], keep[j]] = [keep[j], keep[i]]; }
    if (spread) {
      const seen = new Set(), first = [], rest = [];
      for (const r of keep) (seen.has(net(r)) ? rest : (seen.add(net(r)), first)).push(r);
      keep = first.concat(rest);
    }
    if (keep.slice(0, N).some(r => !top30.has(r))) left++;
  }
  return pct(left / set.length);
};
for (const name of COLUMNS) {
  out[name].cap = Object.fromEntries([5, 10, 20, Infinity].map(N =>
    [N == Infinity ? 'none' : N, { random: capped(strata[name], N, false), spread: capped(strata[name], N, true) }]));
}
// Table "tab:alias": the same counts with relay ids merged by hostname, then by server (hostnames that are one relay).
const units = { relay_id: r => r, hostname: r => hostOf[r] ?? r, server: r => serverOf[hostOf[r]] ?? hostOf[r] ?? r };
for (const name of ['all fresh posts', 'earlier tag-only definition']) {
  out[name].merged = Object.fromEntries(Object.entries(units).map(([unit, keyOf]) => {
    const n = strata[name].map(p => new Set(p.relays.map(keyOf)).size);
    return [unit, { mean: mean(n).toFixed(2), median: median(n), left_top30: pct(leftAfter(strata[name], keyOf, 30)) }];
  }));
}

// Curves behind the figures: copies per post (cumulative) and posts left after removing the X largest relays or networks.
const NS = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 16, 18, 20, 25, 30, 40, 50, 75, 100, 150, 200, 300, 400];
const XS = [0, 1, 2, 3, 5, 10, 15, 20, 30, 40, 50, 75, 100], NETWORK_XS = XS.filter(x => x <= 50);
const curves = {};
for (const [key, name] of ['all', 'ordinary', 'unflagged'].map((k, i) => [k, COLUMNS[i]])) {
  const set = strata[name], n = set.map(p => p.relays.length);
  curves[key] = {
    cdf: NS.map(x => [x, pct(n.filter(v => v <= x).length / n.length)]),
    relays: XS.map(x => [x, pct(leftAfter(set, r => r, x))]),
    networks: NETWORK_XS.map(x => [x, pct(leftAfter(set, net, x))]),
  };
}
save('strata_curves.json', curves);
save('strata.json', out);
console.log(Object.entries(out).map(([k, v]) => `${k}: ${v.posts} posts, mean ${v.mean}, median ${v.median}`).join('\n'));
