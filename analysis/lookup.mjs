// Look-up by id of 1 Dec 2026: stored copies of sampled posts (table "tab:lookup", look-up rows of "tab:alias").
//   node lookup.mjs draw              the post numbers of both samples -> requery_eids.txt, requery2_eids.txt
//   node lookup.mjs collect requery2  ask every relay for the ids. CONTACTS RELAYS; was run once per sample.
//   node lookup.mjs                   analysis -> results/lookup.json (run template-rules.mjs and uptime.mjs first)
import fs from 'node:fs';
import crypto from 'node:crypto';
import { D, csv, json, lines, sample, save, servers } from './lib.mjs';
import { family, subfamily, tagOf } from './classify.mjs';

const [mode, run] = process.argv.slice(2);
const relays = csv('relays.csv'), hostOf = Object.fromEntries(relays.map(r => [r.id, r.host]));
const TEXT = 'Text, ordinary keys', seen = (e, from, to) => e.fs >= Date.parse(from) && e.fs < Date.parse(to);

// One connection per relay, the ids in batches of 100, 200 ms between batches, 40 relays at a time.
async function collect() {
  const ids = lines(run + '_ids.txt').map(l => l.split('|')[1]);
  const answered = new Set(csv('uptime_relay.csv').filter(r => +r.eose > 0).map(r => r.relay_id));
  const batches = Array.from({ length: Math.ceil(ids.length / 100) }, (_, i) => ids.slice(100 * i, 100 * i + 100));
  const validId = ev => crypto.createHash('sha256').update(JSON.stringify([0, ev.pubkey, ev.created_at, ev.kind, ev.tags, ev.content])).digest('hex') === ev.id;
  const status = {}, holdings = {};
  const ask = async relay => {
    const out = status[relay.id] = { status: 'connect_failed', batches: 0, hits: 0 };
    const ws = new WebSocket(relay.url);
    const opened = await new Promise(done => { setTimeout(done, 10000, false); ws.onopen = () => done(true); ws.onerror = ws.onclose = () => done(false); });
    let settle = () => {}, want, sub;
    ws.onclose = ws.onerror = () => settle('closed');
    ws.onmessage = m => {
      let d; try { d = JSON.parse(m.data); } catch { return; }
      if (d[1] != sub) return;
      if (d[0] == 'EVENT' && want.has(d[2]?.id) && validId(d[2])) { (holdings[d[2].id] ??= new Set()).add(relay.id); out.hits++; }
      if (d[0] == 'EOSE' || d[0] == 'CLOSED') settle(d[0] == 'EOSE' ? 'eose' : 'closed_sub');
    };
    for (let b = 0; opened && b < batches.length; b++) {
      want = new Set(batches[b]); sub = 'q' + b;
      out.status = await new Promise(done => { settle = done; setTimeout(done, 12000, 'timeout'); ws.send(JSON.stringify(['REQ', sub, { ids: batches[b], limit: 100 }])); });
      if (out.status != 'eose') break;
      ws.send(JSON.stringify(['CLOSE', sub]));
      out.batches = b + 1;
      await new Promise(done => setTimeout(done, 200));
    }
    if (out.batches == batches.length) out.status = 'done';
    ws.close();
  };
  const queue = relays.filter(r => !r.flags && answered.has(r.id));
  await Promise.all(Array.from({ length: 40 }, async () => { while (queue.length) await ask(queue.shift()).catch(() => {}); }));
  fs.writeFileSync(D + run + '_result.json', JSON.stringify({ at: Date.now(), relays: status, holdings: Object.fromEntries(Object.entries(holdings).map(([id, set]) => [id, [...set]])) }));
  process.exit(0);
}

// Both samples come from the 1-in-100 sample through a seeded generator, so the same posts are drawn every time.
// The groups were defined by tags, before the post families existed; the analysis regroups the posts by family.
function draw() {
  const origin = r => tagOf(r, 'tweet_id') || tagOf(r, 'source')?.[1] == 'x_scraper' ? 'tweet'
    : tagOf(r, 'proxy') ? (tagOf(r, 'proxy')[2] == 'activitypub' ? 'fediverse' : 'bridge') : tagOf(r, 'nonce') ? 'pow' : 'native';
  const rows = [];
  for (const r of sample(null)) {
    rows.push({
      eid: r.eid, pk: r.pk, fresh: r.cls == 0, old: r.cls == 1, fs: r.fs, fr: r.fr, census: r.n,
      origin: origin(r), bulk: r.af >= 1000, list: r.al > 0, fam: family(r), sub: subfamily(r),
    });
  }
  const picker = seed => (list, n) => {
    list = [...list];
    for (let i = list.length - 1; i > 0; i--) {
      const j = Math.floor((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648 * (i + 1));
      [list[i], list[j]] = [list[j], list[i]];
    }
    return list.slice(0, n);
  };
  const recent = e => e.fresh && seen(e, '2026-11-23', '2026-11-25'), ordinary = e => e.origin == 'native' && !e.bulk;
  const replayed = e => e.old && e.fs >= 1795165200000 && e.fs <= 1795348800000;   // 20 Nov 09:00 to 22 Nov 12:00 UTC
  let pick = picker(20261201);
  const first = [
    ['ordinary-list', 150, e => recent(e) && ordinary(e) && e.list],
    ['ordinary-nolist', 150, e => recent(e) && ordinary(e) && !e.list],
    ['bulk-text', 150, e => recent(e) && e.origin == 'native' && e.bulk],
    ['tweets', 150, e => recent(e) && e.origin == 'tweet'],
    ['pow', 100, e => recent(e) && e.origin == 'pow'],
    ['fediverse', 100, e => recent(e) && e.origin == 'fediverse'],
    ['ordinary-october', 150, e => e.fresh && seen(e, '2026-10-25', '2026-10-28') && ordinary(e)],
    ['replay', 250, e => replayed(e) && e.fr != 3714],
    ['replay-archive', 50, e => replayed(e) && e.fr == 3714],
  ].flatMap(([group, n, belongs]) => pick(rows.filter(belongs), n).map(e => ({ group, ...e })));
  const taken = new Set(first.map(e => e.eid));
  const pool = rows.filter(e => e.fresh && seen(e, '2026-11-10', '2026-11-25') && ordinary(e) && !taken.has(e.eid));
  pick = picker(777);
  const second = [true, false].flatMap(list => pick(pool.filter(e => e.list == list), list ? 1000 : 800).map(e => ({ group: list ? 'ordinary-list' : 'ordinary-nolist', ...e })));
  return { rows, requery: first, requery2: second };
}

function analyse() {
  const netOf = Object.fromEntries(csv('hosting.csv').map(r => [r.relay_id, r.as_name || '?']));
  const software = Object.fromEntries(csv('relay_sw.csv').map(r => [r.relay_id, r])), serverOf = servers();
  const flagged = new Set(lines('text_flags.jsonl').map(l => JSON.parse(l)).filter(f => f.auto).map(f => f.eid));
  const mean = a => a.reduce((x, y) => x + y, 0) / (a.length || 1), median = a => [...a].sort((x, y) => x - y)[Math.floor((a.length - 1) / 2)];
  const pct = v => +(100 * v).toFixed(1);
  const leftAfter = (posts, unit, x) => {
    const count = {};
    for (const p of posts) for (const k of new Set(p.held.map(unit))) count[k] = (count[k] || 0) + 1;
    const gone = new Set(Object.entries(count).sort((a, b) => b[1] - a[1]).slice(0, x).map(e => e[0]));
    return posts.filter(p => p.held.some(r => !gone.has(unit(r)))).length / posts.length;
  };
  const measure = (posts, unit = r => r) => {
    const n = posts.map(p => new Set(p.held.map(unit)).size);
    return {
      posts: posts.length, delivered_in_census_mean: +mean(posts.map(p => p.census)).toFixed(2),
      networks_mean: +mean(posts.map(p => new Set(p.held.map(r => netOf[r])).size)).toFixed(2),
      mean: +mean(n).toFixed(2), median: median(n), on_no_relay_pct: pct(n.filter(x => !x).length / n.length), left_top30_pct: pct(leftAfter(posts, unit, 30)),
    };
  };
  const { rows, ...samples } = draw(), asked = {}, group = {};
  let answeredAll;   // hostnames that answered every batch of the second run
  for (const name of ['requery', 'requery2']) {
    const result = json(name + '_result.json'), idOf = Object.fromEntries(lines(name + '_ids.txt').map(l => l.split('|')));
    asked[name] = { relays: Object.keys(result.relays).length, answered_every_batch: Object.values(result.relays).filter(r => r.status == 'done').length };
    group[name] = Object.groupBy(samples[name].map(e => ({ ...e, held: result.holdings[idOf[e.eid]] || [] })), e => e.group);
    answeredAll = new Set(Object.keys(result.relays).filter(id => result.relays[id].status == 'done').map(id => hostOf[id]));
  }
  const text = posts => posts.filter(p => p.fam == TEXT), unflagged = posts => text(posts).filter(p => !flagged.has(p.eid));
  const list = text(group.requery2['ordinary-list']), nolist = text(group.requery2['ordinary-nolist']), october = text(group.requery['ordinary-october']);
  // The two groups are combined by the share of list publishers among such posts first seen in the same days.
  const sameDays = rows.filter(e => e.fresh && seen(e, '2026-11-10', '2026-11-25') && e.fam == TEXT);
  const weighted = (select, L = measure(select(list)), N = measure(select(nolist))) => {
    const w = select(sameDays).filter(e => e.list).length / select(sameDays).length;
    const mix = Object.fromEntries(['delivered_in_census_mean', 'networks_mean', 'mean', 'on_no_relay_pct', 'left_top30_pct'].map(k => [k, +(w * L[k] + (1 - w) * N[k]).toFixed(2)]));
    return { 'with a relay list': L, 'no relay list': N, weighted: { share_with_a_relay_list: +w.toFixed(3), ...mix } };
  };
  const fresh = [...Object.values(group.requery).flat(), ...Object.values(group.requery2).flat()].filter(p => p.fresh);
  const out = {
    posts_asked: samples.requery.length + samples.requery2.length, relays: asked,
    text_from_ordinary_keys: weighted(text), not_template_flagged: weighted(unflagged),
    first_run_with_a_relay_list: measure(text(group.requery['ordinary-list'])),
    late_october: { all: measure(october), with_a_relay_list: measure(october.filter(p => p.list)) },
    by_type: Object.fromEntries(['Copied tweets', 'Encoded: xvd-stat blobs', 'Encoded: drift.gits.net names', 'Bridged: Fediverse', 'Counters and timestamps']
      .map(type => [type, measure(fresh.filter(p => p.sub == type))])),
    // Table "tab:alias": the groups as drawn (by tags), counted by hostname and by server.
    merged: Object.fromEntries(['ordinary-list', 'ordinary-nolist'].map(name =>
      [name, { hostname: measure(group.requery2[name], r => hostOf[r]), server: measure(group.requery2[name], r => serverOf[hostOf[r]] ?? hostOf[r]) }])),
  };
  // Who holds the copies of list publishers' posts, and how many of the relays an author listed for writing hold the post.
  const lists = Object.fromEntries(lines('list_events2.jsonl').filter(l => l[0] == '{').map(l => JSON.parse(l)).map(e => [e.pk, e]));
  const hostname = u => { try { return new URL(u.trim()).host.toLowerCase(); } catch { return null; } };
  const writeRelays = p => [...new Set((lists[p.pk]?.tags ?? []).filter(t => t[0] == 'r' && t[1] && (!t[2] || t[2] == 'write')).map(t => hostname(t[1])).filter(Boolean))];
  // A catch-all relay holds at least 20% of the looked-up posts of ordinary keys, 14% of which come from list publishers.
  const share = {};
  for (const [posts, weight] of [[group.requery2['ordinary-list'], 0.14], [group.requery2['ordinary-nolist'], 0.86]]) {
    for (const p of posts) for (const r of p.held) share[r] = (share[r] || 0) + weight / posts.length;
  }
  const personal = new Set(['haven', 'wot-relay', 'pyramid', 'chronicle', 'sw2', 'khatru-pyramid']);
  const holder = (r, listed) => listed ? 'listed by the author' : share[r] >= 0.2 ? 'large catch-all relays' : personal.has(software[r]?.sw) ? 'personal or trust-gated relays'
    : software[r]?.paid == '1' ? 'paid relays' : 'other public relays';
  const holders = {}, found = [];
  for (const p of list) {
    const listed = writeRelays(p), held = new Set(p.held.map(r => hostOf[r])), askable = listed.filter(h => answeredAll.has(h));
    for (const r of p.held) holders[holder(r, listed.includes(hostOf[r]))] = (holders[holder(r, listed.includes(hostOf[r]))] || 0) + 1;
    if (lists[p.pk] && askable.length) found.push(askable.filter(h => held.has(h)).length / askable.length);
  }
  out.copies_per_post_by_holder = Object.fromEntries(Object.entries(holders).map(([k, n]) => [k, +(n / list.length).toFixed(1)]));
  out.large_catch_all_relays = Object.keys(share).filter(r => share[r] >= 0.2).map(r => hostOf[r]);
  out.listed_write_relays = { found_on_pct: pct(mean(found)), on_all_pct: pct(found.filter(f => f == 1).length / found.length), on_none_pct: pct(found.filter(f => f == 0).length / found.length) };
  save('lookup.json', out);
  console.log(JSON.stringify(out, null, 1));
}

if (mode == 'collect') await collect();
else if (mode == 'draw') {
  const { rows, ...drawn } = draw();
  for (const [name, posts] of Object.entries(drawn)) fs.writeFileSync(D + name + '_eids.txt', posts.map(e => e.eid).join(','));
}
else analyse();
