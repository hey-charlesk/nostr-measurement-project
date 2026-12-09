// Machine payloads (section 9, tables "tab:roles" and "tab:cache"): the two encoded streams, the self-addressed timestamps,
// the agent hooks, and what the machine-made families are for. Reads results/families.json. Two exports are used when
// present (export-types.sh): timestamps_enum.csv.gz, every timestamp post, for exact counts and the 30-second tick;
// xvd_run.tsv.gz, 20,000 consecutive xvd-stat posts, for the 120-second period.
import fs from 'node:fs';
import { D, R, csv, gzLines, json, sample, save } from './lib.mjs';
import { family, subfamily, tagOf } from './classify.mjs';

const FRESH = 42460787;
const XVD = 'b304a0e12043', DRIFT = ['2f6557ae0a94', '7c6a5a5fb48c'], HOOKS = 'c16eb3a0657d';
const DRIFT_NAME = /^(sp_[0-9a-f]{8})\.[0-9a-f]{24}\.(\d\d)\.([A-Z2-7]{63})\.drift\.gits\.net$/, CHUNK_BYTES = Math.floor(63 * 5 / 8);
const B32 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
const READER_ROLES = ['copy of another network', 'public feed written by a program', 'people writing for readers', 'text, author type unclear'];
const ROLE = {
  'Copied tweets': READER_ROLES[0], 'Bridged accounts': READER_ROLES[0], 'Opaque encoded payloads': 'opaque data channel',
  'Chunked files and archives': 'data store', 'Agent beacons and probes': 'rendezvous and signalling', 'Self-addressed timestamps': 'presence and keep-alive',
  'Presence and heartbeats': 'presence and keep-alive', 'Rendezvous, signalling and app message buses': 'rendezvous and signalling',
  'Receipts and anchoring': 'notarisation', 'Chain and market data bots': READER_ROLES[1], 'News and link feeds (native keys)': READER_ROLES[1],
  'Promotion and solicitation': READER_ROLES[1], 'Reply bots': READER_ROLES[1], 'Utility, status and test bots': READER_ROLES[1],
  'Other templated text': READER_ROLES[1], 'Human-looking text': READER_ROLES[2], 'Text, unclear': READER_ROLES[3],
};
const ROLE_OF_SUBFAMILY = {
  'hex blobs with expiration under hashed topics': 'message transport', 'encrypted JSON envelopes (iv + ciphertext)': 'message transport',
  'other app JSON messages': 'message transport', 'papo shared-canvas updates': 'message transport', 'ouk game presence and match messages': 'message transport',
  'ziwei relay-expand-scan probes (one key per post)': 'relay probing', 'relay self-test posts': 'relay probing',
  'test and probe posts (fixed text)': 'relay probing', 'DM-watcher echo loop': 'relay probing',
  'self-evolution agent logs': READER_ROLES[1], 'agent heartbeats (hermes_agent_p2p)': 'presence and keep-alive', 'proxy-list status JSON': 'data store',
};
const add = (m, k, v = 1) => m.set(k, (m.get(k) || 0) + v);
const pct = (a, b, d = 2) => +(100 * a / b).toFixed(d);
const sum = a => a.reduce((x, y) => x + y, 0);
const median = a => a.toSorted((x, y) => x - y)[a.length >> 1];
const iso = ms => new Date(+ms).toISOString().slice(0, 16) + 'Z';
const host = new Map(csv('relays.csv').map(r => [+r.id, r.host])), keys = csv('keys_fresh100.csv');
const keyOf = prefix => keys.find(k => k.pk.startsWith(prefix));
// Exact totals of one key over the main scan, by the first 12 hex characters of the key.
function exact(prefix) {
  const k = keyOf(prefix), days = (k.fs1 - k.fs0) / 864e5;
  return {
    key: prefix, posts: +k.fresh, share_of_fresh_pct: pct(k.fresh, FRESH), first_seen: iso(k.fs0), last_seen: iso(k.fs1), days: +days.toFixed(2),
    posts_per_second: +(k.fresh / days / 86400).toFixed(2), posts_per_day: Math.round(k.fresh / days),
    relays_per_post: +(k.copies / k.fresh).toFixed(2), on_one_relay_pct: pct(k.single, k.fresh),
  };
}
// The sample keeps no id or signature; they have a fixed length, so the size of the event as relays store it follows from the rest.
const eventBytes = r => Buffer.byteLength(JSON.stringify({ id: '0'.repeat(64), pubkey: '0'.repeat(64), created_at: r.c, kind: 1, tags: r.tags, content: r.content, sig: '0'.repeat(128) }));

const volume = new Map(), byteCount = new Float64Array(256), tagUse = new Map();
const xvd = { lengths: [], hours: new Array(24).fill(0), contents: new Set(), tagged: 0 };
const drift = { posts: 0, named: 0, tagged: 0, chunks: new Map(), sessions: new Set(), firstChunks: 0, header: 0 };
const stamps = { posts: 0, twoTags: 0, oneRelay: 0, first: new Map(), ahead: [] };
const hooks = { posts: 0, keys: new Set(), oneRelay: 0, first: new Set(), probes: 0, probeKeys: new Set() };
let N = 0, structured = 0;
for (const r of sample()) {
  const fam = family(r), sub = subfamily(r), c = (r.content || '').trim(), topics = r.tags.filter(t => t[0] == 't').map(t => String(t[1]));
  const has = prefix => topics.some(t => t.startsWith(prefix)), ownKey = r.tags.some(t => t[0] == 'p' && t[1] == r.pk);
  const v = volume.get(sub) ?? volume.set(sub, { posts: 0, deliveries: 0, bytes: 0, event: 0 }).get(sub);
  N++; v.posts++; v.deliveries += r.n; v.bytes += Buffer.byteLength(r.content || '') * r.n; v.event += eventBytes(r);
  if (sub == 'Encoded: xvd-stat blobs') {
    const payload = Buffer.from(c, 'base64');
    for (const b of payload) byteCount[b]++;
    xvd.lengths.push(payload.length); xvd.hours[new Date(r.fs).getUTCHours()]++; xvd.contents.add(c);
    if (JSON.stringify(r.tags) == '[["t","xvd-stat"]]') xvd.tagged++;
  }
  const name = sub == 'Encoded: drift.gits.net names' && DRIFT_NAME.exec(c), nonce = tagOf(r, 'nonce');
  if (sub == 'Encoded: drift.gits.net names') drift.posts++;
  if (name) {
    drift.named++; add(drift.chunks, name[2]); drift.sessions.add(name[1]);
    if (r.tags.length == 2 && tagOf(r, 't')?.[1] == name[1] && /^[0-9a-f]{8}$/.test(nonce?.[1]) && nonce[2] == '12') drift.tagged++;
    // Five base32 characters hold the first three bytes of a chunk.
    const head = [...name[3].slice(0, 5)].reduce((a, ch) => a * 32 + B32.indexOf(ch), 0) >> 1;
    if (name[2] == '00') { drift.firstChunks++; if (head >> 16 == 1 && (head & 255) == 0x90) drift.header++; }
  }
  const stamp = fam == 'Counters and timestamps' && /^\d{13}$/.test(c) && ownKey && r.tags.some(t => t[0] == 'r' && t[1] == 'json');
  if (stamp) { stamps.posts++; if (r.tags.length == 2) stamps.twoTags++; if (r.n == 1) stamps.oneRelay++; add(stamps.first, host.get(r.fr)); stamps.ahead.push(+c - r.c * 1000); }
  if (fam == 'JSON messages' && (/"type":\s*"ziwei_comm_hook"/.test(c) || topics.includes('ziwei-hook'))) {
    hooks.posts++; hooks.keys.add(r.pk); hooks.first.add(host.get(r.fr)); if (r.n == 1) hooks.oneRelay++;
  }
  if (c == 'relay-expand-scan probe (ziwei)') { hooks.probes++; hooks.probeKeys.add(r.pk); }
  // Structured messages: JSON, bare numbers, and the text or encoded posts of the applications named here.
  const inScope = fam == 'JSON messages' || fam == 'Counters and timestamps' || fam != 'Copied tweets' && fam != 'Bridged' && (
    has('ziwei') || /紫薇|^relay-expand-scan probe \(ziwei\)$|^bala:\/\/|^VCW1:|^BV1\|/.test(c) || topics.includes('relay-selftest') || topics.includes('miasma-peer')
    || has('nanolive_') || has('sbkim-privatbrain') || has('vibechat-') || has('kinora') || has('udal-relayreport'));
  if (!inScope) continue;
  structured++;
  const uses = {
    't tag': topics.length, 'p tag naming the own key': ownKey, 't tag or p tag naming the own key': topics.length || ownKey, 'd tag': tagOf(r, 'd'), 'alt tag': tagOf(r, 'alt'),
    'e tag': tagOf(r, 'e'), 'expiration tag': tagOf(r, 'expiration'), 'p tag naming another key': r.tags.some(t => t[0] == 'p' && t[1] != r.pk), 'no tags': !r.tags.length,
    'not a timestamp': !stamp, 'not a timestamp, t tag': !stamp && topics.length,
  };
  for (const [k, used] of Object.entries(uses)) if (used) add(tagUse, k);
}

const all = [...volume.values()], total = k => sum(all.map(v => v[k]));
const volumeOf = subs => {
  const own = subs.map(s => volume.get(s)), of = k => sum(own.map(v => v[k]));
  return { posts_pct: pct(of('posts'), N), deliveries_pct: pct(of('deliveries'), total('deliveries')), delivered_content_bytes_pct: pct(of('bytes'), total('bytes')), event_bytes: +(of('event') / of('posts')).toFixed(1) };
};
const ENCODED = ['Encoded: drift.gits.net names', 'Encoded: xvd-stat blobs', 'Encoded: other'];
const bytes = sum([...byteCount]), expected = bytes / 256, chiSquare = sum([...byteCount].map(h => (h - expected) ** 2 / expected));
const xvdExact = exact(XVD), xvdVolume = volumeOf([ENCODED[1]]), driftExact = DRIFT.map(exact), driftVolume = volumeOf([ENCODED[0]]), meanLength = sum(xvd.lengths) / xvd.lengths.length;
const roles = new Map(), machineFamilies = [];
for (const f of json('families.json', R).families) for (const s of f.subfamilies) {
  const role = ROLE_OF_SUBFAMILY[s.name] ?? ROLE[f.family];
  add(roles, role, s.posts);
  if (!READER_ROLES.includes(ROLE[f.family])) machineFamilies.push({ family: f.family, subfamily: s.name, posts: s.posts, share_pct: s.share_pct, role });
}
const out = {
  encoded_payloads: { all: volumeOf(ENCODED), ...Object.fromEntries(ENCODED.map(s => [s, volumeOf([s])])) },
  xvd_stat: {
    ...xvdExact, sampled_posts: xvd.lengths.length, only_tag_is_t_xvd_stat: xvd.tagged, distinct_contents: xvd.contents.size,
    decoded_bytes: { min: Math.min(...xvd.lengths), median: median(xvd.lengths), max: Math.max(...xvd.lengths), mean: +meanLength.toFixed(1), distinct_lengths: new Set(xvd.lengths).size },
    // Encrypted or compressed data has 8 bits of entropy per byte and a chi-square statistic within a few standard deviations of 255.
    pooled_bytes: bytes, entropy_bits_per_byte: +(-sum([...byteCount].map(h => h && h / bytes * Math.log2(h / bytes)))).toFixed(5), chi_square_z: +((chiSquare - 255) / Math.sqrt(510)).toFixed(2),
    busiest_over_quietest_hour_of_day: +(Math.max(...xvd.hours) / Math.min(...xvd.hours)).toFixed(2),
    payload_mb_per_day: +(meanLength * xvdExact.posts_per_day / 1e6).toFixed(1), payload_kbit_per_second: +(meanLength * xvdExact.posts_per_day * 8 / 86400e3).toFixed(1),
    event_bytes: xvdVolume.event_bytes, event_mb_per_relay_per_day: Math.round(xvdVolume.event_bytes * xvdExact.posts_per_day / 1e6),
  },
  drift: {
    keys: driftExact, minutes_between_last_post_of_first_key_and_first_of_second: Math.round((keyOf(DRIFT[1]).fs0 - keyOf(DRIFT[0]).fs1) / 60000),
    sampled_posts: drift.posts, names_with_the_fixed_layout: drift.named, tags_are_t_session_and_nonce_with_target_12: drift.tagged, session_labels: drift.sessions.size,
    chunk_numbers: [...drift.chunks.keys()].sort().join(' '), posts_per_chunk_number_min_max: [Math.min(...drift.chunks.values()), Math.max(...drift.chunks.values())],
    bytes_per_chunk: CHUNK_BYTES, bytes_per_message: CHUNK_BYTES * drift.chunks.size, first_chunks: drift.firstChunks, first_chunks_starting_01_xx_90: drift.header,
    event_bytes: driftVolume.event_bytes, payload_share_of_event_pct: pct(CHUNK_BYTES, driftVolume.event_bytes, 1),
    event_mb_per_relay_per_day: driftExact.map(k => Math.round(driftVolume.event_bytes * k.posts_per_day / 1e6)),
  },
  timestamps: {
    sampled_posts: stamps.posts, share_of_fresh_pct: pct(stamps.posts, N), with_exactly_the_two_tags: stamps.twoTags, on_one_relay_pct: pct(stamps.oneRelay, stamps.posts),
    first_relay_pct: Object.fromEntries([...stamps.first].sort((a, b) => b[1] - a[1]).slice(0, 2).map(([h, n]) => [h, pct(n, stamps.posts, 1)])),
    content_ahead_of_created_at_ms_median: median(stamps.ahead),
  },
  agent_hooks: {
    ...exact(HOOKS), sampled_hook_posts: hooks.posts, keys: hooks.keys.size, sampled_on_one_relay_pct: pct(hooks.oneRelay, hooks.posts, 1), first_relays: hooks.first.size,
    sampled_probe_posts: hooks.probes, probe_keys: hooks.probeKeys.size,
  },
  addressing_of_structured_posts: {
    sampled_posts: structured, share_of_fresh_pct: pct(structured, N), ...Object.fromEntries([...tagUse].filter(([k]) => !k.startsWith('not')).map(([k, n]) => [k + ' pct', pct(n, structured)])),
    't tag outside the timestamps pct': pct(tagUse.get('not a timestamp, t tag'), tagUse.get('not a timestamp')),
  },
  roles: [...roles].sort((a, b) => b[1] - a[1]).map(([role, posts]) => ({ role, posts, share_pct: pct(posts, FRESH) })),
  machine_families: machineFamilies,
};
if (fs.existsSync(D + 'timestamps_enum.csv.gz')) {
  // Columns: relay id, eid, first 16 hex of the key, created_at. A post delivered by both relays has two rows.
  const perKey = new Map(), seen = new Set(), gaps = new Map();
  for (const l of gzLines('timestamps_enum.csv.gz')) {
    const [, eid, pk, created] = l.split(',');
    if (!seen.has(eid)) (perKey.get(pk) ?? perKey.set(pk, []).get(pk)).push(+created);
    seen.add(eid);
  }
  // A client sends one post to each of the two relays in the same second: posts of a key at most 2 s apart are one tick.
  let ticks = 0, pairs = 0;
  for (const t of perKey.values()) {
    if (t.length < 20) continue;
    t.sort((a, b) => a - b);
    for (let i = 0, j, last; i < t.length; last = t[i], i = j + 1) {
      for (j = i; t[j + 1] - t[i] <= 2;) j++;
      ticks++; if (j - i == 1) pairs++; if (last) add(gaps, t[i] - last);
    }
  }
  const largest = [...perKey.values()].map(t => t.length).filter(n => n > 10000), allGaps = sum([...gaps.values()]);
  out.timestamps.census = {
    posts: seen.size, share_of_fresh_pct: pct(seen.size, FRESH, 3), keys: perKey.size, keys_over_10000_posts: largest.length, their_share_of_posts_pct: pct(sum(largest), seen.size, 1),
    ticks, ticks_with_two_posts_pct: pct(pairs, ticks), tick_gap_30s_pct: pct(gaps.get(30), allGaps), tick_gap_31s_pct: pct(gaps.get(31), allGaps),
  };
}
if (fs.existsSync(D + 'xvd_run.tsv.gz')) {
  // Columns: eid, first-seen ms, first relay, event. Posts per second of creation over the run; sources that report every 120 s
  // show as a peak of the autocorrelation at that lag.
  const created = gzLines('xvd_run.tsv.gz').map(l => l.split('\t')).map(([, seenMs, , raw]) => ({ seenMs, ...JSON.parse(raw) }))
    .filter(e => /^[A-Za-z0-9+/]{40,}={0,2}$/.test(e.content.trim()) && e.seenMs / 1000 - e.created_at < 86400).map(e => e.created_at);
  const start = created[0], T = created.at(-1) - start + 1, perSecond = new Float64Array(T);
  for (const t of created) if (t >= start && t - start < T) perSecond[t - start]++;
  const mean = created.length / T, variance = sum([...perSecond].map(x => (x - mean) ** 2)) / T;
  const autocorrelation = lag => { let s = 0; for (let i = 0; i + lag < T; i++) s += (perSecond[i] - mean) * (perSecond[i + lag] - mean); return +(s / ((T - lag) * variance)).toFixed(4); };
  out.xvd_stat.run = {
    posts: created.length, hours: +(T / 3600).toFixed(2), noise_level: +(1 / Math.sqrt(T)).toFixed(4),
    autocorrelation_of_posts_per_second_at_lag_s: Object.fromEntries([60, 97, 120, 240, 600].map(lag => [lag, autocorrelation(lag)])),
  };
}
save('machines.json', out);
console.log(JSON.stringify({ ...out, machine_families: machineFamilies.length + ' sub-families' }, null, 1));
