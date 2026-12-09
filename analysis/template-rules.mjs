// The six template rules of appendix B: which posts of the three Text families are machine-made.
// Writes text_flags.jsonl (one line per text post) into the data directory and results/template_rules.json.
import fs from 'node:fs';
import { D, sample, save } from './lib.mjs';
import { family, tagOf } from './classify.mjs';

const ZERO_WIDTH = /[\u200B-\u200F\u2060-\u2064\uFEFF]/g;
const BOT_CLIENT = /bot\b|bot$|^orig-nexus|flota|stream-hub|-poc$|PosterChan AI|feed2nostr|rss/i;
const MACHINE_TOPIC = /^(relay-selftest|miasma-peer|nanolive_|phoenix-mesh|webmesh-|a2a$|autonomousai$|ziwei|hpp)/i;
const MACHINE_TAGS = new Set(['multiaddr', 'buzz-origin-agent', 'random_id', 'enc', 'auth', 'locked_by', 'receipt_uuid', 'schema_version']);
const PROTOCOL_TEXT = /^(?:[A-Z][A-Z0-9_]{1,11}:[0-9a-f]{8,}|relay-expand-scan probe|Proofmode notarization|[0-9a-f]{32,}$|[A-Za-z0-9+/=_-]{48,}$)/;

const registered = host => host.split('.').slice(-2).join('.');
const domainsOf = s => [...new Set((s.match(/https?:\/\/[^\s/?#"')\]]+/g) || [])
  .map(u => registered(u.replace(/^https?:\/\//, '').replace(/:\d+$/, '').toLowerCase())))];
// Text with its variable parts masked: links keep their registered domain; numbers, hex strings and nostr references become placeholders.
const mask = s => s.toLowerCase().replace(ZERO_WIDTH, '')
  .replace(/https?:\/\/([^\s/?#"')\]]+)\S*/g, (m, host) => ' <u:' + registered(host) + '> ')
  .replace(/nostr:[a-z0-9]+|\b(?:npub|note|nevent|nprofile|naddr)1[a-z0-9]+/g, ' <ref> ')
  .replace(/\b[0-9a-f]{12,}\b/g, ' <hex> ').replace(/\d+(?:[.,:/-]\d+)*/g, '#')
  .replace(/[\p{Extended_Pictographic}\u{1F1E6}-\u{1F1FF}\uFE0F\u200D]/gu, ' ')
  .replace(/[^\p{L}\p{N}#<>:.'-]+/gu, ' ').replace(/\s+/g, ' ').trim();

const posts = [];
for (const r of sample()) {
  const fam = family(r);
  if (!fam.startsWith('Text')) continue;
  const content = r.content || '', text = mask(content), words = text.split(' ').filter(Boolean);
  posts.push({
    eid: r.eid, pk: r.pk, af: r.af, tags: r.tags, fam, content, text, words: words.length,
    open8: words.slice(0, 8).join(' '), open3: words.slice(0, 3).join(' '),
    // word lengths survive the swapping of letters for look-alikes from other alphabets
    shape: words.slice(0, 5).map(w => w.startsWith('<u:') ? 'U' : w.length).join('.'),
    domains: domainsOf(content), rules: [],
  });
}
const tally = (map, key, p) => {
  const c = map.get(key) ?? map.set(key, { n: 0, keys: new Set(), throwaway: 0, shapes: new Set(), posts: [] }).get(key);
  c.n++; c.keys.add(p.pk); c.shapes.add(p.shape); c.posts.push(p);
  if (p.af <= 3) c.throwaway++;
};
const byOpening = new Map(), byText = new Map(), byKey = new Map(), byDomain = new Map();
for (const p of posts) {
  tally(byOpening, p.open8, p); tally(byText, p.text, p); tally(byKey, p.pk, p);
  for (const d of p.domains) tally(byDomain, d, p);
}
for (const p of posts) {
  const opening = byOpening.get(p.open8), same = byText.get(p.text), client = tagOf(p, 'client');
  // T1: the same first 8 masked words (at least 4) at least 5 times in the sample, from at least 3 keys
  if (p.words >= 4 && opening.n >= 5 && opening.keys.size >= 3) p.rules.push('T1 shared template');
  // T2: identical masked text at least 5 times, at least 80% of them from keys with at most 3 fresh posts
  if (same.n >= 5 && same.throwaway >= 0.8 * same.n) p.rules.push('T2 same text from throwaway keys');
  // T3: a fixed marker plus hex, a bare hex or base64 string, a probe label, or at least 20 zero-width characters
  if (PROTOCOL_TEXT.test(p.content.trim()) || (p.content.match(ZERO_WIDTH) || []).length >= 20) p.rules.push('T3 protocol-shaped text');
  // T4: a client tag naming a bot, or tags that only software writes
  if (client && BOT_CLIENT.test(String(client[1]))) p.rules.push('T4 bot client tag');
  if (p.tags.some(t => MACHINE_TAGS.has(t[0]) || t[0] == 't' && MACHINE_TOPIC.test(String(t[1])))) p.rules.push('T4 machine tag');
}
// T5: a key with at least 5 sampled text posts of which 60% open with the same 3 words, or 60% are flagged by T1-T4
for (const { posts: own } of byKey.values()) {
  if (own.length < 5) continue;
  const openings = new Map();
  for (const p of own) openings.set(p.open3, (openings.get(p.open3) || 0) + 1);
  const [top, n] = [...openings].reduce((a, b) => b[1] > a[1] ? b : a);
  const flagged = own.filter(p => p.rules.length).length;
  if (n >= 0.6 * own.length && top.length >= 6 || flagged >= 0.6 * own.length) for (const p of own) p.rules.push('T5 templated key');
}
// T6: a registered domain linked by at least 20 keys in at least 40 sampled posts whose texts are near-identical
// (80% of them flagged by T1-T5, or no more word-length shapes than a quarter of the posts). Every post linking it is flagged.
const campaign = [...byDomain].filter(([, c]) => c.keys.size >= 20 && c.n >= 40
  && (c.posts.filter(p => p.rules.length).length >= 0.8 * c.n || c.shapes.size <= 0.25 * c.n)).map(([d]) => d);
for (const p of posts) if (p.domains.some(d => campaign.includes(d))) p.rules.push('T6 campaign link domain');

const families = {};
for (const p of posts) {
  const f = families[p.fam] ??= { posts: 0, flagged: 0, keys: new Set(), by_rule: {} };
  f.posts++; f.keys.add(p.pk);
  if (p.rules.length) f.flagged++;
  for (const rule of p.rules) f.by_rule[rule] = (f.by_rule[rule] || 0) + 1;
}
for (const f of Object.values(families)) {
  f.keys = f.keys.size;
  f.not_flagged = f.posts - f.flagged;
  f.flagged_pct = +(100 * f.flagged / f.posts).toFixed(1);
}
fs.writeFileSync(D + 'text_flags.jsonl', posts.map(p => JSON.stringify({ eid: p.eid, fam: p.fam, auto: p.rules.length ? 1 : 0, rules: p.rules }) + '\n').join(''));
save('template_rules.json', { campaign_domains: campaign.length, families });
console.log(Object.entries(families).map(([k, f]) => `${k}: ${f.posts} posts, ${f.flagged} flagged (${f.flagged_pct}%)`).join('\n'));
