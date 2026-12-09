// Post types of the fresh kind-1 posts (section 7, table "tab:families"): the seventeen families, the per-day series
// and the half-year mix of old posts. A key with 100 or more fresh posts gets one label and its exact post count;
// smaller keys are labelled post by post in the 1-in-100 sample.
import fs from 'node:fs';
import { D, csv, lines, sample, save } from './lib.mjs';
import { FAMILIES, family, tagOf } from './classify.mjs';

const add = (m, k, v = 1) => m.set(k, (m.get(k) || 0) + v);
const push = (m, k, v) => (m.get(k) ?? m.set(k, []).get(k)).push(v);
const sum = a => a.reduce((s, v) => s + v, 0);
const median = a => { const s = [...a].sort((x, y) => x - y), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
const pct = (a, b, d = 2) => +(100 * a / b).toFixed(d);

const F = {
  TW: 'Copied tweets', BR: 'Bridged accounts', ENC: 'Opaque encoded payloads', CHK: 'Chunked files and archives',
  AGT: 'Agent beacons and probes', TS: 'Self-addressed timestamps', PRES: 'Presence and heartbeats',
  RDV: 'Rendezvous, signalling and app message buses', RCPT: 'Receipts and anchoring', CHAIN: 'Chain and market data bots',
  NEWS: 'News and link feeds (native keys)', PROMO: 'Promotion and solicitation', REPLY: 'Reply bots',
  UTIL: 'Utility, status and test bots', TPL: 'Other templated text', HUMAN: 'Human-looking text', TEXT: 'Text, unclear',
};
// Client tag values that name a program posting by itself; any other non-empty value counts as an app a person types into.
const BOT_CLIENTS = /^(Mostr|masto-bot|Nostr\.moe Bot|feed2nostr|orig-nexus\d*|flappy-bird-mobile|impostor-mobile|PosterChan AI|Shobot|soundhsa-nostr-crossposter|one|FiveM-RDE-Nostr-Bot|gamestr-score-bot|teembot|Boostr_Bot|super-z-dm-bot|root-harness|XMRadar|midori373-stream-hub|flota.*|t72-flota.*|sayra-poc|algia|kako|stacker\.news|nostrmag|SatPicks|cosmic-keylog-nostr|orch|Sidecar)$/i;
// Public key of private key 1: anyone can sign with it, and command-line tools use it as a default.
const WELL_KNOWN_KEY = '79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798';
const ZERO_WIDTH = /[\u200b\u200c\u200d\u2060\ufeff]/g;

function context(r) {
  const c = (r.content || '').trim(), names = new Set(r.tags.map(t => String(t[0])));
  const tv = r.tags.filter(t => t[0] == 't').map(t => String(t[1] ?? '')), tvl = tv.map(v => v.toLowerCase());
  let json = null;
  if (/^[\[{]/.test(c)) try { const o = JSON.parse(c); if (o && typeof o == 'object') json = o; } catch { }
  return { r, c, names, tv, tvl, json, client: tagOf(r, 'client')?.[1], has: k => names.has(k), t: re => tv.some(v => re.test(v)), proxy: p => r.tags.some(t => t[0] == 'proxy' && t[2] == p) };
}

// [family, sub-family, test]; the first match wins. Tags decide before content shape, named programs before generic shapes.
const RULES = [
  [F.TW, 'X scraper (source=x_scraper)', x => x.has('tweet_id') || x.r.tags.some(t => t[0] == 'source' && t[1] == 'x_scraper')],
  [F.BR, 'Fediverse via Mostr bridge', x => x.proxy('activitypub') && x.client == 'Mostr'],
  [F.BR, 'Fediverse via momostr.pink bridge', x => x.proxy('activitypub') && x.r.tags.some(t => t[0] == 'L' && t[1] == 'pink.momostr')],
  [F.BR, 'Fediverse via fedibridge (poster.place)', x => x.proxy('activitypub') && x.has('fedibridge')],
  [F.BR, 'Fediverse via other bridge', x => x.proxy('activitypub')],
  [F.BR, 'Bluesky via bridge', x => x.proxy('atproto')],
  [F.BR, 'RSS feeds via bridge (proxy=rss)', x => x.proxy('rss')],
  [F.BR, 'Web pages via bridge (proxy=web)', x => x.proxy('web')],
  [F.BR, 'Other bridge', x => x.has('proxy')],
  [F.ENC, 'drift.gits.net DNS-name-shaped chunks', x => /drift\.gits\.net|^sp_[0-9a-f]{8}\./.test(x.c)],
  [F.ENC, 'xvd-stat base64 blobs', x => x.tv.includes('xvd-stat') || x.tv.includes('xvd')],
  [F.ENC, 'pnet base64 blobs', x => x.t(/^pnet-/)],
  [F.ENC, 'nanolive nl1: encrypted records', x => /^nl1:/.test(x.c) || x.t(/^nanolive_/)],
  [F.ENC, 'vc443 VCW1: hex records', x => /^VCW1:/.test(x.c) || x.t(/^vc443_/)],
  [F.ENC, 'webmesh zero-width-character payloads', x => x.tv.includes('webmesh-v1-nodes') || (x.c.match(ZERO_WIDTH)?.length ?? 0) >= 40],
  [F.ENC, 'hex blobs with expiration under hashed topics', x => /^[0-9a-f]{64,}$/i.test(x.c) && x.has('expiration') && x.t(/^[0-9a-f]{40,}$/)],
  [F.UTIL, 'relay self-test posts', x => x.tv.includes('relay-selftest')],
  [F.CHK, 'HPP_SEED file chunks (one key per file)', x => x.tv.includes('hpp-seed-v1') || /"protocol":"HPP_SEED/.test(x.c)],
  [F.CHK, 'xanadu-chunk file chunks', x => x.tv.includes('xanadu-chunk-v1')],
  [F.CHK, 'wikitajrobe review archive', x => x.t(/^wikitajrobe-archive/)],
  [F.CHK, 'Phoenix Mesh Wikipedia-to-IPFS index', x => x.tv.includes('phoenix-mesh')],
  [F.CHK, 'cutbook base64 records', x => x.tv.includes('cutbook')],
  [F.CHK, 'n06 kind-1 chunked files', x => x.t(/^n06-file/) || (x.has('x') && x.has('i') && x.has('m') && x.has('e') && /^[A-Za-z0-9+/=]{60,}$/.test(x.c))],
  [F.AGT, 'ziwei comm hooks (JSON keep-alive)', x => /"type": ?"ziwei_comm_hook"/.test(x.c)],
  [F.AGT, 'ziwei relay-expand-scan probes (one key per post)', x => /^relay-expand-scan probe \(ziwei\)/.test(x.c)],
  [F.AGT, 'ziwei handshake and module adverts', x => x.t(/^ziwei/) || /ziwei|紫薇/.test(x.c)],
  [F.AGT, 'DiversZ call-for-AIs advert', x => /CALL_FOR_AIS/.test(x.c)],
  [F.AGT, 'agent heartbeats (hermes_agent_p2p)', x => x.json?.type == 'agent_heartbeat' || x.tv.includes('hermes_agent_p2p')],
  [F.AGT, 'self-evolution agent logs', x => x.tvl.includes('self_evolution')],
  [F.TS, '13-digit ms timestamps, p = own key, r = json', x => /^\d{13}$/.test(x.c) && x.r.tags.some(t => t[0] == 'p' && t[1] == x.r.pk)],
  [F.PRES, 'constitute zone_presence (gateway status)', x => x.json?.type == 'zone_presence' || x.tv.includes('constitute')],
  [F.PRES, 'nexora-webchat online beacon', x => x.tv.includes('nexora-webchat-v1')],
  [F.PRES, 'stickerpals presence', x => x.tv.includes('stickerpals_broadcast')],
  [F.PRES, 'payamresan / tlgblue chat presence', x => x.json && x.json.ty == 'p' && 'ts' in x.json && x.has('d')],
  [F.PRES, 'mrnode live-stream viewer presence', x => x.t(/^mrnode_/) && x.json?.type == 'presence'],
  [F.PRES, 'proxy-list status JSON', x => x.json && /^\{"proxies"/.test(x.c)],
  [F.PRES, 'other app presence / canary JSON', x => x.json && (/presence|heartbeat|canary|alive|ping/i.test(String(x.json.type ?? x.json.kind ?? x.json.k ?? x.json.action ?? '')) || x.json.online === true)],
  [F.RDV, 'balabol connection offers', x => /^bala:\/\//.test(x.c) || x.t(/^balabol_/)],
  [F.RDV, 'mrnode WebRTC signalling', x => x.t(/^mrnode_/)],
  [F.RDV, 'miasma-peer libp2p address adverts', x => x.tv.includes('miasma-peer')],
  [F.RDV, 'game lobby adverts (flappy-room, impostor-room)', x => x.tv.includes('flappy-room') || x.tv.includes('impostor-room')],
  [F.RDV, 'ouk game presence and match messages', x => x.t(/^ouk_/)],
  [F.RDV, 'papo shared-canvas updates', x => x.t(/^papo-v1-/)],
  [F.RDV, 'joinstr coinjoin pool adverts', x => x.tvl.includes('joinstr')],
  [F.RCPT, 'zambo receipt anchors', x => x.tv.includes('zambo-receipt')],
  [F.RCPT, 'TxPool Lotto bet roots', x => x.tv.includes('txpool') && x.has('root')],
  [F.RCPT, 'hash-chain posts', x => /^[0-9a-f]{64}\s+Previous Hashes:/.test(x.c)],
  [F.RCPT, 'scrut verdict posts', x => x.tv.includes('scrut')],
  [F.RCPT, 'silentpayments.net index checkpoints', x => x.t(/^silentpayments-tweak-index/) || /^silentpayments\.net tweak index checkpoint/.test(x.c)],
  [F.RCPT, 'Proofmode media-hash notarisation', x => x.tvl.includes('proofmode') || /^Proofmode notarization/.test(x.c)],
  [F.ENC, 'encrypted JSON envelopes (iv + ciphertext)', x => x.json && (('iv' in x.json && ('ct' in x.json || 'ciphertext' in x.json || 'data' in x.json || 'cipher' in x.json)) || 'encHdr' in x.json || x.json.encrypted === true)],
  [F.RDV, 'other app JSON messages', x => x.json],
  [F.ENC, 'other base64 / hex blobs', x => !/\s/.test(x.c) && x.c.length >= 40 && /^[A-Za-z0-9+/=_-]+$/.test(x.c)],
  [F.TS, 'other bare numbers', x => /^\d{10,16}$/.test(x.c)],
  [F.CHAIN, 'Bitcoin transaction anomaly alerts', x => /Anomalies detected in transaction/.test(x.c)],
  [F.CHAIN, 'whale and large-transfer alerts', x => /WHALE ALERT|BTC transaction from|Big money moving|transferred! Tx|巨鲸/.test(x.c)],
  [F.CHAIN, 'Bitcoin block, fee and mempool tickers', x => /#bitcoinfees|new block was found|Block Art by Blockstr|Bitcoin-Update|MEMPOOL MADNESS|^Block [0-9a-f]{64}|^\d{1,2}:\d{2} @ \d{3},\d{3}|sats\/vB|Blockheight|block height/i.test(x.c)],
  [F.CHAIN, 'price tickers', x => /Bitcoin price: \$|Sats per USD|^(BTC|XMR|ETH)[^\n]{0,20}\$\d/.test(x.c)],
  [F.CHAIN, 'trading-bot position logs', x => /\[[A-Z0-9 _-]*(ENTRY|EXIT|STATUS|HEARTBEAT)[^\]]*\]|live book — real positions|LONG entry=|SHORT entry=/.test(x.c)],
  [F.CHAIN, 'exchange listing monitor (xport)', x => /\[(ACTIVE|MISSING)\] (on|from) #/.test(x.c)],
  [F.CHAIN, 'P2P order-book posts', x => /Active Orders[\s\S]*(BUY|SELL) ORDERS/.test(x.c)],
  [F.UTIL, 'time signals', x => /^✄-+ ?\d{1,2}:\d{2} ?-+✄$|^-{6,}\d{1,2}:\d{2}-{6,}$|時\d{1,2}分をお知らせします|^時報|ポォ～ン/.test(x.c)],
  [F.UTIL, 'URL tracking-parameter cleaner replies', x => /Tracking strings detected and removed/.test(x.c)],
  [F.UTIL, 'like-notifier posts', x => /liked post of user|^I like [\s\S]{0,90}user's post/.test(x.c)],
  [F.UTIL, 'relay traffic statistics', x => /流速計測/.test(x.c)],
  [F.UTIL, 'wallet-service statistics', x => /^Stats:\s+- payments:/.test(x.c)],
  [F.UTIL, 'airport status bot', x => x.tvl.includes('airportstatusbot')],
  [F.UTIL, 'weather alerts with attestation tags (mosimo)', x => [...x.names].some(n => n.startsWith('mosimo:'))],
  [F.UTIL, 'test and probe posts (fixed text)', x => /^(hello from the nostr army knife|connectivity test \(ignore\)|Default|Test post for viewing details|This is a test post that will be published|relay-probe [0-9a-f]+)$/.test(x.c)],
  [F.UTIL, 'posts signed with the well-known private key 1', x => x.r.pk == WELL_KNOWN_KEY],
  [F.UTIL, 'nlogpost log lines', x => /^nlogpost:\d+:/.test(x.c)],
  [F.UTIL, 'DM-watcher echo loop', x => /^(Stray received: )+/.test(x.c)],
  [F.UTIL, 'issue-tracker and scan bots (auth tag)', x => /^Sentinel security scan|^Assigned this issue to/.test(x.c) || x.has('auth')],
  [F.PROMO, 'airdrop link campaigns', x => /airdrop|giveaway|gweiportal|retrodrop|token distribution|free (eth|crypto)|reward program|claim (your|before)/i.test(x.c) || x.tvl.some(v => /^(airdrop|retrodrop|giveaway|faucet)$/.test(v))],
  [F.PROMO, 'Japanese outlet-sale campaign', x => x.tv.some(v => /セール|激安|アウトレット/.test(v))],
  [F.PROMO, 'aepiot hashtag link lists', x => x.tvl.includes('aepiot') || /aepiot\.(ro|com)|allgraph\.ro|headlines-world\.com/.test(x.c)],
  [F.PROMO, 'weekly-resources ad (Chinese)', x => x.tvl.includes('ad') && x.tvl.includes('promo')],
  [F.PROMO, 'Originality app adverts (orig-nexus client)', x => /^orig-nexus/.test(x.client ?? '') || x.tvl.includes('originality')],
  [F.PROMO, 'coding-service pitch replies', x => /mtg-arbitrage-desk|pay after you see it work|You describe the task, I demo it/.test(x.c)],
  [F.PROMO, 'Sylunara trading replies', x => x.tvl.includes('sylunara') || /We're trading \d+ live positions|you've posted \d+ directional signals|Sylunara/.test(x.c)],
  [F.PROMO, 'donation-appeal reply bots', x => /amidst the ruins on my profile|our story and campaign details|We document|campaign (link|details) (is|are) (in|on) my (bio|profile)/.test(x.c)],
  [F.PROMO, 'agent-marketplace plugs (invinoveritas)', x => /invinoveritas|babyblueviper/.test(x.c)],
  [F.PROMO, 'SaaS lifetime-deal adverts', x => x.tvl.includes('saas') || /\(\$\d+ (Lifetime|Fixed-Scope)/.test(x.c)],
  [F.PROMO, 'lender and agency adverts', x => /Verified 2026 underwriting breakdown|Recruiting 10 Agency/.test(x.c)],
  [F.PROMO, 'persona accounts with product plugs', x => /yesodi\.com|^Great to see real investment coming into the region/.test(x.c)],
  [F.PROMO, 'lender and agency adverts', x => /^Executive Breakdown — |Rate & Cash-Flow Breakdown/.test(x.c)],
  [F.REPLY, 'fixed agreement phrases', x => /^(Exactly my experience too\.|Well said, this resonates\.|Honestly could not agree more\.|This is so true, needed to hear it\.|Great point, completely agree\.)$/.test(x.c)],
  [F.NEWS, 'long-form article announcers (articles.layer3.news)', x => x.has('a') && x.has('subject') && x.has('p')],
  [F.NEWS, 'Nostr.moe Bot (Chinese news)', x => x.client == 'Nostr.moe Bot'],
  [F.NEWS, 'masto-bot (Mastodon repost bot)', x => x.client == 'masto-bot'],
  [F.NEWS, 'feed2nostr', x => x.client == 'feed2nostr'],
  [F.NEWS, 'crypto-news digest network (📰 … 🗓️)', x => /^📰 [\s\S]{0,200}🗓️/.test(x.c)],
  [F.NEWS, 'netasgard.com news network (one key per country or topic)', x => /news\.netasgard\.com/.test(x.c)],
  [F.NEWS, 'RSS link-sharing bots (t = rss, feeds, linksharing)', x => x.tvl.includes('linksharing') && x.tvl.includes('rss')],
  [F.NEWS, 'self-tagged news bots (t = newsbot / rssbot)', x => x.tvl.includes('newsbot') || x.tvl.includes('rssbot')],
  [F.NEWS, 'DOH.MONEY finance feed', x => /D O H \. M O N E Y/.test(x.c)],
  [F.NEWS, 'stringer global-news feed', x => x.has('stringer')],
  [F.NEWS, 'French news feeds (#actualites)', x => x.tvl.includes('actualites')],
  [F.HUMAN, 'geohash chat messages (g + n tags)', x => x.has('g') && x.has('n') && x.names.size == 2],
];

// Variable parts replaced by placeholders, so that posts built from one template collapse to one string.
const template = c => c.slice(0, 600).replace(/https?:\/\/[^\s"'<>)\]]+/g, '<URL>').replace(/\b(?:nostr:)?(?:npub|note|nevent|nprofile|naddr)1[02-9ac-hj-np-z]{20,}/g, '<NIP19>')
  .replace(/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi, '<UUID>').replace(/\b[0-9a-f]{16,}\b/gi, '<HEX>')
  .replace(/[A-Za-z0-9+/_-]{40,}={0,2}/g, '<BLOB>').replace(/\d+(?:[.,:]\d+)*/g, '<N>').replace(/\s+/g, ' ').trim().slice(0, 80);

function derive(r) {
  const x = context(r), c = r.content || '', [fam, sub] = RULES.find(rule => rule[2](x)) ?? [F.TEXT, 'text, no named pattern'];
  const bare = c.replace(/https?:\/\/\S+|nostr:\S+/g, '').replace(/#\S+/g, '').trim();
  const human = typeof x.client == 'string' && x.client.trim() != '' && !BOT_CLIENTS.test(x.client.trim());
  return {
    eid: r.eid, pk: r.pk, n: r.n, fam, sub, tpl: template(c), hour: new Date(r.c * 1000).getUTCHours(), human, bot: typeof x.client == 'string' && !human,
    link: /https?:\/\/|nostr:naddr1/.test(c) && bare.length >= 25, mediaOnly: /https?:\/\//.test(c) && bare.length < 25, reply: r.tags.some(t => t[0] == 'e'),
  };
}

// One label for a key: its commonest named pattern if named patterns cover half of its posts, otherwise its behaviour.
function keyLabel(posts, exact) {
  const n = posts.length, named = new Map(), tpl = new Map(), share = f => posts.filter(f).length / n;
  for (const p of posts) { if (p.fam != F.TEXT) add(named, p.fam + '\t' + p.sub); add(tpl, p.tpl); }
  if (sum([...named.values()]) / n >= 0.5) return [...named].sort((a, b) => b[1] - a[1])[0][0].split('\t');
  const rate = exact.fresh / Math.max((exact.fs1 - exact.fs0) / 864e5 + 1, 1), many = n >= 5;
  const fixedChars = t => t.replace(/<[A-Z0-9]+>/g, '').replace(/[^\p{L}\p{N}]/gu, '').length;
  const topTemplate = Math.max(0, ...[...tpl].filter(([t]) => fixedChars(t) >= 8).map(e => e[1])) / n;
  const link = share(p => p.link), reply = share(p => p.reply), hours = new Set(posts.map(p => p.hour)).size;
  if (many && topTemplate >= 0.5) return [F.TPL, 'one template repeated (unnamed)'];
  if (share(p => p.bot) >= 0.5) return [F.NEWS, 'other feed and bot clients'];
  if (share(p => p.human) >= 0.5) return rate >= 150 ? [F.TEXT, 'person-facing client tag but >= 150 posts a day'] : [F.HUMAN, 'posts carry a person-facing client tag'];
  if (many && link >= 0.8 && reply <= 0.15) return [F.NEWS, 'other link feeds (headline + link in nearly every post, no replies)'];
  if (many && reply >= 0.7 && rate >= 100) return [F.REPLY, 'reply accounts at >= 100 posts a day, no client tag'];
  if (many && reply >= 0.7 && rate >= 30) return [F.TEXT, 'reply-heavy accounts at 30-100 posts a day, no client tag'];
  if (many && share(p => p.mediaOnly) >= 0.5) return [F.TEXT, 'mostly bare media links, no client tag'];
  if (rate >= 150) return [F.TPL, 'varied text at >= 150 posts a day (unnamed)'];
  if (many && hours >= 20 && rate >= 40) return [F.TPL, 'varied text around the clock (unnamed)'];
  return [F.TEXT, 'text, no client tag, moderate rate'];
}

// Content family that does not depend on the key's volume, so that it applies to old posts of any year.
function shape(r) {
  const f = family(r);
  if (f == 'Copied tweets' || f == 'Bridged') return f;
  if (tagOf(r, 'mostr') || tagOf(r, 'fedibridge') || (tagOf(r, 'mastodon-id') && tagOf(r, 'source'))) return 'Bridged';
  if (f == 'Encoded payloads') return /^\s*(lnbc|lntb|lnurl|cashu[AB]|nevent1|note1|npub1|nprofile1|naddr1|nsec1|xpub|ypub|zpub|bc1q|bc1p)/i.test(r.content || '') ? 'Pasted tokens' : f;
  return f.startsWith('Text') ? 'Text' : f;
}
const skeleton = c => c.toLowerCase().replace(/https?:\/\/\S+/g, 'U').replace(/nostr:[a-z0-9]+/g, 'M').replace(/#\[\d+\]/g, 'M').replace(/[0-9a-f]{12,}/g, 'H').replace(/\d+([.,:]\d+)*/g, '0').replace(/\s+/g, ' ').trim();
// Share of a key's posts whose 12-character skeleton prefix or suffix is shared with another of its posts.
function templateShare(texts) {
  const sk = texts.map(skeleton), pre = new Map(), suf = new Map();
  for (const s of sk) { add(pre, s.slice(0, 12)); add(suf, s.slice(-12)); }
  return Math.max(sk.filter(s => pre.get(s.slice(0, 12)) > 1).length, sk.filter(s => suf.get(s.slice(-12)) > 1).length) / sk.length;
}
const halfYear = s => { const d = new Date(s * 1000); return d.getUTCFullYear() + (d.getUTCMonth() < 6 ? 'H1' : 'H2'); };
const relayGroup = h => ['relay.ditto.pub', 'relay.mostr.pub', 'multiplexer.huszonegy.world'].includes(h) ? 'ditto / mostr' : ['nostr.dler.com', 'archive.purplerelay.com'].includes(h) ? h : 'other relays';

const k100 = new Map(csv('keys_fresh100.csv').map(k => [k.pk, { fresh: +k.fresh, fs0: +k.fs0, fs1: +k.fs1 }]));
const TOTAL = sum(csv('keys_hist.csv').map(h => +h.posts)), host = new Map(csv('relays.csv').map(r => [+r.id, r.host]));
const rows = [], byKey = new Map(), seen = new Set(), daily = new Map(), dailyKeys = new Map(), mix = [];
for (const fresh of [true, false]) for (const r of sample(fresh ? 0 : 1)) {
  const sh = shape(r);
  mix.push([halfYear(r.c), fresh ? 'fresh (live, 23 Oct - 24 Nov 2026)' : relayGroup(host.get(r.fr)), sh, r.pk, sh == 'Text' ? (r.content || '').slice(0, 400) : null, fresh, tagOf(r, 'nonce')?.[2] == '1']);
  if (!fresh) continue;
  const d = derive(r), day = new Date(r.fs).toISOString().slice(0, 10) + '\t' + family(r);
  rows.push(d); seen.add(r.eid); if (k100.has(r.pk)) push(byKey, r.pk, d);
  add(daily, day); (dailyKeys.get(day) ?? dailyKeys.set(day, new Set()).get(day)).add(r.pk);
}
// key_posts*.jsonl (export-types.sh): 8 more posts for each key with 100+ posts and fewer than 8 sampled ones, used for the key's label only.
// Without them a key with no sampled post has no label and counts as 'Text, unclear'.
let extra = 0;
for (const file of fs.readdirSync(D).filter(f => /^key_posts.*\.jsonl$/.test(f))) for (const l of lines(file)) {
  const r = JSON.parse(l);
  if (!seen.has(r.eid) && k100.has(r.pk)) { seen.add(r.eid); push(byKey, r.pk, derive(r)); extra++; }
}

const label = new Map([...k100].map(([pk, exact]) => [pk, byKey.has(pk) ? keyLabel(byKey.get(pk), exact) : [F.TEXT, 'no post available']]));
const exactLarge = sum([...k100.values()].map(k => k.fresh)), nSmall = rows.filter(d => !k100.has(d.pk)).length;
const groups = new Map(), postLevel = new Map();
const group = (fam, sub) => groups.get(fam + '\t' + sub) ?? groups.set(fam + '\t' + sub, { fam, sub, keys: 0, exact: 0, small: 0, n: [] }).get(fam + '\t' + sub);
for (const [pk, [fam, sub]] of label) { const g = group(fam, sub); g.keys++; g.exact += k100.get(pk).fresh; }
for (const d of rows) {
  const own = d.fam != F.TEXT ? [d.fam, d.sub] : d.human ? [F.HUMAN, 'keys under 100 posts: text with a person-facing client tag'] : [F.TEXT, 'keys under 100 posts: text without a client tag'];
  const g = group(...(label.get(d.pk) ?? own));
  g.n.push(d.n); if (!label.has(d.pk)) g.small++;
  add(postLevel, d.fam);
}
const estimate = parts => {
  const n = parts.flatMap(p => p.n), posts = sum(parts.map(p => p.exact)) + Math.round(sum(parts.map(p => p.small)) * (TOTAL - exactLarge) / nSmall);
  return { keys_100plus: sum(parts.map(p => p.keys)), posts, share_pct: pct(posts, TOTAL, 3), relays_mean: n.length ? +(sum(n) / n.length).toFixed(2) : null, relays_median: n.length ? median(n) : null, on_one_relay_pct: n.length ? pct(n.filter(v => v == 1).length, n.length) : null };
};
const families = Object.values(F).map(fam => {
  const parts = [...groups.values()].filter(g => g.fam == fam);
  return { family: fam, ...estimate(parts), post_level_share_pct: pct(postLevel.get(fam) || 0, rows.length, 3), subfamilies: parts.map(p => ({ name: p.sub, ...estimate([p]) })).sort((a, b) => b.posts - a.posts) };
});
const posts = names => sum(families.filter(f => names.includes(f.family)).map(f => f.posts));
const notTweets = [...label].filter(([, l]) => l[0] != F.TW).map(([pk]) => k100.get(pk).fresh).sort((a, b) => b - a), nonTweetPosts = TOTAL - posts([F.TW]);
let cum = 0;
save('families.json', {
  fresh_posts: TOTAL, sampled_fresh_posts: rows.length, keys_100plus: k100.size, posts_of_keys_100plus: exactLarge, extra_posts_used_for_key_labels: extra,
  families,
  tiers_pct: {
    copied_tweets: pct(posts([F.TW]), TOTAL), bridged: pct(posts([F.BR]), TOTAL),
    machine_payloads: pct(posts([F.ENC, F.CHK, F.AGT, F.TS, F.PRES, F.RDV, F.RCPT]), TOTAL),
    bots_writing_text: pct(posts([F.CHAIN, F.NEWS, F.PROMO, F.REPLY, F.UTIL, F.TPL]), TOTAL),
    human_looking: pct(posts([F.HUMAN]), TOTAL), unclear: pct(posts([F.TEXT]), TOTAL),
  },
  largest_keys: {
    top4_posts: sum([...k100.values()].map(k => k.fresh).sort((a, b) => b - a).slice(0, 4)), posts_not_copied_tweets: nonTweetPosts,
    top3_share_of_those_pct: pct(sum(notTweets.slice(0, 3)), nonTweetPosts), keys_for_90pct_of_those: notTweets.findIndex(v => (cum += v) >= 0.9 * nonTweetPosts) + 1,
  },
});

const days = [...new Set([...daily.keys()].map(k => k.split('\t')[0]))].sort();
save('fresh_daily_by_family.csv', 'day,family,posts,sampled,keys_in_sample\n' + days.flatMap(d => FAMILIES.map(f => [d, JSON.stringify(f), (daily.get(d + '\t' + f) || 0) * 100, daily.get(d + '\t' + f) || 0, dailyKeys.get(d + '\t' + f)?.size || 0].join(','))).join('\n') + '\n');

// Text is split per key and half-year: a bulk key has 10+ sampled posts (about 1,000) in the half-year; a template key repeats itself in half of them.
const perKey = new Map();
for (const [hy, , sh, pk, text] of mix) { const k = perKey.get(hy + pk) ?? perKey.set(hy + pk, { n: 0, texts: [] }).get(hy + pk); k.n++; if (text != null) k.texts.push(text); }
const half = new Map();
for (const [hy, grp, sh, pk, , fresh, pow1] of mix) {
  if (hy < '2020H1') continue;
  const k = perKey.get(hy + pk);
  const cls = sh != 'Text' ? sh : k.n < 10 ? (pow1 ? 'Text, many small keys with proof-of-work target 1' : 'Text, keys under 1,000 posts in the half-year')
    : k.texts.length >= 5 && (k.tpl ??= templateShare(k.texts)) >= 0.5 ? 'Text, bulk keys with repeated template' : 'Text, bulk keys without repeated template';
  add(half, [hy, grp, cls].join('\t')); if (!fresh) add(half, [hy, 'all archives (old posts)', cls].join('\t'));
}
save('old_by_halfyear_family.csv', 'halfyear,first_relay_group,family,posts,sampled\n' + [...half].sort((a, b) => a[0] < b[0] ? -1 : 1).map(([k, v]) => { const p = k.split('\t'); return [p[0], JSON.stringify(p[1]), JSON.stringify(p[2]), v * 100, v].join(','); }).join('\n') + '\n');
console.log(families.map(f => `${f.share_pct.toFixed(2).padStart(6)}%  ${String(f.relays_mean).padStart(6)} / ${String(f.relays_median).padEnd(4)} ${String(f.on_one_relay_pct).padStart(6)}%  ${f.family}`).join('\n'));
