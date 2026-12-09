// Copied tweets (section 8, table "tab:tweets"): who makes them, what they copy, where the copies are held.
// Exact counts are added when tweets_compact*.csv.gz is present (export-types.sh: every copied tweet the origin relay
// delivered; several parts are read in the order of their names).
import fs from 'node:fs';
import zlib from 'node:zlib';
import readline from 'node:readline';
import { D, csv, sample, save } from './lib.mjs';
import { family, tagOf } from './classify.mjs';

const add = (m, k, v = 1) => m.set(k, (m.get(k) || 0) + v);
const pct = (a, b, d = 2) => +(100 * a / b).toFixed(d);
const at = (sorted, q) => sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))];
const quantiles = (a, qs) => { const s = a.slice().sort((x, y) => x - y); return Object.fromEntries(qs.map(q => ['p' + q * 100, at(s, q)])); };
const ORIGIN = 'testr.nymble.world', SECOND = 'nostr.dler.com';
// The notes of 1 Nov are a stored backlog of June tweets; live copying starts on 2 Nov.
const LIVE = Date.UTC(2026, 10, 2);
const host = new Map(csv('relays.csv').map(r => [+r.id, r.host]));
// X ids are snowflakes: the bits above the lowest 22 are milliseconds since 2010-11-04. List ids below 1e14 predate that format.
const snowflakeMs = id => Number((BigInt(id) >> 22n) + 1288834974657n);
function listEra(id) {
  if (BigInt(id) < 10n ** 14n) return 'before 2016';
  const day = new Date(snowflakeMs(id)).toISOString().slice(0, 10);
  return day == '2025-01-22' || day == '2025-01-23' ? day : day < '2025' ? '2016-2024' : day.slice(0, 4);
}
const SCRIPTS = {
  Japanese: /[぀-ヿ]/g, Korean: /[가-힯]/g, Thai: /[฀-๿]/g, Arabic: /[؀-ۿ]/g,
  Cyrillic: /[Ѐ-ӿ]/g, Devanagari: /[ऀ-ॿ]/g, 'other Indic': /[ঀ-෿]/g, Hebrew: /[֐-׿]/g,
  Greek: /[Ͱ-Ͽ]/g, Chinese: /[一-鿿]/g, Latin: /[A-Za-zÀ-ɏ]/g,
};
// Kana or hangul anywhere decides; otherwise the script with the most letters.
function script(text) {
  const n = Object.entries(SCRIPTS).map(([name, re]) => [name, (text.match(re) || []).length]);
  const best = n[0][1] ? n[0] : n[1][1] ? n[1] : n.slice().sort((a, b) => b[1] - a[1])[0];
  return best[1] ? best[0] : 'no letters';
}
// Any other way a post can carry X content; the first matching route counts.
const X_LINK = /https?:\/\/(?:www\.|mobile\.|m\.)?(?:x|twitter)\.com\/|https?:\/\/(?:www\.)?(?:fxtwitter\.com|vxtwitter\.com|fixupx\.com|fixvx\.com|xcancel\.com|nitter\.[a-z0-9.-]+)\//i;
const X_MEDIA = /https?:\/\/(?:pbs|video|abs)\.twimg\.com\//i;
const X_MIRROR = /^(bird\.makeup|sportsbots\.xyz|twitter\.oksocial\.net|bird\.gmem\.ca|birdsite\.[a-z0-9.-]+|[a-z0-9-]*birdsite[a-z0-9-]*\.[a-z0-9.-]+)$/;
const NITTER = /^(nitter\.[a-z0-9.-]+|[a-z0-9-]+\.nitter\.[a-z0-9.-]+|xcancel\.com|twiiit\.com)$/;
function otherRoute(r) {
  const c = r.content || '', proxy = tagOf(r, 'proxy');
  let h = '';
  try { h = proxy ? new URL(String(proxy[1])).host.toLowerCase() : ''; } catch { }
  if (proxy && /^(www\.|mobile\.)?(x|twitter)\.com$/.test(h)) return 'A other mirror bot (proxy tag points at X)';
  if (proxy && X_MIRROR.test(h)) return 'B Fediverse service that mirrors X accounts';
  if (proxy && NITTER.test(h)) return 'C nitter RSS feed';
  if (tagOf(r, 'tweet_timestamp')) return 'D own-tweet import tool';
  if (X_LINK.test(c)) return proxy ? 'E bridged post linking to X' : r.af < 1000 ? 'F ordinary key linking to X' : 'G bulk key linking to X';
  const tagText = r.tags.filter(t => ['r', 'imeta', 'url'].includes(t[0])).map(t => t.slice(1).join(' ')).join(' ');
  return X_MEDIA.test(c) || X_MEDIA.test(tagText) || /https?:\/\/t\.co\/\w+/i.test(c) || /^RT @\w+:/.test(c) ? 'H X media or t.co link only' : null;
}
const routes = { fresh: new Map(), old: new Map() };
let old = 0, oldTweets = 0;
for (const r of sample(1)) {
  old++;
  if (family(r) == 'Copied tweets') oldTweets++; else if (otherRoute(r)) add(routes.old, otherRoute(r));
}

const c = new Map(), tick = (k, cond) => { if (cond) add(c, k); };
const isTweet = new Map(), keyHandle = new Map(), handleKey = new Map(), otherKeys = new Set(), orders = new Set(), scripts = new Map(), eras = new Map(), lists = new Set();
const views = [], delay = [];
let N = 0, live = 0, conflicts = 0, zeroLikes = 0, zeroRetweets = 0, scoreMaxError = 0, relayCopies = 0;
for (const r of sample()) {
  const tweet = family(r) == 'Copied tweets';
  isTweet.set(r.eid, tweet);
  if (!tweet) { otherKeys.add(r.pk); if (otherRoute(r)) add(routes.fresh, otherRoute(r)); continue; }
  const tag = k => tagOf(r, k)?.[1], text = r.content || '', handle = tag('twitter'), id = tag('tweet_id'), url = tag('url'), list = tag('list');
  N++; relayCopies += r.n;
  for (const k of ['list', 'card_preview', 'imeta', 'thumb', 'e', 'p', 'q']) tick('tag ' + k, tagOf(r, k));
  tick('client=one', tag('client') == 'one'); tick('source=x_scraper', tag('source') == 'x_scraper'); tick('t=twitter', tag('t') == 'twitter');
  tick('consistent', url == `https://x.com/${handle}/status/${id}` && tag('r') == url && Math.floor(snowflakeMs(id) / 1000) == +tag('tweet_created_at'));
  tick('first relay ' + host.get(r.fr), true); tick('on one relay', r.n == 1);
  orders.add([...new Set(r.tags.map(t => t[0]))].join(' '));
  const h = handle.toLowerCase();
  if ((keyHandle.get(r.pk) ?? h) != h || (handleKey.get(h) ?? r.pk) != r.pk) conflicts++;
  keyHandle.set(r.pk, h); handleKey.set(h, r.pk);
  tick('starts with RT @', /^RT @/.test(text)); tick('starts with @mention', /^@\w/.test(text)); tick('empty text', !text.trim());
  tick('photo or video', r.tags.some(t => t[0] == 'imeta' && /pbs\.twimg\.com\/(media|ext_tw_video_thumb|amplify_video_thumb|tweet_video_thumb)|video\.twimg\.com/.test(t.join(' '))));
  tick('text only', !tagOf(r, 'imeta') && !tagOf(r, 'card_preview'));
  add(scripts, script(text.replace(/https?:\/\/\S+/g, ' ')));
  const st = JSON.parse(tag('tweet_stats')), ln = k => Math.log1p(st[k]);
  const score = 5 * ln('views_count') + 1.2 * ln('favorite_count') + 1.6 * ln('retweet_count') + 1.2 * ln('reply_count') + 1.4 * ln('quote_count') + 1.1 * ln('bookmark_count');
  scoreMaxError = Math.max(scoreMaxError, Math.abs(score - +tag('tweet_hero_score')));
  if (list) { lists.add(list); add(eras, listEra(list)); }
  if (r.fs < LIVE) continue;
  live++; views.push(st.views_count); if (!st.favorite_count) zeroLikes++; if (!st.retweet_count) zeroRetweets++;
  if (list) delay.push(r.c - +tag('tweet_created_at'));
}
const share = k => pct(c.get(k) || 0, N);

// Which relays delivered the sampled copies during the scan, and how fast the second relay follows the origin.
const held = new Map(), others = new Set(), otherOn = { [ORIGIN]: new Set(), [SECOND]: new Set() };
for await (const l of readline.createInterface({ input: fs.createReadStream(D + 'sight_core.csv') })) {
  const [eid, relay, dt] = l.split(',').map(Number), h = host.get(relay), tweet = isTweet.get(eid);
  if (tweet === undefined) continue;
  if (!tweet) { others.add(eid); otherOn[h]?.add(eid); continue; }
  const m = held.get(eid) ?? held.set(eid, new Map()).get(eid);
  m.set(h, Math.min(dt, m.get(h) ?? Infinity));
}
const copies = [...held.values()], on = h => copies.filter(m => m.has(h)).length;
const follow = copies.filter(m => m.has(ORIGIN) && m.get(SECOND) >= m.get(ORIGIN)).map(m => m.get(SECOND) - m.get(ORIGIN));
const out = {
  sample: {
    fresh_posts: isTweet.size, copied_tweets: N, share_of_fresh_pct: pct(N, isTweet.size), copied_tweets_among_old_posts: oldTweets, old_posts: old,
    producer: {
      client_one_pct: share('client=one'), source_x_scraper_pct: share('source=x_scraper'), t_twitter_pct: share('t=twitter'), tag_orders: orders.size,
      list_tag_pct: share('tag list'), card_preview_pct: share('tag card_preview'), imeta_pct: share('tag imeta'), thumb_pct: share('tag thumb'),
      url_handle_id_and_time_disagree: N - c.get('consistent'), score_formula_max_error: scoreMaxError,
      first_relay_origin_pct: pct(c.get('first relay ' + ORIGIN), N, 3), first_relay_second_pct: pct(c.get('first relay ' + SECOND) || 0, N, 3),
    },
    keys: {
      keys: keyHandle.size, handles: handleKey.size, key_handle_conflicts: conflicts,
      copy_keys_with_other_posts: [...keyHandle.keys()].filter(k => otherKeys.has(k)).length,
      notes_with_e_p_or_q_tag: ['e', 'p', 'q'].reduce((s, k) => s + (c.get('tag ' + k) || 0), 0),
    },
    tweet_types: {
      starts_with_rt: c.get('starts with RT @') || 0, reply_pct: share('starts with @mention'), empty_text_pct: share('empty text'),
      photo_or_video_pct: share('photo or video'), video_pct: share('tag thumb'), link_card_pct: share('tag card_preview'), text_only_pct: share('text only'),
    },
    scripts_pct: Object.fromEntries([...scripts].sort((a, b) => b[1] - a[1]).slice(0, 9).map(([k, v]) => [k, pct(v, N)])),
    lists: { lists: lists.size, notes_by_list_creation_pct: Object.fromEntries([...eras].sort().map(([k, v]) => [k, pct(v, N)])) },
    live_notes: {
      notes: live, views: quantiles(views, [0.1, 0.5, 0.9, 0.99]), under_10_views_pct: pct(views.filter(v => v < 10).length, live), zero_likes_pct: pct(zeroLikes, live), zero_retweets_pct: pct(zeroRetweets, live),
      list_path_delay_s: quantiles(delay, [0.1, 0.5, 0.9, 0.99]), within_1h_pct: pct(delay.filter(v => v <= 3600).length, delay.length),
    },
    relays: {
      relays_per_copy_mean: +(relayCopies / N).toFixed(3), on_one_relay_pct: share('on one relay'),
      copies_with_deliveries_in_scan: copies.length, on_origin_pct: pct(on(ORIGIN), copies.length), on_second_pct: pct(on(SECOND), copies.length),
      copies_on_a_third_host: copies.filter(m => [...m.keys()].some(h => h != ORIGIN && h != SECOND)).length,
      second_follows_origin_ms: quantiles(follow, [0.5]).p50, within_10s_pct: pct(follow.filter(v => v <= 10000).length, follow.length),
      copies_share_of_origin_deliveries_pct: pct(on(ORIGIN), on(ORIGIN) + otherOn[ORIGIN].size),
      copies_share_of_second_deliveries_pct: pct(on(SECOND), on(SECOND) + otherOn[SECOND].size),
      other_fresh_posts_on_origin_pct: pct(otherOn[ORIGIN].size, others.size), other_fresh_posts_on_second_pct: pct(otherOn[SECOND].size, others.size),
    },
    other_routes_from_x: Object.fromEntries(Object.entries(routes).map(([k, m]) => [k, { ...Object.fromEntries([...m].sort()), all: [...m.values()].reduce((a, b) => a + b, 0) }])),
  },
};

// Exact census. Columns: seen_ms, created_at, first 12 hex of the key, tweet time, handle, list id, tweet id; rows in delivery order.
const dumps = fs.readdirSync(D).filter(f => /^tweets_compact.*\.csv\.gz$/.test(f)).sort();
if (dumps.length) {
  const keys = new Map(), handles = new Set(), perKey = new Uint32Array(4e6), lastDay = new Uint8Array(4e6), perList = new Map(), days = [], lag = new Uint32Array(22e6);
  let notes = 0, first, noList = 0, nLag = 0, d = {};
  for (const dump of dumps) for await (const l of readline.createInterface({ input: fs.createReadStream(D + dump).pipe(zlib.createGunzip()) })) {
    const [seen, created, pk, tweetTime, handle, listCell] = l.split(','), list = listCell.replace(/"/g, ''), date = new Date(+seen).toISOString();
    if (d.day != date.slice(0, 10)) days.push(d = { day: date.slice(0, 10), notes: 0, active_keys: 0, new_keys: 0 });
    let k = keys.get(pk);
    if (k === undefined) { keys.set(pk, k = keys.size); d.new_keys++; }
    if (lastDay[k] != days.length) { lastDay[k] = days.length; d.active_keys++; }
    notes++; first ??= date; d.notes++; perKey[k]++; handles.add(handle.toLowerCase());
    if (!list) noList++; else { add(perList, list); if (+seen >= LIVE) lag[nLag++] = created - tweetTime; }
  }
  const kn = perKey.subarray(0, keys.size).sort(), ln = Uint32Array.from(perList.values()).sort(), lags = lag.subarray(0, nLag).sort();
  const era = {};
  for (const [id, n] of perList) { const e = era[listEra(id)] ??= { lists: 0, notes: 0 }; e.lists++; e.notes += n; }
  const largestMakingHalf = (sorted, total) => { let sum = 0, i = sorted.length; while (sum < total / 2) sum += sorted[--i]; return sorted.length - i; };
  out.census = {
    notes, first_copy: first, key_prefixes: keys.size, handles: handles.size, no_list_notes: noList,
    notes_per_key: {
      mean: +(notes / keys.size).toFixed(2), p50: at(kn, 0.5), p90: at(kn, 0.9), p99: at(kn, 0.99), max: kn.at(-1),
      keys_with_one_note_pct: pct(kn.findLastIndex(v => v == 1) + 1, keys.size), keys_making_half_pct: pct(largestMakingHalf(kn, notes), keys.size),
    },
    lists: {
      lists: perList.size, notes_per_list: { p10: at(ln, 0.1), p50: at(ln, 0.5), p90: at(ln, 0.9), max: ln.at(-1) },
      lists_making_half: largestMakingHalf(ln, notes - noList), by_creation: era,
    },
    list_path_delay_from_2_nov: { notes: nLag, p10_s: at(lags, 0.1), p50_s: at(lags, 0.5), p90_s: at(lags, 0.9), p99_s: at(lags, 0.99), within_1h_pct: pct(lags.findLastIndex(v => v <= 3600) + 1, nLag) },
    daily: days,
  };
}
save('tweets.json', out);
console.log(JSON.stringify({ ...out.sample, census: out.census && { ...out.census, daily: out.census.daily.length + ' days' } }, null, 1));
