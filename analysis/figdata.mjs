// Writes the CSV files that the report's figures read (pgfplots) into results/fig/, from the results of the other scripts.
import fs from 'node:fs';
import { R, csv, json } from './lib.mjs';

fs.mkdirSync(R + 'fig', { recursive: true });
const write = (file, head, rows) => fs.writeFileSync(R + 'fig/' + file, [head, ...rows.map(r => r.join(','))].join('\n') + '\n');
const census = json('strata_curves.json', R), POPULATIONS = ['all', 'ordinary', 'unflagged'];
const curves = name => census.all[name].map(([x], i) => [x, ...POPULATIONS.map(k => census[k][name][i][1])]);
const sumInto = (map, key, columns, column, value) => {
  const row = map.get(key) ?? map.set(key, Object.fromEntries(columns.map(c => [c, 0]))).get(key);
  row[column] += value;
};

// fig:copies: share of posts that at most n relays delivered
write('copies_cdf.csv', 'n,' + POPULATIONS, curves('cdf'));
// fig:removal: posts still delivered by some relay without the x relays that delivered the most
write('removal_relays.csv', 'x,' + POPULATIONS, curves('relays'));
write('removal_networks.csv', 'x,' + POPULATIONS, curves('networks'));
// fig:uptime: relays with at least seven days of probes
write('uptime_cdf.csv', 'uptime,cdf', json('uptime.json', R).relays.uptime_cdf.map(([u, share]) => [u, share.toFixed(2)]));

// fig:timeline: posts per day (fresh in millions), and each event as bars: its row, first day (days after the first day of the scan) and number of days
const timeline = json('timeline.json', R), postsDaily = csv('posts_daily.csv', R), EVENT_ROW = { archive_replay: 3, tweet_copier: 2, backfill: 1 };
const dayOf = day => Math.round((Date.parse(day) - Date.parse(postsDaily[0].day)) / 864e5);
write('posts_daily.csv', 'd,date,fresh_m,old', postsDaily.map(r => [dayOf(r.day), r.day, (r.fresh / 1e6).toFixed(3), r.old]));
write('timeline_spans.csv', 'row,start,days', Object.entries(EVENT_ROW).flatMap(([event, row]) => {
  const spans = [];
  for (const d of timeline[event].days.map(dayOf)) {
    const last = spans.at(-1);
    if (last && last[1] + last[2] == d) last[2]++; else spans.push([row, d, 1]);
  }
  return spans;
}));

// fig:daily: fresh posts per day by family, in thousands
const DAILY = {
  'Copied tweets': 'tweets', 'Encoded payloads': 'encoded', 'JSON messages': 'json', 'Counters and timestamps': 'counters',
  'Bridged': 'bridged', 'Text, very high-volume keys': 'bulk', 'Text, bulk keys': 'bulk', 'Text, ordinary keys': 'ordinary',
};
const dailyColumns = [...new Set(Object.values(DAILY))], days = new Map();
for (const r of csv('fresh_daily_by_family.csv', R)) sumInto(days, r.day, dailyColumns, DAILY[r.family], r.posts / 1000);
write('daily_family.csv', 'd,date,' + dailyColumns, [...days.keys()].sort().map((day, i) => [i, day, ...dailyColumns.map(c => Math.round(days.get(day)[c]))]));

// fig:mix: all posts by age in millions (fresh: the exact count), then the fresh posts by family in percent, one row per bar
const million = v => (v / 1e6).toFixed(1), byType = json('relays.json', R).by_type;
write('posts_age.csv', 'fresh,backfill,other_old', [[million(json('strata.json', R)['all fresh posts'].exact.posts),
  million(timeline.backfill.posts), million(timeline.old_posts - timeline.backfill.posts)]]);
const MIX_ROW = { tweets: 5, encoded: 4, json: 4, counters: 4, bridged: 3, bulk: 2, ordinary: 1 }, mix = new Map();
for (const [family, column] of Object.entries(DAILY)) sumInto(mix, MIX_ROW[column], dailyColumns, column, 100 * byType[family].posts / byType['All fresh posts'].posts);
write('fresh_mix.csv', 'row,' + dailyColumns, [...mix].map(([row, shares]) => [row, ...dailyColumns.map(c => shares[c].toFixed(1))]));

// fig:halfyear: mix of post types per half-year of creation (old posts replayed by archives), and in the live stream
const HALFYEAR = {
  'Copied tweets': 'tweets', 'Encoded payloads': 'machine', 'JSON messages': 'machine', 'Counters and timestamps': 'machine',
  'Bridged': 'bridged', 'Pasted tokens': 'template', 'Text, bulk keys with repeated template': 'template',
  'Text, many small keys with proof-of-work target 1': 'template', 'Text, bulk keys without repeated template': 'bulk',
  'Text, keys under 1,000 posts in the half-year': 'small',
};
const halfColumns = ['tweets', 'machine', 'bridged', 'template', 'bulk', 'small'], halves = new Map();
for (const r of csv('old_by_halfyear_family.csv', R)) {
  const live = r.first_relay_group.startsWith('fresh');
  if (live || r.first_relay_group == 'all archives (old posts)' && /^202[3-6]H/.test(r.halfyear)) sumInto(halves, live ? 'live' : r.halfyear.slice(2), halfColumns, HALFYEAR[r.family], +r.sampled);
}
write('halfyear_mix.csv', 'i,half,sampled,' + halfColumns, ['23H1', '23H2', '24H1', '24H2', '25H1', '25H2', '26H1', '26H2', 'live'].map((half, i) => {
  const row = halves.get(half), total = halfColumns.reduce((a, c) => a + row[c], 0);
  return [i, half, total, ...halfColumns.map(c => (100 * row[c] / total).toFixed(1))];
}));

// fig:relaymix: the sixteen relays of the figure from top to bottom; posts in thousands (the sample is 1 in 100)
const FIGURE_RELAYS = [
  'nostr.dler.com', 'testr.nymble.world', 'multiplexer.huszonegy.world', 'relay.ditto.pub', 'relay.dreamith.to', 'relay.primal.net',
  'espelho.girino.org', 'relay.ohstr.com', 'relay.snort.social', 'nr.yay.so', 'chat-relay.zap-work.com', 'relay.damus.io',
  'relay01.lnfi.network', 'nos.lol', 'relay.momostr.pink', 'nostr.data.haus',
];
const MIX = ['copied_tweets', 'encoded', 'structured', 'bridged', 'text_bulk', 'text_ordinary'];
const relays = Object.fromEntries(csv('relay_classes.csv', R).map(r => [r.host, r]));
write('relay_mix.csv', 'i,host,posts_k,tweets,encoded,machine,bridged,bulk,ordinary', FIGURE_RELAYS.map((host, i) => {
  const r = relays[host];
  return [FIGURE_RELAYS.length - i, host, (r.sampled_posts / 10).toFixed(0), ...MIX.map(c => (100 * r[c] / r.sampled_posts).toFixed(1))];
}));
