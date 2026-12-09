// Figure "fig:timeline": fresh and old posts per day of the main scan and the three events behind their volume,
// from the 1-in-100 sample (every count is the sampled count times 100).
import { csv, sample, save } from './lib.mjs';
import { family } from './classify.mjs';

const START = Date.UTC(2026, 9, 23), END = Date.UTC(2026, 10, 25);
// An event covers the days on which its column passes the threshold (posts per day).
const EVENTS = { archive_replay: ['replayed', 10000], tweet_copier: ['tweets', 100000], backfill: ['old', 5e6] };
const ARCHIVE = 'nostr.dler.com';
const hostOf = Object.fromEntries(csv('relays.csv').map(r => [r.id, r.host]));

const days = new Map();
for (const r of sample(null)) {
  if (r.cls > 1 || r.fs < START || r.fs >= END) continue;
  const day = new Date(r.fs).toISOString().slice(0, 10);
  const d = days.get(day) ?? days.set(day, { fresh: 0, old: 0, tweets: 0, replayed: 0 }).get(day);
  if (r.cls == 0) { d.fresh += 100; if (family(r) == 'Copied tweets') d.tweets += 100; }
  else { d.old += 100; if (hostOf[r.fr] == ARCHIVE) d.replayed += 100; }
}
const rows = [...days].sort(), sum = column => rows.reduce((a, [, d]) => a + d[column], 0);
const out = { fresh_posts: sum('fresh'), old_posts: sum('old') };
for (const [name, [column, threshold]] of Object.entries(EVENTS)) {
  const on = rows.filter(([, d]) => d[column] >= threshold);
  out[name] = { column, days: on.map(([day]) => day), posts: on.reduce((a, [, d]) => a + d[column], 0), posts_on_all_days: sum(column) };
}
save('timeline.json', out);
save('posts_daily.csv', 'day,fresh,old,tweets,replayed\n' + rows.map(([day, d]) => [day, d.fresh, d.old, d.tweets, d.replayed].join(',')).join('\n') + '\n');
console.log(JSON.stringify(out, null, 1));
