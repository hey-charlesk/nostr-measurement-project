// Post families of section 3 of the report: tags decide first, then the shape of the content, then the volume of the key.
export const tagOf = (r, k) => r.tags.find(t => t[0] == k);
export const FAMILIES = [
  'Copied tweets', 'Bridged', 'Encoded payloads', 'JSON messages', 'Counters and timestamps',
  'Text, very high-volume keys', 'Text, bulk keys', 'Text, ordinary keys',
];
export function family(r) {
  const c = (r.content || '').trim();
  if (tagOf(r, 'tweet_id') || tagOf(r, 'source')?.[1] == 'x_scraper') return 'Copied tweets';
  if (tagOf(r, 'proxy')) return 'Bridged';
  if (/drift\.gits\.net|^sp_[0-9a-f]{8}\./.test(c)) return 'Encoded payloads';
  if (/^[\[{]/.test(c) && (/[\]}]$/.test(c) || /":/.test(c))) return 'JSON messages';
  if (/^\d{10,16}$/.test(c) || /^[\d\s.:-]{6,40}$/.test(c)) return 'Counters and timestamps';
  if (!/\s/.test(c) && c.length >= 60 && /^[A-Za-z0-9+/=_-]+$/.test(c.slice(0, 150))) return 'Encoded payloads';
  if (r.af >= 20000) return 'Text, very high-volume keys';
  if (r.af >= 1000) return 'Text, bulk keys';
  return 'Text, ordinary keys';
}
export function subfamily(r) {
  const f = family(r), c = (r.content || '').trim(), t = r.tags.filter(x => x[0] == 't').map(x => String(x[1]));
  if (f == 'Bridged') {
    const p = tagOf(r, 'proxy')[2];
    return 'Bridged: ' + (p == 'activitypub' ? 'Fediverse' : p == 'atproto' ? 'Bluesky' : p == 'rss' ? 'RSS' : p == 'web' ? 'web' : 'other');
  }
  if (f == 'Encoded payloads') {
    if (/drift\.gits\.net|^sp_[0-9a-f]{8}\./.test(c)) return 'Encoded: drift.gits.net names';
    return t.includes('xvd-stat') ? 'Encoded: xvd-stat blobs' : 'Encoded: other';
  }
  if (f == 'JSON messages') return /ziwei/.test(c) || t.some(x => x.startsWith('ziwei')) ? 'JSON: ziwei hooks' : 'JSON: other';
  return f;
}
