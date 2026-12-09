// Shared by the analysis scripts: the data and results directories and readers for the exported files.
import fs from 'node:fs';
import zlib from 'node:zlib';

export const D = (process.env.DATA_DIR || import.meta.dirname + '/data') + '/', R = import.meta.dirname + '/results/';
export const lines = (file, dir = D) => fs.readFileSync(dir + file, 'utf8').trim().split(/\r?\n/);
export const gzLines = file => zlib.gunzipSync(fs.readFileSync(D + file)).toString().trim().split('\n');
const cells = line => line.split(/,(?=(?:[^"]*"[^"]*")*[^"]*$)/).map(c => c.replace(/^"|"$/g, ''));
export const csv = (file, dir = D) => { const [head, ...rows] = lines(file, dir).map(cells); return rows.map(c => Object.fromEntries(head.map((k, i) => [k, c[i] ?? '']))); };
export const json = (file, dir = D) => JSON.parse(fs.readFileSync(dir + file, 'utf8'));
export const save = (file, value) => fs.writeFileSync(R + file, typeof value == 'string' ? value : JSON.stringify(value, null, 1));
// hostname -> the name of its server, for hostnames that uptime.mjs found to be one server
export function servers() {
  const of = {};
  for (const group of json('uptime.json', R).aliases.groups) for (const host of group) of[host] = group[0];
  return of;
}
// Rows of the content sample s1.jsonl.gz with the given class (0 fresh, 1 old, null for every row): content, tags,
// af = fresh posts of the author, al = relay lists of the author, n = relays that delivered the post.
// Lines are split on the newline byte: readline also breaks at U+2028 and U+2029, which occur inside post text.
export function* sample(cls = 0) {
  const raw = zlib.gunzipSync(fs.readFileSync(D + 's1.jsonl.gz'));
  for (let a = 0, b; (b = raw.indexOf(10, a)) >= 0; a = b + 1) {
    let r;
    try { r = JSON.parse(raw.toString('utf8', a, b)); } catch { continue; }
    if (cls != null && r.cls != cls) continue;
    if (!Array.isArray(r.tags)) r.tags = [];
    yield r;
  }
}
