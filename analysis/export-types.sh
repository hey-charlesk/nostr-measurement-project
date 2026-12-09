#!/bin/sh
# Read-only exports for the post-type scripts, on top of the files export.sh writes (which include the per-key totals).
#   sh export-types.sh census.db [out_dir]     run on the machine that holds the database; out_dir defaults to ./data
# key_posts.jsonl          8 posts of every key with 100+ fresh posts and fewer than 8 posts in the sample (families.mjs)
# tweets_compact.csv.gz    every copied tweet the origin relay delivered, in delivery order (tweets.mjs)
# timestamps_enum.csv.gz   every 13-digit timestamp post the two timestamp relays delivered (machines.mjs)
# xvd_run.tsv.gz           20,000 consecutive posts of the xvd-stat key (machines.mjs)
set -eu
db=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
mkdir -p "${2:-data}" && cd "${2:-data}"
export SQLITE_TMPDIR="$PWD"
# Main scan in ms: 23 Oct 2026 00:00 UTC to 24 Nov 2026 24:00 UTC. A fresh post was created at most 24 h before it was first seen.
start=1792713600000 cut=1795564800000
fresh="kind = 1 AND first_seen_ms < $cut AND created_at BETWEEN first_seen_ms / 1000 - 86400 AND first_seen_ms / 1000 + 600"
relay() { sqlite3 -readonly "$db" "SELECT id FROM relays WHERE host = '$1' AND flags IS NULL"; }

# The sample holds every 100th event id, so a key with a few hundred posts has few or no posts in it.
# These keys get 8 of their posts, evenly spaced, for the key's label.
sqlite3 -readonly "$db" "
WITH thin AS (
  SELECT pubkey FROM mon_events NOT INDEXED WHERE $fresh GROUP BY pubkey HAVING count(*) >= 100 AND sum(eid % 100 = 0) < 8),
numbered AS (
  SELECT eid, row_number() OVER (PARTITION BY pubkey ORDER BY eid) - 1 AS i, count(*) OVER (PARTITION BY pubkey) AS m
  FROM mon_events JOIN thin USING (pubkey) WHERE $fresh)
SELECT json_object('eid', eid, 'pk', lower(hex(pubkey)), 'c', created_at, 'content', json_extract(raw, '\$.content'), 'tags', json(json_extract(raw, '\$.tags')))
FROM numbered JOIN mon_events USING (eid)
WHERE i IN (0, m / 8, 2 * m / 8, 3 * m / 8, 4 * m / 8, 5 * m / 8, 6 * m / 8, 7 * m / 8)" > key_posts.jsonl

# Columns: delivery ms, created_at, first 12 hex of the key, tweet time, handle, list id, tweet id.
# The copier writes its tags in a fixed order, so they are read by position (list is the ninth tag, absent on some notes).
sqlite3 -readonly -csv "$db" "
SELECT s.seen_ms, e.created_at, substr(lower(hex(e.pubkey)), 1, 12), json_extract(e.raw, '\$.tags[2][1]'), json_extract(e.raw, '\$.tags[5][1]'),
  CASE WHEN json_extract(e.raw, '\$.tags[8][0]') = 'list' THEN json_extract(e.raw, '\$.tags[8][1]') ELSE '' END, json_extract(e.raw, '\$.tags[3][1]')
FROM mon_sightings s CROSS JOIN mon_events e ON e.eid = s.eid
WHERE s.relay_id = $(relay testr.nymble.world) AND s.seen_ms >= $start AND s.seen_ms < $cut
  AND e.kind = 1 AND json_extract(e.raw, '\$.tags[6][1]') = 'x_scraper'
ORDER BY s.seen_ms" | gzip > tweets_compact.csv.gz

# Columns: relay id, eid, first 16 hex of the key, created_at. A post that both relays delivered has two rows.
sqlite3 -readonly -csv "$db" "
SELECT s.relay_id, e.eid, substr(lower(hex(e.pubkey)), 1, 16), e.created_at
FROM mon_sightings s CROSS JOIN mon_events e ON e.eid = s.eid
WHERE s.relay_id IN ($(relay relay01.lnfi.network), $(relay relay02.lnfi.network)) AND s.seen_ms >= $start AND s.seen_ms < $cut AND $fresh
  AND json_extract(e.raw, '\$.content') GLOB '[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]'" | gzip > timestamps_enum.csv.gz

# Columns: eid, first-seen ms, first relay, event. The run starts on 16 Nov 2026, in the middle of the stream.
key=$(sqlite3 -readonly "$db" "SELECT hex(pubkey) FROM mon_events WHERE pubkey >= X'b304a0e12043' AND pubkey < X'b304a0e12044' LIMIT 1")
sqlite3 -readonly -separator "$(printf '\t')" "$db" "
SELECT eid, first_seen_ms, first_relay_id, raw FROM mon_events WHERE pubkey = X'$key' AND eid >= 39696300 ORDER BY eid LIMIT 20000" | gzip > xvd_run.tsv.gz
