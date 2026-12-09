#!/bin/sh
# Read-only export of the census database into the files the analysis scripts read.
#   sh export.sh census.db [out_dir]     run on the machine that holds the database; out_dir defaults to ./data
# Run it a second time after `DATA_DIR=out_dir node lookup.mjs draw`: it then adds the ids of the posts drawn for the
# look-up by id and the newest relay list (kind 10002) of each of their authors.
set -eu
sql=$(cd "$(dirname "$0")" && pwd)/export.sql
db=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
mkdir -p "${2:-data}" && cd "${2:-data}"
export SQLITE_TMPDIR="$PWD"
# last_eid of export.sql: relay lists recorded after the look-up by id are left out.
last_eid=126769599

if [ ! -f s1.jsonl.gz ]; then
  sqlite3 -readonly "$db" < "$sql"
  gzip -f s1.jsonl mon_sessions.csv
fi
for run in requery requery2; do
  [ -f "$run"_eids.txt ] || continue
  eids=$(tr -cd '0-9,' < "$run"_eids.txt)
  sqlite3 -readonly "$db" "SELECT eid || '|' || lower(hex(id)) || '|' || lower(hex(pubkey)) FROM mon_events WHERE eid IN ($eids)" > "$run"_ids.txt
  [ "$run" = requery2 ] || continue
  sqlite3 -readonly "$db" "
    SELECT json_object('pk', lower(hex(pubkey)), 'c', max(created_at), 'tags', json(json_extract(raw, '\$.tags')))
    FROM mon_events WHERE kind = 10002 AND eid <= $last_eid AND pubkey IN (SELECT pubkey FROM mon_events WHERE eid IN ($eids)) GROUP BY pubkey" > list_events2.jsonl
done
