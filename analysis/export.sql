-- Read-only export of the census database into the files the analysis scripts read. Run it through export.sh.
-- Working tables are TEMP; nothing is written to the database.
.bail on
CREATE TEMP TABLE k AS SELECT
  1792740000    AS start_s,    -- first prober round of the main scan, 23 Oct 2026 07:20 UTC (first census connection 07:21)
  1795564800000 AS cut,        -- end of the main scan in ms: 24 Nov 2026 24:00 UTC
  1796101200    AS probe_end,  -- last prober round in the outage and look-up relay lists, 1 Dec 2026 05:00 UTC
  126769599     AS last_eid,   -- the per-key totals and the delivery sample were built on 1 Dec 2026 05:21 UTC:
  1796102414000 AS last_ms;    -- last event and last delivery they include

-- cls: 0 fresh (created at most 24 h before it was first seen), 1 old, 2 dated more than 10 min after it was first seen.
-- NOT INDEXED keeps the per-key pass a sequential scan; look-ups by eid still use the primary key.
CREATE TEMP VIEW ev AS
SELECT eid, kind, pubkey, created_at, first_seen_ms AS fs, first_relay_id AS fr, raw,
  CASE WHEN created_at > first_seen_ms / 1000 + 600 THEN 2 WHEN created_at >= first_seen_ms / 1000 - 86400 THEN 0 ELSE 1 END AS cls,
  (SELECT count(*) FROM mon_sightings s, k WHERE s.eid = e.eid AND s.seen_ms <= last_ms) AS n,
  (SELECT ifnull(sum(live), 0) FROM mon_sightings s, k WHERE s.eid = e.eid AND s.seen_ms <= last_ms) AS nlive
FROM mon_events e NOT INDEXED WHERE eid <= (SELECT last_eid FROM k);

-- Per key: fresh, old, lists over everything recorded (af, ao, al of the sample); the other columns count
-- fresh posts first seen inside the main scan (f).
CREATE TEMP TABLE au AS
SELECT pubkey, sum(kind = 1 AND cls = 0) AS fresh, sum(kind = 1 AND cls = 1) AS old, sum(kind = 10002) AS lists,
  sum(f) AS scan_fresh, sum(CASE WHEN f THEN n END) AS copies, sum(f AND n = 1) AS single,
  min(CASE WHEN f THEN fs END) AS fs0, max(CASE WHEN f THEN fs END) AS fs1,
  min(CASE WHEN f THEN created_at END) AS c0, max(CASE WHEN f THEN created_at END) AS c1,
  sum(kind = 1 AND cls = 1 AND fs < cut) AS scan_old
FROM (SELECT ev.*, kind = 1 AND cls = 0 AND fs < cut AS f, cut FROM ev, k) GROUP BY pubkey;
CREATE INDEX temp.au_pubkey ON au (pubkey);

.mode csv
.separator , "\n"
.headers on
.output keys_hist.csv
SELECT CASE WHEN scan_fresh = 1 THEN 1 WHEN scan_fresh <= 3 THEN 2 WHEN scan_fresh <= 10 THEN 4 WHEN scan_fresh <= 30 THEN 11 WHEN scan_fresh <= 100 THEN 31
  WHEN scan_fresh < 1000 THEN 101 WHEN scan_fresh < 10000 THEN 1000 WHEN scan_fresh < 100000 THEN 10000 ELSE 100000 END AS b,
  count(*) AS authors, sum(scan_fresh) AS posts, sum(copies) AS copies FROM au WHERE scan_fresh > 0 GROUP BY b;
.output keys_fresh100.csv
SELECT lower(hex(pubkey)) AS pk, rowid AS aid, scan_fresh AS fresh, copies, single, fs0, fs1, c0, c1, scan_old AS old, lists FROM au WHERE scan_fresh >= 100 ORDER BY scan_fresh DESC;

-- Deliveries of the 1-in-100 sample (every 100th event id). sight_core: kind-1 posts and deliveries inside the main scan.
-- s_sight: every sampled event and delivery up to the build time; the input of the alias test.
.output sight_core.csv
SELECT s.eid, s.relay_id, s.seen_ms - e.fs AS dt_ms, s.live, e.cls
FROM k, generate_series(0, last_eid, 100) g JOIN ev e ON e.eid = g.value JOIN mon_sightings s ON s.eid = e.eid
WHERE e.kind = 1 AND e.fs < cut AND s.seen_ms < cut;
.output s_sight.csv
SELECT s.eid, s.relay_id, s.seen_ms - e.fs AS dt, s.live
FROM k, generate_series(0, last_eid, 100) g JOIN ev e ON e.eid = g.value JOIN mon_sightings s ON s.eid = e.eid
WHERE s.seen_ms <= last_ms;

-- Relays, hosting, relay documents, prober.
.output relays.csv
SELECT id, url, host, first_seen, flags FROM relays;
.output hosting.csv
SELECT r.id AS relay_id, r.host, i.asn, i.as_name, i.country, i.hosting
FROM relays r LEFT JOIN latest_relay_ip l ON l.relay_id = r.id LEFT JOIN ip_info i ON i.ip = l.ip WHERE r.flags IS NULL GROUP BY r.id;
.output relay_sw.csv
SELECT s.relay_id, lower(ifnull(s.software_name, '')) AS sw, ifnull(s.payment_required, 0) AS paid, ifnull(s.auth_required, 0) AS auth, ifnull(s.restricted_writes, 0) AS restricted
FROM latest_snapshot s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND s.ok = 1;
.output uptime_relay_core.csv
SELECT p.relay_id, count(*) AS ticks, sum(ws_ok) AS ws
FROM k, probes p JOIN relays r ON r.id = p.relay_id WHERE r.flags IS NULL AND p.ts >= start_s AND p.ts < cut / 1000 GROUP BY p.relay_id;
.output uptime_relay.csv
SELECT p.relay_id, r.host, count(*) AS ticks, sum(ws_ok) AS ws, sum(eose_ok) AS eose
FROM k, probes p JOIN relays r ON r.id = p.relay_id WHERE r.flags IS NULL AND p.ts >= start_s AND p.ts <= probe_end GROUP BY p.relay_id;
.output outages.csv
WITH x AS (SELECT relay_id, ts - row_number() OVER (PARTITION BY relay_id, ws_ok ORDER BY ts) * 900 AS grp, ws_ok
           FROM k, probes p JOIN relays r ON r.id = p.relay_id WHERE r.flags IS NULL AND p.ts >= start_s AND p.ts <= probe_end),
     runs AS (SELECT count(*) AS len FROM x WHERE ws_ok = 0 GROUP BY relay_id, grp)
SELECT CASE WHEN len <= 1 THEN '15m' WHEN len <= 4 THEN '<=1h' WHEN len <= 24 THEN '<=6h' WHEN len <= 96 THEN '<=1d' WHEN len <= 672 THEN '<=7d' ELSE '>7d' END AS bucket,
  count(*) AS n, sum(len) AS ticks FROM runs GROUP BY 1;
.output alias_ip.csv
SELECT relay_id, group_concat(ip) AS ips, count(*) AS nip FROM latest_relay_ip GROUP BY relay_id;
-- Census sessions that paged backwards after a reconnect (appendix B.1).
.output paging.csv
SELECT count(*) AS sessions_with_subscription, sum(backfill_pages > 0) AS paged, count(DISTINCT CASE WHEN backfill_pages > 0 THEN relay_id END) AS paged_relays,
  sum(backfill_events) AS posts_fetched, sum(backfill_truncated) AS hit_page_limit, count(DISTINCT CASE WHEN backfill_truncated THEN relay_id END) AS hit_page_limit_relays
FROM k, mon_sessions s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND s.eose_ms IS NOT NULL AND s.started_ms < cut;

-- Write test (mirror-scan).
.output write_posts.csv
SELECT p.scan, p.attempt, p.relay_id, r.host, r.flags, p.event_id, p.connect_class, p.accepted, p.readback, p.ok_message AS msg,
  s.software, s.payment_required AS pay, s.auth_required AS auth, s.restricted_writes AS restr, s.ok AS nip11
FROM scan_posts p JOIN relays r ON r.id = p.relay_id LEFT JOIN latest_snapshot s ON s.relay_id = p.relay_id AND s.ok = 1 ORDER BY p.attempt;
.output write_holdings.csv
SELECT h.scan, h.round, h.event_id, h.relay_id, r.host FROM scan_holdings h JOIN relays r ON r.id = h.relay_id;
.output write_checks.csv
SELECT scan, round, status, count(*) AS n, sum(hits) AS hits FROM scan_checks GROUP BY scan, round, status;

-- Without a header row: every census session (export.sh compresses the file), the network of every address.
.headers off
.output mon_sessions.csv
SELECT relay_id, started_ms, connected_ms, eose_ms, ended_ms, end_class, stored_events, live_events FROM mon_sessions ORDER BY relay_id, started_ms;
.output alias_ipinfo.csv
SELECT ip, asn, as_name, hosting FROM ip_info;

-- One JSON object per line: the relay documents, and the content sample (kind-1 posts first seen in the main scan
-- among every 100th event id, with text and tags).
.mode list
.output alias_nip11.jsonl
SELECT json_object('relay_id', relay_id, 'name', name, 'pubkey', pubkey, 'software', software, 'version', version,
  'desc', CASE WHEN json_valid(raw_json) THEN json_extract(raw_json, '$.description') END, 'len', length(raw_json))
FROM latest_snapshot WHERE ok = 1;
.output s1.jsonl
SELECT json_object('eid', e.eid, 'pk', lower(hex(e.pubkey)), 'aid', a.rowid, 'c', e.created_at, 'fs', e.fs, 'fr', e.fr, 'cls', e.cls, 'n', e.n, 'nl', e.nlive,
  'af', a.fresh, 'ao', a.old, 'al', a.lists, 'content', json_extract(e.raw, '$.content'), 'tags', json(json_extract(e.raw, '$.tags')))
FROM k, generate_series(0, last_eid, 100) g JOIN ev e ON e.eid = g.value JOIN au a ON a.pubkey = e.pubkey
WHERE e.kind = 1 AND e.fs < cut;
.output stdout
