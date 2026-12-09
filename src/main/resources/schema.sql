CREATE TABLE IF NOT EXISTS relays (
  id INTEGER PRIMARY KEY,
  url TEXT NOT NULL UNIQUE,
  host TEXT NOT NULL,
  first_seen INTEGER NOT NULL,
  last_seen INTEGER NOT NULL,
  flags TEXT
);

CREATE TABLE IF NOT EXISTS relay_sightings (
  relay_id INTEGER NOT NULL,
  source TEXT NOT NULL,
  day TEXT NOT NULL,
  PRIMARY KEY (relay_id, source, day)
);

CREATE TABLE IF NOT EXISTS relay_snapshots (
  id INTEGER PRIMARY KEY,
  relay_id INTEGER NOT NULL,
  fetched_at INTEGER NOT NULL,
  http_status INTEGER,
  ok INTEGER NOT NULL,
  name TEXT,
  pubkey TEXT,
  software TEXT,
  software_name TEXT,
  version TEXT,
  supported_nips TEXT,
  payment_required INTEGER,
  auth_required INTEGER,
  restricted_writes INTEGER,
  max_subscriptions INTEGER,
  max_filters INTEGER,
  max_limit INTEGER,
  max_message_length INTEGER,
  fees_json TEXT,
  server_header TEXT,
  cf_ray INTEGER NOT NULL DEFAULT 0,
  error TEXT,
  raw_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_snap_relay ON relay_snapshots (relay_id, fetched_at);

CREATE VIEW IF NOT EXISTS latest_snapshot AS
  SELECT s.* FROM relay_snapshots s
  JOIN (SELECT relay_id, MAX(fetched_at) AS m FROM relay_snapshots GROUP BY relay_id) l
    ON s.relay_id = l.relay_id AND s.fetched_at = l.m;

CREATE TABLE IF NOT EXISTS probes (
  relay_id INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  ws_ok INTEGER NOT NULL,
  eose_ok INTEGER NOT NULL,
  connect_ms INTEGER,
  eose_ms INTEGER,
  error_class TEXT NOT NULL,
  error_msg TEXT,
  events_returned INTEGER,
  PRIMARY KEY (relay_id, ts)
);
CREATE INDEX IF NOT EXISTS idx_probes_ts ON probes (ts);

CREATE TABLE IF NOT EXISTS probe_ticks (
  ts INTEGER PRIMARY KEY,
  relays_total INTEGER NOT NULL,
  probed INTEGER NOT NULL,
  ws_ok INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL
);

CREATE VIEW IF NOT EXISTS latest_probe AS
  SELECT p.* FROM probes p WHERE p.ts = (SELECT MAX(ts) FROM probe_ticks);

CREATE TABLE IF NOT EXISTS relay_ip (
  relay_id INTEGER NOT NULL,
  ip TEXT NOT NULL,
  day TEXT NOT NULL,
  PRIMARY KEY (relay_id, ip, day)
);

CREATE TABLE IF NOT EXISTS ip_info (
  ip TEXT PRIMARY KEY,
  asn INTEGER,
  as_name TEXT,
  org TEXT,
  isp TEXT,
  country TEXT,
  hosting INTEGER,
  fetched_at INTEGER NOT NULL,
  error TEXT
);

CREATE VIEW IF NOT EXISTS latest_relay_ip AS
  SELECT r.relay_id, r.ip FROM relay_ip r
  JOIN (SELECT relay_id, MAX(day) AS d FROM relay_ip GROUP BY relay_id) l
    ON r.relay_id = l.relay_id AND r.day = l.d;

-- ---------------------------------------------------------------------------
-- monitor: always-connected firehose over every relay.
-- mon_events holds each unique event once (raw JSON as the first relay sent it) and
-- mon_sightings holds the first time each relay delivered it to us.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS mon_events (
  eid INTEGER PRIMARY KEY,
  id BLOB NOT NULL UNIQUE,
  pubkey BLOB NOT NULL,
  kind INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  first_seen_ms INTEGER NOT NULL,
  first_relay_id INTEGER NOT NULL,
  sig_ok INTEGER NOT NULL,
  raw TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mon_events_kind ON mon_events (kind, created_at);
CREATE INDEX IF NOT EXISTS idx_mon_events_pubkey ON mon_events (pubkey);

CREATE TABLE IF NOT EXISTS mon_sightings (
  eid INTEGER NOT NULL,
  relay_id INTEGER NOT NULL,
  seen_ms INTEGER NOT NULL,
  live INTEGER NOT NULL,
  PRIMARY KEY (eid, relay_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_mon_sightings_relay ON mon_sightings (relay_id, seen_ms);

CREATE TABLE IF NOT EXISTS mon_sessions (
  id INTEGER PRIMARY KEY,
  relay_id INTEGER NOT NULL,
  started_ms INTEGER NOT NULL,
  connected_ms INTEGER,
  eose_ms INTEGER,
  ended_ms INTEGER,
  end_class TEXT,
  end_msg TEXT,
  http_status INTEGER,
  server_header TEXT,
  stored_events INTEGER NOT NULL DEFAULT 0,
  live_events INTEGER NOT NULL DEFAULT 0,
  backfill_events INTEGER NOT NULL DEFAULT 0,
  backfill_from INTEGER,
  backfill_pages INTEGER NOT NULL DEFAULT 0,
  backfill_truncated INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_mon_sessions_relay ON mon_sessions (relay_id, started_ms);

CREATE TABLE IF NOT EXISTS mon_relay_state (
  relay_id INTEGER PRIMARY KEY,
  last_created_at INTEGER,
  last_seen_ms INTEGER,
  skip_until_ms INTEGER,
  skip_reason TEXT
);

CREATE TABLE IF NOT EXISTS mon_messages (
  relay_id INTEGER NOT NULL,
  session_id INTEGER NOT NULL,
  ts_ms INTEGER NOT NULL,
  type TEXT NOT NULL,
  message TEXT
);
CREATE INDEX IF NOT EXISTS idx_mon_messages_relay ON mon_messages (relay_id, ts_ms);

CREATE TABLE IF NOT EXISTS mon_ticks (
  ts_ms INTEGER PRIMARY KEY,
  relays INTEGER NOT NULL,
  connected INTEGER NOT NULL,
  live INTEGER NOT NULL,
  frames INTEGER NOT NULL,
  sightings_new INTEGER NOT NULL,
  sightings_dup INTEGER NOT NULL,
  events_new INTEGER NOT NULL,
  invalid INTEGER NOT NULL,
  queue INTEGER NOT NULL,
  events_total INTEGER NOT NULL,
  sightings_total INTEGER NOT NULL
);

-- Relay URLs the stream itself names (kind-10002 lists, kind-30166 monitor events). A
-- candidate joins the monitored set only after enough distinct authors name it and it
-- answers a probe, so dead URLs in stale relay lists never become workers.
CREATE TABLE IF NOT EXISTS mon_relay_candidates (
  url TEXT PRIMARY KEY,
  source TEXT NOT NULL,
  mentions INTEGER NOT NULL DEFAULT 0,
  pubkeys INTEGER NOT NULL DEFAULT 0,
  first_seen_ms INTEGER NOT NULL,
  last_seen_ms INTEGER NOT NULL,
  probed_ms INTEGER,
  probe_class TEXT,
  adopted_ms INTEGER
);

-- ---------------------------------------------------------------------------
-- mirror scan: one identifiable note published to exactly one relay per attempt.
-- scan_posts is planned up front (shuffled relay order) and filled in as notes are sent,
-- and scan_holdings records which relays hold each note at each later id re-query round.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS scan_meta (
  scan TEXT PRIMARY KEY,
  seed INTEGER NOT NULL,
  pubkey TEXT NOT NULL,
  planned_at INTEGER NOT NULL,
  relays INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS scan_posts (
  scan TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  relay_id INTEGER NOT NULL,
  relay_hash TEXT NOT NULL,
  dex_no INTEGER NOT NULL,
  shiny INTEGER NOT NULL,
  content TEXT NOT NULL,
  event_id TEXT,
  created_at INTEGER,
  sent_ms INTEGER,
  connect_class TEXT,
  ack_ms INTEGER,
  accepted INTEGER,
  ok_message TEXT,
  readback INTEGER,
  PRIMARY KEY (scan, attempt)
);

CREATE TABLE IF NOT EXISTS scan_checks (
  scan TEXT NOT NULL,
  round TEXT NOT NULL,
  relay_id INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  status TEXT NOT NULL,
  hits INTEGER NOT NULL,
  PRIMARY KEY (scan, round, relay_id)
);

CREATE TABLE IF NOT EXISTS scan_holdings (
  scan TEXT NOT NULL,
  round TEXT NOT NULL,
  event_id TEXT NOT NULL,
  relay_id INTEGER NOT NULL,
  PRIMARY KEY (scan, round, event_id, relay_id)
) WITHOUT ROWID;

-- One row per attempt whose relay answered "auth-required": its first answer and how NIP-42 went.
-- scan_posts then holds the relay's answer to the retry.
CREATE TABLE IF NOT EXISTS scan_auth (
  scan TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  first_message TEXT,
  auth_ok INTEGER,
  auth_message TEXT,
  PRIMARY KEY (scan, attempt)
);
