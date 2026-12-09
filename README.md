# nostr-measure

Measurement tool for a CS 440 (Northwestern, Fall 2026) reproduction of Wei & Tyson, *An Empirical
Analysis of the Nostr Social Network: Decentralization, Availability, and Replication Overhead*
(ACM CoNEXT '25, [arXiv 2402.05709](https://arxiv.org/abs/2402.05709)), re-measured on the 2026
network. Kotlin/JVM, OkHttp WebSockets, SQLite. The collectors here are the ones that produced the
data in the final report. The October pilot commands (`sample`, `replicate`, `relay-lists`, `report`,
`rate`) fed no reported result and were removed; that earlier code is available on request.

## Requirements and build

JDK 21. Docker with the Compose plugin for the server deployment.

```
./gradlew installDist                            # build/install/nostr-measure/
./gradlew test                                   # unit tests and scripted fake relays on localhost
export NOSTR_MEASURE_CONTACT="you@example.edu"   # sent in the User-Agent of every request
bin=build/install/nostr-measure/bin/nostr-measure
$bin help                                        # every command, including status and nip11
```

Other environment: `NOSTR_MEASURE_DB` (SQLite file, default `data/nostr-measure.db`),
`NOSTR_MEASURE_RAW` (daily URL list per NIP-66 monitor, default `data/raw`), `NOSTR_MEASURE_HEARTBEAT`
(file `monitor` rewrites every minute), `NOSTR_MEASURE_SCAN_KEY` (write-test key, default
`mirror-scan.key` beside the database).

## Operating rules

- **One connection per relay host.** URLs sharing a host:port (path variants such as
  `relay.example/inbox`) are one server: one is kept, the rest are flagged `path-variant` and never
  connected. `monitor` keeps one socket per relay with one live subscription and at most one other
  `REQ` in flight; a probe tick, a discovery run and the write test each add one short-lived socket.
- **Relay-advertised limits.** `monitor` and `mirror-scan check` never ask for more than the relay's
  NIP-11 `max_limit`. Exception: `discover` asks the two NIP-66 monitor relays for pages of 5,000.
- **Back-off.** `monitor` retries a failed session after 5 s, doubling to 15 min (±20 % jitter), and
  hourly after 100 consecutive failures; `auth-required`, HTTP 4xx and rejected filters wait 6 h,
  `rate-limited` 1 h. `probe` and the write test make one attempt per relay.
- **Contact address.** Every HTTP and WebSocket request carries
  `User-Agent: nostr-measure/0.1 (academic measurement; $NOSTR_MEASURE_CONTACT)`.
- **Never an unfiltered subscription.** Every `REQ` names kinds (`1`, `10002`, `30166`) or ids.
  `monitor --kinds=all` is the one opt-in that drops the filter; the deployment does not use it.
- **Never load-testing.** Request patterns are fixed and small (the probe is one `limit: 1` query
  per relay per 15 minutes); nothing measures capacity.

## 1. Relay discovery: `discover`

`$bin discover` pages the last 7 days of NIP-66 kind-30166 events from two monitor relays
(`relay.nostr.watch`, `monitorlizard.nostr1.com`), keeps clearnet URLs, adds 12 seed relays,
canonicalizes each URL, drops onion, private and IPv6-literal hosts, and flags same-host variants.
It then fetches the NIP-11 document of every unflagged relay whose last snapshot is older than 24 h
(50 at a time, 5 s timeout; `--all` re-fetches every relay).

Records `relays` (`url`, `host`, `first_seen`, `last_seen`, `flags`), `relay_sightings` (`relay_id`,
`source`, `day`) and `relay_snapshots` (`software_name`, `version`, `supported_nips`,
`payment_required`, `auth_required`, `restricted_writes`, `max_limit`, `cf_ray`, `raw_json`). The
view `latest_snapshot` is the newest snapshot per relay.

## 2. Hosting: `geo`

`$bin geo` resolves every relay host to its IPv4 addresses, then looks up addresses that are new or
older than 7 days at ip-api.com (batches of 100, one per 4.1 s to stay under the free tier's 15 per
minute). Records `relay_ip` (`relay_id`, `ip`, `day`) and `ip_info` (`asn`, `as_name`, `org`, `isp`,
`country`, `hosting`). The view `latest_relay_ip` is each relay's most recent addresses.

## 3. Availability: `probe`

`$bin probe` runs one tick; `$bin probe --interval=15` runs forever on wall-clock multiples of 15
minutes. Each tick opens a socket to every unflagged relay (10 s timeout), sends one `REQ` for the
newest kind-1 note (`limit: 1`), waits up to 10 s for the note or `EOSE`, and closes; 200 relays at
a time. Records one `probes` row per relay and tick (`ws_ok` socket opened, `eose_ok` query
answered, `connect_ms`, `eose_ms`, `error_class`, `error_msg`) and one `probe_ticks` row
(`relays_total`, `probed`, `ws_ok`, `duration_ms`); a missing tick row is a gap in the measurement.

## 4. Census: `monitor`

`$bin monitor` holds one WebSocket to every unflagged relay with one subscription for kinds 1
(notes), 10002 (NIP-65 relay lists) and 30166 (NIP-66 reports), `limit` 500, or the relay's
`max_limit` if smaller (50 when reconnecting within an hour of its last delivery). Events before
`EOSE` are what the relay had stored; later ones are live. `--relays=N --minutes=M` bound a smoke test.

- `mon_events`: each unique event once: `id`, `pubkey`, `kind`, `created_at`, `first_seen_ms`,
  `first_relay_id`, `sig_ok` (id and Schnorr signature verify), `raw` (JSON as first received).
- `mon_sightings`: the first delivery of each event by each relay: `eid`, `relay_id`, `seen_ms`
  (our clock), `live` (0 = stored or backfilled).
- `mon_sessions`: every connection attempt (`started_ms`, `connected_ms`, `eose_ms`, `ended_ms`,
  `end_class`, `http_status`, event counts); `mon_messages`: the first 20 `NOTICE` / `CLOSED` /
  `AUTH` frames of a session; `mon_ticks`: per-minute counters.

After a reconnect the worker pages backwards from the oldest event of the new stored batch to the
last `created_at` it had from that relay (minus 300 s; at most 20 pages, 200 ms apart), so an outage
leaves a marked backfill, not a hole. A socket silent for 6 h is cycled.

The same process runs `discover` hourly and `geo` daily, and **adopts relays named in users' relay
lists**: each not-yet-monitored URL in a new kind-10002 or kind-30166 event is counted in
`mon_relay_candidates` (`mentions`, `pubkeys` = distinct authors). Hourly, up to 200 candidates
named by at least 10 authors (or by a NIP-66 report) are probed; those that answer join the
monitored set (`relay_sightings.source = 'firehose'`). Same-host and generated-looking URLs (two or
more path segments, or parentheses) get `probe_class` `HOST_DUP` / `JUNK_PATH` and are never connected.

## 5. Write test: `mirror-scan`

The only command that writes to relays: one short kind-1 note per relay, signed by a key created for
the test, to see which relays accept a stranger's note and where it ends up.

```
$bin mirror-scan plan  [--scan=pokedex-1] [--seed=N]   # fix the relay order and each relay's note
$bin mirror-scan send  --limit=10 --interval-ms=1000   # publish the next 10 planned notes, 1 s apart
$bin mirror-scan check --round=LABEL                   # look every sent note up by id (run `probe` first)
$bin mirror-scan show                                  # per-note text summary
```

- `plan` shuffles the unflagged relays with the seed and stores the whole plan before anything is
  sent (`scan_meta`; `scan_posts.attempt`, `relay_id`, `relay_hash`, `content`), so an interrupted
  scan resumes unchanged. A note names its relay: `Relay ID:<hash of URL> You have captured: #0025 Pikachu`.
- `send` uses one connection per relay: publish, wait 10 s for `OK`; on `auth-required`, answer the
  relay's challenge with NIP-42 (kind 22242) and, if that is accepted, publish once more
  (`scan_auth`: `first_message`, `auth_ok`, `auth_message`); if the note is accepted, ask the same
  relay for it 2 s later. Fills `scan_posts.event_id`, `sent_ms`, `connect_class`, `ack_ms`,
  `accepted`, `ok_message`, `readback`. An unreachable relay still consumes its attempt.
- `check` asks every relay that answered the latest probe tick for the sent ids (batches of 100, or
  the relay's `max_limit` if smaller, 200 ms apart). Records `scan_checks` (`status`, `hits` per
  relay and round) and `scan_holdings` (`round`, `event_id`, `relay_id`).

## Deployment

`monitor` and `probe --interval=15` run as two containers sharing one data directory
(`docker-compose.yml`; SQLite in WAL mode, 30 s busy timeout).

```
cp .env.example .env              # set NOSTR_MEASURE_CONTACT; NOSTR_MEASURE_DATA is the host data directory
docker compose build && docker compose up -d
docker compose logs -f monitor    # "starting N relay workers", then one stats line per minute
docker compose ps                 # monitor is healthy while its heartbeat is under 5 minutes old
docker compose exec monitor /app/bin/nostr-measure status   # geo and mirror-scan run the same way
```

On an empty database `monitor` runs `discover` first. It needs outbound TCP (443 and 80, plus the
explicit port a few relay URLs carry), one long-lived socket per relay (compose raises `nofile` to
65536) and a 2 GB heap (`MONITOR_JAVA_OPTS`). In the stats line `dropped` must stay 0.
`docker compose stop` gives the monitor 45 s to close its session rows and flush its queue. Back up
with a filesystem snapshot of the data directory; WAL mode keeps one taken while running consistent.

## Data

One SQLite file (`NOSTR_MEASURE_DB`; `/data/nostr-measure.db` in the containers). Timestamps are
Unix seconds, or milliseconds where the column ends in `_ms` (`probes.connect_ms`, `probes.eose_ms`,
`probe_ticks.duration_ms` and `scan_posts.ack_ms` are durations); `day` columns are UTC dates.
Event ids are 32-byte blobs in `mon_events`, hex text in `scan_*`.

| tables | one row per | written by |
|---|---|---|
| `relays`, `relay_sightings`, `relay_snapshots` | relay URL; (relay, source, day); NIP-11 fetch | `discover`, `monitor` |
| `relay_ip`, `ip_info` | (relay, IP, day); IP address | `geo`, `monitor` |
| `probes`, `probe_ticks` | (relay, tick); tick | `probe` |
| `mon_events`, `mon_sightings` | unique event; first delivery of an event by a relay | `monitor` |
| `mon_sessions`, `mon_messages`, `mon_ticks` | connection attempt; relay frame; minute | `monitor` |
| `mon_relay_state`, `mon_relay_candidates` | relay (backfill cursor, skip-until); candidate URL | `monitor` |
| `scan_meta`, `scan_posts`, `scan_auth`, `scan_checks`, `scan_holdings` | see section 5 | `mirror-scan` |

## Analysis and figures

`analysis/` holds the scripts that turn the census database into the numbers, tables and figures of the report:
Node.js 24 modules without dependencies, plus two shell scripts that export from the database with
`sqlite3 -readonly`. The export runs on the machine that holds the database; the twelve analysis scripts then run
offline on the exported files in about two minutes and write small JSON and CSV files to `analysis/results/`,
including the CSV files the report's figures are drawn from. The database (190 GB) and the 1-in-100 content sample
are not in the repository, because the sample holds the text of third parties' posts; it is available on request.
Two collectors that contact relays (look-up by id, retention scans) are kept for the record and are not part of a
reproduction run. [analysis/README.md](analysis/README.md) has the run order, the table that maps every report table
and figure to its script and output file, and the operating rules of the two collectors.

`docs/extended-report.pdf` is the extended version of the project report, with every analysis in full. The report
that was handed in is its short version (3 pages and a 10-page appendix that prints the export queries).
