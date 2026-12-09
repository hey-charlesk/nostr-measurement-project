# Analysis

The scripts that turn the census database written by `nostr-measure` into the numbers, tables and figures of the
project report (a 2026 reproduction of Wei and Tyson's Nostr measurement). Only the code behind reported
measurements is here: fourteen Node.js files, one SQL file and two shell scripts, with no dependencies.

## Requirements

- Node.js 24 or later for the `.mjs` scripts. No packages to install.
- `sqlite3`, `gzip` and a POSIX `sh` on the machine that holds the database, for the export.
- About 4 GB of free memory: the content sample is read into memory.

## Data flow

1. **Export, on the machine that holds the database.** Both scripts open it with `sqlite3 -readonly`.

   ```sh
   sh export.sh census.db data          # per-key totals, the 1-in-100 sample and its deliveries, relay tables
   sh export-types.sh census.db data    # exact extracts for the post-type scripts
   ```

2. **Copy `data/` next to the scripts** (`analysis/data/`, ignored by git), or point `DATA_DIR` at it.
3. **Add the files of the two relay-contacting collectors** (see the last section): `requery*_result.json` from the
   look-up by id, and `cohort-day0.txt`, `retention-DATE.jsonl`, `oldest-DATE-merged.jsonl` from the retention scans.
   They are measurements of one day and cannot be regenerated; running a collector again measures a different day.
   The look-up also needs a second run of `export.sh`, after `node lookup.mjs draw` (last section): it adds
   `requery*_ids.txt` and `list_events2.jsonl`, which `lookup.mjs` reads in step 4.
4. **Run the scripts in this order.** Each reads the data directory and `results/`, and writes to `results/`.
   The whole sequence takes about two minutes.

   ```sh
   node template-rules.mjs   # also writes text_flags.jsonl into the data directory
   node uptime.mjs
   node strata.mjs
   node lookup.mjs
   node retention.mjs
   node write-test.mjs
   node families.mjs
   node tweets.mjs
   node machines.mjs
   node relays.mjs
   node timeline.mjs
   node figdata.mjs          # results/fig/*.csv, the files the report's figures are drawn from
   ```

`lib.mjs` holds the file readers and `classify.mjs` the eight post families; both are imported, not run.

## Report item to script

The final report (3 pages and a 10-page appendix) numbers its tables and figures. Its Appendix H prints the
export queries with the labels Q1 to Q21; the labels follow the order of the queries in the files.

| Final report | Scripts |
|---|---|
| Tables 1 and 5 (comparison with the paper) | `uptime`, `strata` |
| Figures 1 and 4 (relays per post, removal of relays and networks) | `strata`, `figdata` |
| Table 2 (mean by family), Table 11 (relay classes) | `relays` |
| Table 3 (data collected) | `uptime`, `strata`, `tweets`, `lookup`, `write-test`, `retention` |
| Table 4 (method differences, relay counts) | `uptime` |
| Figure 2 (timeline of the main scan, posts per day) | `uptime`, `timeline`, `figdata` |
| Figure 3 (uptime) | `uptime`, `figdata` |
| Figure 5 (posts by age, fresh posts by family) | `strata`, `timeline`, `relays`, `figdata` |
| Table 6 (look-up by id) | `lookup` |
| Table 7 (claims) | `uptime`, `strata`, `lookup`, `relays` |
| Table 8 (families), Figure 6 (posts per day by family) | `families`, `figdata` |
| Table 9 (tweet copier) | `tweets` |
| Table 10 (machine payloads) | `machines`, `lookup` |

Figure 2 is drawn from `fig/posts_daily.csv` and `fig/timeline_spans.csv` (`timeline.json`, `posts_daily.csv`), Figure 4
from `fig/removal_relays.csv` and `fig/removal_networks.csv` (`strata_curves.json`), Figure 5 from `fig/posts_age.csv`
and `fig/fresh_mix.csv`.

| Label | Output file | Read by |
|---|---|---|
| Q1 | `keys_hist.csv` | `strata`, `families` |
| Q2 | `keys_fresh100.csv` | `families`, `machines` |
| Q3 | `sight_core.csv` | `strata`, `tweets`, `relays` |
| Q4 | `s_sight.csv` | `uptime` (alias test) |
| Q5 | `relays.csv` | all but `template-rules`, `retention`, `write-test`, `figdata` |
| Q6 | `hosting.csv` | `uptime`, `strata`, `lookup` |
| Q7 | `relay_sw.csv` | `uptime`, `lookup`, `relays` |
| Q8 | `uptime_relay_core.csv` | `uptime`, `relays` |
| Q9 | `uptime_relay.csv` | `lookup` |
| Q10 | `alias_ip.csv` | `uptime` (alias test) |
| Q11 | `write_posts.csv` | `write-test`, `relays` |
| Q12 | `mon_sessions.csv` | `uptime` |
| Q13 | `alias_ipinfo.csv` | `uptime` (alias test) |
| Q14 | `alias_nip11.jsonl` | `uptime` (alias test), `relays` |
| Q15 | `s1.jsonl` | every script that reads posts |
| Q16, Q17 | `requery*_ids.txt`, `list_events2.jsonl` (second run of `export.sh`) | `lookup` |
| Q18 | `key_posts.jsonl` | `families` |
| Q19 | `tweets_compact.csv.gz` | `tweets` |
| Q20, Q21 | `timestamps_enum.csv.gz`, `xvd_run.tsv.gz` | `machines` |

Four queries of `export.sql` have no label because only numbers in the text use them: `outages.csv`,
`paging.csv`, `write_holdings.csv` and `write_checks.csv`.

The extended report (`docs/extended-report.pdf`) refers to its tables and figures by these names:

| Report item | Script | Reads from the data directory | Writes to `results/` |
|---|---|---|---|
| `tab:data` (sample and separate-test rows) | `strata`, `lookup`, `write-test`, `retention` | as below | as below; the database totals are counted in the database |
| Section 4.1, `tab:diff` relay counts, `fig:uptime` | `uptime`, `figdata` | `relays.csv`, `hosting.csv`, `relay_sw.csv`, `uptime_relay_core.csv`, `outages.csv` | `uptime.json`, `fig/uptime_cdf.csv` |
| Appendix B.1, listening time | `uptime` | `mon_sessions.csv.gz` | `uptime.json`, `listening_by_relay.csv` |
| Appendix B.1, paging after a reconnect | `export.sql` | | `paging.csv` in the data directory, one row |
| Appendix B.3, `tab:alias` | `uptime`, `strata`, `lookup` | `alias_ip.csv`, `alias_ipinfo.csv`, `alias_nip11.jsonl`, `s_sight.csv`, `requery*_result.json` | `uptime.json` (`aliases`), `merged` in `strata.json` and `lookup.json` |
| Appendix B.4, the six template rules | `template-rules` | `s1.jsonl.gz` | `template_rules.json` |
| `tab:compare`, `tab:olddef`, `tab:analysis` | `strata` | `s1.jsonl.gz`, `relays.csv`, `sight_core.csv`, `keys_hist.csv`, `hosting.csv`, `text_flags.jsonl` | `strata.json` |
| `fig:copies`, `fig:removal` | `strata`, `figdata` | the same | `strata_curves.json`, `fig/copies_cdf.csv`, `fig/removal_relays.csv` |
| `tab:lookup`, look-up column of `tab:cache` | `lookup` | `s1.jsonl.gz`, `relays.csv`, `hosting.csv`, `relay_sw.csv`, `uptime_relay.csv`, `requery*_ids.txt`, `requery*_result.json`, `list_events2.jsonl`, `text_flags.jsonl` | `lookup.json` |
| `tab:write` | `write-test` | `write_posts.csv`, `write_holdings.csv`, `write_checks.csv` | `write_test.json` |
| Section 5.3, retention | `retention` | `cohort-day0.txt`, `retention-DATE.jsonl`, `oldest-DATE-merged.jsonl` | `retention.json` |
| `tab:families` | `families` | `s1.jsonl.gz`, `relays.csv`, `keys_fresh100.csv`, `keys_hist.csv`, `key_posts*.jsonl` | `families.json` |
| `fig:daily`, `fig:halfyear` | `families`, `figdata` | the same | `fresh_daily_by_family.csv`, `old_by_halfyear_family.csv`, `fig/daily_family.csv`, `fig/halfyear_mix.csv` |
| `tab:tweets` | `tweets` | `s1.jsonl.gz`, `relays.csv`, `sight_core.csv`, `tweets_compact*.csv.gz` | `tweets.json` |
| `tab:roles`, shares of `tab:cache` | `machines` | `s1.jsonl.gz`, `relays.csv`, `keys_fresh100.csv`, `timestamps_enum.csv.gz`, `xvd_run.tsv.gz` | `machines.json` |
| `tab:decomp`, `tab:profile`, `tab:relayclass` | `relays` | `s1.jsonl.gz`, `relays.csv`, `sight_core.csv`, `relay_sw.csv`, `uptime_relay_core.csv`, `alias_nip11.jsonl`, `write_posts.csv` | `relays.json`, `relay_classes.csv` |
| `fig:relaymix` | `relays`, `figdata` | the same | `fig/relay_mix.csv` |

`tab:claims`, `tab:roadmap` and `tab:plan` hold no measured numbers. The committed `results/` are the output of a
run on the project's data: 424,443 fresh and 766,309 old posts in the sample.

**Checked on the real database.** On 8 December 2026 both export scripts were run on the 190 GB census database and
every script on their output (with the collector files of step 3, which cannot be made again). The second run of
`export.sh` gave the same ids as on 1 December, byte for byte, and the same 663 relay lists. Seven of the
twelve JSON result files and all figure files but `removal_networks.csv` were identical to the committed ones
(`relay_classes.csv` moved with `relays.json`).
`uptime.json`, `strata.json`, `strata_curves.json`, `lookup.json` and `relays.json` moved only where they use the relay tables
(`relays`, `latest_relay_ip`, `ip_info`, `latest_snapshot`): these hold the latest state and the prober still runs,
so a later export has more hostnames and newer relay documents. The committed results use the relay tables as
exported on 1 December 2026. One value moved for another reason: `keys_estimate` of all fresh posts in `strata.json`
and `relays.json`, 3,498,917 against 3,498,916, because eight keys posted in the last minute before the end point of
the export and the per-key totals of 1 December did not hold those posts yet. Of the relay-table changes the largest
is the class of 19 hostnames, which moves shares in `relays.json` by up to 1.1 points; the network curves of
`removal_networks.csv` move by up to 0.3 points. The export took about two hours (64 minutes for `export.sh`, 53 for `export-types.sh`).

## What is not in the repository

- **The census database** (190 GB of SQLite). `src/main/resources/schema.sql` describes it.
- **The data directory.** The 1-in-100 sample (`s1.jsonl.gz`) and the key extracts hold the text of posts and the
  public keys of third parties. The sample is available on request.
- **Exploratory side analyses** that the report mentions but does not build a table on: clustering of relays,
  bootstrap intervals, hand labelling of posts, and look-ups on the web. Numbers in the text that come from
  them are not reproduced here.

`results/` holds aggregates only: no post text, and no public keys other than the first 12 hex characters of the
four bulk publishers the report names.

## The two collectors that contact relays

Everything above works offline. Two modes open connections to public relays. They were run on the dates the
report gives and are kept so that the measurement can be read and repeated, not as part of a reproduction run.

```sh
node lookup.mjs draw                                    # offline: which sampled posts to ask for
sh export.sh census.db data                             # again, on the database machine: their ids
node lookup.mjs collect requery2                        # CONTACTS RELAYS
node retention.mjs scan thresholds relays.txt out.jsonl # CONTACTS RELAYS; `oldest` for the binary search
```

Rules both follow:

- **Read-only.** They send `REQ` and `CLOSE` and nothing else: no `EVENT`, no `AUTH`.
- **One connection per relay,** closed when that relay is done; 40 relays at a time (30 for `oldest`).
- **Small queries.** The look-up asks for known ids in batches of 100 with `limit: 100`, 200 ms apart, and stops
  at the first batch a relay does not answer. Every retention query has `limit: 1`: eight queries per relay for
  `thresholds`, under twenty for `oldest`.
- **Timeouts instead of retries.** A relay that does not answer in time is recorded as such; the scripts never retry.
  After each `oldest` scan it was run once more over the relays that had failed (198 on 1 December) and the two
  passes were merged: these are the `-merged` files that the analysis reads.

They do not read a relay's NIP-11 limits first; the batch size and limits above were chosen to stay under the
limits relays commonly advertise. The write test is not here: it is the `mirror-scan` command of the main tool,
with its own rules in the top-level README.
