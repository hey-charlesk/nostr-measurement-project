package cs440.nostrmeasure

import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.discovery.Discovery
import cs440.nostrmeasure.geo.Geo
import cs440.nostrmeasure.mirror.MirrorScan
import cs440.nostrmeasure.monitor.Monitor
import cs440.nostrmeasure.monitor.MonitorConfig
import cs440.nostrmeasure.nostr.Nip11
import cs440.nostrmeasure.nostr.RelayUrl
import cs440.nostrmeasure.probe.Prober
import cs440.nostrmeasure.report.Report
import kotlinx.coroutines.runBlocking
import kotlin.system.exitProcess

private const val USAGE = """nostr-measure <command> [--flag=value ...]

  discover   [--nip11=true] [--all]            NIP-66 relay discovery + NIP-11 info documents
  geo                                            resolve relay hosts, map IPs to AS/country (ip-api)
  probe      [--relay=wss://..] [--interval=15]  availability probe of every known relay; --interval loops forever
  monitor    [--kinds=all|1,7,..] [--relays=N] [--minutes=M] [--backfill-hours=H] [--grow=false] [--heartbeat=FILE]
                                                 stay connected to every relay, store each unique event once and the
                                                 time each relay served it; reconnects and backfills gaps forever
  mirror-scan plan|send|check|show [--scan=NAME] [--seed=N] [--limit=10] [--interval-ms=1000] [--round=LABEL]
                                                 the write test. plan: shuffle every relay and assign one note each;
                                                 send: publish the next --limit planned notes, one relay each;
                                                 check: ask every relay that answered the latest probe tick which
                                                 notes it holds; show: per-note results
  status                                         relay inventory, latest probe tick, monitor totals
  nip11      <wss://relay>                       print one relay's NIP-11 document (parsed)

Environment: NOSTR_MEASURE_DB (default data/nostr-measure.db), NOSTR_MEASURE_CONTACT (goes in the User-Agent).
"""

fun main(args: Array<String>) {
    if (args.isEmpty() || args[0] == "help" || args[0] == "--help") { print(USAGE); return }
    val cmd = args[0]
    val positional = args.drop(1).filter { !it.startsWith("--") }
    val flags = args.drop(1).filter { it.startsWith("--") }.associate {
        val kv = it.removePrefix("--"); kv.substringBefore('=') to (if (kv.contains('=')) kv.substringAfter('=') else "true")
    }
    fun flag(name: String): String? = flags[name]
    fun int(name: String, default: Int) = flag(name)?.toIntOrNull() ?: default

    val code = try {
        runBlocking {
            when (cmd) {
                "nip11" -> {
                    val url = positional.firstOrNull() ?: flag("relay") ?: error("usage: nip11 <wss://relay>")
                    val info = Nip11.fetch(Http.http, RelayUrl.normalize(url) ?: url)
                    println(info.copy(rawJson = null))
                    println(info.rawJson ?: "(no document: ${info.error})")
                    0
                }
                "discover" -> Db(Config.dbPath).use { db ->
                    val s = Discovery(db).run(fetchNip11 = flag("nip11") != "false", nip11All = flag("all") == "true")
                    println("sources: ${s.perSource}; urls: ${s.totalUrls}; new relays: ${s.newRelays}; nip11 ok: ${s.nip11Ok}/${s.nip11Fetched}")
                    0
                }
                "probe" -> Db(Config.dbPath).use { db ->
                    val relay = flag("relay")?.let { RelayUrl.normalize(it) ?: error("bad relay url") }
                    if (relay != null) db.tx { c -> db.relayId(c, relay) }
                    val prober = Prober(db)
                    val interval = flag("interval")?.removeSuffix("m")?.toIntOrNull()
                    if (interval != null) prober.loop(interval, relay)
                    else {
                        val s = prober.tick(prober.loadRelays(relay))
                        println("tick ${s.ts}: ${s.wsOk}/${s.total} sockets opened, ${s.eoseOk} answered; by outcome: ${s.byClass}; connect p50/p95 ${s.connectP50}/${s.connectP95} ms; eose p50/p95 ${s.eoseP50}/${s.eoseP95} ms; ${s.durationMs / 1000}s")
                    }
                    0
                }
                "geo" -> Db(Config.dbPath).use { db ->
                    val s = Geo(db).run()
                    println("relays ${s.relays}, resolved ${s.resolved}, ips looked up ${s.ipsLookedUp}, failures ${s.ipFailures}")
                    0
                }
                "monitor" -> Db(Config.dbPath).use { db ->
                    val cfg = MonitorConfig(
                        kinds = if (flag("kinds") == null) MonitorConfig().kinds else Monitor.parseKinds(flag("kinds")),
                        maxRelays = flag("relays")?.toIntOrNull() ?: Int.MAX_VALUE,
                        runForMs = flag("minutes")?.toLongOrNull()?.let { it * 60_000 },
                        initialBackfillSec = (flag("backfill-hours")?.toLongOrNull() ?: 0L) * 3600,
                        grow = flag("grow") != "false",
                        heartbeatFile = flag("heartbeat") ?: Config.heartbeatFile,
                    )
                    if (db.read { c -> db.relays(c) }.isEmpty()) {
                        System.err.println("no relays known yet; running discovery first")
                        Discovery(db).run()
                    }
                    Monitor(db, cfg).run()
                    0
                }
                "mirror-scan" -> Db(Config.dbPath).use { db ->
                    val scan = flag("scan") ?: MirrorScan.DEFAULT_SCAN
                    val ms = MirrorScan(db)
                    when (positional.firstOrNull()) {
                        "plan" -> {
                            val s = ms.plan(scan, flag("seed")?.toLongOrNull() ?: System.currentTimeMillis())
                            println("scan '${s.scan}'${if (s.alreadyPlanned) " (already planned)" else ""}: ${s.relays} relays, seed ${s.seed}, key ${s.pubkey}")
                        }
                        "send" -> {
                            val s = ms.send(scan, int("limit", 10), flag("interval-ms")?.toLongOrNull() ?: 1000L)
                            println("send '${s.scan}': ${s.attempted} attempted, ${s.connected} connected, ${s.acked} answered, ${s.accepted} accepted, ${s.readBack} read back")
                        }
                        "check" -> {
                            val s = ms.check(scan, flag("round") ?: error("usage: mirror-scan check --round=LABEL"))
                            println("check '${s.scan}' round ${s.round}: ${s.notes} notes, ${s.relaysAnswered}/${s.relaysAsked} relays answered, ${s.holdings} holdings")
                        }
                        "show" -> print(ms.show(scan))
                        else -> error("usage: mirror-scan plan|send|check|show")
                    }
                    0
                }
                "status" -> Db(Config.dbPath).use { db ->
                    print(Report(db).inventory()); print(Report(db).latestTick()); print(Report(db).monitor())
                    0
                }
                else -> { System.err.println("unknown command '$cmd'\n"); print(USAGE); 2 }
            }
        }
    } catch (e: Exception) {
        System.err.println("error: ${e.message}")
        1
    }
    Http.shutdown()
    exitProcess(code)
}
