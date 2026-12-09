package cs440.nostrmeasure.monitor

import cs440.nostrmeasure.Http
import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.mapRows
import cs440.nostrmeasure.db.todayUtc
import cs440.nostrmeasure.discovery.Discovery
import cs440.nostrmeasure.nostr.Event
import cs440.nostrmeasure.nostr.Kinds
import cs440.nostrmeasure.nostr.RelayUrl
import cs440.nostrmeasure.nostr.hostPort
import cs440.nostrmeasure.nostr.looksJunkPath
import cs440.nostrmeasure.probe.Prober
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import java.sql.Connection

private val log = KotlinLogging.logger {}

// Relays the stream names. Every URL is recorded in mon_relay_candidates with mention and
// distinct-author counts, continuously. Adoption is separate and strict: one connection per
// host:port, no generated-looking paths, and only after a probe answers.
class Growth(private val db: Db, private val cfg: MonitorConfig, private val known: (String) -> Boolean) {
    private class Pending(val source: String) { var mentions = 0; var newPubkeys = 0 }

    private val pending = HashMap<String, Pending>()
    // (url, pubkey) pairs already counted, as 64-bit hashes; bounded by distinct pairs seen.
    private val seenPairs = HashSet<Long>()

    // Called by the writer for each newly stored event, inside its batch.
    fun observe(ev: Event) {
        val (urls, source) = when (ev.kind) {
            Kinds.RELAY_LIST -> Kinds.parseRelayList(ev).map { it.url } to "firehose:10002"
            Kinds.NIP66_RELAY -> listOfNotNull(Kinds.nip66RelayUrl(ev)) to "firehose:30166"
            else -> return
        }
        for (u in urls) {
            if (known(u)) continue
            val p = pending.getOrPut(u) { Pending(source) }
            p.mentions++
            if (seenPairs.add((u.hashCode().toLong() shl 32) xor (ev.pubkey.hashCode().toLong() and 0xffffffffL))) p.newPubkeys++
        }
        if (seenPairs.size > 4_000_000) seenPairs.clear()
    }

    // Flush pending counts inside the writer's transaction.
    fun flush(c: Connection) {
        if (pending.isEmpty()) return
        val now = System.currentTimeMillis()
        c.prepareStatement(
            "INSERT INTO mon_relay_candidates(url, source, mentions, pubkeys, first_seen_ms, last_seen_ms) VALUES(?,?,?,?,?,?) " +
                "ON CONFLICT(url) DO UPDATE SET mentions = mentions + excluded.mentions, pubkeys = pubkeys + excluded.pubkeys, last_seen_ms = excluded.last_seen_ms",
        ).use { ps ->
            for ((url, p) in pending) {
                ps.setString(1, url); ps.setString(2, p.source); ps.setInt(3, p.mentions); ps.setInt(4, p.newPubkeys); ps.setLong(5, now); ps.setLong(6, now)
                ps.addBatch()
            }
            ps.executeBatch()
        }
        pending.clear()
    }

    data class Adoption(val considered: Int, val probed: Int, val hostDup: Int, val junk: Int, val adopted: List<Pair<Long, String>>)

    // Probe the strongest unprobed candidates and adopt the ones that answer a REQ.
    suspend fun adopt(): Adoption {
        val now = System.currentTimeMillis()
        val cands = db.read { c ->
            c.prepareStatement(
                "SELECT url FROM mon_relay_candidates WHERE adopted_ms IS NULL AND (probed_ms IS NULL OR probed_ms < ?) " +
                    "AND (pubkeys >= ? OR source = 'firehose:30166') AND url NOT IN (SELECT url FROM relays) ORDER BY pubkeys DESC, mentions DESC LIMIT ?",
            ).use { ps -> ps.setLong(1, now - cfg.growProbeRetryMs); ps.setInt(2, cfg.growMinPubkeys); ps.setInt(3, cfg.growProbeBatch * 10); ps.executeQuery().mapRows { it.getString(1) } }
        }
        if (cands.isEmpty()) return Adoption(0, 0, 0, 0, emptyList())
        val monitored = db.read { c -> db.relays(c, "WHERE flags IS NULL") }.mapTo(HashSet()) { RelayUrl.hostPort(it.second) }
        val toProbe = ArrayList<String>()
        val rejected = ArrayList<Pair<String, String>>()
        for (u in cands) {
            val hp = RelayUrl.hostPort(u)
            when {
                RelayUrl.looksJunkPath(u) -> rejected += u to "JUNK_PATH"
                hp in monitored -> rejected += u to "HOST_DUP"
                toProbe.size < cfg.growProbeBatch -> { toProbe += u; monitored += hp }
            }
        }
        val prober = Prober(db, Http.ws, connectTimeoutMs = cfg.connectTimeoutMs, eoseTimeoutMs = cfg.reqTimeoutMs)
        val results = coroutineScope {
            val sem = Semaphore(50)
            toProbe.map { url -> async { sem.withPermit { url to prober.probeOne(0, url) } } }.awaitAll()
        }
        val ok = results.filter { it.second.eoseOk }.map { it.first }
        val day = todayUtc()
        val adopted = db.tx { c ->
            c.prepareStatement("UPDATE mon_relay_candidates SET probed_ms = ?, probe_class = ?, adopted_ms = ? WHERE url = ?").use { ps ->
                for ((url, r) in results) {
                    ps.setLong(1, now); ps.setString(2, r.errorClass.name); ps.setObject(3, if (r.eoseOk) now else null); ps.setString(4, url); ps.addBatch()
                }
                for ((url, why) in rejected) { ps.setLong(1, now); ps.setString(2, why); ps.setObject(3, null); ps.setString(4, url); ps.addBatch() }
                ps.executeBatch()
            }
            c.prepareStatement("INSERT OR IGNORE INTO relay_sightings(relay_id, source, day) VALUES(?,?,?)").use { ps ->
                ok.map { url ->
                    val id = db.relayId(c, url)
                    ps.setLong(1, id); ps.setString(2, "firehose"); ps.setString(3, day); ps.addBatch()
                    id to url
                }.also { ps.executeBatch() }
            }
        }
        if (adopted.isNotEmpty()) {
            val infos = Discovery(db).fetchNip11All(adopted)
            db.tx { c -> infos.forEach { (id, info) -> Discovery.insertSnapshot(c, id, info) } }
        }
        val hostDup = rejected.count { it.second == "HOST_DUP" }
        val junk = rejected.count { it.second == "JUNK_PATH" }
        log.info {
            "growth: ${cands.size} candidates considered, $hostDup same-host, $junk junk-path, ${results.size} probed, adopted ${adopted.size}: " +
                adopted.take(10).joinToString { it.second } + if (adopted.size > 10) " ..." else ""
        }
        return Adoption(cands.size, results.size, hostDup, junk, adopted)
    }
}
