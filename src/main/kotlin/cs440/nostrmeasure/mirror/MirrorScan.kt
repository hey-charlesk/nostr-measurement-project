package cs440.nostrmeasure.mirror

import cs440.nostrmeasure.Config
import cs440.nostrmeasure.Http
import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.getIntOrNull
import cs440.nostrmeasure.db.mapRows
import cs440.nostrmeasure.db.nowSec
import cs440.nostrmeasure.nostr.ErrorClass
import cs440.nostrmeasure.nostr.Filter
import cs440.nostrmeasure.nostr.Kinds
import cs440.nostrmeasure.nostr.PublishResult
import cs440.nostrmeasure.nostr.RelayConn
import cs440.nostrmeasure.nostr.Signer
import cs440.nostrmeasure.nostr.hexToBytes
import cs440.nostrmeasure.nostr.sha256
import cs440.nostrmeasure.nostr.toHex
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import okhttp3.OkHttpClient
import java.io.File
import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermissions
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

private val log = KotlinLogging.logger {}

object Pokedex {
    val names: List<String> by lazy {
        val text = Pokedex::class.java.getResource("/pokedex.txt")?.readText() ?: error("pokedex.txt missing")
        text.lines().filter { it.isNotBlank() }
    }
}

data class PlannedPost(val attempt: Int, val relayId: Long, val url: String, val relayHash: String, val dexNo: Int, val shiny: Boolean, val content: String)
data class PlanSummary(val scan: String, val relays: Int, val pubkey: String, val seed: Long, val alreadyPlanned: Boolean)
data class SendSummary(val scan: String, val attempted: Int, val connected: Int, val acked: Int, val accepted: Int, val readBack: Int)
data class CheckSummary(val scan: String, val round: String, val notes: Int, val relaysAsked: Int, val relaysAnswered: Int, val holdings: Int)

class MirrorScan(
    private val db: Db,
    private val client: OkHttpClient = Http.ws,
    private val keyFile: File = File(Config.scanKeyPath),
    private val readbackDelayMs: Long = 2_000,
) {

    // One relay per attempt in shuffled order. The whole order is stored before anything is sent,
    // so a scan interrupted half-way resumes with the same relay-to-Pokémon assignment.
    fun plan(scan: String, seed: Long): PlanSummary {
        val secret = loadOrCreateKey()
        val pubkey = Signer.pubkey(secret)
        val existing = db.read { c ->
            c.prepareStatement("SELECT relays, seed FROM scan_meta WHERE scan = ?").use { ps ->
                ps.setString(1, scan)
                ps.executeQuery().use { rs -> if (rs.next()) Pair(rs.getInt(1), rs.getLong(2)) else null }
            }
        }
        if (existing != null) return PlanSummary(scan, existing.first, pubkey, existing.second, alreadyPlanned = true)

        val relays = db.read { c -> db.relays(c, "WHERE flags IS NULL") }
        val posts = assign(relays, seed)
        db.tx { c ->
            c.prepareStatement("INSERT INTO scan_meta(scan, seed, pubkey, planned_at, relays) VALUES(?,?,?,?,?)").use { ps ->
                ps.setString(1, scan); ps.setLong(2, seed); ps.setString(3, pubkey); ps.setLong(4, nowSec()); ps.setInt(5, posts.size)
                ps.executeUpdate()
            }
            c.prepareStatement("INSERT INTO scan_posts(scan, attempt, relay_id, relay_hash, dex_no, shiny, content) VALUES(?,?,?,?,?,?,?)").use { ps ->
                for (p in posts) {
                    ps.setString(1, scan); ps.setInt(2, p.attempt); ps.setLong(3, p.relayId); ps.setString(4, p.relayHash)
                    ps.setInt(5, p.dexNo); ps.setInt(6, if (p.shiny) 1 else 0); ps.setString(7, p.content); ps.addBatch()
                }
                ps.executeBatch()
            }
        }
        return PlanSummary(scan, posts.size, pubkey, seed, alreadyPlanned = false)
    }

    suspend fun send(scan: String, limit: Int, intervalMs: Long): SendSummary {
        val secret = loadOrCreateKey()
        val pending = db.read { c ->
            c.prepareStatement(
                "SELECT p.attempt, p.relay_id, r.url, p.relay_hash, p.dex_no, p.shiny, p.content FROM scan_posts p JOIN relays r ON r.id = p.relay_id " +
                    "WHERE p.scan = ? AND p.sent_ms IS NULL ORDER BY p.attempt LIMIT ?",
            ).use { ps ->
                ps.setString(1, scan); ps.setInt(2, limit)
                ps.executeQuery().mapRows { PlannedPost(it.getInt(1), it.getLong(2), it.getString(3), it.getString(4), it.getInt(5), it.getInt(6) == 1, it.getString(7)) }
            }
        }
        val connected = AtomicInteger(); val acked = AtomicInteger(); val accepted = AtomicInteger(); val readBack = AtomicInteger()
        coroutineScope {
            pending.forEachIndexed { i, post ->
                if (i > 0) delay(intervalMs)
                launch {
                    val o = sendOne(scan, secret, post)
                    if (o.connected) connected.incrementAndGet()
                    if (o.acked) acked.incrementAndGet()
                    if (o.accepted) accepted.incrementAndGet()
                    if (o.readBack) readBack.incrementAndGet()
                    log.info { "#${post.attempt} ${post.url}: ${o.note}" }
                }
            }
        }
        return SendSummary(scan, pending.size, connected.get(), acked.get(), accepted.get(), readBack.get())
    }

    private data class Outcome(val connected: Boolean, val acked: Boolean, val accepted: Boolean, val readBack: Boolean, val note: String)

    private suspend fun sendOne(scan: String, secret: ByteArray, post: PlannedPost): Outcome {
        val conn = RelayConn(client, post.url)
        try {
            val cr = conn.connect(10_000)
            if (!cr.ok) {
                update(scan, post.attempt, "sent_ms = ?, connect_class = ?", System.currentTimeMillis(), cr.error.name)
                return Outcome(false, false, false, false, cr.error.name)
            }
            val ev = Signer.sign(secret, nowSec(), Kinds.NOTE, emptyList(), post.content)
            update(scan, post.attempt, "event_id = ?, created_at = ?, sent_ms = ?, connect_class = ?", ev.id, ev.createdAt, System.currentTimeMillis(), ErrorClass.OK.name)
            var pr = conn.publish(ev, 10_000)
            if (pr.acked && !pr.accepted && pr.message?.startsWith("auth-required") == true) {
                val auth = authenticate(conn, secret, post.url)
                recordAuth(scan, post.attempt, pr.message, auth)
                if (auth?.accepted == true) pr = conn.publish(ev, 10_000)
            }
            if (!pr.acked) {
                update(scan, post.attempt, "ok_message = ?", pr.error.name)
                return Outcome(true, false, false, false, pr.error.name)
            }
            // Some relays answer OK and then drop the event, so ask the same relay for it back.
            var held = false
            if (pr.accepted) {
                delay(readbackDelayMs)
                held = conn.req(Filter.ids(listOf(ev.id)).limit(1).build(), 10_000).events.any { it.id == ev.id }
            }
            update(scan, post.attempt, "ack_ms = ?, accepted = ?, ok_message = ?, readback = ?", pr.ackMs, if (pr.accepted) 1 else 0, pr.message, if (held) 1 else 0)
            return Outcome(true, true, pr.accepted, held, if (pr.accepted) "accepted, read back=$held" else "rejected: ${pr.message}")
        } finally {
            conn.cancel()
        }
    }

    // NIP-42: sign the relay's challenge with the project key. Null when the relay asked for auth but sent no challenge.
    private suspend fun authenticate(conn: RelayConn, secret: ByteArray, url: String): PublishResult? {
        val challenge = conn.authChallenge ?: return null
        val ev = Signer.sign(secret, nowSec(), Kinds.CLIENT_AUTH, listOf(listOf("relay", url), listOf("challenge", challenge)), "")
        return conn.authenticate(ev, 10_000)
    }

    private fun recordAuth(scan: String, attempt: Int, firstMessage: String?, auth: PublishResult?) = db.tx { c ->
        c.prepareStatement("INSERT OR REPLACE INTO scan_auth(scan, attempt, first_message, auth_ok, auth_message) VALUES(?,?,?,?,?)").use { ps ->
            ps.setString(1, scan); ps.setInt(2, attempt); ps.setString(3, firstMessage)
            ps.setObject(4, auth?.let { if (it.accepted) 1 else 0 })
            ps.setString(5, if (auth == null) "no challenge" else auth.message ?: auth.error.name)
            ps.executeUpdate()
        }
    }

    private fun update(scan: String, attempt: Int, set: String, vararg values: Any?) = db.tx { c ->
        c.prepareStatement("UPDATE scan_posts SET $set WHERE scan = ? AND attempt = ?").use { ps ->
            values.forEachIndexed { i, v -> ps.setObject(i + 1, v) }
            ps.setString(values.size + 1, scan); ps.setInt(values.size + 2, attempt)
            ps.executeUpdate()
        }
    }

    // Storage truth: ask every relay that answered the latest probe which scan notes it holds.
    suspend fun check(scan: String, round: String, concurrency: Int = Config.replicateConcurrency): CheckSummary {
        val ids = db.read { c ->
            c.prepareStatement("SELECT event_id FROM scan_posts WHERE scan = ? AND event_id IS NOT NULL ORDER BY attempt").use { ps ->
                ps.setString(1, scan); ps.executeQuery().mapRows { it.getString(1) }
            }
        }
        require(ids.isNotEmpty()) { "scan '$scan' has sent nothing yet" }
        val cands = candidates()
        val answered = AtomicInteger(); val holdings = AtomicInteger()
        coroutineScope {
            val sem = Semaphore(concurrency)
            for (cand in cands) launch {
                sem.withPermit {
                    val (status, found) = checkOne(cand, ids)
                    if (status == "done") answered.incrementAndGet()
                    holdings.addAndGet(found.size)
                    db.tx { c ->
                        c.prepareStatement("INSERT OR REPLACE INTO scan_checks(scan, round, relay_id, ts, status, hits) VALUES(?,?,?,?,?,?)").use { ps ->
                            ps.setString(1, scan); ps.setString(2, round); ps.setLong(3, cand.relayId); ps.setLong(4, nowSec())
                            ps.setString(5, status); ps.setInt(6, found.size); ps.executeUpdate()
                        }
                        c.prepareStatement("INSERT OR IGNORE INTO scan_holdings(scan, round, event_id, relay_id) VALUES(?,?,?,?)").use { ps ->
                            for (id in found) { ps.setString(1, scan); ps.setString(2, round); ps.setString(3, id); ps.setLong(4, cand.relayId); ps.addBatch() }
                            ps.executeBatch()
                        }
                    }
                }
            }
        }
        return CheckSummary(scan, round, ids.size, cands.size, answered.get(), holdings.get())
    }

    private data class Candidate(val relayId: Long, val url: String, val maxLimit: Int?)

    private fun candidates(): List<Candidate> = db.read { c ->
        c.createStatement().use { st ->
            st.executeQuery(
                "SELECT r.id, r.url, s.max_limit FROM latest_probe p JOIN relays r ON r.id = p.relay_id " +
                    "LEFT JOIN latest_snapshot s ON s.relay_id = r.id WHERE p.eose_ok = 1 AND r.flags IS NULL ORDER BY r.id",
            ).mapRows { Candidate(it.getLong(1), it.getString(2), it.getIntOrNull("max_limit")) }
        }
    }

    private suspend fun checkOne(cand: Candidate, ids: List<String>): Pair<String, Set<String>> {
        val found = HashSet<String>()
        val batchSize = minOf(Config.replicateDefaultBatch, cand.maxLimit ?: Config.replicateDefaultBatch).coerceAtLeast(1)
        val conn = RelayConn(client, cand.url)
        try {
            val cr = conn.connect(10_000)
            if (!cr.ok) return Pair(cr.error.name, found)
            for ((i, batch) in ids.chunked(batchSize).withIndex()) {
                if (i > 0) delay(Config.replicateInterBatchMs)
                val rr = conn.req(Filter.ids(batch).limit(batch.size).build(), Config.replicateEoseTimeoutMs)
                val wanted = batch.toHashSet()
                found.addAll(rr.events.map { it.id }.filter { it in wanted })
                if (!rr.ok) return Pair(rr.error.name, found)
            }
            return Pair("done", found)
        } finally {
            conn.cancel()
        }
    }

    // Per-note table: where it went, what the relay said, and how many other relays produced it.
    fun show(scan: String): String = db.read { c ->
        val sb = StringBuilder()
        val sightings = c.prepareStatement("SELECT COUNT(*) FROM mon_sightings s JOIN mon_events e ON e.eid = s.eid WHERE e.id = ?")
        val held = c.prepareStatement("SELECT round, COUNT(*) FROM scan_holdings WHERE scan = ? AND event_id = ? GROUP BY round ORDER BY round")
        c.prepareStatement(
            "SELECT p.attempt, r.url, p.content, p.event_id, p.sent_ms, p.connect_class, p.accepted, p.ok_message, p.readback " +
                "FROM scan_posts p JOIN relays r ON r.id = p.relay_id WHERE p.scan = ? AND p.sent_ms IS NOT NULL ORDER BY p.attempt",
        ).use { ps ->
            ps.setString(1, scan)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    val id = rs.getString(4)
                    val result = when {
                        id == null -> rs.getString(6)
                        rs.getObject(7) == null -> rs.getString(8) ?: "no OK"
                        rs.getInt(7) == 1 -> "accepted, read back=${rs.getInt(9) == 1}"
                        else -> "rejected: ${rs.getString(8)}"
                    }
                    sb.append("#${rs.getInt(1)} ${rs.getString(2)}\n  ${rs.getString(3)}\n  $result\n")
                    if (id == null) continue
                    sightings.setBytes(1, id.hexToBytes())
                    val streamed = sightings.executeQuery().use { s -> s.next(); s.getInt(1) }
                    held.setString(1, scan); held.setString(2, id)
                    val rounds = held.executeQuery().mapRows { "${it.getString(1)}=${it.getInt(2)}" }
                    sb.append("  event $id\n  relays that streamed it to the monitor: $streamed; relays holding it by round: ${rounds.ifEmpty { listOf("not checked") }.joinToString(", ")}\n")
                }
            }
        }
        sightings.close(); held.close()
        sb.toString().ifEmpty { "scan '$scan' has sent nothing yet\n" }
    }

    private fun loadOrCreateKey(): ByteArray {
        if (keyFile.exists()) return keyFile.readText().trim().hexToBytes()
        val secret = Signer.newSecret()
        keyFile.absoluteFile.parentFile?.mkdirs()
        keyFile.writeText(secret.toHex() + "\n")
        try { Files.setPosixFilePermissions(keyFile.toPath(), PosixFilePermissions.fromString("rw-------")) } catch (_: UnsupportedOperationException) {}
        return secret
    }

    companion object {
        const val DEFAULT_SCAN = "pokedex-1"

        fun assign(relays: List<Pair<Long, String>>, seed: Long): List<PlannedPost> {
            val dex = Pokedex.names
            require(relays.size <= dex.size * 2) { "${relays.size} relays exceed the ${dex.size * 2} distinct posts available" }
            val hashes = relayHashes(relays.map { it.second })
            return relays.shuffled(Random(seed)).mapIndexed { i, (relayId, url) ->
                val dexNo = i % dex.size + 1
                val shiny = i >= dex.size
                val hash = hashes.getValue(url)
                PlannedPost(i + 1, relayId, url, hash, dexNo, shiny, content(hash, dexNo, dex[dexNo - 1], shiny))
            }
        }

        fun content(relayHash: String, dexNo: Int, name: String, shiny: Boolean): String =
            "Relay ID:$relayHash You have captured: ${if (shiny) "Shiny " else ""}#${"%04d".format(dexNo)} $name"

        // First 6 hex chars of SHA-256(url), widened to 8 for any relays that collide at 6.
        fun relayHashes(urls: List<String>): Map<String, String> {
            val full = urls.associateWith { sha256(it.toByteArray(Charsets.UTF_8)).toHex() }
            val crowded = full.values.groupingBy { it.take(6) }.eachCount().filterValues { it > 1 }.keys
            return full.mapValues { (_, h) -> if (h.take(6) in crowded) h.take(8) else h.take(6) }
        }
    }
}
