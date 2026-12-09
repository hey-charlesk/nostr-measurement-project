package cs440.nostrmeasure.monitor

import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.getLongOrNull
import cs440.nostrmeasure.nostr.ErrorClass
import cs440.nostrmeasure.nostr.Filter
import cs440.nostrmeasure.nostr.LiveHandle
import cs440.nostrmeasure.nostr.RelayConn
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

private val log = KotlinLogging.logger {}

class Sighting(val relayId: Long, val sessionId: Long, val ev: cs440.nostrmeasure.nostr.Event, val raw: String, val seenMs: Long, val live: Boolean)

// Keeps one relay connected forever: connect, open the firehose, backfill the gap since the
// last session, then sit on the live stream until the socket dies. Every attempt is a row in
// mon_sessions, so connection history doubles as a continuous availability record.
class RelayWorker(
    val relayId: Long,
    val url: String,
    private val db: Db,
    private val client: OkHttpClient,
    private val cfg: MonitorConfig,
    private val monitor: Monitor,
) {
    private var consecutiveFailures = 0
    // Set after a session died for lack of a pong: this relay gets the pingless client from then on.
     private var pingless = false
    @Volatile var connected = false
        private set
    @Volatile var live = false
        private set

    private data class State(val lastCreatedAt: Long?, val skipUntilMs: Long?, val lastSeenMs: Long?)
    private data class Outcome(val error: ErrorClass, val livedMs: Long)

    suspend fun run() {
        while (currentCoroutineContext().isActive) {
            val state = loadState()
            val now = System.currentTimeMillis()
            if (state.skipUntilMs != null && state.skipUntilMs > now) {
                delay(minOf(state.skipUntilMs - now, 3_600_000))
                continue
            }
            val outcome = try { session(state) } catch (e: Exception) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                log.warn { "$url: session crashed: ${e.message}" }
                Outcome(ErrorClass.CONNECT_ERROR, 0)
            }
            delay(nextDelay(outcome))
        }
    }

    private suspend fun session(state: State): Outcome {
        val startedMs = System.currentTimeMillis()
        val sessionId = db.tx { c ->
            c.prepareStatement("INSERT INTO mon_sessions(relay_id, started_ms) VALUES(?,?)").use { ps ->
                ps.setLong(1, relayId); ps.setLong(2, startedMs); ps.executeUpdate()
            }
            c.createStatement().use { st -> st.executeQuery("SELECT last_insert_rowid()").use { rs -> rs.next(); rs.getLong(1) } }
        }
        monitor.stats.sessionsStarted.incrementAndGet()
        val conn = RelayConn(if (pingless) monitor.pinglessClient else client, url)
        val lastFrameMs = java.util.concurrent.atomic.AtomicLong(startedMs)
        val messages = AtomicInteger()
        conn.frameListener = { type, msg ->
            if (messages.incrementAndGet() <= cfg.maxMessagesPerSession) recordMessage(sessionId, type, msg)
        }
        var handle: LiveHandle? = null
        var httpStatus: Int? = null
        var ended = false
        fun finish(error: ErrorClass, message: String?): Outcome {
            ended = true
            endSession(sessionId, error, message, httpStatus, conn.closeCode, handle)
            return Outcome(error, System.currentTimeMillis() - startedMs)
        }
        try {
            val cr = conn.connect(cfg.connectTimeoutMs)
            httpStatus = cr.httpStatus
            if (!cr.ok) return finish(cr.error, cr.message)
            connected = true
            monitor.stats.connected.incrementAndGet()
            db.tx { c ->
                c.prepareStatement("UPDATE mon_sessions SET connected_ms = ?, http_status = ?, server_header = ? WHERE id = ?").use { ps ->
                    ps.setLong(1, System.currentTimeMillis()); ps.setObject(2, cr.httpStatus); ps.setString(3, conn.serverHeader); ps.setLong(4, sessionId)
                    ps.executeUpdate()
                }
            }
            val pageLimit = minOf(cfg.liveLimit, monitor.maxLimitFor(relayId) ?: cfg.liveLimit).coerceAtLeast(1)
            // A quick reconnect only needs enough stored events to find the edge of the gap; the
            // backfill pages cover the rest. Asking for 500 on every 10-minute cycle wastes relay egress.
            val recent = state.lastSeenMs != null && startedMs - state.lastSeenMs < cfg.recentGapMs
            val limit = if (recent) minOf(pageLimit, cfg.reconnectLimit) else pageLimit
            val h = conn.startLive(filter(limit, since = null, until = null)) { ev, raw, seenMs, stored ->
                lastFrameMs.set(seenMs)
                monitor.enqueue(Sighting(relayId, sessionId, ev, raw, seenMs, live = !stored))
            } ?: return finish(ErrorClass.NOT_CONNECTED, "socket closed before REQ")
            handle = h

            // A relay that streams events but never says EOSE is kept (its stored/live split is lost);
            // a silent one is a failure. A CLOSED before EOSE ends the session with its reason.
            val storedCount = h.awaitEose(cfg.eoseTimeoutMs)
            if (storedCount == null && h.ended) {
                val end = h.awaitEnd()
                return finish(end.error, end.message)
            }
            if (storedCount == null && h.storedEvents == 0) {
                h.stop()
                return finish(ErrorClass.EOSE_TIMEOUT, "no EOSE within ${cfg.eoseTimeoutMs}ms")
            }
            live = true
            monitor.stats.live.incrementAndGet()
            db.tx { c ->
                c.prepareStatement("UPDATE mon_sessions SET eose_ms = ?, stored_events = ? WHERE id = ?").use { ps ->
                    ps.setLong(1, System.currentTimeMillis()); ps.setInt(2, h.storedEvents); ps.setLong(3, sessionId); ps.executeUpdate()
                }
            }

            val since = when {
                state.lastCreatedAt != null -> state.lastCreatedAt - cfg.backfillOverlapSec
                cfg.initialBackfillSec > 0 -> startedMs / 1000 - cfg.initialBackfillSec
                else -> null
            }
            if (since != null && (storedCount ?: 0) >= limit && h.oldestStoredCreatedAt > since) {
                backfill(conn, sessionId, since, h.oldestStoredCreatedAt - 1, pageLimit)
            }

            // Idle watchdog: a socket that has been silent for idleReconnectMs is cycled so a dead
            // TCP path cannot masquerade as a quiet relay.
            while (true) {
                val end = withTimeoutOrNull(cfg.idleReconnectMs / 4) { h.awaitEnd() }
                if (end != null) {
                    if (cfg.pingFallback && end.message?.contains("pong") == true && !pingless) {
                        pingless = true
                        log.info { "$url: no pong; switching to the pingless client" }
                    }
                    return finish(end.error, end.message)
                }
                if (System.currentTimeMillis() - lastFrameMs.get() >= cfg.idleReconnectMs) {
                    h.stop()
                    return finish(ErrorClass.STOPPED, "idle for ${cfg.idleReconnectMs / 3_600_000}h; cycling")
                }
            }
        } finally {
            if (live) { live = false; monitor.stats.live.decrementAndGet() }
            if (connected) { connected = false; monitor.stats.connected.decrementAndGet() }
            conn.cancel()
            if (!ended) finish(ErrorClass.STOPPED, null)
        }
    }

    // Page backwards through [since, until] with the relay's own limit; one REQ in flight.
    private suspend fun backfill(conn: RelayConn, sessionId: Long, since: Long, untilStart: Long, limit: Int) {
        var until = untilStart
        var pages = 0
        var events = 0
        var truncated = false
        while (true) {
            if (pages >= cfg.backfillPages) { truncated = true; break }
            val rr = conn.req(filter(limit, since, until), cfg.reqTimeoutMs, keepRaw = true)
            pages++
            val seenMs = System.currentTimeMillis()
            rr.events.forEachIndexed { i, ev ->
                monitor.enqueue(Sighting(relayId, sessionId, ev, rr.raws.getOrElse(i) { ev.toJson().toString() }, seenMs, live = false))
            }
            events += rr.events.size
            if (!rr.ok) { truncated = true; break }
            if (rr.rawEvents < limit) break
            val oldest = rr.events.minOfOrNull { it.createdAt } ?: break
            if (oldest - 1 < since || oldest - 1 >= until) break
            until = oldest - 1
            delay(cfg.interPageMs)
        }
        db.tx { c ->
            c.prepareStatement("UPDATE mon_sessions SET backfill_events = ?, backfill_from = ?, backfill_pages = ?, backfill_truncated = ? WHERE id = ?").use { ps ->
                ps.setInt(1, events); ps.setLong(2, since); ps.setInt(3, pages); ps.setInt(4, if (truncated) 1 else 0); ps.setLong(5, sessionId)
                ps.executeUpdate()
            }
        }
        if (events > 0) log.info { "$url: backfilled $events events over $pages pages${if (truncated) " (truncated)" else ""}" }
    }

    private fun filter(limit: Int, since: Long?, until: Long?): org.json.JSONObject {
        val f = Filter().limit(limit)
        cfg.kinds?.let { f.kinds(*it) }
        since?.let { f.since(it) }
        until?.let { f.until(it) }
        return f.build()
    }

    private fun nextDelay(o: Outcome): Long {
        val skip: Pair<Long, String>? = when (o.error) {
            ErrorClass.AUTH_REQUIRED -> cfg.authSkipMs to "auth-required"
            ErrorClass.HTTP_4XX -> cfg.notWebSocketSkipMs to "http 4xx"
            ErrorClass.REQ_REJECTED -> cfg.reqRejectedSkipMs to "req rejected"
            ErrorClass.RATE_LIMITED -> cfg.rateLimitedSkipMs to "rate-limited"
            else -> null
        }
        if (skip != null) {
            setSkip(System.currentTimeMillis() + skip.first, skip.second)
            consecutiveFailures = 0
            return 0
        }
        if (o.livedMs >= cfg.stableSessionMs) consecutiveFailures = 0 else consecutiveFailures++
        val base = when {
            consecutiveFailures == 0 -> cfg.backoffBaseMs
            consecutiveFailures >= cfg.deadAfterFailures -> cfg.deadRelayRetryMs
            else -> minOf(cfg.backoffCapMs, cfg.backoffBaseMs shl minOf(consecutiveFailures - 1, 20))
        }
        return (base * (0.8 + 0.4 * Random.nextDouble())).toLong()
    }

    private fun loadState(): State = db.read { c ->
        c.prepareStatement("SELECT last_created_at, skip_until_ms, last_seen_ms FROM mon_relay_state WHERE relay_id = ?").use { ps ->
            ps.setLong(1, relayId)
            ps.executeQuery().use { rs -> if (rs.next()) State(rs.getLongOrNull("last_created_at"), rs.getLongOrNull("skip_until_ms"), rs.getLongOrNull("last_seen_ms")) else State(null, null, null) }
        }
    }

    private fun setSkip(untilMs: Long, reason: String) = db.tx { c ->
        c.prepareStatement(
            "INSERT INTO mon_relay_state(relay_id, skip_until_ms, skip_reason) VALUES(?,?,?) " +
                "ON CONFLICT(relay_id) DO UPDATE SET skip_until_ms = excluded.skip_until_ms, skip_reason = excluded.skip_reason",
        ).use { ps -> ps.setLong(1, relayId); ps.setLong(2, untilMs); ps.setString(3, reason); ps.executeUpdate() }
    }

    private fun endSession(sessionId: Long, error: ErrorClass, message: String?, httpStatus: Int?, closeCode: Int?, handle: LiveHandle?) {
        monitor.stats.sessionsEnded.incrementAndGet()
        val msg = listOfNotNull(message, closeCode?.let { "ws close $it" }).joinToString("; ").ifEmpty { null }
        db.tx { c ->
            c.prepareStatement(
                "UPDATE mon_sessions SET ended_ms = ?, end_class = ?, end_msg = ?, http_status = COALESCE(http_status, ?), " +
                    "stored_events = COALESCE(?, stored_events), live_events = COALESCE(?, live_events) WHERE id = ?",
            ).use { ps ->
                ps.setLong(1, System.currentTimeMillis()); ps.setString(2, error.name); ps.setString(3, msg?.take(200)); ps.setObject(4, httpStatus)
                ps.setObject(5, handle?.storedEvents); ps.setObject(6, handle?.liveEvents); ps.setLong(7, sessionId)
                ps.executeUpdate()
            }
        }
    }

    private fun recordMessage(sessionId: Long, type: String, message: String) {
        try {
            db.tx { c ->
                c.prepareStatement("INSERT INTO mon_messages(relay_id, session_id, ts_ms, type, message) VALUES(?,?,?,?,?)").use { ps ->
                    ps.setLong(1, relayId); ps.setLong(2, sessionId); ps.setLong(3, System.currentTimeMillis()); ps.setString(4, type); ps.setString(5, message.take(500))
                    ps.executeUpdate()
                }
            }
        } catch (e: Exception) {
            log.debug { "$url: message not recorded: ${e.message}" }
        }
    }
}
