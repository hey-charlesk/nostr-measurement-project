package cs440.nostrmeasure.monitor

import cs440.nostrmeasure.Http
import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.getIntOrNull
import cs440.nostrmeasure.db.mapRows
import cs440.nostrmeasure.discovery.Discovery
import cs440.nostrmeasure.discovery.RelayInventory
import cs440.nostrmeasure.geo.Geo
import cs440.nostrmeasure.nostr.hexToBytes
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.trySendBlocking
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.OkHttpClient
import java.io.File
import java.sql.Connection
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

private val log = KotlinLogging.logger {}

class MonitorStats {
    val connected = AtomicInteger()
    val live = AtomicInteger()
    val sessionsStarted = AtomicLong()
    val sessionsEnded = AtomicLong()
    val frames = AtomicLong()
    val queued = AtomicInteger()
    val dropped = AtomicLong()
    val sightingsNew = AtomicLong()
    val sightingsDup = AtomicLong()
    val eventsNew = AtomicLong()
    val invalid = AtomicLong()
    val eventsTotal = AtomicLong()
    val sightingsTotal = AtomicLong()
}

// The firehose: one RelayWorker per known relay, one writer draining their sightings into
// SQLite in batches, and a maintenance loop that keeps relay metadata fresh and adopts
// relays the stream itself reveals.
class Monitor(
    private val db: Db,
    private val cfg: MonitorConfig = MonitorConfig(),
    private val client: OkHttpClient = Http.wsLive,
) {
    val stats = MonitorStats()
    val pinglessClient: OkHttpClient = if (client === Http.wsLive) Http.wsLiveNoPing else client
    private val queue = Channel<Sighting>(cfg.queueCapacity)
    private val workers = ConcurrentHashMap<Long, RelayWorker>()
    private val jobs = ConcurrentHashMap<Long, Job>()
    private val maxLimits = ConcurrentHashMap<Long, Int>()
    private val urls: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val growth = Growth(db, cfg) { urls.contains(it) }
    private lateinit var scope: CoroutineScope

    fun enqueue(s: Sighting) {
        stats.frames.incrementAndGet()
        stats.queued.incrementAndGet()
        // Blocks the relay's reader thread when the writer falls behind: TCP backpressure, no loss.
        val r = queue.trySendBlocking(s)
        if (r.isFailure) { stats.queued.decrementAndGet(); stats.dropped.incrementAndGet() }
    }

    fun maxLimitFor(relayId: Long): Int? = maxLimits[relayId]

    suspend fun run() = coroutineScope {
        scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
        stats.eventsTotal.set(db.read { it.count("SELECT COALESCE(MAX(eid), 0) FROM mon_events") })
        stats.sightingsTotal.set(db.read { it.count("SELECT COUNT(*) FROM mon_sightings") })
        refreshMaxLimits()
        val flagged = RelayInventory.flagHostDuplicates(db)
        if (flagged > 0) log.info { "monitor: flagged $flagged path-variant relays (same host:port as an earlier relay); they stay recorded but are not connected" }
        val initial = db.read { c -> db.relays(c, "WHERE flags IS NULL") }.take(cfg.maxRelays)
        log.info { "monitor: starting ${initial.size} relay workers (kinds=${cfg.kinds?.joinToString(",") ?: "all"})" }
        val writer = scope.launch { writerLoop() }
        initial.forEach { (id, url) -> spawn(id, url) }
        val statsJob = scope.launch { statsLoop() }
        val maint = scope.launch { maintenanceLoop() }
        try {
            if (cfg.runForMs != null) delay(cfg.runForMs) else while (isActive) delay(60_000)
        } finally {
            withContext(NonCancellable) {
                log.info { "monitor: stopping ${jobs.size} workers" }
                jobs.values.forEach { it.cancel() }
                maint.cancel(); statsJob.cancel()
                jobs.values.forEach { runCatching { it.join() } }
                writer.cancelAndJoin()
                scope.cancel()
                log.info { "monitor: stopped; events ${stats.eventsTotal.get()}, sightings ${stats.sightingsTotal.get()}" }
            }
        }
    }

    private fun spawn(id: Long, url: String) {
        if (workers.containsKey(id) || workers.size >= cfg.maxRelays) return
        val w = RelayWorker(id, url, db, client, cfg, this)
        workers[id] = w
        urls += url
        jobs[id] = scope.launch { w.run() }
    }

    private fun refreshMaxLimits() = db.read { c ->
        c.createStatement().use { st ->
            st.executeQuery("SELECT relay_id, max_limit FROM latest_snapshot WHERE max_limit IS NOT NULL").mapRows {
                val v = it.getIntOrNull("max_limit"); if (v != null && v > 0) maxLimits[it.getLong(1)] = v
            }
        }
    }

    private val idCache = object : LinkedHashMap<String, Long>(cfg.idCacheSize, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?): Boolean = size > cfg.idCacheSize
    }

    private suspend fun writerLoop() {
        val buf = ArrayList<Sighting>(cfg.flushBatch)
        try {
            while (true) {
                buf.add(queue.receive())
                val t0 = System.currentTimeMillis()
                while (buf.size < cfg.flushBatch && System.currentTimeMillis() - t0 < cfg.flushEveryMs) {
                    val m = queue.tryReceive().getOrNull()
                    if (m == null) delay(20) else buf.add(m)
                }
                flush(buf)
                buf.clear()
            }
        } finally {
            withContext(NonCancellable) {
                while (true) { val m = queue.tryReceive().getOrNull() ?: break; buf.add(m) }
                if (buf.isNotEmpty()) runCatching { flush(buf) }.onFailure { log.error(it) { "final flush failed" } }
            }
        }
    }

    private fun flush(buf: List<Sighting>) {
        stats.queued.addAndGet(-buf.size)
        val relayMax = HashMap<Long, Long>()
        db.tx { c ->
            val insEvent = c.prepareStatement(
                "INSERT OR IGNORE INTO mon_events(id, pubkey, kind, created_at, first_seen_ms, first_relay_id, sig_ok, raw) VALUES(?,?,?,?,?,?,?,?)",
            )
            val selEid = c.prepareStatement("SELECT eid FROM mon_events WHERE id = ?")
            val lastRow = c.prepareStatement("SELECT last_insert_rowid()")
            val insSighting = c.prepareStatement("INSERT OR IGNORE INTO mon_sightings(eid, relay_id, seen_ms, live) VALUES(?,?,?,?)")
            try {
                for (s in buf) {
                    val id = s.ev.id
                    if (id.length != 64 || s.ev.pubkey.length != 64) { stats.invalid.incrementAndGet(); continue }
                    var eid = idCache[id]
                    if (eid == null) {
                        val idBytes = try { id.hexToBytes() } catch (e: Exception) { stats.invalid.incrementAndGet(); continue }
                        val pkBytes = try { s.ev.pubkey.hexToBytes() } catch (e: Exception) { stats.invalid.incrementAndGet(); continue }
                        insEvent.setBytes(1, idBytes); insEvent.setBytes(2, pkBytes); insEvent.setInt(3, s.ev.kind); insEvent.setLong(4, s.ev.createdAt)
                        insEvent.setLong(5, s.seenMs); insEvent.setLong(6, s.relayId); insEvent.setInt(7, if (s.ev.verify()) 1 else 0); insEvent.setString(8, s.raw)
                        if (insEvent.executeUpdate() == 1) {
                            eid = lastRow.executeQuery().use { rs -> rs.next(); rs.getLong(1) }
                            stats.eventsNew.incrementAndGet(); stats.eventsTotal.incrementAndGet()
                            if (cfg.grow) growth.observe(s.ev)
                        } else {
                            selEid.setBytes(1, idBytes)
                            eid = selEid.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else null }
                            if (eid == null) { stats.invalid.incrementAndGet(); continue }
                        }
                        idCache[id] = eid
                    }
                    insSighting.setLong(1, eid); insSighting.setLong(2, s.relayId); insSighting.setLong(3, s.seenMs); insSighting.setInt(4, if (s.live) 1 else 0)
                    if (insSighting.executeUpdate() == 1) {
                        stats.sightingsNew.incrementAndGet(); stats.sightingsTotal.incrementAndGet()
                        relayMax.merge(s.relayId, s.ev.createdAt, ::maxOf)
                    } else stats.sightingsDup.incrementAndGet()
                }
            } finally {
                insEvent.close(); selEid.close(); lastRow.close(); insSighting.close()
            }
            val now = System.currentTimeMillis()
            c.prepareStatement(
                "INSERT INTO mon_relay_state(relay_id, last_created_at, last_seen_ms) VALUES(?,?,?) ON CONFLICT(relay_id) DO UPDATE SET " +
                    "last_created_at = MAX(COALESCE(last_created_at, 0), excluded.last_created_at), last_seen_ms = excluded.last_seen_ms",
            ).use { ps ->
                for ((rid, created) in relayMax) { ps.setLong(1, rid); ps.setLong(2, created); ps.setLong(3, now); ps.addBatch() }
                ps.executeBatch()
            }
            if (cfg.grow) growth.flush(c)
        }
    }

    private suspend fun maintenanceLoop() {
        var lastDiscover = System.currentTimeMillis()
        var lastGrow = System.currentTimeMillis()
        var lastGeo = db.read { c -> c.count("SELECT COALESCE(MAX(fetched_at), 0) * 1000 FROM ip_info") }
        while (true) {
            delay(60_000)
            val now = System.currentTimeMillis()
            if (now - lastDiscover >= cfg.discoverEveryMs) {
                lastDiscover = now
                runCatching {
                    val s = Discovery(db).run(fetchNip11 = true)
                    refreshMaxLimits()
                    RelayInventory.flagHostDuplicates(db)
                    val all = db.read { c -> db.relays(c, "WHERE flags IS NULL") }
                    val before = workers.size
                    all.forEach { (id, url) -> spawn(id, url) }
                    log.info { "maintenance: discovery ${s.totalUrls} urls, ${s.newRelays} new relays, nip11 ${s.nip11Ok}/${s.nip11Fetched}; workers $before -> ${workers.size}" }
                }.onFailure { log.warn(it) { "maintenance: discovery failed" } }
            }
            if (cfg.grow && now - lastGrow >= cfg.growProbeEveryMs) {
                lastGrow = now
                runCatching { adoptCandidates() }.onFailure { log.warn(it) { "maintenance: growth failed" } }
            }
            if (now - lastGeo >= cfg.geoEveryMs) {
                lastGeo = now
                runCatching {
                    val g = Geo(db).run()
                    log.info { "maintenance: geo resolved ${g.resolved}/${g.relays}, ${g.ipsLookedUp} ips looked up" }
                }.onFailure { log.warn(it) { "maintenance: geo failed" } }
            }
        }
    }

    suspend fun adoptCandidates(): Int {
        val a = growth.adopt()
        a.adopted.forEach { (id, url) -> spawn(id, url) }
        if (a.adopted.isNotEmpty()) refreshMaxLimits()
        return a.adopted.size
    }

    private suspend fun statsLoop() {
        var frames = 0L; var sNew = 0L; var sDup = 0L; var eNew = 0L; var inv = 0L
        while (true) {
            delay(cfg.statsEveryMs)
            val f = stats.frames.get(); val sn = stats.sightingsNew.get(); val sd = stats.sightingsDup.get(); val en = stats.eventsNew.get(); val iv = stats.invalid.get()
            val tick = longArrayOf(f - frames, sn - sNew, sd - sDup, en - eNew, iv - inv)
            frames = f; sNew = sn; sDup = sd; eNew = en; inv = iv
            val secs = cfg.statsEveryMs / 1000
            log.info {
                "monitor: relays ${workers.size} connected ${stats.connected.get()} live ${stats.live.get()} | last ${secs}s: frames ${tick[0]} " +
                    "sightings ${tick[1]} dup ${tick[2]} new-events ${tick[3]} invalid ${tick[4]} | queue ${stats.queued.get()} dropped ${stats.dropped.get()} " +
                    "| totals events ${stats.eventsTotal.get()} sightings ${stats.sightingsTotal.get()} sessions ${stats.sessionsStarted.get()}/${stats.sessionsEnded.get()}"
            }
            runCatching {
                db.tx { c ->
                    c.prepareStatement(
                        "INSERT OR REPLACE INTO mon_ticks(ts_ms, relays, connected, live, frames, sightings_new, sightings_dup, events_new, invalid, queue, events_total, sightings_total) " +
                            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    ).use { ps ->
                        ps.setLong(1, System.currentTimeMillis()); ps.setInt(2, workers.size); ps.setInt(3, stats.connected.get()); ps.setInt(4, stats.live.get())
                        ps.setLong(5, tick[0]); ps.setLong(6, tick[1]); ps.setLong(7, tick[2]); ps.setLong(8, tick[3]); ps.setLong(9, tick[4])
                        ps.setInt(10, stats.queued.get()); ps.setLong(11, stats.eventsTotal.get()); ps.setLong(12, stats.sightingsTotal.get())
                        ps.executeUpdate()
                    }
                }
                cfg.heartbeatFile?.let { File(it).apply { parentFile?.mkdirs() }.writeText(System.currentTimeMillis().toString()) }
            }.onFailure { log.warn { "stats tick failed: ${it.message}" } }
        }
    }

    companion object {
        fun parseKinds(s: String?): IntArray? =
            s?.takeIf { it.isNotBlank() && it != "all" }?.split(',')?.mapNotNull { it.trim().toIntOrNull() }?.toIntArray()?.takeIf { it.isNotEmpty() }
    }
}

private fun Connection.count(sql: String): Long = createStatement().use { st -> st.executeQuery(sql).use { rs -> rs.next(); rs.getLong(1) } }
