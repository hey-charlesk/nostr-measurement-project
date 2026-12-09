package cs440.nostrmeasure.monitor

import cs440.nostrmeasure.FakeRelay
import cs440.nostrmeasure.Http
import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.mapRows
import cs440.nostrmeasure.db.queryLong
import cs440.nostrmeasure.discovery.RelayInventory
import cs440.nostrmeasure.nostr.Vectors
import kotlinx.coroutines.runBlocking
import org.json.JSONObject
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class MonitorTest {
    private fun tempDb() = Db(Files.createTempDirectory("nm").resolve("t.db").toString())
    private val real = Vectors.events("k1")

    // Distinct ids with chosen timestamps; the signature no longer matches, which the monitor records as sig_ok = 0.
    private fun fake(i: Int, createdAt: Long, kind: Int = 1, tags: List<List<String>> = emptyList()): JSONObject =
        real.first().copy(id = "%064x".format(i), createdAt = createdAt, kind = kind, tags = tags).toJson()

    private fun cfg(runMs: Long, liveLimit: Int = 500, growThreshold: Int = 3) = MonitorConfig(
        kinds = null, liveLimit = liveLimit, backoffBaseMs = 150, backoffCapMs = 300, stableSessionMs = 60_000, connectTimeoutMs = 3_000,
        eoseTimeoutMs = 2_000, reqTimeoutMs = 2_000, interPageMs = 10, flushEveryMs = 50, statsEveryMs = 300, growMinPubkeys = growThreshold,
        backfillOverlapSec = 10, runForMs = runMs,
    )

    private fun seed(db: Db, url: String): Long = db.tx { c -> db.relayId(c, url) }

    private fun isBackfill(filter: JSONObject) = filter.has("since") && filter.has("until")

    @Test
    fun storedThenLiveEventsAreFlaggedAndStoredOnce() = runBlocking {
        val ev1 = real[0].toJson(); val ev2 = real[1].toJson(); val ev3 = real[2].toJson()
        FakeRelay { sub, filter, ws ->
            if (isBackfill(filter)) { ws.send(FakeRelay.eoseFrame(sub)); return@FakeRelay }
            ws.send(FakeRelay.eventFrame(sub, ev1)); ws.send(FakeRelay.eventFrame(sub, ev2)); ws.send(FakeRelay.eoseFrame(sub))
            thread { Thread.sleep(300); ws.send(FakeRelay.eventFrame(sub, ev3)); ws.send(FakeRelay.eventFrame(sub, ev1)) }
        }.start().use { relay ->
            tempDb().use { db ->
                val rid = seed(db, relay.url)
                val m = Monitor(db, cfg(1_500), Http.wsLive)
                m.run()
                assertEquals(3, db.read { it.queryLong("SELECT COUNT(*) FROM mon_events") })
                assertEquals(3, db.read { it.queryLong("SELECT COUNT(*) FROM mon_sightings") })
                assertEquals(4, m.stats.frames.get())
                assertEquals(1, m.stats.sightingsDup.get())
                val flags = db.read { c ->
                    c.createStatement().use { st ->
                        st.executeQuery("SELECT hex(e.id), s.live, e.sig_ok, e.raw FROM mon_sightings s JOIN mon_events e ON e.eid = s.eid ORDER BY e.eid")
                            .mapRows { listOf(it.getString(1).lowercase(), it.getInt(2).toString(), it.getInt(3).toString(), it.getString(4)) }
                    }
                }
                assertEquals(listOf(real[0].id, real[1].id, real[2].id), flags.map { it[0] })
                assertEquals(listOf("0", "0", "1"), flags.map { it[1] }, "stored before EOSE = 0, live after = 1")
                assertEquals(listOf("1", "1", "1"), flags.map { it[2] }, "real vectors verify")
                assertEquals(ev3.toString(), flags[2][3], "raw JSON is stored exactly as the relay sent it")
                val session = db.read { c ->
                    c.createStatement().use { st ->
                        st.executeQuery("SELECT connected_ms, eose_ms, stored_events, live_events, end_class FROM mon_sessions WHERE relay_id = $rid")
                            .mapRows { listOf(it.getObject(1), it.getObject(2), it.getInt(3), it.getInt(4), it.getString(5)) }
                    }
                }
                assertEquals(1, session.size)
                assertNotNull(session[0][0]); assertNotNull(session[0][1])
                assertEquals(2, session[0][2]); assertEquals(2, session[0][3], "live frames delivered, duplicate included")
                assertEquals("STOPPED", session[0][4])
                val cursor = db.read { it.queryLong("SELECT last_created_at FROM mon_relay_state WHERE relay_id = $rid") }
                assertEquals(real.take(3).maxOf { it.createdAt }, cursor)
            }
        }
    }

    @Test
    fun reconnectsAfterCloseAndBackfillsTheGap() = runBlocking {
        val conns = AtomicInteger()
        val t = 1_700_000_000L
        FakeRelay { sub, filter, ws ->
            if (isBackfill(filter)) {
                // Gap page: only events inside [since, until] belong here.
                val since = filter.getLong("since"); val until = filter.getLong("until")
                if (t + 25 in since..until) ws.send(FakeRelay.eventFrame(sub, fake(5, t + 25)))
                ws.send(FakeRelay.eoseFrame(sub))
                return@FakeRelay
            }
            when (conns.incrementAndGet()) {
                1 -> {
                    ws.send(FakeRelay.eventFrame(sub, fake(1, t + 10))); ws.send(FakeRelay.eventFrame(sub, fake(2, t + 20))); ws.send(FakeRelay.eoseFrame(sub))
                    thread { Thread.sleep(250); ws.close(1000, "bye") }
                }
                else -> {
                    ws.send(FakeRelay.eventFrame(sub, fake(3, t + 30))); ws.send(FakeRelay.eventFrame(sub, fake(4, t + 40))); ws.send(FakeRelay.eoseFrame(sub))
                }
            }
        }.start().use { relay ->
            tempDb().use { db ->
                val rid = seed(db, relay.url)
                Monitor(db, cfg(2_000, liveLimit = 2), Http.wsLive).run()
                assertTrue(conns.get() >= 2, "reconnected (connections=${conns.get()})")
                assertEquals(5, db.read { it.queryLong("SELECT COUNT(*) FROM mon_events") })
                val backfillReq = relay.reqs.firstOrNull { isBackfill(it) }
                assertNotNull(backfillReq, "second session issued a gap backfill REQ")
                assertEquals(t + 20 - 10, backfillReq.getLong("since"), "since = last cursor - overlap")
                assertEquals(t + 30 - 1, backfillReq.getLong("until"), "until = oldest stored event of the new live batch - 1")
                assertEquals(2, backfillReq.getInt("limit"))
                val sessions = db.read { c ->
                    c.createStatement().use { st ->
                        st.executeQuery("SELECT end_class, backfill_events, backfill_from FROM mon_sessions WHERE relay_id = $rid ORDER BY id")
                            .mapRows { Triple(it.getString(1), it.getInt(2), it.getLong(3)) }
                    }
                }
                assertEquals("WS_CLOSED_EARLY", sessions[0].first)
                assertEquals(1, sessions[1].second)
                assertEquals(t + 10L, sessions[1].third)
                val ev5Live = db.read { it.queryLong("SELECT live FROM mon_sightings s JOIN mon_events e ON e.eid = s.eid WHERE hex(e.id) = '${"%064x".format(5).uppercase()}'") }
                assertEquals(0, ev5Live, "backfilled events are not live sightings")
                assertEquals(0, db.read { it.queryLong("SELECT sig_ok FROM mon_events LIMIT 1") }, "fabricated ids fail verification")
            }
        }
    }

    @Test
    fun authRequiredRelayIsSkippedNotHammered() = runBlocking {
        FakeRelay { sub, _, ws -> ws.send(FakeRelay.closedFrame(sub, "auth-required: NIP-42 needed")) }.start().use { relay ->
            tempDb().use { db ->
                val rid = seed(db, relay.url)
                Monitor(db, cfg(1_000), Http.wsLive).run()
                assertEquals(1, relay.connections.get(), "one attempt, then a long skip")
                assertEquals("AUTH_REQUIRED", db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT end_class FROM mon_sessions WHERE relay_id = $rid").use { rs -> rs.next(); rs.getString(1) } } })
                val skip = db.read { it.queryLong("SELECT skip_until_ms FROM mon_relay_state WHERE relay_id = $rid") }
                assertTrue(skip > System.currentTimeMillis() + 3_600_000)
                assertEquals("CLOSED", db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT type FROM mon_messages WHERE relay_id = $rid").use { rs -> rs.next(); rs.getString(1) } } })
            }
        }
    }

    @Test
    fun relayListsBecomeCandidatesAndAdoptionNeedsAProbe() = runBlocking {
        val url = "wss://adopted.invalid"
        // Three lists from three authors name `url`; once.invalid is named by one author only.
        val list = { i: Int ->
            real.first().copy(
                id = "%064x".format(100 + i), pubkey = "%064x".format(i), createdAt = 1_700_000_000L + i, kind = 10002,
                tags = listOfNotNull(listOf("r", url), if (i == 1) listOf("r", "wss://once.invalid") else null),
            ).toJson()
        }
        FakeRelay { sub, filter, ws ->
            if (isBackfill(filter)) { ws.send(FakeRelay.eoseFrame(sub)); return@FakeRelay }
            if (filter.has("limit") && !filter.has("since")) {
                (1..3).forEach { ws.send(FakeRelay.eventFrame(sub, list(it))) }
                ws.send(FakeRelay.eoseFrame(sub))
            }
        }.start().use { relay ->
            tempDb().use { db ->
                seed(db, relay.url)
                Monitor(db, cfg(1_200, growThreshold = 2), Http.wsLive).run()
                assertEquals(1, db.read { c -> db.relays(c) }.size, "nothing adopted without a probe")
                val rows = db.read { c ->
                    c.createStatement().use { st ->
                        st.executeQuery("SELECT url, mentions, pubkeys FROM mon_relay_candidates ORDER BY url").mapRows { Triple(it.getString(1), it.getInt(2), it.getInt(3)) }
                    }
                }
                assertEquals(listOf(Triple(url, 3, 3), Triple("wss://once.invalid", 1, 1)), rows)
            }
        }
    }

    @Test
    fun candidatesThatAnswerAProbeAreAdopted() = runBlocking {
        val note = real.first().toJson()
        FakeRelay { sub, _, ws -> ws.send(FakeRelay.eventFrame(sub, note)); ws.send(FakeRelay.eoseFrame(sub)) }.start().use { relay ->
            tempDb().use { db ->
                val now = System.currentTimeMillis()
                db.tx { c ->
                    c.prepareStatement("INSERT INTO mon_relay_candidates(url, source, mentions, pubkeys, first_seen_ms, last_seen_ms) VALUES(?,?,?,?,?,?)").use { ps ->
                        for ((u, pk) in listOf(relay.url to 12, "ws://127.0.0.1:1" to 12, "wss://weak.invalid" to 2)) {
                            ps.setString(1, u); ps.setString(2, "firehose:10002"); ps.setInt(3, 40); ps.setInt(4, pk); ps.setLong(5, now); ps.setLong(6, now); ps.addBatch()
                        }
                        ps.executeBatch()
                    }
                }
                val adopted = Growth(db, cfg(0, growThreshold = 10).copy(connectTimeoutMs = 2_000, reqTimeoutMs = 1_000)) { false }.adopt()
                assertEquals(2, adopted.probed, "only candidates above growMinPubkeys are probed")
                assertEquals(listOf(relay.url), adopted.adopted.map { it.second })
                val probe = db.read { c ->
                    c.createStatement().use { st ->
                        st.executeQuery("SELECT url, probe_class, adopted_ms IS NOT NULL FROM mon_relay_candidates WHERE probed_ms IS NOT NULL ORDER BY url")
                            .mapRows { Triple(it.getString(1), it.getString(2), it.getInt(3)) }
                    }
                }
                assertEquals(2, probe.size)
                assertTrue(probe.any { it.first == relay.url && it.second == "OK" && it.third == 1 })
                assertTrue(probe.any { it.first == "ws://127.0.0.1:1" && it.third == 0 })
                assertEquals(1, db.read { it.queryLong("SELECT COUNT(*) FROM relays WHERE url = '${relay.url}'") })
            }
        }
    }

    @Test
    fun rejectedFilterIsSkippedNotRetried() = runBlocking {
        FakeRelay { sub, _, ws -> ws.send(FakeRelay.closedFrame(sub, "blocked: can't handle empty filters")) }.start().use { relay ->
            tempDb().use { db ->
                val rid = seed(db, relay.url)
                Monitor(db, cfg(1_000), Http.wsLive).run()
                assertEquals(1, relay.connections.get())
                assertEquals("REQ_REJECTED", db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT end_class FROM mon_sessions WHERE relay_id = $rid").use { rs -> rs.next(); rs.getString(1) } } })
                assertEquals("req rejected", db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT skip_reason FROM mon_relay_state WHERE relay_id = $rid").use { rs -> rs.next(); rs.getString(1) } } })
            }
        }
    }

    @Test
    fun sameHostAndJunkPathCandidatesAreRecordedButNeverConnected() = runBlocking {
        val note = real.first().toJson()
        val answer: (String, JSONObject, okhttp3.WebSocket) -> Unit = { sub, _, ws -> ws.send(FakeRelay.eventFrame(sub, note)); ws.send(FakeRelay.eoseFrame(sub)) }
        FakeRelay(onReq = answer).start().use { base ->
            FakeRelay(onReq = answer).start().use { other ->
                tempDb().use { db ->
                    seed(db, base.url)
                    val now = System.currentTimeMillis()
                    db.tx { c ->
                        c.prepareStatement("INSERT INTO mon_relay_candidates(url, source, mentions, pubkeys, first_seen_ms, last_seen_ms) VALUES(?,?,40,12,?,?)").use { ps ->
                            for (u in listOf("${base.url}/golf-raven", "${base.url}/2123/413220/(blob_hash)", other.url, "${other.url}/zenith")) {
                                ps.setString(1, u); ps.setString(2, "firehose:10002"); ps.setLong(3, now); ps.setLong(4, now); ps.addBatch()
                            }
                            ps.executeBatch()
                        }
                    }
                    val a = Growth(db, cfg(0, growThreshold = 10).copy(connectTimeoutMs = 2_000, reqTimeoutMs = 1_000)) { false }.adopt()
                    assertEquals(4, a.considered); assertEquals(1, a.probed); assertEquals(2, a.hostDup); assertEquals(1, a.junk)
                    assertEquals(listOf(other.url), a.adopted.map { it.second })
                    val classes = db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT url, probe_class FROM mon_relay_candidates ORDER BY url").mapRows { it.getString(1) to it.getString(2) } } }.toMap()
                    assertEquals("HOST_DUP", classes["${base.url}/golf-raven"])
                    assertEquals("JUNK_PATH", classes["${base.url}/2123/413220/(blob_hash)"])
                    assertEquals("HOST_DUP", classes["${other.url}/zenith"], "second path on the newly adopted host is a duplicate too")
                    assertEquals("OK", classes[other.url])
                    assertEquals(listOf(base.url, other.url), db.read { c -> db.relays(c).map { it.second } })
                }
            }
        }
    }

    @Test
    fun flagHostDuplicatesKeepsOneRelayPerHostPortWhateverTheSource() {
        tempDb().use { db ->
            db.tx { c ->
                val ins = c.prepareStatement("INSERT INTO relay_sightings(relay_id, source, day) VALUES(?,?,'2026-10-23')")
                for ((url, src) in listOf("wss://a.example/x" to "firehose", "wss://a.example" to "nip66:x", "wss://a.example/y" to "nip66:x", "wss://b.example:8443/z" to "firehose", "wss://b.example" to "firehose", "ws://c.example" to "nip66:x", "wss://c.example" to "nip66:x")) {
                    val id = db.relayId(c, url); ins.setLong(1, id); ins.setString(2, src); ins.addBatch()
                }
                ins.executeBatch(); ins.close()
            }
            assertEquals(3, RelayInventory.flagHostDuplicates(db))
            assertEquals(0, RelayInventory.flagHostDuplicates(db), "idempotent")
            val flagged = db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT url FROM relays WHERE flags = 'path-variant' ORDER BY url").mapRows { it.getString(1) } } }
            assertEquals(listOf("ws://c.example", "wss://a.example/x", "wss://a.example/y"), flagged,
                "the bare wss host wins even when a path variant was recorded first or came from a NIP-66 monitor; b.example:8443 and b.example are different host:port keys")
        }
    }

    @Test
    fun quickReconnectAsksForASmallBatchButBackfillsFullPages() = runBlocking {
        val conns = AtomicInteger()
        val t = 1_700_000_000L
        FakeRelay { sub, filter, ws ->
            val limit = filter.getInt("limit")
            if (isBackfill(filter)) {
                // 60 events sit in the gap; a full page is 500, so one page returns them all.
                (100 until 160).forEach { ws.send(FakeRelay.eventFrame(sub, fake(it, t + it))) }
                ws.send(FakeRelay.eoseFrame(sub)); return@FakeRelay
            }
            when (conns.incrementAndGet()) {
                1 -> { ws.send(FakeRelay.eventFrame(sub, fake(1, t + 10))); ws.send(FakeRelay.eoseFrame(sub)); thread { Thread.sleep(250); ws.close(1000, "bye") } }
                else -> { (0 until limit).forEach { ws.send(FakeRelay.eventFrame(sub, fake(200 + it, t + 200 + it))) }; ws.send(FakeRelay.eoseFrame(sub)) }
            }
        }.start().use { relay ->
            tempDb().use { db ->
                seed(db, relay.url)
                Monitor(db, cfg(2_000, liveLimit = 500), Http.wsLive).run()
                val limits = relay.reqs.map { Triple(it.getInt("limit"), it.has("since"), it.has("until")) }
                assertEquals(Triple(500, false, false), limits[0], "first ever session asks for a full batch")
                assertEquals(Triple(50, false, false), limits[1], "reconnect within the hour asks for 50")
                assertEquals(Triple(500, true, true), limits[2], "gap backfill pages at full size")
                assertEquals(1 + 50 + 60, db.read { it.queryLong("SELECT COUNT(*) FROM mon_events") })
            }
        }
    }
}
