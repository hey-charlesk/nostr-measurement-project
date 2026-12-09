package cs440.nostrmeasure.mirror

import cs440.nostrmeasure.FakeRelay
import cs440.nostrmeasure.Http
import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.mapRows
import cs440.nostrmeasure.nostr.Event
import cs440.nostrmeasure.nostr.Signer
import cs440.nostrmeasure.nostr.Vectors
import kotlinx.coroutines.runBlocking
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.json.JSONArray
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class MirrorScanTest {
    // A relay that answers each EVENT with a scripted OK and serves back what it kept.
    private class WritableRelay(private val accept: Boolean, private val keep: Boolean = accept) : AutoCloseable {
        val server = MockWebServer()
        val received = CopyOnWriteArrayList<Event>()
        val url: String get() = "ws://localhost:${server.port}"

        fun start(): WritableRelay {
            server.enqueue(MockResponse().withWebSocketUpgrade(object : WebSocketListener() {
                override fun onMessage(webSocket: WebSocket, text: String) {
                    val arr = JSONArray(text)
                    when (arr.getString(0)) {
                        "EVENT" -> {
                            val ev = Event.fromJson(arr.getJSONObject(1))!!
                            received.add(ev)
                            webSocket.send(JSONArray().put("OK").put(ev.id).put(accept).put(if (accept) "" else "blocked: not on the list").toString())
                        }
                        "REQ" -> {
                            if (keep) received.forEach { webSocket.send(JSONArray().put("EVENT").put(arr.getString(1)).put(it.toJson()).toString()) }
                            webSocket.send(JSONArray().put("EOSE").put(arr.getString(1)).toString())
                        }
                    }
                }
            }))
            server.start()
            return this
        }

        override fun close() = server.shutdown()
    }

    // A relay that challenges on connect and takes notes only from a socket that answered the challenge.
    private class AuthRelay : AutoCloseable {
        val server = MockWebServer()
        val accepted = CopyOnWriteArrayList<Event>()
        val authEvents = CopyOnWriteArrayList<Event>()
        val url: String get() = "ws://localhost:${server.port}"

        fun start(): AuthRelay {
            server.enqueue(MockResponse().withWebSocketUpgrade(object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: okhttp3.Response) {
                    webSocket.send(JSONArray().put("AUTH").put("challenge-123").toString())
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    val arr = JSONArray(text)
                    when (arr.getString(0)) {
                        "AUTH" -> {
                            val ev = Event.fromJson(arr.getJSONObject(1))!!
                            authEvents.add(ev)
                            webSocket.send(JSONArray().put("OK").put(ev.id).put(true).put("").toString())
                        }
                        "EVENT" -> {
                            val ev = Event.fromJson(arr.getJSONObject(1))!!
                            val authed = authEvents.isNotEmpty()
                            if (authed) accepted.add(ev)
                            webSocket.send(JSONArray().put("OK").put(ev.id).put(authed).put(if (authed) "" else "auth-required: authenticate to publish").toString())
                        }
                        "REQ" -> {
                            accepted.forEach { webSocket.send(JSONArray().put("EVENT").put(arr.getString(1)).put(it.toJson()).toString()) }
                            webSocket.send(JSONArray().put("EOSE").put(arr.getString(1)).toString())
                        }
                    }
                }
            }))
            server.start()
            return this
        }

        override fun close() = server.shutdown()
    }

    private fun scanIn(dir: java.nio.file.Path, db: Db) = MirrorScan(db, Http.ws, dir.resolve("scan.key").toFile(), readbackDelayMs = 0)

    @Test
    fun signedEventVerifiesUnderItsOwnKey() {
        val secret = Signer.newSecret()
        val ev = Signer.sign(secret, 1_700_000_000, 1, emptyList(), "Relay ID:3fa91c You have captured: #0669 Flabébé")
        assertEquals(Signer.pubkey(secret), ev.pubkey)
        assertTrue(ev.verify())
        assertFalse(ev.copy(content = "tampered").verify())
    }

    @Test
    fun pokedexIsCompleteAndInOrder() {
        assertEquals(1025, Pokedex.names.size)
        assertEquals("Bulbasaur", Pokedex.names[0])
        assertEquals("Pikachu", Pokedex.names[24])
        assertEquals("Pecharunt", Pokedex.names[1024])
    }

    @Test
    fun attemptsBeyondThePokedexLoopAsShiny() {
        val relays = (1..1030L).map { it to "wss://r$it.example" }
        val posts = MirrorScan.assign(relays, seed = 7)
        assertEquals(relays.map { it.first }.toSet(), posts.map { it.relayId }.toSet(), "every relay gets exactly one attempt")
        assertEquals(posts, MirrorScan.assign(relays, seed = 7), "same seed, same order")
        assertTrue(posts[24].content.endsWith("You have captured: #0025 Pikachu"))
        assertTrue(posts[1025].content.endsWith("You have captured: Shiny #0001 Bulbasaur"))
        assertTrue(posts.all { it.content.startsWith("Relay ID:${it.relayHash} ") })
        assertEquals(posts.size, posts.map { it.content }.toSet().size)
    }

    @Test
    fun collidingRelayHashesAreWidened() {
        val urls = (1..30000).map { "wss://r$it.example" }
        val hashes = MirrorScan.relayHashes(urls)
        assertEquals(urls.size, hashes.values.toSet().size)
        assertTrue(hashes.values.any { it.length == 8 }, "30000 urls in a 16.7M space collide")
        assertTrue(hashes.values.count { it.length == 6 } > 29000)
    }

    @Test
    fun sendPublishesOneNotePerRelayAndRecordsTheAnswer() = runBlocking {
        val dir = Files.createTempDirectory("nm")
        WritableRelay(accept = true).start().use { good ->
            WritableRelay(accept = false).start().use { strict ->
                WritableRelay(accept = true, keep = false).start().use { forgetful ->
                    Db(dir.resolve("t.db").toString()).use { db ->
                        db.tx { c -> listOf(good, strict, forgetful).forEach { db.relayId(c, it.url) } }
                        val scan = scanIn(dir, db)
                        val plan = scan.plan("t", seed = 1)
                        assertEquals(3, plan.relays)
                        assertTrue(scan.plan("t", seed = 99).alreadyPlanned)

                        val first = scan.send("t", limit = 2, intervalMs = 10)
                        assertEquals(2, first.attempted)
                        val rest = scan.send("t", limit = 10, intervalMs = 10)
                        assertEquals(1, rest.attempted, "a second send resumes after the first")
                        assertEquals(0, scan.send("t", limit = 10, intervalMs = 10).attempted)
                        assertEquals(2, first.accepted + rest.accepted)
                        assertEquals(1, first.readBack + rest.readBack)

                        for (relay in listOf(good, strict, forgetful)) {
                            val ev = relay.received.single()
                            assertTrue(ev.verify())
                            assertEquals(plan.pubkey, ev.pubkey)
                        }
                        val rows = db.read { c ->
                            c.createStatement().use { st ->
                                st.executeQuery("SELECT r.url, p.content, p.event_id, p.accepted, p.readback, p.ok_message FROM scan_posts p JOIN relays r ON r.id = p.relay_id")
                                    .mapRows { it.getString(1) to listOf(it.getString(2), it.getString(3), it.getInt(4), it.getInt(5), it.getString(6)) }
                            }
                        }.toMap()
                        assertEquals(listOf(good.received.single().content, good.received.single().id, 1, 1, ""), rows.getValue(good.url))
                        assertEquals(listOf(0, 0, "blocked: not on the list"), rows.getValue(strict.url).drop(2))
                        assertEquals(listOf(1, 0), rows.getValue(forgetful.url).subList(2, 4))
                        assertTrue(scan.show("t").contains("rejected: blocked: not on the list"))
                    }
                }
            }
        }
    }

    @Test
    fun authRequiredRelayGetsTheChallengeSignedAndTheNoteAgain() = runBlocking {
        val dir = Files.createTempDirectory("nm")
        AuthRelay().start().use { relay ->
            Db(dir.resolve("t.db").toString()).use { db ->
                db.tx { c -> db.relayId(c, relay.url) }
                val scan = scanIn(dir, db)
                val plan = scan.plan("t", seed = 1)
                val s = scan.send("t", limit = 1, intervalMs = 10)
                assertEquals(1, s.accepted); assertEquals(1, s.readBack)

                val auth = relay.authEvents.single()
                assertTrue(auth.verify())
                assertEquals(22242, auth.kind)
                assertEquals(plan.pubkey, auth.pubkey)
                assertEquals(listOf(listOf("relay", relay.url), listOf("challenge", "challenge-123")), auth.tags)
                val row = db.read { c ->
                    c.createStatement().use { st ->
                        st.executeQuery("SELECT a.first_message, a.auth_ok, p.accepted, p.event_id FROM scan_auth a JOIN scan_posts p ON p.scan = a.scan AND p.attempt = a.attempt")
                            .mapRows { listOf(it.getString(1), it.getInt(2), it.getInt(3), it.getString(4)) }
                    }
                }.single()
                assertEquals(listOf("auth-required: authenticate to publish", 1, 1, relay.accepted.single().id), row)
            }
        }
    }

    @Test
    fun unreachableRelayConsumesItsAttemptWithoutAnEvent() = runBlocking {
        val dir = Files.createTempDirectory("nm")
        val dead = MockWebServer().apply { start() }
        val url = "ws://localhost:${dead.port}"
        dead.shutdown()
        Db(dir.resolve("t.db").toString()).use { db ->
            db.tx { c -> db.relayId(c, url) }
            val scan = scanIn(dir, db)
            scan.plan("t", seed = 1)
            val s = scan.send("t", limit = 5, intervalMs = 10)
            assertEquals(1, s.attempted); assertEquals(0, s.connected)
            val eventIds = db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT event_id FROM scan_posts WHERE sent_ms IS NOT NULL").mapRows { it.getString(1) } } }
            assertEquals(listOf<String?>(null), eventIds)
        }
    }

    @Test
    fun checkAsksRelaysThatAnsweredTheLatestProbeInBatchesOfTheirMaxLimit() = runBlocking {
        val dir = Files.createTempDirectory("nm")
        val (held, absent) = Vectors.events("k1")
        FakeRelay { sub, filter, ws ->
            if (held.id in filter.getJSONArray("ids").toList()) ws.send(FakeRelay.eventFrame(sub, held.toJson()))
            ws.send(FakeRelay.eoseFrame(sub))
        }.start().use { relay ->
            Db(dir.resolve("t.db").toString()).use { db ->
                db.tx { c ->
                    val up = db.relayId(c, relay.url)
                    val down = db.relayId(c, "wss://down.invalid")
                    c.createStatement().use { st ->
                        st.execute("INSERT INTO probe_ticks(ts, relays_total, probed, ws_ok, duration_ms) VALUES(100, 2, 2, 1, 10)")
                        st.execute("INSERT INTO probes(relay_id, ts, ws_ok, eose_ok, error_class) VALUES($up, 100, 1, 1, 'OK'), ($down, 100, 0, 0, 'DNS_FAIL')")
                        st.execute("INSERT INTO relay_snapshots(relay_id, fetched_at, ok, max_limit) VALUES($up, 100, 1, 1)")
                        st.execute(
                            "INSERT INTO scan_posts(scan, attempt, relay_id, relay_hash, dex_no, shiny, content, event_id) " +
                                "VALUES('t', 1, $up, 'a', 1, 0, 'x', '${held.id}'), ('t', 2, $down, 'b', 2, 0, 'y', '${absent.id}')",
                        )
                    }
                }
                assertEquals(CheckSummary("t", "r1", notes = 2, relaysAsked = 1, relaysAnswered = 1, holdings = 1), scanIn(dir, db).check("t", "r1"))
                assertEquals(2, relay.reqs.size, "2 ids with max_limit 1 take 2 REQs")
                val holdings = db.read { c -> c.createStatement().use { st -> st.executeQuery("SELECT event_id FROM scan_holdings WHERE round = 'r1'").mapRows { it.getString(1) } } }
                assertEquals(listOf(held.id), holdings)
            }
        }
    }
}
