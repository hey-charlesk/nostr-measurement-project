package cs440.nostrmeasure.nostr

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONArray
import java.io.EOFException
import java.net.ConnectException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import javax.net.ssl.SSLException

enum class ErrorClass {
    OK, DNS_FAIL, CONNECT_TIMEOUT, CONNECT_REFUSED, TLS_ERROR, HTTP_4XX, HTTP_5XX, CONNECT_ERROR,
    WS_CLOSED_EARLY, EOSE_TIMEOUT, OK_TIMEOUT, AUTH_REQUIRED, RATE_LIMITED, REQ_REJECTED, NOT_CONNECTED, STOPPED,
}

data class ConnectResult(val ok: Boolean, val connectMs: Long, val error: ErrorClass, val message: String? = null, val httpStatus: Int? = null)

data class ReqResult(
    val events: List<Event>,
    val rawEvents: Int,
    val invalidEvents: Int,
    val eose: Boolean,
    val eoseMs: Long,
    val truncated: Boolean,
    val closedReason: String?,
    val notices: List<String>,
    val error: ErrorClass,
    val message: String? = null,
    val raws: List<String> = emptyList(),
) {
    val ok: Boolean get() = error == ErrorClass.OK
}

// `acked` is false when the relay never answered the EVENT with an OK frame.
data class PublishResult(val acked: Boolean, val accepted: Boolean, val message: String?, val ackMs: Long, val error: ErrorClass)

data class LiveEnd(val error: ErrorClass, val message: String?)

// Called on the socket's reader thread for every EVENT frame of a live subscription.
// `stored` is true before the relay's EOSE (events it already held), false for live deliveries.
fun interface LiveListener {
    fun onEvent(ev: Event, raw: String, seenMs: Long, stored: Boolean)
}

class LiveHandle internal constructor(private val sub: RelayConn.LiveSub, private val conn: RelayConn) {
    val storedEvents: Int get() = sub.stored.get()
    val liveEvents: Int get() = sub.live.get()
    val invalidEvents: Int get() = sub.invalid.get()
    val oldestStoredCreatedAt: Long get() = sub.oldestStored.get()
    val ended: Boolean get() = sub.done.isCompleted

    // Stored-event count at EOSE, or null if no EOSE arrived in time or the subscription ended first.
    suspend fun awaitEose(timeoutMs: Long): Int? = withTimeoutOrNull(timeoutMs) {
        select {
            sub.eose.onAwait { it }
            sub.done.onAwait { null }
        }
    }

    suspend fun awaitEnd(): LiveEnd = sub.done.await().let { d ->
        when (d) {
            is RelayConn.Done.Closed -> LiveEnd(RelayConn.classifyReason(d.reason), d.reason)
            is RelayConn.Done.Failed -> LiveEnd(d.error, d.message)
            is RelayConn.Done.Eose -> LiveEnd(ErrorClass.OK, null)
        }
    }

    fun stop() {
        conn.stopLive(sub)
    }
}

// One relay, one WebSocket. Short queries go through req(); a long-lived firehose goes
// through startLive(), and one req() may run alongside it (gap backfill). No automatic
// reconnects: a measurement tool must see every failure, not paper over it.
class RelayConn(private val client: OkHttpClient, val url: String) : AutoCloseable {
    private val startNanos = System.nanoTime()
    private val opened = CompletableDeferred<ConnectResult>()
    private val reqMutex = Mutex()
    private var ws: WebSocket? = null
    @Volatile private var closed = false
    @Volatile private var active: ActiveReq? = null
    @Volatile private var liveSub: LiveSub? = null
    private val pendingOk = ConcurrentHashMap<String, CompletableDeferred<Pair<Boolean, String>?>>()
    val notices = CopyOnWriteArrayList<String>()
    @Volatile var authChallenge: String? = null
        private set
    @Volatile var badFrames = 0
        private set
    @Volatile var serverHeader: String? = null
        private set
    @Volatile var closeCode: Int? = null
        private set

    // NOTICE / CLOSED / AUTH frames as the relay sent them, for callers that archive them.
    @Volatile var frameListener: ((type: String, message: String) -> Unit)? = null

    internal sealed class Done {
        data class Eose(val truncated: Boolean) : Done()
        data class Closed(val reason: String) : Done()
        data class Failed(val error: ErrorClass, val message: String?) : Done()
    }

    private class ActiveReq(val subId: String, val maxEvents: Int, val keepRaw: Boolean) {
        val events = ArrayList<Event>()
        val raws = ArrayList<String>()
        var raw = 0
        var invalid = 0
        val done = CompletableDeferred<Done>()
    }

    internal class LiveSub(val subId: String, val listener: LiveListener) {
        val stored = AtomicInteger()
        val live = AtomicInteger()
        val invalid = AtomicInteger()
        val oldestStored = AtomicLong(Long.MAX_VALUE)
        val eose = CompletableDeferred<Int>()
        val done = CompletableDeferred<Done>()
    }

    suspend fun connect(timeoutMs: Long): ConnectResult {
        val req = Request.Builder().url(url).build()
        ws = client.newWebSocket(req, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                serverHeader = response.header("server")
                opened.complete(ConnectResult(true, elapsedMs(), ErrorClass.OK, httpStatus = response.code))
            }

            override fun onMessage(webSocket: WebSocket, text: String) = handle(text)

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                closed = true
                val cls = classify(t, response)
                opened.complete(ConnectResult(false, elapsedMs(), cls, t.message?.take(120), response?.code))
                val failed = Done.Failed(ErrorClass.WS_CLOSED_EARLY, t.message?.take(120))
                active?.done?.complete(failed)
                liveSub?.done?.complete(failed)
                pendingOk.values.forEach { it.complete(null) }
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                closeCode = code
                webSocket.close(code, null)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                closed = true
                closeCode = code
                val failed = Done.Failed(ErrorClass.WS_CLOSED_EARLY, "closed $code $reason".take(120))
                active?.done?.complete(failed)
                liveSub?.done?.complete(failed)
                pendingOk.values.forEach { it.complete(null) }
            }
        })
        val r = withTimeoutOrNull(timeoutMs) { opened.await() }
        if (r != null) return r
        ws?.cancel()
        closed = true
        return ConnectResult(false, elapsedMs(), ErrorClass.CONNECT_TIMEOUT, "no open within ${timeoutMs}ms")
    }

    suspend fun req(
        filter: org.json.JSONObject,
        timeoutMs: Long,
        maxEvents: Int = Int.MAX_VALUE,
        keepRaw: Boolean = false,
    ): ReqResult = reqMutex.withLock {
        val socket = ws
        if (socket == null || closed) return ReqResult(emptyList(), 0, 0, false, 0, false, null, notices.toList(), ErrorClass.NOT_CONNECTED)
        val a = ActiveReq("nm" + SUB_COUNTER.incrementAndGet(), maxEvents, keepRaw)
        active = a
        val t0 = System.nanoTime()
        socket.send(JSONArray().put("REQ").put(a.subId).put(filter).toString())
        val done = withTimeoutOrNull(timeoutMs) { a.done.await() }
        active = null
        if (!closed) socket.send(JSONArray().put("CLOSE").put(a.subId).toString())
        val ms = (System.nanoTime() - t0) / 1_000_000
        val ns = notices.toList()
        fun result(error: ErrorClass, eose: Boolean, truncated: Boolean, closedReason: String?, msg: String?) =
            ReqResult(a.events, a.raw, a.invalid, eose, ms, truncated, closedReason, ns, error, msg, a.raws)
        when (done) {
            null -> result(ErrorClass.EOSE_TIMEOUT, false, false, null, "no EOSE within ${timeoutMs}ms")
            is Done.Eose -> result(ErrorClass.OK, true, done.truncated, null, null)
            is Done.Closed -> result(classifyReason(done.reason), false, false, done.reason, done.reason)
            is Done.Failed -> result(done.error, false, false, null, done.message)
        }
    }

    suspend fun publish(ev: Event, timeoutMs: Long): PublishResult = sendAwaitOk("EVENT", ev, timeoutMs)

    // NIP-42: `ev` is a signed kind-22242 event carrying this relay's URL and its AUTH challenge.
    suspend fun authenticate(ev: Event, timeoutMs: Long): PublishResult = sendAwaitOk("AUTH", ev, timeoutMs)

    private suspend fun sendAwaitOk(frame: String, ev: Event, timeoutMs: Long): PublishResult {
        val socket = ws
        if (socket == null || closed) return PublishResult(false, false, null, 0, ErrorClass.NOT_CONNECTED)
        val ack = CompletableDeferred<Pair<Boolean, String>?>()
        pendingOk[ev.id] = ack
        val t0 = System.nanoTime()
        socket.send(JSONArray().put(frame).put(ev.toJson()).toString())
        val answered = withTimeoutOrNull(timeoutMs) { ack.await() }
        pendingOk.remove(ev.id)
        val ms = (System.nanoTime() - t0) / 1_000_000
        return when {
            answered != null -> PublishResult(true, answered.first, answered.second, ms, ErrorClass.OK)
            ack.isCompleted -> PublishResult(false, false, null, ms, ErrorClass.WS_CLOSED_EARLY)
            else -> PublishResult(false, false, null, ms, ErrorClass.OK_TIMEOUT)
        }
    }

    // Open a subscription that stays up until the relay closes it or stop() is called.
    // Returns null when the socket is not connected.
    fun startLive(filter: org.json.JSONObject, listener: LiveListener): LiveHandle? {
        val socket = ws
        if (socket == null || closed) return null
        check(liveSub == null) { "live subscription already open" }
        val sub = LiveSub("nl" + SUB_COUNTER.incrementAndGet(), listener)
        liveSub = sub
        socket.send(JSONArray().put("REQ").put(sub.subId).put(filter).toString())
        return LiveHandle(sub, this)
    }

    internal fun stopLive(sub: LiveSub) {
        if (liveSub === sub) liveSub = null
        if (!closed) try { ws?.send(JSONArray().put("CLOSE").put(sub.subId).toString()) } catch (_: Exception) {}
        sub.done.complete(Done.Failed(ErrorClass.STOPPED, null))
    }

    override fun close() {
        closed = true
        try { ws?.close(1000, null) } catch (_: Exception) {}
    }

    fun cancel() {
        closed = true
        try { ws?.cancel() } catch (_: Exception) {}
    }

    private fun handle(text: String) {
        val a = active
        val l = liveSub
        try {
            val arr = JSONArray(text)
            when (arr.optString(0)) {
                "EVENT" -> {
                    val subId = arr.optString(1)
                    if (l != null && subId == l.subId) { handleLive(l, arr, text); return }
                    if (a == null || subId != a.subId) return
                    a.raw++
                    val ev = Event.fromJson(arr.getJSONObject(2))
                    if (ev == null) { a.invalid++; return }
                    a.events.add(ev)
                    if (a.keepRaw) a.raws.add(rawEvent(text))
                    if (a.events.size >= a.maxEvents) a.done.complete(Done.Eose(truncated = true))
                }
                "EOSE" -> {
                    val subId = arr.optString(1)
                    if (l != null && subId == l.subId) l.eose.complete(l.stored.get())
                    else if (a != null && subId == a.subId) a.done.complete(Done.Eose(truncated = false))
                }
                "CLOSED" -> {
                    val subId = arr.optString(1)
                    val reason = arr.optString(2).take(200)
                    frameListener?.invoke("CLOSED", reason)
                    if (l != null && subId == l.subId) l.done.complete(Done.Closed(reason))
                    else if (a != null && subId == a.subId) a.done.complete(Done.Closed(reason))
                }
                "NOTICE" -> {
                    val n = arr.optString(1).take(200)
                    notices.add(n)
                    frameListener?.invoke("NOTICE", n)
                    if (a != null && looksRateLimited(n)) a.done.complete(Done.Closed("notice: $n"))
                }
                "AUTH" -> {
                    authChallenge = arr.optString(1)
                    frameListener?.invoke("AUTH", arr.optString(1).take(200))
                }
                "OK" -> pendingOk[arr.optString(1)]?.complete(Pair(arr.optBoolean(2), arr.optString(3).take(200)))
                "COUNT" -> {}
                else -> badFrames++
            }
        } catch (e: Exception) {
            badFrames++
        }
    }

    private fun handleLive(l: LiveSub, arr: JSONArray, text: String) {
        val seenMs = System.currentTimeMillis()
        val ev = Event.fromJson(arr.getJSONObject(2))
        if (ev == null) { l.invalid.incrementAndGet(); return }
        val stored = !l.eose.isCompleted
        if (stored) {
            l.stored.incrementAndGet()
            l.oldestStored.updateAndGet { minOf(it, ev.createdAt) }
        } else l.live.incrementAndGet()
        l.listener.onEvent(ev, rawEvent(text), seenMs, stored)
    }

    private fun elapsedMs() = (System.nanoTime() - startNanos) / 1_000_000

    companion object {
        private val SUB_COUNTER = AtomicLong()

        // The event object exactly as the relay serialized it: ["EVENT","<sub>",{...}].
        // Subscription ids are ours and never contain a brace.
        fun rawEvent(frame: String): String {
            val start = frame.indexOf('{')
            val end = frame.lastIndexOf('}')
            return if (start in 0 until end) frame.substring(start, end + 1) else frame
        }

        fun classify(t: Throwable, response: Response?): ErrorClass {
            val code = response?.code
            if (code != null && code >= 500) return ErrorClass.HTTP_5XX
            if (code != null && code >= 400) return ErrorClass.HTTP_4XX
            return when (t) {
                is UnknownHostException -> ErrorClass.DNS_FAIL
                is SSLException -> ErrorClass.TLS_ERROR
                is SocketTimeoutException -> ErrorClass.CONNECT_TIMEOUT
                is ConnectException -> ErrorClass.CONNECT_REFUSED
                is EOFException -> ErrorClass.WS_CLOSED_EARLY
                else -> {
                    val m = t.message ?: ""
                    when {
                        m.contains("Expected HTTP 101") -> ErrorClass.HTTP_4XX
                        m.contains("timeout", ignoreCase = true) -> ErrorClass.CONNECT_TIMEOUT
                        m.contains("refused", ignoreCase = true) -> ErrorClass.CONNECT_REFUSED
                        m.contains("reset", ignoreCase = true) || m.contains("closed", ignoreCase = true) -> ErrorClass.WS_CLOSED_EARLY
                        else -> ErrorClass.CONNECT_ERROR
                    }
                }
            }
        }

        fun classifyReason(reason: String): ErrorClass {
            val r = reason.lowercase()
            return when {
                r.contains("auth-required") || r.contains("restricted") -> ErrorClass.AUTH_REQUIRED
                r.startsWith("rate-limited") || r.contains("too many") || r.contains("slow down") || r.contains("budget") -> ErrorClass.RATE_LIMITED
                r.startsWith("blocked:") || r.startsWith("invalid:") || r.contains("scraper") || r.contains("filter") || r.contains("not accepted") -> ErrorClass.REQ_REJECTED
                looksRateLimited(r) -> ErrorClass.RATE_LIMITED
                else -> ErrorClass.WS_CLOSED_EARLY
            }
        }

        private fun looksRateLimited(s: String): Boolean =
            s.contains("rate", ignoreCase = true) || s.contains("too many", ignoreCase = true) ||
                s.contains("slow down", ignoreCase = true) || s.contains("blocked", ignoreCase = true)
    }
}
