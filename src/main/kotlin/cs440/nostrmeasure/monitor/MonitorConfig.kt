package cs440.nostrmeasure.monitor

import cs440.nostrmeasure.nostr.Kinds

data class MonitorConfig(
    // Kinds to subscribe to; null = every kind. The default is the paper's object of study (notes)
    // plus the two kinds that describe relays: NIP-65 relay lists and NIP-66 monitor reports.
    // An unfiltered REQ is refused as "scraping" by several relay implementations and pulls
    // ~200 events/s of ephemeral traffic, so `all` is opt-in.
    val kinds: IntArray? = intArrayOf(Kinds.NOTE, Kinds.RELAY_LIST, Kinds.NIP66_RELAY),
    // Newest stored events requested when a live subscription opens (capped by the relay's max_limit).
    val liveLimit: Int = 500,
    // Gap backfill after a reconnect: page size follows liveLimit; this bounds the pages per session.
    val backfillPages: Int = 20,
    val backfillOverlapSec: Long = 300,
    // Reconnects within recentGapMs of the last sighting ask for only reconnectLimit stored events.
    val recentGapMs: Long = 60 * 60_000,
    val reconnectLimit: Int = 50,
    // Backfill on the very first session of a relay (0 = start from now).
    val initialBackfillSec: Long = 0,
    val connectTimeoutMs: Long = 15_000,
    val eoseTimeoutMs: Long = 60_000,
    val reqTimeoutMs: Long = 30_000,
    val interPageMs: Long = 200,
    val backoffBaseMs: Long = 5_000,
    val backoffCapMs: Long = 15 * 60_000,
    // After this many consecutive failed sessions a relay is retried once per deadRelayRetryMs.
    val deadAfterFailures: Int = 100,
    val deadRelayRetryMs: Long = 60 * 60_000,
    val authSkipMs: Long = 6 * 3_600_000,
    val notWebSocketSkipMs: Long = 6 * 3_600_000,
    val reqRejectedSkipMs: Long = 6 * 3_600_000,
    val rateLimitedSkipMs: Long = 3_600_000,
    // A session that lived at least this long resets the failure counter.
    val stableSessionMs: Long = 5 * 60_000,
    // A live session with no frame for this long is cycled (reconnect + backfill) to shake out dead sockets.
    val idleReconnectMs: Long = 6 * 3_600_000,
    // After a session ends because the relay never answered a WebSocket ping, use a pingless client for it.
    val pingFallback: Boolean = true,
    val discoverEveryMs: Long = 60 * 60_000,
    val geoEveryMs: Long = 24 * 3_600_000,
    val statsEveryMs: Long = 60_000,
    val flushEveryMs: Long = 1_000,
    val flushBatch: Int = 5_000,
    val queueCapacity: Int = 20_000,
    val idCacheSize: Int = 300_000,
    // Growth: relay URLs named by kind-10002 lists / kind-30166 reports become candidates; every
    // growProbeEveryMs the best candidates are probed and the ones that answer are adopted.
    val grow: Boolean = true,
    val growMinPubkeys: Int = 10,
    val growProbeEveryMs: Long = 60 * 60_000,
    val growProbeBatch: Int = 200,
    val growProbeRetryMs: Long = 24 * 3_600_000,
    val maxRelays: Int = Int.MAX_VALUE,
    val maxMessagesPerSession: Int = 20,
    val heartbeatFile: String? = null,
    // Stop after this long (smoke tests); null = run forever.
    val runForMs: Long? = null,
)
