package cs440.nostrmeasure.report

import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.mapRows
import cs440.nostrmeasure.db.queryLong
import cs440.nostrmeasure.probe.percentile
import java.time.Instant

class Report(private val db: Db) {

    fun inventory(): String = db.read { c ->
        val relays = c.queryLong("SELECT COUNT(*) FROM relays WHERE flags IS NULL")
        val variants = c.queryLong("SELECT COUNT(*) FROM relays WHERE flags IS NOT NULL")
        val withNip11 = c.queryLong("SELECT COUNT(*) FROM latest_snapshot s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND ok = 1")
        val paid = c.queryLong("SELECT COUNT(*) FROM latest_snapshot s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND ok = 1 AND payment_required = 1")
        val free = c.queryLong("SELECT COUNT(*) FROM latest_snapshot s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND ok = 1 AND (payment_required = 0 OR payment_required IS NULL)")
        val auth = c.queryLong("SELECT COUNT(*) FROM latest_snapshot s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND ok = 1 AND auth_required = 1")
        val cdn = c.queryLong("SELECT COUNT(*) FROM latest_snapshot s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND (cf_ray = 1 OR lower(server_header) LIKE 'cloudflare%')")
        val software = c.createStatement().use { st ->
            st.executeQuery("SELECT COALESCE(software_name, '(not reported)') sw, COUNT(*) n FROM latest_snapshot s JOIN relays r ON r.id = s.relay_id WHERE r.flags IS NULL AND ok = 1 GROUP BY 1 ORDER BY n DESC LIMIT 12")
                .mapRows { Pair(it.getString(1), it.getLong(2)) }
        }
        buildString {
            appendLine("## Relay inventory")
            appendLine()
            appendLine("| metric | value |\n|---|---|")
            appendLine("| relays known | $relays |")
            if (variants > 0) appendLine("| path variants (flagged, not connected) | $variants |")
            appendLine("| with a NIP-11 document | $withNip11 |")
            appendLine("| paid (payment_required) | $paid |")
            appendLine("| free / unspecified | $free |")
            appendLine("| auth_required | $auth |")
            appendLine("| Cloudflare-fronted (header) | $cdn |")
            appendLine()
            appendLine("Software (self-reported, latest NIP-11):")
            appendLine()
            appendLine("| software | relays |\n|---|---|")
            software.forEach { (s, n) -> appendLine("| $s | $n |") }
            appendLine()
        }
    }

    fun latestTick(): String = db.read { c ->
        val ts = c.queryLong("SELECT MAX(ts) FROM probe_ticks")
        if (ts == 0L) return@read "## Latest probe tick\n\n_No probes yet._\n\n"
        val total = c.queryLong("SELECT COUNT(*) FROM relays WHERE flags IS NULL")
        val probed = c.queryLong("SELECT COUNT(*) FROM probes p JOIN relays r ON r.id = p.relay_id WHERE p.ts = $ts AND r.flags IS NULL")
        val dur = c.queryLong("SELECT duration_ms FROM probe_ticks WHERE ts = $ts")
        val byClass = c.createStatement().use { st ->
            st.executeQuery("SELECT p.error_class, COUNT(*) FROM probes p JOIN relays r ON r.id = p.relay_id WHERE p.ts = $ts AND r.flags IS NULL GROUP BY p.error_class ORDER BY 2 DESC").mapRows { Pair(it.getString(1), it.getLong(2)) }
        }
        val connect = c.createStatement().use { st -> st.executeQuery("SELECT p.connect_ms FROM probes p JOIN relays r ON r.id = p.relay_id WHERE p.ts = $ts AND p.ws_ok = 1 AND r.flags IS NULL").mapRows { it.getLong(1) } }
        val eose = c.createStatement().use { st -> st.executeQuery("SELECT p.eose_ms FROM probes p JOIN relays r ON r.id = p.relay_id WHERE p.ts = $ts AND p.eose_ok = 1 AND r.flags IS NULL").mapRows { it.getLong(1) } }
        buildString {
            appendLine("## Latest probe tick (${Instant.ofEpochSecond(ts)})")
            appendLine()
            appendLine("| metric | value |\n|---|---|")
            appendLine("| relays probed | $probed / $total |")
            appendLine("| socket opened (ws_ok) | ${connect.size} (${pct(connect.size, probed)}) |")
            appendLine("| answered a REQ (eose_ok) | ${eose.size} (${pct(eose.size, probed)}) |")
            appendLine("| connect ms p50 / p90 / p95 | ${percentile(connect, 50)} / ${percentile(connect, 90)} / ${percentile(connect, 95)} |")
            appendLine("| EOSE ms p50 / p90 / p95 | ${percentile(eose, 50)} / ${percentile(eose, 90)} / ${percentile(eose, 95)} |")
            appendLine("| tick duration | ${dur / 1000} s |")
            appendLine()
            appendLine("| outcome | relays |\n|---|---|")
            byClass.forEach { (k, n) -> appendLine("| $k | $n |") }
            appendLine()
        }
    }

    fun monitor(): String = db.read { c ->
        val lastTick = c.createStatement().use { st ->
            st.executeQuery("SELECT ts_ms, relays, connected, live, queue, events_total, sightings_total FROM mon_ticks ORDER BY ts_ms DESC LIMIT 1")
                .mapRows { longArrayOf(it.getLong(1), it.getLong(2), it.getLong(3), it.getLong(4), it.getLong(5), it.getLong(6), it.getLong(7)) }.firstOrNull()
        }
        if (lastTick == null) return@read "## Monitor\n\n_Not run yet._\n\n"
        val dayAgo = System.currentTimeMillis() - 86_400_000
        val day = c.createStatement().use { st ->
            st.executeQuery("SELECT COALESCE(SUM(events_new),0), COALESCE(SUM(sightings_new),0), COALESCE(SUM(frames),0), COUNT(*) FROM mon_ticks WHERE ts_ms > $dayAgo")
                .mapRows { longArrayOf(it.getLong(1), it.getLong(2), it.getLong(3), it.getLong(4)) }.first()
        }
        val openSessions = c.queryLong("SELECT COUNT(*) FROM mon_sessions WHERE ended_ms IS NULL")
        val endClasses = c.createStatement().use { st ->
            st.executeQuery("SELECT end_class, COUNT(*) n FROM mon_sessions WHERE ended_ms > $dayAgo GROUP BY end_class ORDER BY n DESC LIMIT 12")
                .mapRows { Pair(it.getString(1), it.getLong(2)) }
        }
        val kinds = c.createStatement().use { st ->
            st.executeQuery("SELECT kind, COUNT(*) n FROM mon_events GROUP BY kind ORDER BY n DESC LIMIT 12").mapRows { Pair(it.getInt(1), it.getLong(2)) }
        }
        val skipped = c.createStatement().use { st ->
            st.executeQuery("SELECT skip_reason, COUNT(*) FROM mon_relay_state WHERE skip_until_ms > ${System.currentTimeMillis()} GROUP BY skip_reason")
                .mapRows { Pair(it.getString(1), it.getLong(2)) }
        }
        buildString {
            appendLine("## Monitor (firehose)")
            appendLine()
            appendLine("Last tick ${Instant.ofEpochMilli(lastTick[0])}: ${lastTick[1]} relays, ${lastTick[2]} connected, ${lastTick[3]} live, queue ${lastTick[4]}.")
            appendLine()
            appendLine("| metric | value |")
            appendLine("|---|---|")
            appendLine("| unique events stored | ${lastTick[5]} |")
            appendLine("| sightings (event x relay) | ${lastTick[6]} |")
            appendLine("| new events, last 24 h | ${day[0]} (over ${day[3]} ticks) |")
            appendLine("| new sightings, last 24 h | ${day[1]} |")
            appendLine("| frames received, last 24 h | ${day[2]} |")
            appendLine("| open sessions | $openSessions |")
            skipped.forEach { (r, n) -> appendLine("| relays skipped: $r | $n |") }
            appendLine()
            if (endClasses.isNotEmpty()) {
                appendLine("Session endings, last 24 h:")
                appendLine()
                appendLine("| end class | sessions |")
                appendLine("|---|---|")
                endClasses.forEach { (k, n) -> appendLine("| ${k ?: "(open)"} | $n |") }
                appendLine()
            }
            if (kinds.isNotEmpty()) {
                appendLine("Events by kind:")
                appendLine()
                appendLine("| kind | events |")
                appendLine("|---|---|")
                kinds.forEach { (k, n) -> appendLine("| $k | $n |") }
                appendLine()
            }
        }
    }

    private fun pct(n: Int, d: Int): String = if (d == 0) "-" else String.format("%.1f%%", 100.0 * n / d)
    private fun pct(n: Int, d: Long): String = pct(n, d.toInt())
}
