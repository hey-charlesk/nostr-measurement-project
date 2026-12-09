package cs440.nostrmeasure.discovery

import cs440.nostrmeasure.db.Db
import cs440.nostrmeasure.db.mapRows
import cs440.nostrmeasure.nostr.RelayUrl
import cs440.nostrmeasure.nostr.hostPort
import java.net.URI

const val FLAG_PATH_VARIANT = "path-variant"

object RelayInventory {
    // Idempotent: one connected relay per host:port, whatever source named the URL. NIP-66 monitors
    // list haven-style sub-path relays (host/inbox, host/chat, ...) as separate relays and relay
    // lists are full of random path variants of live hosts; both are one server. Among unflagged
    // relays sharing a host:port the canonical one is the wss URL with the shortest path, then the
    // oldest row. Flagged rows keep their data but are no longer connected, probed, or counted.
    fun flagHostDuplicates(db: Db): Int = db.tx { c ->
        val rows = c.createStatement().use { st ->
            st.executeQuery("SELECT id, url FROM relays WHERE flags IS NULL ORDER BY id").mapRows { it.getLong(1) to it.getString(2) }
        }
        val canonical = HashMap<String, Pair<Long, String>>()
        for (row in rows) {
            val key = RelayUrl.hostPort(row.second)
            val current = canonical[key]
            if (current == null || compareValuesBy(row, current, { if (it.second.startsWith("wss://")) 0 else 1 }, { URI(it.second).rawPath.orEmpty().length }, { it.first }) < 0) {
                canonical[key] = row
            }
        }
        val keep = canonical.values.mapTo(HashSet()) { it.first }
        val flag = rows.map { it.first }.filter { it !in keep }
        if (flag.isNotEmpty()) {
            c.prepareStatement("UPDATE relays SET flags = ? WHERE id = ?").use { ps ->
                for (id in flag) { ps.setString(1, FLAG_PATH_VARIANT); ps.setLong(2, id); ps.addBatch() }
                ps.executeBatch()
            }
        }
        flag.size
    }
}
