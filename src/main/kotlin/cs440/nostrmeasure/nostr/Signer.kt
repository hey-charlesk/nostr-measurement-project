package cs440.nostrmeasure.nostr

import fr.acinq.secp256k1.Secp256k1
import java.security.SecureRandom

object Signer {
    private val random = SecureRandom()

    fun newSecret(): ByteArray {
        while (true) {
            val candidate = ByteArray(32).also { random.nextBytes(it) }
            if (Secp256k1.secKeyVerify(candidate)) return candidate
        }
    }

    // pubkeyCreate returns the 65-byte uncompressed point (0x04 | x | y); Nostr keys are the x coordinate alone.
    fun pubkey(secret: ByteArray): String = Secp256k1.pubkeyCreate(secret).copyOfRange(1, 33).toHex()

    fun sign(secret: ByteArray, createdAt: Long, kind: Int, tags: List<List<String>>, content: String): Event {
        val unsigned = Event("", pubkey(secret), createdAt, kind, tags, content, "")
        val id = unsigned.computeId()
        val aux = ByteArray(32).also { random.nextBytes(it) }
        return unsigned.copy(id = id, sig = Secp256k1.signSchnorr(id.hexToBytes(), secret, aux).toHex())
    }
}
