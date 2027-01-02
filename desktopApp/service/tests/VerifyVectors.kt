// Standalone JDK 17+ check for desktop F6 framing and the transport primitive.
// The test key, counter and AAD are synthetic. No enrollment protocol is implied.
import java.io.File
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.HexFormat
import javax.crypto.Cipher
import javax.crypto.spec.IvParameterSpec
import javax.crypto.spec.SecretKeySpec

fun main() {
    val lines = File("tests/vectors.hex").readLines()
    check(lines.size == 2)
    val key = SecretKeySpec(ByteArray(32) { it.toByte() }, "ChaCha20")
    for ((index, line) in lines.withIndex()) {
        val frame = ByteBuffer.wrap(HexFormat.of().parseHex(line))
        check(frame.int == frame.remaining())
        check(frame.get().toInt() == 1 && frame.get().toInt() == 6 + index)
        for (id in 1..4) repeat(16) { check(frame.get().toInt() == id) }
        check(frame.int == 100 && frame.int == 700 && frame.get().toInt() == 3)
        val counter = ByteArray(8).also { frame.get(it) }
        check(ByteBuffer.wrap(counter).order(ByteOrder.LITTLE_ENDIAN).long == index.toLong())
        val cipher = Cipher.getInstance("ChaCha20-Poly1305")
        cipher.init(Cipher.DECRYPT_MODE, key, IvParameterSpec(ByteArray(4) + counter))
        cipher.updateAAD("fixture".toByteArray())
        val plain = cipher.doFinal(ByteArray(frame.remaining()).also { frame.get(it) })
        check(plain.decodeToString() == if (index == 0) "hello" else "")
    }
}
