// Run independently with JDK 17+ and kotlinc, without any Android dependencies.
import java.io.File
import java.util.HexFormat
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.IvParameterSpec
import javax.crypto.spec.SecretKeySpec

fun main() {
    val vectors = File("tests/vectors.json").readText().split("{").drop(1)
    check(vectors.size == 2)
    for (vector in vectors) {
        fun field(name: String) = vector.substringAfter("\"$name\": \"").substringBefore('"')
        fun bytes(name: String) = HexFormat.of().parseHex(field(name))

        val packet = bytes("frame")
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(bytes("key"), "HmacSHA256"))
        val key = mac.doFinal("ripple-trial".toByteArray() + bytes("sender") + bytes("recipient"))
        val cipher = Cipher.getInstance("ChaCha20-Poly1305")
        val nonce = ByteArray(4) + packet.copyOfRange(79, 87)
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key, "ChaCha20"), IvParameterSpec(nonce))
        cipher.updateAAD(packet, 4, 74)
        val plaintext = cipher.doFinal(packet, 87, packet.size - 87)
        check(plaintext.decodeToString() == field("text"))
        check(packet.copyOfRange(38, 54).contentEquals(bytes("messageId")))
    }
}
