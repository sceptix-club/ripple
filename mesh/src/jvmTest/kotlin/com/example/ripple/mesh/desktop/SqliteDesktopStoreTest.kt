package com.example.ripple.mesh.desktop

import java.nio.file.Files
import kotlin.test.*

class SqliteDesktopStoreTest {
    private fun id(n: Int) = DesktopId(ByteArray(16) { n.toByte() })
    private val key = RequestKey(id(1), id(2))
    private val bytes = byteArrayOf(1, 0, -1)

    @Test fun restartKeepsOneJobAndUnconfirmedParts() {
        val file = Files.createTempFile("f13", ".sqlite").toFile()
        val first = ReplyHeader(id(3), id(1), id(4), 90, 690)
        val second = first.copy(message = id(5))
        try {
            SqliteDesktopStore(file).use {
                assertEquals(Acceptance.ACCEPTED, it.commit(key, bytes, 600))
                assertTrue(it.enqueue(first, bytes))
                assertTrue(it.enqueue(second, bytes))
            }
            SqliteDesktopStore(file).use {
                assertEquals(key, it.nextJob())
                assertContentEquals(bytes, it.request(key))
                assertEquals(Acceptance.ALREADY_ACCEPTED, it.commit(key, bytes, 600))
                assertFalse(it.confirmed(second.copy(destination = id(7))))
                assertTrue(it.confirmed(second))
                it.finish(key)
            }
            SqliteDesktopStore(file).use {
                assertNull(it.nextJob())
                assertFalse(it.enqueue(second, bytes))
                assertEquals(Acceptance.ALREADY_ACCEPTED, it.commit(key, bytes, 600))
                val remaining = it.pending(599).single()
                assertEquals(first, remaining.first)
                assertContentEquals(bytes, remaining.second)
                assertTrue(it.pending(690).isEmpty())
                it.prune(690)
                assertFalse(it.confirmed(first))
            }
        } finally {
            file.delete()
        }
    }
}
