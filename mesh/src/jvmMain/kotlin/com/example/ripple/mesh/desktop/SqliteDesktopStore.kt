package com.example.ripple.mesh.desktop

import java.io.File
import java.sql.DriverManager
import java.sql.SQLException

/** One local identity per application-private database. Serialize use on the mesh event loop. */
internal class SqliteDesktopStore(file: File) : DesktopInbox, ReplyOutbox, AutoCloseable {
    private val db = DriverManager.getConnection("jdbc:sqlite:" + file.absolutePath)

    init {
        try {
            db.createStatement().use {
                it.execute("PRAGMA synchronous=FULL")
                it.execute("""CREATE TABLE IF NOT EXISTS desktop_job(
                    sender BLOB, message BLOB, payload BLOB, expires INTEGER NOT NULL,
                    PRIMARY KEY(sender,message))""")
                it.execute("""CREATE TABLE IF NOT EXISTS desktop_part(
                    message BLOB PRIMARY KEY, source BLOB, recipient BLOB, created INTEGER,
                    expires INTEGER NOT NULL, payload BLOB)""")
            }
        } catch (e: SQLException) {
            db.close()
            throw e
        }
    }

    override fun commit(key: RequestKey, sealedRequest: ByteArray, expiresAt: Long): Acceptance {
        if (sealedRequest.size !in 1..8117) return Acceptance.REJECTED
        return try {
            db.prepareStatement("INSERT INTO desktop_job VALUES (?,?,?,?) ON CONFLICT(sender,message) DO NOTHING").use {
                it.setBytes(1, key.sender.bytes())
                it.setBytes(2, key.message.bytes())
                it.setBytes(3, sealedRequest)
                it.setLong(4, expiresAt)
                if (it.executeUpdate() == 1) Acceptance.ACCEPTED else Acceptance.ALREADY_ACCEPTED
            }
        } catch (_: SQLException) {
            Acceptance.STORAGE_FAILED
        }
    }

    override fun hasJob(key: RequestKey) = request(key) != null

    fun request(key: RequestKey): ByteArray? =
        db.prepareStatement("SELECT payload FROM desktop_job WHERE sender=? AND message=?").use {
            it.setBytes(1, key.sender.bytes())
            it.setBytes(2, key.message.bytes())
            it.executeQuery().use { rows -> if (rows.next()) rows.getBytes(1) else null }
        }

    fun nextJob(): RequestKey? =
        db.prepareStatement("SELECT sender,message FROM desktop_job WHERE payload IS NOT NULL ORDER BY rowid LIMIT 1").use {
            it.executeQuery().use { rows ->
                if (!rows.next()) null else RequestKey(DesktopId(rows.getBytes(1)), DesktopId(rows.getBytes(2)))
            }
        }

    // Keep a tombstone through the wire deadline so a retry cannot restart the job.
    fun finish(key: RequestKey) {
        db.prepareStatement("UPDATE desktop_job SET payload=NULL WHERE sender=? AND message=?").use {
            it.setBytes(1, key.sender.bytes())
            it.setBytes(2, key.message.bytes())
            it.executeUpdate()
        }
    }

    override fun enqueue(header: ReplyHeader, sealedPart: ByteArray): Boolean {
        if (sealedPart.size !in 1..8117) return false
        return try {
            db.prepareStatement("INSERT INTO desktop_part VALUES(?,?,?,?,?,?) ON CONFLICT(message) DO NOTHING").use {
                it.setBytes(1, header.message.bytes())
                it.setBytes(2, header.source.bytes())
                it.setBytes(3, header.destination.bytes())
                it.setLong(4, header.createdAt)
                it.setLong(5, header.expiresAt)
                it.setBytes(6, sealedPart)
                it.executeUpdate() == 1
            }
        } catch (_: SQLException) {
            false
        }
    }

    fun pending(nowSeconds: Long, limit: Int = 32): List<Pair<ReplyHeader, ByteArray>> {
        require(limit in 1..512)
        return db.prepareStatement("""SELECT source, recipient, message, created, expires, payload
            FROM desktop_part WHERE payload IS NOT NULL AND expires > ? ORDER BY rowid LIMIT ?""").use {
            it.setLong(1, nowSeconds)
            it.setInt(2, limit)
            it.executeQuery().use { rows ->
                buildList {
                    while (rows.next()) {
                        val header = ReplyHeader(DesktopId(rows.getBytes(1)), DesktopId(rows.getBytes(2)),
                            DesktopId(rows.getBytes(3)), rows.getLong(4), rows.getLong(5))
                        add(header to rows.getBytes(6))
                    }
                }
            }
        }
    }

    /** Only call for F10 Confirmed. Never call on a Nearby write completion. */
    fun confirmed(header: ReplyHeader): Boolean =
        db.prepareStatement("""UPDATE desktop_part SET payload=NULL WHERE message=? AND source=?
            AND recipient=? AND created=? AND expires=? AND payload IS NOT NULL""").use {
            it.setBytes(1, header.message.bytes())
            it.setBytes(2, header.source.bytes())
            it.setBytes(3, header.destination.bytes())
            it.setLong(4, header.createdAt)
            it.setLong(5, header.expiresAt)
            it.executeUpdate() == 1
        }

    fun prune(nowSeconds: Long) {
        // Accepted jobs may still be generating replies after the request frame expires.
        db.prepareStatement("DELETE FROM desktop_job WHERE payload IS NULL AND expires<=?").use {
            it.setLong(1, nowSeconds)
            it.executeUpdate()
        }
        db.prepareStatement("DELETE FROM desktop_part WHERE expires<=?").use {
            it.setLong(1, nowSeconds)
            it.executeUpdate()
        }
    }

    override fun close() = db.close()
}
