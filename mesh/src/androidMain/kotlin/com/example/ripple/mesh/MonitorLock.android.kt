package com.example.ripple.mesh

internal actual class MonitorLock {
    private val monitor = Any()

    actual fun <T> withLock(block: () -> T): T = synchronized(monitor, block)
}
