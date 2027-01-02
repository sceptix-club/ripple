package com.example.ripple.mesh

/**
 * Minimal re-entrant mutual-exclusion lock for Kotlin Multiplatform `commonMain` code.
 *
 * Kept internal and isolated so `:mesh` requires no extra concurrency dependencies
 * across its JVM and Android targets.
 */
internal expect class MonitorLock() {
    fun <T> withLock(block: () -> T): T
}
