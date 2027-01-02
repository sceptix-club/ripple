package com.example.ripple.mesh.routing

/**
 * Overflow-safe time arithmetic helpers used by F8 caches.
 */
internal object F8TimeMath {
    private const val MILLIS_PER_SECOND: Long = 1_000L
    private const val MAX_EPOCH_SECONDS: Long = Long.MAX_VALUE / MILLIS_PER_SECOND
    private const val MIN_EPOCH_SECONDS: Long = Long.MIN_VALUE / MILLIS_PER_SECOND

    fun remainingPacketLifetimeMillis(expiresAtEpochSeconds: Long, nowEpochMillis: Long): Long {
        val expiresAtEpochMillis = when {
            expiresAtEpochSeconds > MAX_EPOCH_SECONDS -> Long.MAX_VALUE
            expiresAtEpochSeconds < MIN_EPOCH_SECONDS -> Long.MIN_VALUE
            else -> expiresAtEpochSeconds * MILLIS_PER_SECOND
        }
        if (expiresAtEpochMillis == Long.MAX_VALUE && nowEpochMillis < 0L) {
            return Long.MAX_VALUE
        }
        if (expiresAtEpochMillis <= nowEpochMillis) {
            return 0L
        }
        val remaining = expiresAtEpochMillis - nowEpochMillis
        return if (remaining < 0L) Long.MAX_VALUE else remaining
    }

    fun safeAddMillis(base: Long, delta: Long): Long {
        if (delta <= 0L) return base
        return if (base > Long.MAX_VALUE - delta) Long.MAX_VALUE else base + delta
    }
}

/**
 * Bundle of F8-owned integration boundary dependencies supplied by future
 * F5/F6/F7/F10 adapters when constructing [F8ReturnPathCoordinator].
 *
 * Keeps adapter wiring separate from the F8 core caches and policy logic.
 */
data class F8IntegrationBindings(
    val clock: F8Clock,
    val neighbourEligibility: F8NeighbourEligibility,
    val directPeerLookup: F8DirectPeerLookup,
    val pendingSendMatcher: F8PendingSendMatcher,
    val policy: F8Policy = F8Policy(),
)

/** Builds an [F8ReturnPathCoordinator] from [bindings]. */
fun createF8ReturnPathCoordinator(
    localNodeId: F8NodeId,
    bindings: F8IntegrationBindings,
): F8ReturnPathCoordinator = F8ReturnPathCoordinator(
    localNodeId = localNodeId,
    clock = bindings.clock,
    neighbourEligibility = bindings.neighbourEligibility,
    directPeerLookup = bindings.directPeerLookup,
    pendingSendMatcher = bindings.pendingSendMatcher,
    policy = bindings.policy,
)
