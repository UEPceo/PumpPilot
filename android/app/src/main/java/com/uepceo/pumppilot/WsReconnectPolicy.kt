package com.uepceo.pumppilot

import kotlin.math.min
import kotlin.math.pow

/**
 * Backoff for the graph-feed WebSocket auto-reconnect (audit C2). Pure and
 * deterministic so the schedule is unit-testable: attempt 0 waits
 * [baseDelayMs], each later attempt multiplies by [factor], capped at
 * [maxDelayMs]. The feed retries indefinitely while the user keeps it
 * running; stopping is the caller's job (user stop, revoke, or a lost
 * session token reported by [FeedRepository] via `onGiveUp`).
 */
class WsReconnectPolicy(
    val baseDelayMs: Long = 1_000L,
    val maxDelayMs: Long = 30_000L,
    val factor: Double = 2.0,
) {
    init {
        require(baseDelayMs > 0) { "baseDelayMs must be positive" }
        require(maxDelayMs >= baseDelayMs) { "maxDelayMs must be >= baseDelayMs" }
        require(factor >= 1.0) { "factor must be >= 1.0" }
    }

    /** Delay before reconnect attempt [attempt] (0-based). */
    fun delayForAttempt(attempt: Int): Long {
        require(attempt >= 0) { "attempt must be >= 0" }
        val scaled = baseDelayMs.toDouble() * factor.pow(attempt)
        return min(maxDelayMs, scaled.toLong())
    }
}
