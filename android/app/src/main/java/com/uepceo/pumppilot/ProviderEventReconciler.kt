package com.uepceo.pumppilot

/**
 * Conservative cross-provider reconciliation for confirmed log observations.
 *
 * A signature is quorum-confirmed only when both configured providers report the
 * same signature at the same slot. A slot disagreement is a hard conflict.
 * This class does not infer execution, price, ordering or market state.
 */
internal class ProviderEventReconciler(
    private val expectedProviders: Set<String> = setOf("primary", "secondary"),
    private val maxPending: Int = 2048,
    private val maxAgeMs: Long = 120_000L,
) {
    enum class Status { WAITING_FOR_SECOND_PROVIDER, QUORUM_CONFIRMED, SLOT_CONFLICT, DUPLICATE, UNKNOWN_PROVIDER }

    data class Result(
        val status: Status,
        val signature: String,
        val slot: Long,
        val providerCount: Int,
    )

    private data class Pending(
        val slot: Long,
        val firstObservedAtMs: Long,
        val providers: MutableSet<String>,
        var conflict: Boolean = false,
    )

    private val observations = LinkedHashMap<String, Pending>()

    @Synchronized
    fun observe(providerId: String, signature: String, slot: Long, observedAtMs: Long): Result {
        require(signature.isNotBlank())
        require(slot > 0L)
        require(observedAtMs > 0L)
        if (providerId !in expectedProviders) {
            return Result(Status.UNKNOWN_PROVIDER, signature, slot, 0)
        }

        val cutoff = observedAtMs - maxAgeMs
        val iterator = observations.entries.iterator()
        while (iterator.hasNext()) {
            if (iterator.next().value.firstObservedAtMs < cutoff) iterator.remove()
        }

        val existing = observations[signature]
        if (existing == null) {
            observations[signature] = Pending(slot, observedAtMs, mutableSetOf(providerId))
            while (observations.size > maxPending) {
                val oldest = observations.entries.iterator()
                if (oldest.hasNext()) {
                    oldest.next()
                    oldest.remove()
                } else break
            }
            return Result(Status.WAITING_FOR_SECOND_PROVIDER, signature, slot, 1)
        }

        if (providerId in existing.providers) {
            return Result(
                if (existing.conflict) Status.SLOT_CONFLICT else Status.DUPLICATE,
                signature, slot, existing.providers.size,
            )
        }

        existing.providers += providerId
        if (existing.slot != slot) existing.conflict = true
        val status = when {
            existing.conflict -> Status.SLOT_CONFLICT
            existing.providers.containsAll(expectedProviders) -> Status.QUORUM_CONFIRMED
            else -> Status.WAITING_FOR_SECOND_PROVIDER
        }
        return Result(status, signature, slot, existing.providers.size)
    }

    @Synchronized
    fun clear() = observations.clear()
}
