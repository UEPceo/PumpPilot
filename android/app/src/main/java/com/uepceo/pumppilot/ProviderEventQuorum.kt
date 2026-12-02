package com.uepceo.pumppilot

/**
 * In-memory cross-provider reconciliation for confirmed program-log observations.
 *
 * A signature is considered corroborated only when both configured providers report
 * the same signature at the same slot. A slot disagreement is a conflict, never a
 * majority vote. This is deliberately not a substitute for transaction backfill,
 * blockhash/fork ancestry validation, or a persistent quorum ledger.
 */
class ProviderEventQuorum(
    private val providerIds: Set<String> = setOf("primary", "secondary"),
    private val maxTrackedSignatures: Int = 4096,
) {
    enum class State { PENDING, MATCHED, CONFLICT }

    data class Result(
        val signature: String,
        val state: State,
        val observedProviders: Set<String>,
        val slots: Set<Long>,
    )

    private data class Evidence(val providerSlots: MutableMap<String, Long> = linkedMapOf(), var conflict: Boolean = false)

    private val evidence = LinkedHashMap<String, Evidence>()

    @Synchronized
    fun restore(record: ProviderQuorumRecord) {
        val slots = linkedMapOf<String, Long>()
        record.primarySlot?.let { slots["primary"] = it }
        record.secondarySlot?.let { slots["secondary"] = it }
        evidence[record.signature] = Evidence(slots, record.conflict)
        while (evidence.size > maxTrackedSignatures) {
            val iterator = evidence.entries.iterator()
            if (!iterator.hasNext()) break
            iterator.next()
            iterator.remove()
        }
    }

    @Synchronized
    fun observe(providerId: String, signature: String, slot: Long): Result {
        require(providerId in providerIds) { "Unknown provider" }
        require(signature.isNotBlank())
        require(slot > 0L)

        val item = evidence.getOrPut(signature) { Evidence() }
        val previous = item.providerSlots[providerId]
        // A provider changing the slot for the same signature is itself a conflict.
        if (previous != null && previous != slot) item.conflict = true\n        if (previous == null) item.providerSlots[providerId] = slot

        val slots = item.providerSlots.values.toSet()
        val state = when {
            item.conflict || (item.providerSlots.size == providerIds.size && slots.size != 1) -> State.CONFLICT
            item.providerSlots.size < providerIds.size -> State.PENDING
            else -> State.MATCHED
        }

        while (evidence.size > maxTrackedSignatures) {
            val first = evidence.entries.iterator()
            if (!first.hasNext()) break
            first.next()
            first.remove()
        }
        return Result(signature, state, item.providerSlots.keys.toSet(), slots)
    }

    @Synchronized
    fun summary(): String {
        val pending = evidence.values.count { it.providerSlots.size < providerIds.size }
        val conflicts = evidence.values.count { item ->
            item.conflict || (item.providerSlots.size == providerIds.size && item.providerSlots.values.toSet().size != 1)
        }
        val matched = evidence.values.count { item ->
            !item.conflict && item.providerSlots.size == providerIds.size && item.providerSlots.values.toSet().size == 1
        }
        return "quorum matched=$matched pending=$pending conflicts=$conflicts"
    }
}
