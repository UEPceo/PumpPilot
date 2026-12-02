package com.uepceo.pumppilot

/**
 * Bounded view of durable provider observations. Durable truth lives in SQLite;
 * this class only supplies fast in-memory health summaries.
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

    private data class Evidence(
        val providerSlots: MutableMap<String, Long> = linkedMapOf(),
        var conflict: Boolean = false,
    )

    private val evidence = LinkedHashMap<String, Evidence>()

    @Synchronized
    fun restore(record: ProviderQuorumRecord) {
        val slots = linkedMapOf<String, Long>()
        record.primarySlot?.let { slots["primary"] = it }
        record.secondarySlot?.let { slots["secondary"] = it }
        evidence[record.signature] = Evidence(slots, record.conflict)
        trim()
    }

    @Synchronized
    fun observe(providerId: String, signature: String, slot: Long): Result {
        require(providerId in providerIds) { "Unknown provider" }
        require(signature.isNotBlank())
        require(slot > 0L)
        val item = evidence.getOrPut(signature) { Evidence() }
        val previous = item.providerSlots[providerId]
        if (previous != null && previous != slot) item.conflict = true
        if (previous == null) item.providerSlots[providerId] = slot
        trim()
        val slots = item.providerSlots.values.toSet()
        val state = when {
            item.conflict || (item.providerSlots.size == providerIds.size && slots.size != 1) -> State.CONFLICT
            item.providerSlots.size < providerIds.size -> State.PENDING
            else -> State.MATCHED
        }
        return Result(signature, state, item.providerSlots.keys.toSet(), slots)
    }

    @Synchronized
    fun summary(): String {
        val conflicts = evidence.values.count { item ->
            item.conflict || (item.providerSlots.size == providerIds.size && item.providerSlots.values.toSet().size != 1)
        }
        val matched = evidence.values.count { item ->
            !item.conflict && item.providerSlots.size == providerIds.size && item.providerSlots.values.toSet().size == 1
        }
        val pending = evidence.values.count { item ->
            !item.conflict && item.providerSlots.size < providerIds.size
        }
        return "quorum matched=$matched pending=$pending conflicts=$conflicts"
    }

    private fun trim() {
        while (evidence.size > maxTrackedSignatures) {
            val iterator = evidence.entries.iterator()
            if (!iterator.hasNext()) break
            iterator.next()
            iterator.remove()
        }
    }
}
