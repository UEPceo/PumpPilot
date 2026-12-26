package com.uepceo.pumppilot

/**
 * Pure, unit-testable state rules for the on-chain relationship graph.
 *
 * The backend stream (`wallet.graph.edge`) is replay-safe by monotonic
 * source-row id: `from` is the actor wallet and `to` is the mint, as plain
 * base58 ids without any `wallet:`/`token:` prefix. The neighborhood API
 * instead returns raw entity ids plus an explicit `kind` per node
 * (`wallet`/`token`/`creator`/`pool`). Entity kinds therefore travel with
 * each event/link instead of being guessed from an id prefix.
 */
enum class GraphEntityKind {
    WALLET, TOKEN, POOL, CREATOR, UNKNOWN;

    companion object {
        fun fromApi(value: String?): GraphEntityKind = when (value?.trim()?.lowercase()) {
            "wallet" -> WALLET
            "token" -> TOKEN
            "pool" -> POOL
            "creator" -> CREATOR
            else -> UNKNOWN
        }
    }
}

data class GraphUiEvent(
    /** Stream source-row id; 0 when unknown (neighborhood snapshot rows). */
    val eventId: Long,
    val from: String,
    val to: String,
    val relation: String,
    val signature: String,
    val eventIndex: Int,
    val providerId: String,
    val slot: Long,
    val observedAtMs: Long,
    val providerAgreementCount: Int,
    val providerQuorum: Boolean,
    val amount: Double?,
    val fromKind: GraphEntityKind = GraphEntityKind.UNKNOWN,
    val toKind: GraphEntityKind = GraphEntityKind.UNKNOWN,
    val programId: String = "",
) {
    /**
     * Canonical identity of one observed instruction:
     * signature + event_index + program_id. Both the stream and the
     * neighborhood evidence carry all three, so the same instruction
     * arriving via replay, a second provider view or a snapshot merges
     * into one row instead of duplicating. Rows without a program id
     * (older backend) fall back to the edge endpoints.
     */
    val identity: String
        get() = when {
            signature.isNotBlank() && programId.isNotBlank() ->
                listOf(signature, eventIndex.toString(), programId).joinToString("|")
            signature.isNotBlank() ->
                listOf(signature, eventIndex.toString(), from, to, relation).joinToString("|")
            else ->
                listOf("id", eventId.toString(), from, to, relation, slot.toString()).joinToString("|")
        }
}

/** Structural token -> pool/curve link from a liquidity observation. */
data class GraphMarketLink(
    val from: String,
    val to: String,
    val slot: Long,
    val reserveSol: Double?,
    val quoteQuorum: Boolean,
    val ageMs: Long?,
)

object GraphFeedState {
    const val BOOTSTRAP_EVENTS = 200L
    const val MAX_BUFFERED_EVENTS = 300
    // Identity retention beyond the display window: a second provider
    // view of one instruction can arrive ~1000 source ids later, after
    // the first copy left the 300-event display buffer. The LRU keeps
    // merging it (max agreement/quorum) instead of duplicating.
    const val MAX_RETAINED_IDENTITIES = 2_000
    const val MAX_VISIBLE_ENTITIES = 24

    /** Bounded replay window: latest [BOOTSTRAP_EVENTS] source rows. */
    fun bootstrapCursor(latestCursor: Long): Long =
        (latestCursor.coerceAtLeast(0L) - BOOTSTRAP_EVENTS).coerceAtLeast(0L)

    /**
     * Cursor to seed the feed with after pairing/session restore. With no
     * events buffered yet this is always the bounded bootstrap window (the
     * same rule on every path); once events exist the cursor never moves
     * backwards.
     */
    fun initialCursor(currentCursor: Long, latestCursor: Long, hasEvents: Boolean): Long =
        if (hasEvents) maxOf(currentCursor.coerceAtLeast(0L), bootstrapCursor(latestCursor))
        else bootstrapCursor(latestCursor)

    /** The stream cursor is monotonic: snapshots/replays never lower it. */
    fun advanceCursor(currentCursor: Long, candidate: Long): Long =
        maxOf(currentCursor.coerceAtLeast(0L), candidate.coerceAtLeast(0L))

    /**
     * Where a (re)connect should resume. A feed that already holds events
     * or an advanced cursor resumes exactly there; only a cold feed
     * bootstraps the bounded recent window.
     */
    fun resumeCursor(currentCursor: Long, latestCursor: Long, hasEvents: Boolean): Long =
        if (hasEvents) currentCursor.coerceAtLeast(0L)
        else maxOf(currentCursor.coerceAtLeast(0L), bootstrapCursor(latestCursor))

    /** Deterministic display order, independent of arrival/replay order. */
    val eventOrder: Comparator<GraphUiEvent> = compareBy(
        GraphUiEvent::slot,
        GraphUiEvent::observedAtMs,
        GraphUiEvent::eventIndex,
        GraphUiEvent::signature,
        GraphUiEvent::eventId,
        GraphUiEvent::relation,
        GraphUiEvent::from,
        GraphUiEvent::to,
    )

    /**
     * Merge two copies of the same instruction keeping the richest
     * evidence: a replayed/single-provider copy must never erase a
     * dual-provider quorum, agreement count, amount or provider identity
     * already seen.
     */
    fun mergeEvent(existing: GraphUiEvent, incoming: GraphUiEvent): GraphUiEvent {
        val richer = when {
            incoming.providerAgreementCount != existing.providerAgreementCount ->
                if (incoming.providerAgreementCount > existing.providerAgreementCount) incoming else existing
            incoming.providerQuorum != existing.providerQuorum ->
                if (incoming.providerQuorum) incoming else existing
            incoming.eventId != existing.eventId ->
                if (incoming.eventId > existing.eventId) incoming else existing
            else -> existing
        }
        val providers = (existing.providerId.split("+") + incoming.providerId.split("+"))
            .map { it.trim() }.filter { it.isNotEmpty() }.distinct().sorted()
        return richer.copy(
            eventId = maxOf(existing.eventId, incoming.eventId),
            providerId = providers.joinToString("+"),
            observedAtMs = maxOf(existing.observedAtMs, incoming.observedAtMs),
            providerAgreementCount = maxOf(existing.providerAgreementCount, incoming.providerAgreementCount),
            providerQuorum = existing.providerQuorum || incoming.providerQuorum,
            amount = richer.amount ?: existing.amount ?: incoming.amount,
            fromKind = richerKind(existing.fromKind, incoming.fromKind),
            toKind = richerKind(existing.toKind, incoming.toKind),
            programId = richer.programId.ifBlank { existing.programId.ifBlank { incoming.programId } },
        )
    }

    /**
     * Fold [incoming] into [existing] without duplicates, in deterministic
     * order, bounded to the most recent [limit] events.
     */
    fun mergeEvents(
        existing: List<GraphUiEvent>,
        incoming: List<GraphUiEvent>,
        limit: Int = MAX_BUFFERED_EVENTS,
    ): List<GraphUiEvent> {
        if (incoming.isEmpty()) return existing
        val byIdentity = LinkedHashMap<String, GraphUiEvent>(existing.size + incoming.size)
        for (event in existing) {
            val previous = byIdentity[event.identity]
            byIdentity[event.identity] = if (previous == null) event else mergeEvent(previous, event)
        }
        for (event in incoming) {
            val previous = byIdentity[event.identity]
            byIdentity[event.identity] = if (previous == null) event else mergeEvent(previous, event)
        }
        return byIdentity.values.sortedWith(eventOrder).takeLast(limit.coerceAtLeast(1))
    }

    /** Known kind wins over UNKNOWN; a specific kind is never downgraded. */
    fun richerKind(a: GraphEntityKind, b: GraphEntityKind): GraphEntityKind = when {
        a == b -> a
        a == GraphEntityKind.UNKNOWN -> b
        b == GraphEntityKind.UNKNOWN -> a
        // Conflicting specific kinds for one id: pool/token identity comes
        // from structural observations and is more specific than wallet.
        a == GraphEntityKind.POOL || b == GraphEntityKind.POOL -> GraphEntityKind.POOL
        a == GraphEntityKind.TOKEN || b == GraphEntityKind.TOKEN -> GraphEntityKind.TOKEN
        else -> a
    }

    /** Entity id -> kind, from event endpoints and token->pool links. */
    fun entityKinds(
        events: List<GraphUiEvent>,
        links: List<GraphMarketLink>,
    ): Map<String, GraphEntityKind> {
        val kinds = mutableMapOf<String, GraphEntityKind>()
        fun record(id: String, kind: GraphEntityKind) {
            if (id.isBlank()) return
            val previous = kinds[id]
            kinds[id] = if (previous == null) kind else richerKind(previous, kind)
        }
        for (event in events) {
            record(event.from, event.fromKind)
            record(event.to, event.toKind)
        }
        for (link in links) {
            record(link.from, GraphEntityKind.TOKEN)
            record(link.to, GraphEntityKind.POOL)
        }
        return kinds
    }
}

/**
 * Bounded LRU of merged graph events by canonical identity. The display
 * window is the most recent [displayLimit] events in timeline order;
 * identities are retained up to [retainedIdentities] so late second
 * provider views merge instead of duplicating.
 */
class GraphEventBuffer(
    private val retainedIdentities: Int = GraphFeedState.MAX_RETAINED_IDENTITIES,
    private val displayLimit: Int = GraphFeedState.MAX_BUFFERED_EVENTS,
) {
    private val byIdentity = LinkedHashMap<String, GraphUiEvent>()

    fun add(incoming: List<GraphUiEvent>): List<GraphUiEvent> {
        for (event in incoming) {
            val previous = byIdentity.remove(event.identity)
            byIdentity[event.identity] =
                if (previous == null) event else GraphFeedState.mergeEvent(previous, event)
            while (byIdentity.size > retainedIdentities.coerceAtLeast(1)) {
                byIdentity.remove(byIdentity.keys.first())
            }
        }
        // Display window = most recently seen/updated identities (so a
        // late second-provider view or a neighborhood snapshot is
        // visible), rendered in deterministic timeline order.
        return byIdentity.values.toList()
            .takeLast(displayLimit.coerceAtLeast(1))
            .sortedWith(GraphFeedState.eventOrder)
    }

    fun clear() = byIdentity.clear()
}
