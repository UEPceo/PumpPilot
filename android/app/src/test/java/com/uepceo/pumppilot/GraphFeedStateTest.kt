package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class GraphFeedStateTest {
    private fun event(
        eventId: Long = 0L,
        from: String = "Wallet1111111111111111111111111111111111",
        to: String = "Mint111111111111111111111111111111111111",
        relation: String = "bought",
        signature: String = "sig-1",
        eventIndex: Int = 0,
        providerId: String = "provider-a",
        slot: Long = 100L,
        observedAtMs: Long = 1_000L,
        agreement: Int = 1,
        quorum: Boolean = false,
        amount: Double? = null,
        fromKind: GraphEntityKind = GraphEntityKind.WALLET,
        toKind: GraphEntityKind = GraphEntityKind.TOKEN,
        programId: String = "Program111111111111111111111111111111111",
    ) = GraphUiEvent(
        eventId, from, to, relation, signature, eventIndex, providerId, slot,
        observedAtMs, agreement, quorum, amount, fromKind, toKind, programId,
    )

    @Test
    fun bootstrapIsBoundedLatest200OnEveryPath() {
        assertEquals(0L, GraphFeedState.bootstrapCursor(0L))
        assertEquals(0L, GraphFeedState.bootstrapCursor(150L))
        assertEquals(800L, GraphFeedState.bootstrapCursor(1_000L))
        // Pairing and session restore share the same cold-start rule.
        assertEquals(800L, GraphFeedState.initialCursor(0L, 1_000L, hasEvents = false))
        assertEquals(800L, GraphFeedState.initialCursor(1_000L, 1_000L, hasEvents = false))
        // With events buffered the cursor never goes backwards.
        assertEquals(950L, GraphFeedState.initialCursor(950L, 1_000L, hasEvents = true))
    }

    @Test
    fun cursorNeverMovesBackwards() {
        assertEquals(500L, GraphFeedState.advanceCursor(500L, 320L))
        assertEquals(640L, GraphFeedState.advanceCursor(500L, 640L))
        assertEquals(500L, GraphFeedState.resumeCursor(500L, 900L, hasEvents = true))
        assertEquals(700L, GraphFeedState.resumeCursor(0L, 900L, hasEvents = false))
    }

    @Test
    fun replayedCopyNeverErasesQuorumEvidence() {
        val rich = event(eventId = 10L, providerId = "provider-a", agreement = 2, quorum = true, amount = 1.5)
        val poorReplay = event(eventId = 11L, providerId = "provider-b", agreement = 1, quorum = false)
        val merged = GraphFeedState.mergeEvents(listOf(rich), listOf(poorReplay))
        assertEquals(1, merged.size)
        assertTrue(merged[0].providerQuorum)
        assertEquals(2, merged[0].providerAgreementCount)
        assertEquals(1.5, merged[0].amount!!, 0.0)
        assertEquals("provider-a+provider-b", merged[0].providerId)
        assertEquals(11L, merged[0].eventId)
        // And in the opposite arrival order.
        val reversed = GraphFeedState.mergeEvents(listOf(poorReplay), listOf(rich))
        assertEquals(1, reversed.size)
        assertTrue(reversed[0].providerQuorum)
        assertEquals(2, reversed[0].providerAgreementCount)
    }

    @Test
    fun distinctInstructionsAreNotDedupedAway() {
        val a = event(signature = "sig-1", eventIndex = 0)
        val b = event(signature = "sig-1", eventIndex = 1)
        // Same signature+index under another program is a distinct
        // instruction; canonical identity is sig+event_index+program_id.
        val c = event(signature = "sig-1", eventIndex = 0, programId = "OtherProgram1111111111111111111111111111")
        val d = event(signature = "sig-2", eventIndex = 0)
        assertEquals(4, GraphFeedState.mergeEvents(emptyList(), listOf(a, b, c, d)).size)
        // Same canonical identity from the second provider merges.
        val secondView = event(signature = "sig-1", eventIndex = 0, providerId = "provider-b", agreement = 2, quorum = true)
        val merged = GraphFeedState.mergeEvents(listOf(a), listOf(secondView))
        assertEquals(1, merged.size)
        assertTrue(merged[0].providerQuorum)
    }

    @Test
    fun orderIsDeterministicRegardlessOfArrivalOrder() {
        val events = listOf(
            event(eventId = 3L, signature = "sig-c", slot = 102L, observedAtMs = 3_000L),
            event(eventId = 1L, signature = "sig-a", slot = 100L, observedAtMs = 1_000L),
            event(eventId = 2L, signature = "sig-b", slot = 101L, observedAtMs = 2_000L),
        )
        val forward = GraphFeedState.mergeEvents(emptyList(), events)
        val shuffled = GraphFeedState.mergeEvents(emptyList(), events.reversed())
        assertEquals(listOf("sig-a", "sig-b", "sig-c"), forward.map { it.signature })
        assertEquals(forward, shuffled)
    }

    @Test
    fun bufferIsBoundedToMostRecentEvents() {
        val many = (1..400).map { i ->
            event(eventId = i.toLong(), signature = "sig-$i", slot = i.toLong(), observedAtMs = i.toLong())
        }
        val merged = GraphFeedState.mergeEvents(emptyList(), many)
        assertEquals(GraphFeedState.MAX_BUFFERED_EVENTS, merged.size)
        assertEquals("sig-400", merged.last().signature)
        assertEquals("sig-101", merged.first().signature)
    }

    @Test
    fun entityKindsComeFromApiKindsNotIdPrefixes() {
        val wallet = "RawWallet111111111111111111111111111111"
        val mint = "RawMint11111111111111111111111111111111"
        val pool = "RawPool11111111111111111111111111111111"
        val kinds = GraphFeedState.entityKinds(
            listOf(event(from = wallet, to = mint)),
            listOf(GraphMarketLink(mint, pool, slot = 100L, reserveSol = 1.0, quoteQuorum = true, ageMs = 0L)),
        )
        assertEquals(GraphEntityKind.WALLET, kinds[wallet])
        assertEquals(GraphEntityKind.TOKEN, kinds[mint])
        assertEquals(GraphEntityKind.POOL, kinds[pool])
        assertEquals(GraphEntityKind.POOL, GraphEntityKind.fromApi("pool"))
        assertEquals(GraphEntityKind.UNKNOWN, GraphEntityKind.fromApi("something-else"))
        assertEquals(GraphEntityKind.UNKNOWN, GraphEntityKind.fromApi(null))
    }

    @Test
    fun knownKindIsNeverDowngradedToUnknown() {
        val known = event(fromKind = GraphEntityKind.WALLET, toKind = GraphEntityKind.TOKEN)
        val unknown = event(
            fromKind = GraphEntityKind.UNKNOWN, toKind = GraphEntityKind.UNKNOWN, agreement = 2, quorum = true,
        )
        val merged = GraphFeedState.mergeEvents(listOf(known), listOf(unknown)).single()
        assertEquals(GraphEntityKind.WALLET, merged.fromKind)
        assertEquals(GraphEntityKind.TOKEN, merged.toKind)
    }

    @Test
    fun lateSecondProviderViewMergesBeyondDisplayWindow() {
        val buffer = GraphEventBuffer(retainedIdentities = 2_000, displayLimit = 300)
        val first = event(eventId = 10L, signature = "sig-late", slot = 100L, observedAtMs = 1_000L)
        buffer.add(listOf(first))
        // ~1000 newer source rows push the first copy out of the display.
        val filler = (1..400).map { i ->
            event(
                eventId = 10L + i, signature = "sig-filler-$i",
                slot = 100L + i, observedAtMs = 1_000L + i,
            )
        }
        val display = buffer.add(filler)
        assertEquals(300, display.size)
        assertTrue(display.none { it.signature == "sig-late" })
        // Second provider view arrives late: it merges with the retained
        // identity (max agreement/quorum, max event id) as one row.
        val secondView = event(
            eventId = 1_015L, signature = "sig-late", slot = 100L, observedAtMs = 1_000L,
            providerId = "provider-b", agreement = 2, quorum = true,
        )
        val after = buffer.add(listOf(secondView))
        val rows = after.filter { it.signature == "sig-late" }
        assertEquals(1, rows.size)
        assertTrue(rows[0].providerQuorum)
        assertEquals(2, rows[0].providerAgreementCount)
        assertEquals(1_015L, rows[0].eventId)
        assertEquals("provider-a+provider-b", rows[0].providerId)
    }
}
