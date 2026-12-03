package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.json.JSONObject

class LocalStrategyInputAssemblerTest {
    private fun observation(
        quorum: ProviderQuorumRecord? = ProviderQuorumRecord("signature", 500L, 500L, false),
        quorumUpdatedAtMs: Long = 10_000L,
        observedAtMs: Long = 10_000L,
    ) = SolanaReadOnlyFeed.DecodedFeedEvent(
        providerId = "secondary",
        signature = "signature",
        slot = 500L,
        observedAtMs = observedAtMs,
        instruction = PumpTransactionDecoder.DecodedInstruction(
            eventIndex = 2,
            programId = PumpTransactionDecoder.PUMP_FUN_PROGRAM_ID,
            instructionName = "buy",
            relation = "bought",
            actorWallet = "wallet",
            mint = "mint",
            accounts = mapOf("user" to "wallet", "mint" to "mint"),
        ),
        quorum = quorum,
        quorumUpdatedAtMs = quorumUpdatedAtMs,
    )

    @Test
    fun completeFeedEvidenceCreatesPartialStrategyInputAndWatchDecision() {
        val decision = LocalStrategyInputAssembler.build(observation(), 10_500L)
        assertNotNull(decision)
        assertEquals("WATCH", decision!!.outcome)
        val payload = JSONObject(decision.evidencePayload)
        assertFalse(payload.getBoolean("entry_authorized"))
        assertEquals("partial", payload.getJSONObject("strategy_input_draft").getString("status"))
        val components = payload.getJSONObject("strategy_input_draft").getJSONObject("components")
        assertEquals("missing", components.getJSONObject("token_snapshot").getString("status"))
        assertTrue(payload.getJSONArray("missing_evidence").length() >= 7)
    }

    @Test
    fun waitsForBothProvidersBeforeCreatingDraft() {
        assertNull(LocalStrategyInputAssembler.build(
            observation(quorum = ProviderQuorumRecord("signature", 500L, null, false)),
            10_500L,
        ))
    }

    @Test
    fun providerSlotConflictRemainsWatchOnly() {
        val decision = LocalStrategyInputAssembler.build(
            observation(quorum = ProviderQuorumRecord("signature", 500L, 501L, false)),
            10_500L,
        )
        assertEquals("WATCH", decision?.outcome)
        assertTrue(decision?.reason?.contains("provider_slot_disagreement") == true)
    }

    @Test
    fun staleQuorumRemainsWatchOnly() {
        val decision = LocalStrategyInputAssembler.build(
            observation(quorumUpdatedAtMs = 1_000L),
            10_500L,
        )
        assertEquals("WATCH", decision?.outcome)
        assertTrue(decision?.reason?.contains("provider_quorum_stale_or_future") == true)
    }
}
