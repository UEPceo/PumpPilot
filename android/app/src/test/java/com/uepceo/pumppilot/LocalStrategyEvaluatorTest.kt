package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class LocalStrategyEvaluatorTest {
    private val snapshot = NativeTokenSnapshot(
        ageSeconds = 90,
        liquiditySol = null,
        marketCapSol = null,
        mintAuthorityActive = null,
        freezeAuthorityActive = null,
        top10HolderPct = null,
        creatorRugRate = null,
        buySellRatio = null,
        volume5mSol = null,
        volume1hSol = null,
        sourceLagMs = 100,
    )

    private val quorum = ProviderQuorumRecord("signature", 100L, 100L, false)

    @Test
    fun blocksMissingQuorum() {
        val result = LocalStrategyEvaluator.evaluate(snapshot, null)
        assertTrue(result is LocalEvaluationResult.Blocked)
        assertEquals("No hay evidencia de quorum", (result as LocalEvaluationResult.Blocked).reason)
    }

    @Test
    fun blocksSingleProvider() {
        val result = LocalStrategyEvaluator.evaluate(
            snapshot,
            ProviderQuorumRecord("signature", 100L, null, false),
        )
        assertTrue(result is LocalEvaluationResult.Blocked)
    }

    @Test
    fun blocksProviderSlotDisagreement() {
        val result = LocalStrategyEvaluator.evaluate(
            snapshot,
            ProviderQuorumRecord("signature", 100L, 101L, false),
        )
        assertTrue(result is LocalEvaluationResult.Blocked)
    }

    @Test
    fun blocksLatchedProviderConflict() {
        val result = LocalStrategyEvaluator.evaluate(
            snapshot,
            ProviderQuorumRecord("signature", 100L, 100L, true),
        )
        assertTrue(result is LocalEvaluationResult.Blocked)
    }

    @Test
    fun blocksStaleEvidenceBeforeCallingNativeEngine() {
        val result = LocalStrategyEvaluator.evaluate(
            snapshot.copy(sourceLagMs = 2_001L),
            quorum,
        )
        assertTrue(result is LocalEvaluationResult.Blocked)
        assertEquals("La evidencia está obsoleta", (result as LocalEvaluationResult.Blocked).reason)
    }

    @Test
    fun blocksMissingCriticalSnapshotFieldsBeforeCallingNativeEngine() {
        val result = LocalStrategyEvaluator.evaluate(snapshot, quorum)
        assertTrue(result is LocalEvaluationResult.Blocked)
        assertEquals("Falta liquidez verificada", (result as LocalEvaluationResult.Blocked).reason)
    }

    @Test
    fun blocksInvalidCriticalSnapshotValuesBeforeCallingNativeEngine() {
        val complete = NativeTokenSnapshot(
            ageSeconds = 90,
            liquiditySol = 50.0,
            marketCapSol = 500.0,
            mintAuthorityActive = false,
            freezeAuthorityActive = false,
            top10HolderPct = 101.0,
            creatorRugRate = 0.0,
            buySellRatio = 1.0,
            volume5mSol = 10.0,
            volume1hSol = 100.0,
            sourceLagMs = 100,
        )
        val result = LocalStrategyEvaluator.evaluate(complete, quorum)
        assertTrue(result is LocalEvaluationResult.Blocked)
        assertEquals("El snapshot contiene valores fuera de rango", (result as LocalEvaluationResult.Blocked).reason)
    }
}
