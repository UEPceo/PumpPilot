package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class VoiceControllerTest {
    @Test fun parsesSpanishReadOnlyCommands() {
        val result = VoiceCommandParser.parse("beneficio realizado", 0.95f)
        assertTrue(result is VoiceParseResult.Accepted)
        assertEquals(VoiceOperation.GET_PNL, (result as VoiceParseResult.Accepted).command.operation)
    }

    @Test fun rejectsLowConfidence() {
        assertEquals("low_confidence", (VoiceCommandParser.parse("saldo", 0.4f) as VoiceParseResult.Rejected).reason)
    }

    @Test fun rejectsUnknownAndPotentiallyDangerousCommands() {
        assertEquals("unsupported_or_ambiguous_command",
            (VoiceCommandParser.parse("compra este token", 0.99f) as VoiceParseResult.Rejected).reason)
    }

    @Test fun parsesMarketOnlyWithValidMint() {
        val mint = "So11111111111111111111111111111111111111112"
        val parsed = VoiceCommandParser.parse("mercado $mint", 0.99f) as VoiceParseResult.Accepted
        assertEquals(mint, parsed.command.entityId)
    }

    @Test fun rejectsMarketWithoutMint() {
        assertEquals("unsupported_or_ambiguous_command",
            (VoiceCommandParser.parse("mercado", 0.99f) as VoiceParseResult.Rejected).reason)
    }

    @Test fun mapsAlertsToDedicatedScope() {
        assertEquals("events:read", VoiceEndpointMap.requiredScope(VoiceOperation.GET_ALERTS))
    }

    @Test fun staleFactsAreNotReadAsCurrent() {
        val answer = VoiceResponseRenderer.render(
            VoiceFact("Saldo", "2 SOL", "collector", "now", Freshness.STALE)
        )
        assertTrue(answer.contains("desactualizado"))
        assertTrue(!answer.contains("2 SOL"))
    }

    @Test fun paperPnlIsNeverDescribedAsOnChainProfit() {
        val answer = VoiceResponseRenderer.renderPaperPnl("0.12 SOL", null, Freshness.FRESH)
        assertTrue(answer.contains("simulación"))
        assertTrue(answer.contains("no beneficio on-chain"))
    }
}
