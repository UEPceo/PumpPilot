package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class VoiceControllerTest {
    @Test fun normalizesSpanishAccents() {
        val result = VoiceCommandParser.parse("última operación", 0.95f)
        assertTrue(result is VoiceParseResult.Accepted)
        assertEquals(VoiceOperation.GET_LAST_TRADE, (result as VoiceParseResult.Accepted).command.operation)
    }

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

    @Test fun rejectsAnyTradeOrControlPhrase() {
        assertTrue(VoiceCommandParser.parse("compra este token", 0.99f) is VoiceParseResult.Rejected)
        assertTrue(VoiceCommandParser.parse("vende ahora", 0.99f) is VoiceParseResult.Rejected)
        assertTrue(VoiceCommandParser.parse("pausa el bot", 0.99f) is VoiceParseResult.Rejected)
    }

    @Test fun acceptsExplicitAssistantQuestionOnly() {
        val result = VoiceCommandParser.parse("pregunta ¿cómo está el runtime?", 0.96f)
        assertTrue(result is VoiceParseResult.Accepted)
        assertEquals(VoiceOperation.ASK_ASSISTANT, (result as VoiceParseResult.Accepted).command.operation)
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
