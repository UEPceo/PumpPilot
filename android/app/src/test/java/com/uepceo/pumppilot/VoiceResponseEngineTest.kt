package com.uepceo.pumppilot

import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Duration
import java.time.Instant

class VoiceResponseEngineTest {
    @Test fun rendersPaperPnlWithSimulationSemantics() {
        val response = JSONObject().put("paper_account",
            JSONObject().put("realized_net_pnl_total_sol", "0.025")
                .put("daily_realized_pnl_24h_sol", "0.010"))
        val text = VoiceResponseEngine.render(
            ParsedVoiceCommand(VoiceOperation.GET_PNL, "pnl", 0.99f), response
        )
        assertTrue(text.contains("0.025"))
        assertTrue(text.contains("simulación"))
        assertTrue(text.contains("no beneficio on-chain"))
    }

    @Test fun spokenAlertsRedactBase58WalletLikeIdentifiers() {
        val address = "So11111111111111111111111111111111111111112"
        val spoken = VoiceResponseRenderer.renderAlert("warning", "Wallet alert", "Observed " + address)
        assertTrue(spoken.contains("identificador omitido"))
        assertTrue(!spoken.contains(address))
    }

    @Test fun labelsDelayedAlertAsStaleWhenQueriedByVoice() {
        val event = JSONObject()
            .put("severity", "critical")
            .put("event_type", "monitor.alert.opened")
            .put("occurred_at", Instant.now().minus(Duration.ofHours(3)).toString())
            .put("title", "Container Dead")
            .put("summary", "El contenedor API está en estado Dead.")
        val response = JSONObject().put("events", JSONArray().put(event))
        val text = VoiceResponseEngine.render(
            ParsedVoiceCommand(VoiceOperation.GET_ALERTS, "alertas", 0.99f), response
        )
        assertTrue(text.contains("Aviso atrasado, generado hace 3 horas"))
    }

    @Test fun rendersEmptyPositionsExplicitly() {
        val response = JSONObject().put("positions", JSONArray())
        val text = VoiceResponseEngine.render(
            ParsedVoiceCommand(VoiceOperation.GET_POSITIONS, "posiciones", 0.99f), response
        )
        assertTrue(text.contains("No hay posiciones"))
    }

    @Test fun rendersLatestAlertWithoutClaimingResolution() {
        val event = JSONObject().put("severity", "critical")
            .put("event_type", "monitor.alert.opened")
            .put("occurred_at", Instant.now().toString())
            .put("title", "Feed stale").put("summary", "Provider heartbeat is old.")
        val response = JSONObject().put("events", JSONArray().put(event))
        val text = VoiceResponseEngine.render(
            ParsedVoiceCommand(VoiceOperation.GET_ALERTS, "alertas", 0.99f), response
        )
        assertTrue(text.contains("Alerta crítica"))
        assertTrue(text.contains("Feed stale"))
    }
}
