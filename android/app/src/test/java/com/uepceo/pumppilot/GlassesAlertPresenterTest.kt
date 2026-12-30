package com.uepceo.pumppilot

import org.json.JSONObject
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Duration
import java.time.Instant

class GlassesAlertPresenterTest {
    @Test
    fun delayedAlertIsExplicitlyLabelledStale() {
        val spoken = mutableListOf<Pair<String, Boolean>>()
        val presenter = GlassesAlertPresenter { text, interrupt ->
            spoken.add(text to interrupt)
            true
        }
        val event = JSONObject()
            .put("severity", "warning")
            .put("event_type", "monitor.alert.opened")
            .put("occurred_at", Instant.now().minus(Duration.ofHours(2)).toString())
            .put("title", "Feed stale")
            .put("summary", "El proveedor no tiene heartbeat fresco.")

        assertTrue(presenter.present(event))
        assertTrue(spoken.single().first.contains("Aviso atrasado, generado hace 2 horas"))
        assertFalse(spoken.single().second)
    }

    @Test
    fun criticalCurrentAlertInterruptsAndMalformedTimestampIsNotAcknowledged() {
        val spoken = mutableListOf<Pair<String, Boolean>>()
        val presenter = GlassesAlertPresenter { text, interrupt ->
            spoken += text to interrupt
            true
        }
        val current = JSONObject()
            .put("severity", "critical")
            .put("event_type", "monitor.alert.opened")
            .put("occurred_at", Instant.now().toString())
            .put("title", "Container Dead")
            .put("summary", "El contenedor API está en estado Dead.")
        assertTrue(presenter.present(current))
        assertTrue(spoken.single().second)
        assertFalse(spoken.single().first.contains("atrasado"))

        val malformed = JSONObject()
            .put("severity", "critical")
            .put("event_type", "monitor.alert.opened")
            .put("occurred_at", "not-a-time")
            .put("title", "Unknown")
            .put("summary", "No se puede verificar la fecha.")
        assertFalse(presenter.present(malformed))
        assertTrue(spoken.size == 1)
    }

    @Test
    fun informationalNonRecoveryEventIsIntentionallyFiltered() {
        val spoken = mutableListOf<String>()
        val presenter = GlassesAlertPresenter { text, _ ->
            spoken += text
            true
        }
        val event = JSONObject()
            .put("severity", "info")
            .put("event_type", "monitor.alert.opened")
        assertTrue(presenter.present(event))
        assertTrue(spoken.isEmpty())
    }
}
