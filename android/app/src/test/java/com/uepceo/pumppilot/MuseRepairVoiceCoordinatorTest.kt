package com.uepceo.pumppilot

import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class MuseRepairVoiceCoordinatorTest {
    private fun report() = JSONObject()
        .put("event_id", "event-123")
        .put("event_type", "monitor.alert.opened")
        .put("severity", "critical")
        .put("occurred_at", "2026-12-30T10:00:00Z")
        .put("title", "Collector unavailable")
        .put("summary", "No provider heartbeat.")

    @Test
    fun yesSubmitsExactlyOneConfirmedRequest() {
        val spoken = mutableListOf<String>()
        val submitted = mutableListOf<Pair<String, JSONObject>>()
        val coordinator = MuseRepairVoiceCoordinator(
            delegate = VoiceCommandExecutor { _, _, _ -> VoiceExecutionResult.Unavailable },
            speak = { text, _ -> spoken.add(text); true },
            submit = { id, payload, _ -> submitted.add(id to payload); true },
            nowMs = { 1_000L },
        )
        assertTrue(coordinator.ask(report()))
        assertEquals(MuseRepairVoiceCoordinator.QUESTION, spoken.single())
        assertTrue(coordinator.hasPendingConfirmation())

        val result = coordinator.execute("sí", 0.96f, "valid-token")
        assertTrue(result is VoiceExecutionResult.Completed)
        assertEquals(1, submitted.size)
        assertEquals("event-123", submitted.single().second.getString("event_id"))
        assertFalse(coordinator.hasPendingConfirmation())
        assertTrue(coordinator.execute("sí", 0.96f, "valid-token") is VoiceExecutionResult.Unavailable)
        assertEquals(1, submitted.size)
        assertTrue(spoken.last().contains("WhatsApp todavía no ha enviado"))
    }

    @Test
    fun noCancelsAndAmbiguousSpeechDoesNotSubmit() {
        val submitted = mutableListOf<String>()
        val coordinator = MuseRepairVoiceCoordinator(
            delegate = VoiceCommandExecutor { _, _, _ -> VoiceExecutionResult.Unavailable },
            speak = { _, _ -> true },
            submit = { id, _, _ -> submitted.add(id); true },
            nowMs = { 2_000L },
        )
        assertTrue(coordinator.ask(report()))
        assertTrue(coordinator.execute("quizá", 0.95f, "token") is VoiceExecutionResult.Rejected)
        assertTrue(submitted.isEmpty())
        assertTrue(coordinator.execute("no", 0.96f, "token") is VoiceExecutionResult.Completed)
        assertTrue(submitted.isEmpty())
        assertFalse(coordinator.hasPendingConfirmation())
    }

    @Test
    fun expiredConfirmationNeverSubmits() {
        var now = 5_000L
        val submitted = mutableListOf<String>()
        val spoken = mutableListOf<String>()
        val coordinator = MuseRepairVoiceCoordinator(
            delegate = VoiceCommandExecutor { _, _, _ -> VoiceExecutionResult.Unavailable },
            speak = { text, _ -> spoken.add(text); true },
            submit = { id, _, _ -> submitted.add(id); true },
            nowMs = { now },
        )
        assertTrue(coordinator.ask(report()))
        now += 31_000L
        assertTrue(coordinator.execute("sí", 0.99f, "token") is VoiceExecutionResult.Rejected)
        assertTrue(submitted.isEmpty())
        assertTrue(spoken.last().contains("caducado"))
    }

    @Test
    fun invalidReportCannotArmConfirmation() {
        val coordinator = MuseRepairVoiceCoordinator(
            delegate = VoiceCommandExecutor { _, _, _ -> VoiceExecutionResult.Unavailable },
            speak = { _, _ -> true },
            submit = { _, _, _ -> true },
            nowMs = { 0L },
        )
        assertFalse(coordinator.ask(JSONObject().put("severity", "critical")))
        assertFalse(coordinator.hasPendingConfirmation())
    }
}
