package com.uepceo.pumppilot

import org.json.JSONObject
import java.util.Locale
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

/**
 * One-shot, explicit-consent gate for asking Muse to repair an operational fault.
 * It never executes a repair itself; the confirmed request is handed to the VPS.
 */
class MuseRepairVoiceCoordinator(
    private val delegate: VoiceCommandExecutor,
    private val speak: (String, Boolean) -> Boolean,
    private val submit: (requestId: String, report: JSONObject, accessToken: String) -> Boolean,
    private val nowMs: () -> Long = System::currentTimeMillis,
) : VoiceCommandExecutor {
    private data class Pending(
        val requestId: String,
        val report: JSONObject,
        val expiresAtMs: Long,
    )
    private val pending = AtomicReference<Pending?>(null)

    override fun execute(transcript: String, confidence: Float, accessToken: String): VoiceExecutionResult {
        val current = pending.get()
        if (current != null) {
            if (nowMs() > current.expiresAtMs) {
                pending.compareAndSet(current, null)
                return if (isYes(transcript, confidence) || isNo(transcript, confidence)) {
                    speak("La confirmación ha caducado. No se ha enviado ninguna solicitud.", false)
                    VoiceExecutionResult.Rejected("repair_confirmation_expired")
                } else delegate.execute(transcript, confidence, accessToken)
            }
            if (isYes(transcript, confidence)) {
                if (!pending.compareAndSet(current, null)) {
                    return VoiceExecutionResult.Rejected("repair_confirmation_already_consumed")
                }
                return try {
                    if (accessToken.isBlank() || !submit(current.requestId, current.report, accessToken)) {
                        speak("No he podido enviar la solicitud a Muse. No se ha confirmado la reparación.", false)
                        VoiceExecutionResult.Unavailable
                    } else {
                        val ok = speak("Solicitud guardada en PumpPilot. WhatsApp todavía no ha enviado nada a Muse. Abre la notificación de PumpPilot y pulsa Compartir informe; selecciona WhatsApp y el contacto Muse. Confirma el envío en WhatsApp.", false)
                        if (ok) VoiceExecutionResult.Completed("Solicitud guardada; envío por WhatsApp pendiente de confirmación.")
                        else VoiceExecutionResult.Unavailable
                    }
                } catch (_: Exception) {
                    speak("No he podido contactar con PumpPilot para solicitar la reparación.", false)
                    VoiceExecutionResult.Unavailable
                }
            }
            if (isNo(transcript, confidence)) {
                pending.compareAndSet(current, null)
                val ok = speak("Solicitud cancelada. No se ha enviado nada a Muse.", false)
                return if (ok) VoiceExecutionResult.Completed("Solicitud cancelada.") else VoiceExecutionResult.Unavailable
            }
            return VoiceExecutionResult.Rejected("repair_confirmation_expected_yes_or_no")
        }
        return delegate.execute(transcript, confidence, accessToken)
    }

    /** Arms a single confirmation and speaks the exact consent question. */
    fun ask(report: JSONObject): Boolean {
        val safeReport = sanitizeReport(report) ?: return false
        val next = Pending(UUID.randomUUID().toString(), safeReport, nowMs() + CONFIRMATION_TTL_MS)
        pending.set(next)
        if (speak(QUESTION, true)) return true
        pending.compareAndSet(next, null)
        return false
    }

    fun hasPendingConfirmation(): Boolean {
        val current = pending.get() ?: return false
        if (nowMs() <= current.expiresAtMs) return true
        pending.compareAndSet(current, null)
        return false
    }

    private fun sanitizeReport(input: JSONObject): JSONObject? {
        val eventId = input.optString("event_id")
        val eventType = input.optString("event_type")
        val severity = input.optString("severity").lowercase(Locale.ROOT)
        val occurredAt = input.optString("occurred_at")
        val title = input.optString("title").trim().take(120)
        val summary = input.optString("summary").trim().take(800)
        if (eventId.isBlank() || eventType !in setOf(
                "monitor.alert.opened", "monitor.alert.escalated", "monitor.alert.recovered",
                "status.diagnostic"
            ) || severity !in setOf("info", "warning", "critical", "unknown") ||
            occurredAt.isBlank() || title.isBlank() || summary.isBlank()) return null
        return JSONObject()
            .put("schema_version", 1)
            .put("event_id", eventId.take(80))
            .put("event_type", eventType)
            .put("severity", severity)
            .put("occurred_at", occurredAt.take(40))
            .put("title", title)
            .put("summary", summary)
            .put("source", "pumppilot-android")
            .put("requested_action", "diagnose_and_repair")
    }

    private fun isYes(text: String, confidence: Float): Boolean =
        confidence >= MIN_CONFIRMATION_CONFIDENCE && normalize(text) in YES

    private fun isNo(text: String, confidence: Float): Boolean =
        confidence >= MIN_CONFIRMATION_CONFIDENCE && normalize(text) in NO

    private fun normalize(text: String): String = text.trim().lowercase(Locale.ROOT)
        .replace(Regex("[^\\p{L}\\p{N}\\s]"), " ")
        .replace(Regex("\\s+"), " ")

    companion object {
        const val QUESTION = "¿Pedir a Muse reparación?"
        private const val CONFIRMATION_TTL_MS = 30_000L
        private const val MIN_CONFIRMATION_CONFIDENCE = 0.88f
        private val YES = setOf("si", "sí", "confirmar", "confirmo", "adelante")
        private val NO = setOf("no", "cancelar", "cancela")
    }
}
