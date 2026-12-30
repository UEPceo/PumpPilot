package com.uepceo.pumppilot

import org.json.JSONObject
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime

/** Small deterministic alert-to-audio policy; no alert state is mutated. */
class GlassesAlertPresenter(
    private val speak: (text: String, interrupt: Boolean) -> Boolean,
) {
    constructor(output: VoiceOutputEngine) : this({ text, interrupt ->
        output.speak(text, interrupt)
    })

    fun present(event: JSONObject): Boolean {
        val severity = event.optString("severity", "unknown").lowercase()
        if (severity == "info" && event.optString("event_type") != "monitor.alert.recovered") return true

        val freshness = freshnessPrefix(event) ?: return false
        val title = event.optString("title", "Alerta de PumpPilot").take(120)
        val summary = event.optString("summary", "").take(240)
        val recovered = event.optString("event_type") == "monitor.alert.recovered"
        val spoken = if (recovered) {
            val ageText = freshness.takeIf { it.isNotBlank() }?.let { " $it" } ?: ""
            "Recuperación del monitor$ageText: " +
                "${VoiceResponseRenderer.sanitizeSpeech(title, 120)}. " +
                VoiceResponseRenderer.sanitizeSpeech(summary, 240)
        } else {
            val freshnessText = freshness.takeIf { it.isNotBlank() }?.plus(". ") ?: ""
            VoiceResponseRenderer.renderAlert(severity, title, freshnessText + summary)
        }
        return speak(spoken, severity == "critical")
    }

    companion object {
        fun freshnessPrefix(event: JSONObject): String? {
            val occurredAt = runCatching {
                OffsetDateTime.parse(event.optString("occurred_at")).toInstant()
            }.getOrNull() ?: return null
            val ageSeconds = Duration.between(occurredAt, Instant.now()).seconds
            if (ageSeconds < -30) return null
            if (ageSeconds <= STALE_AFTER_SECONDS) return ""
            val age = ageLabel(ageSeconds.coerceAtLeast(0))
            return if (event.optString("event_type") == "monitor.alert.recovered") {
                "registrada hace $age"
            } else {
                "Aviso atrasado, generado hace $age"
            }
        }

        private fun ageLabel(seconds: Long): String = when {
            seconds < 60 -> "menos de un minuto"
            seconds < 3600 -> "${seconds / 60} minutos"
            seconds < 86400 -> "${seconds / 3600} horas"
            else -> "${seconds / 86400} días"
        }

        private const val STALE_AFTER_SECONDS = 5 * 60L
    }
}
