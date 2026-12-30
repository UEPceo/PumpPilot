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

        val occurredAt = runCatching {
            OffsetDateTime.parse(event.optString("occurred_at")).toInstant()
        }.getOrNull() ?: return false
        val ageSeconds = Duration.between(occurredAt, Instant.now()).seconds
        if (ageSeconds < -30) return false
        val stale = ageSeconds > STALE_AFTER_SECONDS
        val ageLabel = ageLabel(ageSeconds.coerceAtLeast(0))
        val title = event.optString("title", "Alerta de PumpPilot").take(120)
        val summary = event.optString("summary", "").take(240)
        val recovered = event.optString("event_type") == "monitor.alert.recovered"
        val spoken = if (recovered) {
            val freshness = if (stale) " registrada hace $ageLabel" else ""
            "Recuperación del monitor$freshness: " +
                "${VoiceResponseRenderer.sanitizeSpeech(title, 120)}. " +
                VoiceResponseRenderer.sanitizeSpeech(summary, 240)
        } else {
            val freshness = if (stale) {
                "Aviso atrasado, generado hace $ageLabel. "
            } else {
                ""
            }
            VoiceResponseRenderer.renderAlert(severity, title, freshness + summary)
        }
        return speak(spoken, severity == "critical")
    }

    private fun ageLabel(seconds: Long): String = when {
        seconds < 60 -> "menos de un minuto"
        seconds < 3600 -> "${seconds / 60} minutos"
        seconds < 86400 -> "${seconds / 3600} horas"
        else -> "${seconds / 86400} días"
    }

    private companion object {
        const val STALE_AFTER_SECONDS = 5 * 60L
    }
}
