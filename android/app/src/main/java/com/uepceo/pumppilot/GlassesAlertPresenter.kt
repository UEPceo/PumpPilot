package com.uepceo.pumppilot

import org.json.JSONObject

/** Small deterministic alert-to-audio policy; no alert state is mutated. */
class GlassesAlertPresenter(private val output: VoiceOutputEngine) {
    fun present(event: JSONObject): Boolean {
        val severity = event.optString("severity", "unknown").lowercase()
        if (severity == "info" && event.optString("event_type") != "monitor.alert.recovered") return true
        val title = event.optString("title", "Alerta de PumpPilot").take(120)
        val summary = event.optString("summary", "").take(240)
        val spoken = if (event.optString("event_type") == "monitor.alert.recovered") {
            "Recuperación del monitor: ${VoiceResponseRenderer.sanitizeSpeech(title, 120)}. ${VoiceResponseRenderer.sanitizeSpeech(summary, 240)}"
        } else {
            VoiceResponseRenderer.renderAlert(severity, title, summary)
        }
        return output.speak(spoken, interrupt = severity == "critical")
    }
}
