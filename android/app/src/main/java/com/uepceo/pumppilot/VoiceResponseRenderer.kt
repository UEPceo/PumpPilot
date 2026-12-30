package com.uepceo.pumppilot

/** Server facts must be explicit; absent or stale values are never filled by inference. */
data class VoiceFact(
    val label: String,
    val value: String?,
    val source: String,
    val asOf: String?,
    val freshness: Freshness,
    val semantics: String? = null
)

enum class Freshness { FRESH, STALE, UNKNOWN }

object VoiceResponseRenderer {
    fun render(fact: VoiceFact): String {
        val value = when (fact.freshness) {
            Freshness.STALE -> "dato desactualizado"
            Freshness.UNKNOWN -> "dato no disponible"
            Freshness.FRESH -> fact.value?.takeIf { it.isNotBlank() } ?: "dato no disponible"
        }
        val time = fact.asOf?.takeIf { it.isNotBlank() }?.let { ", actualizado $it" } ?: ""
        val semantics = fact.semantics?.takeIf { it.isNotBlank() }?.let { ". $it" } ?: ""
        return "${fact.label}: $value$time$semantics."
    }

    fun renderPaperPnl(realized: String?, unrealized: String?, freshness: Freshness): String {
        if (freshness != Freshness.FRESH || realized.isNullOrBlank()) {
            return "El PnL realizado no está disponible o está desactualizado."
        }
        val unrealizedText = unrealized?.takeIf { it.isNotBlank() }
            ?.let { " El PnL no realizado estimado es $it y no está reconciliado." } ?: ""
        return "PnL realizado PAPER: $realized. Es una simulación, no beneficio on-chain.$unrealizedText"
    }

    fun renderAlert(severity: String, title: String, summary: String): String {
        val level = when (severity.lowercase()) {
            "critical" -> "Alerta crítica"
            "warning" -> "Aviso"
            "info" -> "Información"
            else -> "Evento de severidad desconocida"
        }
        return "$level: ${sanitizeSpeech(title, 120)}. ${sanitizeSpeech(summary, 240)}"
    }

    fun sanitizeSpeech(value: String, maxLength: Int): String =
        value.replace(Regex("[\\r\\n\\p{Cntrl}]"), " ")
            .replace(Regex("[1-9A-HJ-NP-Za-km-z]{32,44}"), "identificador omitido")
            .take(maxLength)
}
