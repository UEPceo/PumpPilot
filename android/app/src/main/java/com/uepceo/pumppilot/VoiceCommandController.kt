package com.uepceo.pumppilot

/** Closed command vocabulary. Unknown speech is never converted into an API action. */
enum class VoiceOperation {
    GET_STATUS, GET_BALANCE, GET_POSITIONS, GET_PNL, GET_LAST_TRADE, GET_ALERTS, GET_MARKET
}

data class ParsedVoiceCommand(
    val operation: VoiceOperation,
    val normalizedPhrase: String,
    val confidence: Float
)

sealed interface VoiceParseResult {
    data class Accepted(val command: ParsedVoiceCommand) : VoiceParseResult
    data class Rejected(val reason: String) : VoiceParseResult
}

object VoiceCommandParser {
    private val vocabulary = mapOf(
        "estado" to VoiceOperation.GET_STATUS,
        "estado del bot" to VoiceOperation.GET_STATUS,
        "status" to VoiceOperation.GET_STATUS,
        "saldo" to VoiceOperation.GET_BALANCE,
        "balance" to VoiceOperation.GET_BALANCE,
        "posiciones" to VoiceOperation.GET_POSITIONS,
        "posiciones abiertas" to VoiceOperation.GET_POSITIONS,
        "pnl" to VoiceOperation.GET_PNL,
        "beneficio realizado" to VoiceOperation.GET_PNL,
        "ultima operacion" to VoiceOperation.GET_LAST_TRADE,
        "ultima operacion cerrada" to VoiceOperation.GET_LAST_TRADE,
        "alertas" to VoiceOperation.GET_ALERTS,
        "avisos" to VoiceOperation.GET_ALERTS,
        "mercado" to VoiceOperation.GET_MARKET
    )

    fun parse(transcript: String, confidence: Float): VoiceParseResult {
        if (!confidence.isFinite() || confidence !in 0.0f..1.0f || confidence < 0.80f) {
            return VoiceParseResult.Rejected("low_confidence")
        }
        val normalized = Normalizer.normalize(transcript.trim().lowercase(), Normalizer.Form.NFD)
            .replace(Regex("\\p{M}+"), "")
            .replace(Regex("[^\\p{L}\\p{N}\\s]"), " ")
            .replace(Regex("\\s+"), " ")
            .trim()
        if (normalized.isEmpty()) return VoiceParseResult.Rejected("empty_transcript")
        val operation = vocabulary[normalized]
            ?: return VoiceParseResult.Rejected("unsupported_or_ambiguous_command")
        return VoiceParseResult.Accepted(ParsedVoiceCommand(operation, normalized, confidence))
    }
}

/** Dispatch is intentionally an enum, never a URL, shell command or arbitrary tool name. */
object VoiceEndpointMap {
    fun path(operation: VoiceOperation): String = when (operation) {
        VoiceOperation.GET_STATUS,
        VoiceOperation.GET_BALANCE,
        VoiceOperation.GET_POSITIONS,
        VoiceOperation.GET_PNL,
        VoiceOperation.GET_LAST_TRADE -> "/v1/strategy/telemetry"
        VoiceOperation.GET_ALERTS -> "/v1/device/events"
        VoiceOperation.GET_MARKET -> "/v1/market/flow"
    }

    fun requiredScope(operation: VoiceOperation): String = when (operation) {
        VoiceOperation.GET_BALANCE -> "wallet:read"
        VoiceOperation.GET_ALERTS -> "events:read"
        VoiceOperation.GET_MARKET -> "market:read"
        else -> "strategy:read"
    }
}
