package com.uepceo.pumppilot

import java.text.Normalizer

/** Closed command vocabulary. Unknown speech is never converted into an API action. */
enum class VoiceOperation {
    GET_STATUS, GET_BALANCE, GET_POSITIONS, GET_PNL, GET_LAST_TRADE, GET_ALERTS, GET_MARKET, ASK_ASSISTANT
}

data class ParsedVoiceCommand(
    val operation: VoiceOperation,
    val normalizedPhrase: String,
    val confidence: Float,
    val entityId: String? = null,
    val question: String? = null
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
    )

    fun parse(transcript: String, confidence: Float): VoiceParseResult {
        if (!confidence.isFinite() || confidence !in 0.0f..1.0f || confidence < 0.80f) {
            return VoiceParseResult.Rejected("low_confidence")
        }
        val raw = transcript.trim()
        val assistantMatch = Regex("(?i)^(pregunta|consulta)\\s+(.+)$").matchEntire(raw)
        if (assistantMatch != null) {
            val question = assistantMatch.groupValues[2].trim()
            if (question.length !in 1..500) return VoiceParseResult.Rejected("invalid_question_length")
            return VoiceParseResult.Accepted(
                ParsedVoiceCommand(VoiceOperation.ASK_ASSISTANT, "pregunta", confidence, question = question)
            )
        }
        val marketMatch = Regex("^(?i:mercado|market)\\s+([1-9A-HJ-NP-Za-km-z]{32,64})$").matchEntire(raw)
        if (marketMatch != null) {
            return VoiceParseResult.Accepted(
                ParsedVoiceCommand(VoiceOperation.GET_MARKET, "mercado", confidence, marketMatch.groupValues[1])
            )
        }
        val normalized = Normalizer.normalize(raw.lowercase(), Normalizer.Form.NFD)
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
    fun path(command: ParsedVoiceCommand): String = when (command.operation) {
        VoiceOperation.GET_STATUS,
        VoiceOperation.GET_BALANCE,
        VoiceOperation.GET_PNL -> "/v1/strategy/telemetry"
        VoiceOperation.GET_POSITIONS -> "/v1/paper/positions?status=open&limit=20"
        VoiceOperation.GET_LAST_TRADE -> "/v1/paper/last-trade"
        VoiceOperation.GET_ALERTS -> "/v1/device/events?latest=1&limit=50"
        VoiceOperation.GET_MARKET -> "/v1/market/flow?mint=" + (command.entityId ?: throw IllegalArgumentException("mint_required"))
        VoiceOperation.ASK_ASSISTANT -> "/v1/assistant/chat"
    }

    fun requiredScope(operation: VoiceOperation): String = when (operation) {
        VoiceOperation.GET_BALANCE -> "strategy:read"
        VoiceOperation.GET_ALERTS -> "events:read"
        VoiceOperation.GET_MARKET -> "market:read"
        VoiceOperation.ASK_ASSISTANT -> "assistant:chat"
        else -> "strategy:read"
    }
}
