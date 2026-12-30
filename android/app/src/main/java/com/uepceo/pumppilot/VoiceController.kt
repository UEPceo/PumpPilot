package com.uepceo.pumppilot

import java.io.IOException

fun interface VoiceCommandExecutor {
    fun execute(transcript: String, confidence: Float, accessToken: String): VoiceExecutionResult
}

sealed interface VoiceExecutionResult {
    data class Completed(val spokenText: String) : VoiceExecutionResult
    data class Rejected(val reason: String) : VoiceExecutionResult
    data object Unavailable : VoiceExecutionResult
}

/** Caller must invoke execute off the main thread (it performs an HTTPS request). */
class VoiceController(
    private val sessions: DeviceSessionManager,
    private val output: VoiceOutputEngine,
    private val onStatusFailure: (org.json.JSONObject) -> Unit = {},
) : VoiceCommandExecutor {
    override fun execute(transcript: String, confidence: Float, accessToken: String): VoiceExecutionResult {
        val parsed = VoiceCommandParser.parse(transcript, confidence)
        if (parsed is VoiceParseResult.Rejected) {
            val message = if (parsed.reason == "low_confidence") {
                "No he entendido bien. Repite el comando."
            } else {
                "Ese comando no está disponible desde las gafas."
            }
            output.speak(message)
            return VoiceExecutionResult.Rejected(parsed.reason)
        }
        if (accessToken.isBlank() || accessToken.any { it.isWhitespace() }) {
            output.speak("PumpPilot no tiene una sesión autenticada.")
            return VoiceExecutionResult.Rejected("authenticated_session_required")
        }
        val command = (parsed as VoiceParseResult.Accepted).command
        return try {
            val response = sessions.executeReadOnlyVoiceCommand(command, accessToken)
            val spoken = VoiceResponseEngine.render(command, response)
            if (!output.speak(spoken)) return VoiceExecutionResult.Unavailable
            if (command.operation == VoiceOperation.GET_STATUS && VoiceResponseEngine.statusNeedsRepair(response)) {
                onStatusFailure(VoiceResponseEngine.statusRepairReport(response, spoken))
            }
            VoiceExecutionResult.Completed(spoken)
        } catch (_: IOException) {
            output.speak("No puedo consultar PumpPilot ahora.")
            VoiceExecutionResult.Unavailable
        } catch (_: IllegalArgumentException) {
            output.speak("El comando no contiene los datos necesarios.")
            VoiceExecutionResult.Rejected("invalid_command_arguments")
        }
    }
}
