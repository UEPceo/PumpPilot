package com.uepceo.pumppilot

import android.content.Context
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONObject
import java.io.IOException
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.TimeUnit

/** API client. Access tokens stay in memory; only refresh tokens are encrypted at rest. */
class DeviceSessionManager(context: Context, private val apiBaseUrl: String) {
    private val client = OkHttpClient.Builder()
        .connectTimeout(8, TimeUnit.SECONDS)
        .readTimeout(12, TimeUnit.SECONDS)
        .build()
    private val webSocketClient = client.newBuilder().readTimeout(0, TimeUnit.MILLISECONDS).build()
    private val tokenStore = SecureTokenStore(context.applicationContext, apiBaseUrl.trimEnd('/'))
    private val identityPreferences = context.getSharedPreferences("pumppilot_device_identity", Context.MODE_PRIVATE)
    private val deviceId: String = identityPreferences.getString("device_id", null) ?: UUID.randomUUID().toString().also {
        identityPreferences.edit().putString("device_id", it).commit()
    }

    @Volatile private var accessToken: String? = null
    @Volatile private var accessExpiresAtMs: Long = 0L

    fun checkHealth(): JSONObject {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/health")
            .get()
            .build()
        return execute(request)
    }

    @Synchronized
    fun pair(pairingCode: String): String {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        require(pairingCode.length in 32..128)
        val body = JSONObject()
            .put("pairing_code", pairingCode)
            .put("device_id", deviceId)
        val response = post("/v1/device/pair", body)
        return acceptTokenResponse(response)
    }

    @Synchronized
    fun currentAccessToken(): String? {
        if (!accessToken.isNullOrBlank() && System.currentTimeMillis() < accessExpiresAtMs) {
            return accessToken
        }
        val refresh = tokenStore.load() ?: return null
        return try {
            acceptTokenResponse(post("/v1/device/refresh", JSONObject().put("refresh_token", refresh)))
        } catch (error: IOException) {
            if (error.message?.contains("HTTP 401") == true) tokenStore.clear()
            accessToken = null
            accessExpiresAtMs = 0L
            null
        }
    }

    @Synchronized
    fun revoke() {
        val refresh = tokenStore.load()
        if (refresh != null && apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid")) {
            post("/v1/device/revoke", JSONObject().put("refresh_token", refresh))
            tokenStore.clear()
        } else {
            tokenStore.clear()
        }
        accessToken = null
        accessExpiresAtMs = 0L
    }



    fun createLabSession(bearerToken: String, mode: String, buildVersion: String): String {
        require(mode in setOf("synthetic", "paper_replay", "live_observation"))
        val body = JSONObject()
            .put("mode", mode)
            .put("build_version", buildVersion)
            .put("consented_to_share", true)
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/lab/sessions")
            .header("Authorization", "Bearer " + bearerToken)
            .post(body.toString().toRequestBody(JSON_MEDIA_TYPE))
            .build()
        return execute(request).getString("session_id")
    }


    fun endLabSession(sessionId: String, bearerToken: String) {
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/lab/sessions/" + sessionId + "/end")
            .header("Authorization", "Bearer " + bearerToken)
            .post(JSONObject().toString().toRequestBody(JSON_MEDIA_TYPE))
            .build()
        execute(request)
    }

    fun openLabSocket(sessionId: String, bearerToken: String, listener: WebSocketListener): WebSocket {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        val url = apiBaseUrl.trimEnd('/').replaceFirst("https://", "wss://") +
            "/v1/lab/sessions/" + sessionId + "/ws"
        val request = Request.Builder()
            .url(url)
            .header("Authorization", "Bearer " + bearerToken)
            .build()
        return webSocketClient.newWebSocket(request, listener)
    }

    fun currentGraphCursor(bearerToken: String): Long {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/graph/cursor")
            .header("Authorization", "Bearer " + bearerToken)
            .get()
            .build()
        return execute(request).optLong("stream_cursor", 0L).coerceAtLeast(0L)
    }

    fun graphNeighborhood(entityId: String, bearerToken: String): JSONObject {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        require(entityId.length in 32..64)
        val encoded = URLEncoder.encode(entityId, StandardCharsets.UTF_8.name())
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/graph/neighborhood?entity_id=" + encoded + "&limit=50")
            .header("Authorization", "Bearer " + bearerToken)
            .get()
            .build()
        return execute(request)
    }

    fun graphStreamUrl(afterId: Long): String {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        require(afterId >= 0)
        return apiBaseUrl.trimEnd('/').replaceFirst("https://", "wss://") +
            "/v1/graph/stream?after_id=" + afterId
    }

    fun executeReadOnlyVoiceCommand(command: ParsedVoiceCommand, bearerToken: String): JSONObject {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        require(bearerToken.isNotBlank() && !bearerToken.any { it.isWhitespace() })
        return when (command.operation) {
            VoiceOperation.ASK_ASSISTANT -> {
                val question = command.question ?: throw IllegalArgumentException("question_required")
                require(question.length in 1..500)
                val body = JSONObject().put("message", question).put("history", org.json.JSONArray())
                val request = Request.Builder()
                    .url(apiBaseUrl.trimEnd('/') + "/v1/assistant/chat")
                    .header("Authorization", "Bearer " + bearerToken)
                    .post(body.toString().toRequestBody(JSON_MEDIA_TYPE))
                    .build()
                execute(request)
            }
            VoiceOperation.GET_ALERTS -> {
                val request = Request.Builder()
                    .url(apiBaseUrl.trimEnd('/') + "/v1/device/events?latest=1&limit=50")
                    .header("Authorization", "Bearer " + bearerToken)
                    .get().build()
                execute(request)
            }
            VoiceOperation.GET_MARKET -> {
                val mint = command.entityId ?: throw IllegalArgumentException("mint_required")
                require(mint.length in 32..64 && mint.all {
                    it in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
                })
                val encoded = URLEncoder.encode(mint, StandardCharsets.UTF_8.name())
                val request = Request.Builder()
                    .url(apiBaseUrl.trimEnd('/') + "/v1/market/flow?mint=" + encoded)
                    .header("Authorization", "Bearer " + bearerToken)
                    .get().build()
                execute(request)
            }
            VoiceOperation.GET_POSITIONS -> {
                val request = Request.Builder()
                    .url(apiBaseUrl.trimEnd('/') + "/v1/paper/positions?status=open&limit=20")
                    .header("Authorization", "Bearer " + bearerToken)
                    .get().build()
                execute(request)
            }
            VoiceOperation.GET_LAST_TRADE -> {
                val request = Request.Builder()
                    .url(apiBaseUrl.trimEnd('/') + "/v1/paper/last-trade")
                    .header("Authorization", "Bearer " + bearerToken)
                    .get().build()
                execute(request)
            }
            VoiceOperation.GET_STATUS,
            VoiceOperation.GET_BALANCE,
            VoiceOperation.GET_PNL -> {
                val request = Request.Builder()
                    .url(apiBaseUrl.trimEnd('/') + "/v1/strategy/telemetry")
                    .header("Authorization", "Bearer " + bearerToken)
                    .get().build()
                execute(request)
            }
        }
    }

    fun listDeviceEvents(bearerToken: String, afterId: Long, limit: Int = 50): JSONObject {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        require(bearerToken.isNotBlank() && !bearerToken.any { it.isWhitespace() })
        require(afterId >= 0 && limit in 1..100)
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/device/events?after_id=" + afterId + "&limit=" + limit)
            .header("Authorization", "Bearer " + bearerToken)
            .get().build()
        return execute(request)
    }

    fun acknowledgeDeviceEvent(eventId: String, bearerToken: String): JSONObject {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        require(eventId.matches(Regex("[0-9a-fA-F-]{36}")))
        require(bearerToken.isNotBlank() && !bearerToken.any { it.isWhitespace() })
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/device/events/" + eventId + "/ack")
            .header("Authorization", "Bearer " + bearerToken)
            .post(JSONObject().toString().toRequestBody(JSON_MEDIA_TYPE))
            .build()
        return execute(request)
    }

    fun openDeviceEventsSocket(afterId: Long, bearerToken: String, listener: WebSocketListener): WebSocket {
        require(apiBaseUrl.startsWith("https://") && !apiBaseUrl.contains(".invalid"))
        require(afterId >= 0)
        require(bearerToken.isNotBlank() && !bearerToken.any { it.isWhitespace() })
        val url = apiBaseUrl.trimEnd('/').replaceFirst("https://", "wss://") +
            "/v1/device/events/ws?after_id=" + afterId
        val request = Request.Builder()
            .url(url)
            .header("Authorization", "Bearer " + bearerToken)
            .build()
        return webSocketClient.newWebSocket(request, listener)
    }

    private fun acceptTokenResponse(response: JSONObject): String {
        val newAccess = response.getString("access_token")
        val refresh = response.getString("refresh_token")
        val expiresIn = response.optLong("expires_in", 900L).coerceIn(60L, 900L)
        tokenStore.save(refresh)
        accessToken = newAccess
        accessExpiresAtMs = System.currentTimeMillis() + expiresIn * 1000L - 30_000L
        return newAccess
    }

    private fun post(path: String, body: JSONObject): JSONObject {
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + path)
            .post(body.toString().toRequestBody(JSON_MEDIA_TYPE))
            .build()
        return execute(request)
    }

    private fun execute(request: Request): JSONObject {
        client.newCall(request).execute().use { response ->
            val text = response.body?.string().orEmpty()
            if (!response.isSuccessful) {
                throw IOException("API HTTP " + response.code + ": " + text.take(160))
            }
            return JSONObject(text)
        }
    }

    companion object {
        private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()
    }
}
