package com.uepceo.pumppilot

import android.os.Bundle
import android.content.Intent
import android.os.Handler
import android.os.Looper
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.clickable
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.nativeCanvas
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONObject
import java.util.concurrent.TimeUnit

private val Navy = Color(0xFF080D1A)
private val Panel = Color(0xFF111827)
private val Cyan = Color(0xFF53D8E8)
private val Muted = Color(0xFF94A3B8)
private val Danger = Color(0xFFFF647C)
private val Good = Color(0xFF54D6A0)

class FeedRepository(private val apiBaseUrl: String, private val client: OkHttpClient = OkHttpClient.Builder()
    .connectTimeout(5, TimeUnit.SECONDS).readTimeout(0, TimeUnit.MILLISECONDS)
    .pingInterval(15, TimeUnit.SECONDS).build()) {
    private var socket: WebSocket? = null
    fun connect(listener: WebSocketListener, bearerToken: String?, afterId: Long): Boolean {
        if (!apiBaseUrl.startsWith("https://") || apiBaseUrl.contains(".invalid")) return false
        if (bearerToken.isNullOrBlank() || bearerToken.length > 4096 || bearerToken.any { it.isWhitespace() }) return false
        if (afterId < 0) return false
        val url = apiBaseUrl.trimEnd('/').replaceFirst("https://", "wss://") + "/v1/graph/stream?after_id=" + afterId
        val request = Request.Builder().url(url)
            .header("Authorization", "Bearer " + bearerToken)
            .build()
        socket = client.newWebSocket(request, listener)
        return true
    }
    fun disconnect() { socket?.close(1000, "user_stop"); socket = null }
}

private data class ChatMessage(val role: String, val content: String)

private class AssistantChatClient(
    private val apiBaseUrl: String,
    private val client: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS).readTimeout(25, TimeUnit.SECONDS).build(),
) {
    fun startFirstOpenCalibration(token: String): JSONObject {
        if (!apiBaseUrl.startsWith("https://") || apiBaseUrl.contains(".invalid"))
            throw IllegalStateException("Backend HTTPS no configurado.")
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/runtime/first-open")
            .header("Authorization", "Bearer " + token)
            .post("{}".toRequestBody("application/json; charset=utf-8".toMediaType()))
            .build()
        client.newCall(request).execute().use { response ->
            val raw = response.body?.string().orEmpty()
            if (!response.isSuccessful) throw IllegalStateException("Inicio de calibración no disponible (" + response.code + ").")
            return JSONObject(raw)
        }
    }

    fun telemetry(token: String): JSONObject {
        if (!apiBaseUrl.startsWith("https://") || apiBaseUrl.contains(".invalid"))
            throw IllegalStateException("Backend HTTPS no configurado.")
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/strategy/telemetry")
            .header("Authorization", "Bearer " + token)
            .get().build()
        client.newCall(request).execute().use { response ->
            val raw = response.body?.string().orEmpty()
            if (!response.isSuccessful) throw IllegalStateException("Telemetría no disponible (" + response.code + ").")
            return JSONObject(raw)
        }
    }

    fun ask(token: String, message: String, history: List<ChatMessage>): String {
        if (!apiBaseUrl.startsWith("https://") || apiBaseUrl.contains(".invalid"))
            throw IllegalStateException("Backend HTTPS no configurado.")
        val payload = JSONObject()
            .put("message", message)
            .put("history", org.json.JSONArray().apply {
                history.takeLast(12).forEach { put(JSONObject().put("role", it.role).put("content", it.content)) }
            })
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/assistant/chat")
            .header("Authorization", "Bearer " + token)
            .post(payload.toString().toRequestBody("application/json; charset=utf-8".toMediaType()))
            .build()
        client.newCall(request).execute().use { response ->
            val raw = response.body?.string().orEmpty()
            if (!response.isSuccessful) {
                val reason = runCatching { JSONObject(raw).optString("message") }.getOrNull()
                    ?.takeIf { it.isNotBlank() } ?: "Servicio de chat no disponible (" + response.code + ")."
                throw IllegalStateException(reason)
            }
            val answer = JSONObject(raw).optString("answer")
            if (answer.isBlank()) throw IllegalStateException("Respuesta vacía del asistente.")
            return answer
        }
    }
}

private class WalletOverviewClient(
    private val apiBaseUrl: String,
    private val client: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS).readTimeout(20, TimeUnit.SECONDS).build(),
) {
    fun fetch(token: String): JSONObject {
        if (!apiBaseUrl.startsWith("https://") || apiBaseUrl.contains(".invalid"))
            throw IllegalStateException("Backend HTTPS no configurado.")
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/wallet/overview")
            .header("Authorization", "Bearer " + token)
            .get().build()
        client.newCall(request).execute().use { response ->
            val raw = response.body?.string().orEmpty()
            if (!response.isSuccessful) {
                val reason = runCatching { JSONObject(raw).optString("message") }.getOrNull()
                    ?.takeIf { it.isNotBlank() } ?: "Cartera no disponible (" + response.code + ")."
                throw IllegalStateException(reason)
            }
            return JSONObject(raw)
        }
    }
}

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent { PumpPilotScreen() }
    }
}

private enum class Tab { RADAR, MAP, WALLET, LAB }

private data class LabScenario(val name:String,val expected:String,val dangerous:Boolean)

private data class GraphUiEvent(val eventId:Long,val from:String,val to:String,val relation:String,val signature:String,val eventIndex:Int,val providerId:String,val slot:Long,val observedAtMs:Long,val providerAgreementCount:Int,val providerQuorum:Boolean,val amount:Double?)
private data class GraphMarketLink(val from:String,val to:String,val slot:Long,val reserveSol:Double?,val quoteQuorum:Boolean,val ageMs:Long?)

@Composable
fun PumpPilotScreen() {
    val context = LocalContext.current
    val sessionManager = remember { DeviceSessionManager(context, BuildConfig.PUMPPILOT_API_URL) }
    val repository = remember { FeedRepository(BuildConfig.PUMPPILOT_API_URL) }
    val scope = rememberCoroutineScope()
    var tab by remember { mutableStateOf(Tab.RADAR) }
    var running by remember { mutableStateOf(false) }
    var connected by remember { mutableStateOf(false) }
    var status by remember { mutableStateOf("Backend no configurado") }
    var pairingCode by remember { mutableStateOf("") }
    var authStatus by remember { mutableStateOf("Dispositivo sin vincular") }
    var accessToken by remember { mutableStateOf<String?>(null) }
    var graphCursor by remember { mutableLongStateOf(0L) }
    var graphEvents by remember { mutableStateOf(emptyList<GraphUiEvent>()) }
    var labSessionId by remember { mutableStateOf<String?>(null) }
    var labSocket by remember { mutableStateOf<WebSocket?>(null) }
    var labConnected by remember { mutableStateOf(false) }
    var labSequence by remember { mutableIntStateOf(0) }
    var labRelayStatus by remember { mutableStateOf("Telemetría desactivada") }
    var brainExpanded by remember { mutableStateOf(false) }
    var chatInput by remember { mutableStateOf("") }
    var chatBusy by remember { mutableStateOf(false) }
    var chatError by remember { mutableStateOf<String?>(null) }
    val chatMessages = remember { mutableStateListOf<ChatMessage>() }
    val assistantClient = remember { AssistantChatClient(BuildConfig.PUMPPILOT_API_URL) }
    var brainHealth by remember { mutableStateOf("Sin informe") }
    var brainHealthReason by remember { mutableStateOf("") }
    var brainEntriesFrozen by remember { mutableStateOf(false) }
    var candidateSummary by remember { mutableStateOf("Candidatos: sin datos") }
    var calibrationSummary by remember { mutableStateOf("Calibración: esperando primer arranque") }
    var brainActions by remember { mutableStateOf(emptyList<String>()) }
    var pumpfunReadStatus by remember { mutableStateOf("Wallet no vinculada") }
    var pumpfunWalletLabel by remember { mutableStateOf("") }
    var pumpfunReadAt by remember { mutableStateOf("") }
    var turnkeyWalletStatus by remember { mutableStateOf("Turnkey sin configurar") }
    var turnkeyWalletLabel by remember { mutableStateOf("") }
    var brainEvidenceSummary by remember { mutableStateOf("Evidencia Neon: esperando consulta") }
    val walletClient = remember { WalletOverviewClient(BuildConfig.PUMPPILOT_API_URL) }
    var walletOverview by remember { mutableStateOf<JSONObject?>(null) }
    var walletLoading by remember { mutableStateOf(false) }
    var walletLoaded by remember { mutableStateOf(false) }
    var walletError by remember { mutableStateOf<String?>(null) }
    var withdrawalAmount by remember { mutableStateOf("") }
    var withdrawalDestination by remember { mutableStateOf("") }

    LaunchedEffect(accessToken) {
        val token = accessToken
        if (!token.isNullOrBlank()) {
            try {
                withContext(Dispatchers.IO) { assistantClient.startFirstOpenCalibration(token) }
            } catch (_: Exception) {
                authStatus = "Sesión vinculada; calibración pendiente de sincronización."
            }
        }
    }

    LaunchedEffect(brainExpanded, accessToken) {
        val token = accessToken
        if (brainExpanded && !token.isNullOrBlank()) {
            while (true) {
                try {
                    val telemetry = withContext(Dispatchers.IO) { assistantClient.telemetry(token) }
                    brainHealth = telemetry.optString("strategy_health_status", "Sin informe")
                    brainHealthReason = telemetry.optString("strategy_health_reason", "")
                    brainEntriesFrozen = telemetry.optBoolean("entries_frozen", true)
                    val calibration = telemetry.optJSONObject("learning_calibration")
                    calibrationSummary = if (calibration == null || !calibration.optBoolean("started", false)) {
                        "Calibración: pendiente de primer arranque"
                    } else if (calibration.optBoolean("ready", false)) {
                        "Calibración completada · evidencias mínimas verificadas"
                    } else {
                        "Aprendizaje de mercado · " + (calibration.optLong("remaining_seconds") / 3600) +
                            " h restantes · bloqueos: " +
                            (calibration.optJSONArray("blocking_reasons")?.let { arr ->
                                (0 until arr.length()).joinToString(", ") { arr.optString(it) }
                            } ?: "evidencia insuficiente")
                    }
                    val candidates = telemetry.optJSONObject("candidate_counts")
                    candidateSummary = if (candidates == null) "Candidatos: sin datos" else
                        "En espera de evidencias: " + candidates.optInt("awaiting_evidence") +
                        " · Pendientes del motor: " + candidates.optInt("awaiting_engine_input") +
                        " · Bloqueados por riesgo: " + candidates.optInt("blocked")
                    val evidence = telemetry.optJSONObject("evidence_inventory")
                    brainEvidenceSummary = if (evidence == null) {
                        "Evidencia Neon: inventario no disponible"
                    } else {
                        val missing = evidence.optJSONArray("missing_sources")
                        val missingText = if (missing == null || missing.length() == 0) "sin faltantes declarados" else
                            (0 until missing.length()).joinToString(", ") { missing.optString(it) }
                        "24 h · raw " + evidence.optLong("raw_notifications_24h") +
                            " · decodificados " + evidence.optLong("decoded_events_24h") +
                            " · mercado " + evidence.optLong("market_snapshots_24h") +
                            " · velas " + evidence.optLong("ohlcv_candles_24h") +
                            " · grafo " + evidence.optLong("wallet_graph_evidence_24h") +
                            " · flujos " + evidence.optLong("capital_flows_24h") +
                            " · faltan: " + missingText +
                            " · RPC: " + (evidence.optJSONArray("providers")?.let { providers ->
                                (0 until providers.length()).joinToString(", ") { index ->
                                    val provider = providers.optJSONObject(index)
                                    if (provider == null) "desconocido" else
                                        provider.optString("provider_id") + "=" +
                                        (if(provider.optBoolean("connected")) "conectado" else "caído") +
                                        (if(provider.optBoolean("integrity_blocked")) "/bloqueado" else "") +
                                        " slot " + provider.optLong("last_slot")
                                }
                            } ?: "sin datos")
                    }
                    val decisions = telemetry.optJSONArray("recent_decisions")
                    val items = mutableListOf<String>()
                    if (decisions != null) {
                        for (index in 0 until minOf(decisions.length(), 8)) {
                            val item = decisions.optJSONObject(index) ?: continue
                            val reasons = item.optJSONArray("reasons")
                            val reasonText = if (reasons == null) "" else (0 until reasons.length())
                                .map { reasons.optString(it) }
                                .filter { it.isNotBlank() }
                                .joinToString(", ")
                            items.add(
                                item.optString("action") + " · " + item.optString("mint").take(8) +
                                " · score " + item.optInt("score") +
                                if(reasonText.isNotBlank()) " · " + reasonText else ""
                            )
                        }
                    }
                    brainActions = items
                    val pumpfun = telemetry.optJSONObject("pumpfun_readonly")
                    pumpfunReadStatus = when (pumpfun?.optString("status")) {
                        "ok" -> if (pumpfun.optString("degraded").isNotBlank()) "Lectura parcial/degradada" else "Datos oficiales recibidos"
                        "error" -> "Error: " + pumpfun.optString("error_code", "desconocido")
                        "pending" -> "Esperando primera lectura"
                        else -> "Wallet no vinculada"
                    }
                    pumpfunWalletLabel = pumpfun?.optString("wallet", "")?.let {
                        if (it.length > 12) it.take(6) + "…" + it.takeLast(4) else it
                    } ?: ""
                    pumpfunReadAt = pumpfun?.optLong("fetched_at_ms", 0L)?.takeIf { it > 0L }?.let {
                        java.text.SimpleDateFormat("HH:mm:ss", java.util.Locale.getDefault()).format(java.util.Date(it))
                    } ?: ""
                    val turnkey = telemetry.optJSONObject("turnkey_wallet")
                    turnkeyWalletStatus = when (turnkey?.optString("status")) {
                        "connected" -> "Turnkey conectado · firma deshabilitada"
                        "not_configured" -> "Turnkey pendiente de configuración"
                        "account_context_missing" -> "Turnkey: falta vincular la cuenta PumpPilot"
                        "account_binding_mismatch" -> "Turnkey: wallet asociada a otra cuenta"
                        "signer_dependency_missing" -> "Falta dependencia del firmante"
                        "preflight_timeout" -> "Turnkey: tiempo de espera agotado"
                        "unavailable_or_key_mismatch" -> "Turnkey: wallet o credenciales no verificadas"
                        else -> "Turnkey: preflight no disponible"
                    }
                    turnkeyWalletLabel = turnkey?.optString("wallet_public_key", "")?.let {
                        if (it.length > 12) it.take(6) + "…" + it.takeLast(4) else it
                    } ?: ""
                } catch (_: Exception) {
                    brainHealth = "Telemetría no disponible"
                }
                kotlinx.coroutines.delay(300_000)
            }
        }
    }

    fun sendAssistantMessage() {
        val question = chatInput.trim()
        val token = accessToken
        if (question.isEmpty() || token.isNullOrBlank() || chatBusy) return
        chatMessages.add(ChatMessage("user", question))
        val history = chatMessages.dropLast(1).toList()
        chatInput = ""
        chatError = null
        chatBusy = true
        scope.launch {
            try {
                val answer = withContext(Dispatchers.IO) {
                    assistantClient.ask(token, question, history)
                }
                chatMessages.add(ChatMessage("assistant", answer))
                while (chatMessages.size > 24) chatMessages.removeAt(0)
            } catch (error: Exception) {
                chatError = error.message ?: "No se pudo consultar PumpPilot."
            } finally {
                chatBusy = false
            }
        }
    }

    fun addGraphEvent(event: GraphUiEvent) {
        graphEvents = (graphEvents.filterNot {
            it.signature == event.signature && it.eventIndex == event.eventIndex
        } + event).takeLast(300)
    }

    LaunchedEffect(sessionManager) {
        val token = withContext(Dispatchers.IO) { sessionManager.currentAccessToken() }
        accessToken = token
        if (token != null) {
            authStatus = "Dispositivo vinculado. Sesión segura disponible."
            try {
                graphCursor = withContext(Dispatchers.IO) { sessionManager.currentGraphCursor(token) }
            } catch (_: Exception) {
                authStatus = "Sesión vinculada; API de grafo temporalmente no disponible."
            }
        } else {
            authStatus = "Introduce un código de vinculación de un solo uso."
        }
    }

    fun pairDevice() {
        val code = pairingCode.trim()
        scope.launch {
            authStatus = "Validando código de vinculación…"
            try {
                val token = withContext(Dispatchers.IO) { sessionManager.pair(code) }
                accessToken = token
                pairingCode = ""
                authStatus = "Dispositivo vinculado. Refresh token cifrado en Android Keystore."
                try {
                    graphCursor = withContext(Dispatchers.IO) { sessionManager.currentGraphCursor(token) }
                } catch (_: Exception) {
                    authStatus = "Vinculado. El cursor del grafo se cargará al conectar."
                }
            } catch (error: Exception) {
                authStatus = "No se pudo vincular: " + (error.message ?: "error desconocido").take(120)
            }
        }
    }

    fun refreshWallet() {
        val token = accessToken
        if (token.isNullOrBlank() || walletLoading) return
        walletLoading = true
        walletError = null
        scope.launch {
            try {
                val result = withContext(Dispatchers.IO) { walletClient.fetch(token) }
                walletOverview = result
                walletLoaded = true
            } catch (error: Exception) {
                walletError = error.message ?: "No se pudo consultar la cartera."
            } finally {
                walletLoading = false
            }
        }
    }

    LaunchedEffect(tab, accessToken) {
        if (tab == Tab.WALLET && !accessToken.isNullOrBlank() && !walletLoaded && !walletLoading) {
            refreshWallet()
        }
    }

    fun revokeDevice() {
        scope.launch {
            try {
                val activeLabSession = labSessionId
                withContext(Dispatchers.IO) {
                    val token = sessionManager.currentAccessToken()
                    if (token != null && activeLabSession != null) {
                        runCatching { sessionManager.endLabSession(activeLabSession, token) }
                    }
                    sessionManager.revoke()
                }
                labSocket?.close(1000, "device_revoked")
                labSocket = null
                labConnected = false
                labSessionId = null
                labRelayStatus = "Telemetría detenida por revocación del dispositivo."
                accessToken = null
                walletOverview = null
                walletLoaded = false
                repository.disconnect()
                running = false
                connected = false
                authStatus = "Sesión revocada y refresh token eliminado del dispositivo."
                status = "Feed detenido"
            } catch (error: Exception) {
                authStatus = "No se pudo revocar: " + (error.message ?: "error").take(100)
            }
        }
    }


    fun sendLabEvent(eventType: String, scenario: String?, payload: JSONObject): Boolean {
        val socket = labSocket ?: return false
        val message = JSONObject()
            .put("sequence_no", labSequence)
            .put("event_type", eventType)
            .put("occurred_at", java.time.Instant.now().toString())
            .put("payload", payload)
        if (scenario != null) message.put("scenario", scenario)
        val sent = socket.send(message.toString())
        if (sent) labSequence += 1
        else labRelayStatus = "No se pudo encolar el evento de laboratorio."
        return sent
    }

    fun startLabSharing() {
        scope.launch {
            labRelayStatus = "Creando sesión con consentimiento explícito…"
            var pendingSessionId: String? = null
            try {
                val token = withContext(Dispatchers.IO) { sessionManager.currentAccessToken() }
                    ?: throw IllegalStateException("Vincula primero el dispositivo.")
                val sessionId = withContext(Dispatchers.IO) {
                    sessionManager.createLabSession(token, "synthetic", BuildConfig.VERSION_NAME)
                }
                pendingSessionId = sessionId
                labSessionId = sessionId
                labSequence = 0
                labConnected = false
                val listener = object : WebSocketListener() {
                    override fun onOpen(webSocket: WebSocket, response: Response) {
                        Handler(Looper.getMainLooper()).post {
                            if (labSessionId != sessionId) {
                                webSocket.close(1000, "stale_lab_session")
                                return@post
                            }
                            labSocket = webSocket
                            labConnected = true
                            labRelayStatus = "Sesión compartida activa · " + sessionId
                            sendLabEvent(
                                "session_started", null,
                                JSONObject().put("mode", "synthetic").put("build_version", BuildConfig.VERSION_NAME),
                            )
                        }
                    }
                    override fun onMessage(webSocket: WebSocket, text: String) {
                        try {
                            val message = JSONObject(text)
                            if (message.optString("type") == "ack") {
                                Handler(Looper.getMainLooper()).post {
                                    labRelayStatus = "Evento confirmado · secuencia " + message.optInt("sequence_no")
                                }
                            } else if (message.optString("type") == "error") {
                                Handler(Looper.getMainLooper()).post {
                                    labRelayStatus = "Relay: " + message.optString("error")
                                }
                            }
                        } catch (_: Exception) { }
                    }
                    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                        Handler(Looper.getMainLooper()).post {
                            if (labSessionId == sessionId) {
                                labConnected = false
                                if (labSocket === webSocket) labSocket = null
                                labRelayStatus = "Relay desconectado: " + (t.message ?: "error")
                                labSessionId = null
                                scope.launch {
                                    try {
                                        withContext(Dispatchers.IO) {
                                            val fresh = sessionManager.currentAccessToken()
                                            if (fresh != null) sessionManager.endLabSession(sessionId, fresh)
                                        }
                                    } catch (_: Exception) { }
                                }
                            }
                        }
                    }
                    override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                        Handler(Looper.getMainLooper()).post {
                            if (labSessionId == sessionId) {
                                labConnected = false
                                if (labSocket === webSocket) labSocket = null
                                labRelayStatus = "Sesión compartida cerrada."
                                labSessionId = null
                                scope.launch {
                                    withContext(Dispatchers.IO) {
                                        val fresh = sessionManager.currentAccessToken()
                                        if (fresh != null) sessionManager.endLabSession(sessionId, fresh)
                                    }
                                }
                            }
                        }
                    }
                }
                val socket = sessionManager.openLabSocket(sessionId, token, listener)
                labSocket = socket
                labRelayStatus = "Abriendo canal seguro de laboratorio…"
            } catch (error: Exception) {
                labConnected = false
                labSocket = null
                labSessionId = null
                val cleanupSessionId = pendingSessionId
                if (cleanupSessionId != null) {
                    withContext(Dispatchers.IO) {
                        val fresh = sessionManager.currentAccessToken()
                        if (fresh != null) sessionManager.endLabSession(cleanupSessionId, fresh)
                    }
                }
                labRelayStatus = "No se pudo iniciar el relay: " + (error.message ?: "error").take(120)
            }
        }
    }

    fun stopLabSharing() {
        val sessionId = labSessionId
        val queued = sendLabEvent("session_ended", null, JSONObject().put("reason", "user_stop"))
        labSocket?.close(1000, "user_stop")
        labSocket = null
        labConnected = false
        labSessionId = null
        if (!queued && sessionId != null) {
            scope.launch {
                try {
                    withContext(Dispatchers.IO) {
                        val token = sessionManager.currentAccessToken()
                        if (token != null) sessionManager.endLabSession(sessionId, token)
                    }
                } catch (_: Exception) {
                    labRelayStatus = "Sesión cerrada localmente; no se pudo confirmar el cierre remoto."
                }
            }
        }
        labRelayStatus = "Cierre de sesión solicitado."
    }

    fun reportLabScenario(name: String, expected: String, dangerous: Boolean) {
        sendLabEvent(
            "lab_scenario", name,
            JSONObject()
                .put("scenario_name", name)
                .put("expected_action", expected)
                .put("dangerous_expected", dangerous)
                .put("source", "android_virtual_lab"),
        )
    }

    fun toggleFeed() {
        if (running) {
            repository.disconnect()
            running = false
            connected = false
            status = "Radar detenido"
            return
        }
        scope.launch {
            status = "Renovando credenciales y preparando el canal…"
            val token = withContext(Dispatchers.IO) { sessionManager.currentAccessToken() }
            if (token.isNullOrBlank()) {
                accessToken = null
                authStatus = "Sesión caducada o revocada. Vuelve a vincular el dispositivo."
                status = "Vincula primero este dispositivo con un código de un solo uso."
                return@launch
            }
            accessToken = token
            val cursor = try {
                if (graphCursor > 0L) graphCursor
                else withContext(Dispatchers.IO) { sessionManager.currentGraphCursor(token) }
            } catch (_: Exception) {
                status = "No se pudo consultar el cursor del grafo."
                return@launch
            }
            graphCursor = cursor
            val listener = object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    Handler(Looper.getMainLooper()).post {
                        connected = true
                        status = "WSS autenticado. Esperando nuevas relaciones verificadas."
                    }
                }
                override fun onMessage(webSocket: WebSocket, text: String) {
                    try {
                        val json = JSONObject(text)
                        if (json.optString("type") == "wallet.graph.edge") {
                            val event = GraphUiEvent(
                                json.optLong("event_id", 0L), json.getString("from"), json.getString("to"),
                                json.getString("relation"), json.getString("signature"),
                                json.optInt("event_index", 0), json.getString("provider_id"),
                                json.getLong("slot"), json.getLong("observed_at_ms"),
                                json.optInt("provider_agreement_count", 0),
                                json.optBoolean("provider_quorum", false),
                                if (json.has("amount_quote")) json.optDouble("amount_quote") else null,
                            )
                            Handler(Looper.getMainLooper()).post {
                                addGraphEvent(event)
                                status = "Grafo actualizado · " + graphEvents.size + " relaciones"
                            }
                        }
                    } catch (_: Exception) {
                        Handler(Looper.getMainLooper()).post {
                            status = "Evento WSS ignorado: formato no reconocido"
                        }
                    }
                }
                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    Handler(Looper.getMainLooper()).post {
                        connected = false
                        running = false
                        status = "Error WSS: " + (t.message ?: "desconocido")
                    }
                }
                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    Handler(Looper.getMainLooper()).post {
                        connected = false
                        running = false
                        status = "Canal WSS cerrado"
                    }
                }
            }
            val accepted = repository.connect(listener, token, cursor)
            if (!accepted) {
                running = false
                status = "Endpoint HTTPS no configurado o token inválido. Conexión rechazada."
            } else {
                running = true
                status = "Abriendo canal WSS autenticado…"
            }
        }
    }

    DisposableEffect(repository, labSocket) {
        onDispose {
            repository.disconnect()
            labSocket?.close(1000, "app_disposed")
        }
    }
    MaterialTheme(colorScheme = darkColorScheme(primary=Cyan, background=Navy, surface=Panel, onSurface=Color.White)) {
        Scaffold(containerColor=Navy, bottomBar={
            NavigationBar(containerColor=Panel) {
                NavigationBarItem(selected=tab==Tab.RADAR,onClick={tab=Tab.RADAR},icon={},label={Text("Inicio")})
                NavigationBarItem(selected=tab==Tab.MAP,onClick={tab=Tab.MAP},icon={},label={Text("On-chain")})
                NavigationBarItem(selected=tab==Tab.WALLET,onClick={tab=Tab.WALLET},icon={},label={Text("Wallet")})
            }
        }) { padding ->
            Column(Modifier.fillMaxSize().verticalScroll(rememberScrollState()).padding(padding).padding(horizontal=16.dp, vertical=12.dp), verticalArrangement=Arrangement.spacedBy(12.dp)) {
                Text("PUMPPILOT", style=MaterialTheme.typography.titleLarge, color=Color.White)
                Text("SOLANA  /  PUMP.FUN  /  PAPER RESEARCH", style=MaterialTheme.typography.labelSmall, color=Muted)
                LocalRuntimePanel()
                when(tab) {
                    Tab.RADAR -> RadarScreen(
                        running, connected, status, pairingCode, authStatus, accessToken != null,
                        onPairCodeChange={ pairingCode = it },
                        onPair={ pairDevice() },
                        onRevoke={ revokeDevice() },
                        onToggle={ toggleFeed() },
                    )
                    Tab.MAP -> WalletMapScreen(graphEvents, sessionManager, accessToken) { events, cursor ->
                        graphCursor = cursor
                        events.forEach { addGraphEvent(it) }
                    }
                    Tab.WALLET -> WalletScreen(
                        overview = walletOverview,
                        loading = walletLoading,
                        error = walletError,
                        hasSession = accessToken != null,
                        amount = withdrawalAmount,
                        destination = withdrawalDestination,
                        onAmountChange = { withdrawalAmount = it },
                        onDestinationChange = { withdrawalDestination = it },
                        onRefresh = { refreshWallet() },
                        onCopyAddress = { address ->
                            val clipboard = context.getSystemService(android.content.Context.CLIPBOARD_SERVICE) as android.content.ClipboardManager
                            clipboard.setPrimaryClip(android.content.ClipData.newPlainText("PumpPilot wallet", address))
                        },
                    )
                    Tab.LAB -> Unit
                }
                BrainConsole(
                    expanded = brainExpanded,
                    onExpandedChange = { brainExpanded = it },
                    status = status,
                    connected = connected,
                    hasSession = accessToken != null,
                    messages = chatMessages,
                    input = chatInput,
                    busy = chatBusy,
                    error = chatError,
                    onInputChange = { chatInput = it },
                    onSend = { sendAssistantMessage() },
                    recentEvents = graphEvents.takeLast(5).reversed(),
                    healthStatus = brainHealth,
                    healthReason = brainHealthReason,
                    entriesFrozen = brainEntriesFrozen,
                    candidateSummary = candidateSummary,
                    calibrationSummary = calibrationSummary,
                    actions = brainActions,
                    pumpfunReadStatus = pumpfunReadStatus,
                    pumpfunWalletLabel = pumpfunWalletLabel,
                    pumpfunReadAt = pumpfunReadAt,
                    turnkeyWalletStatus = turnkeyWalletStatus,
                    turnkeyWalletLabel = turnkeyWalletLabel,
                    evidenceSummary = brainEvidenceSummary,
                )
            }
        }
    }
}

@Composable
private fun BrainConsole(
    expanded: Boolean,
    onExpandedChange: (Boolean) -> Unit,
    status: String,
    connected: Boolean,
    hasSession: Boolean,
    messages: List<ChatMessage>,
    input: String,
    busy: Boolean,
    error: String?,
    onInputChange: (String) -> Unit,
    onSend: () -> Unit,
    recentEvents: List<GraphUiEvent>,
    healthStatus: String,
    healthReason: String,
    entriesFrozen: Boolean,
    candidateSummary: String,
    calibrationSummary: String,
    actions: List<String>,
    pumpfunReadStatus: String,
    pumpfunWalletLabel: String,
    pumpfunReadAt: String,
    turnkeyWalletStatus: String,
    turnkeyWalletLabel: String,
    evidenceSummary: String,
) {
    PanelCard {
        Row(
            Modifier.fillMaxWidth().clickable { onExpandedChange(!expanded) },
            horizontalArrangement = Arrangement.SpaceBetween,
            verticalAlignment = androidx.compose.ui.Alignment.CenterVertically,
        ) {
            Column(Modifier.weight(1f)) {
                Text("PUMPPILOT · CEREBRO", color=Cyan, style=MaterialTheme.typography.titleMedium)
                Text(if(connected) "Supervisión on-chain conectada" else status, color=Muted, fontSize=12.sp, maxLines=2)
            }
            Text(if(expanded) "−" else "+", color=Cyan, style=MaterialTheme.typography.headlineSmall)
        }
        if(expanded) {
            Divider(color=Muted.copy(alpha=.25f))
            Text("MOTIVOS Y ACCIONES", color=Cyan, style=MaterialTheme.typography.labelMedium)
            Text(
                "Se muestran decisiones, reglas activadas y eventos verificables. El razonamiento interno privado no se expone.",
                color=Muted, fontSize=12.sp,
            )
            Text("Calidad de estrategia: "+healthStatus, color=if(healthStatus=="critical") Danger else if(healthStatus=="degraded") Color(0xFFFFC266) else Good, fontSize=13.sp)
            if(entriesFrozen) Text("CIRCUITO DE SEGURIDAD: nuevas entradas congeladas", color=Danger, fontSize=12.sp)
            if(healthReason.isNotBlank()) Text(healthReason, color=Muted, fontSize=11.sp)
            Text(candidateSummary, color=Muted, fontSize=12.sp)
            Text("NEON · EVIDENCIA DEL CEREBRO", color=Cyan, style=MaterialTheme.typography.labelSmall)
            Text(evidenceSummary, color=Muted, fontSize=11.sp)
            Text(calibrationSummary, color=if(calibrationSummary.contains("completada")) Good else Danger, fontSize=12.sp)
            Text("PUMP.FUN · SOLO LECTURA", color=Cyan, style=MaterialTheme.typography.labelSmall)
            Text(pumpfunReadStatus + if(pumpfunReadAt.isNotBlank()) " · " + pumpfunReadAt else "", color=Muted, fontSize=12.sp)
            if(pumpfunWalletLabel.isNotBlank()) Text("Wallet verificada: "+pumpfunWalletLabel, color=Muted, fontSize=11.sp)
            Text("WALLET OPERATIVA · TURNKEY", color=Cyan, style=MaterialTheme.typography.labelSmall)
            Text(turnkeyWalletStatus, color=Muted, fontSize=12.sp)
            if(turnkeyWalletLabel.isNotBlank()) Text("Wallet del bot: "+turnkeyWalletLabel, color=Muted, fontSize=11.sp)
            if(actions.isNotEmpty()) {
                Text("ÚLTIMAS DECISIONES DEL MOTOR", color=Cyan, style=MaterialTheme.typography.labelSmall)
                actions.forEach { Text(it, color=Muted, fontSize=11.sp) }
            }
            if(recentEvents.isEmpty()) Text("Sin eventos on-chain recientes.", color=Muted, fontSize=12.sp)
            recentEvents.forEach { event ->
                Text(
                    event.from.take(8)+" → "+event.to.take(8)+" · "+event.relation+" · slot "+event.slot+
                        " · "+event.providerAgreementCount+"/2 proveedores"+(if(event.providerQuorum) " · quorum" else " · pendiente"),
                    color=Muted, fontSize=11.sp,
                )
            }
            Divider(color=Muted.copy(alpha=.25f))
            Text("CONSULTAR AL CEREBRO", color=Cyan, style=MaterialTheme.typography.labelMedium)
            messages.takeLast(8).forEach { message ->
                Text(
                    (if(message.role=="user") "TÚ · " else "PUMPPILOT · ")+message.content,
                    color=if(message.role=="user") Color.White else Good,
                    fontSize=12.sp,
                )
            }
            if(error!=null) Text(error, color=Danger, fontSize=12.sp)
            OutlinedTextField(
                value=input,
                onValueChange=onInputChange,
                modifier=Modifier.fillMaxWidth(),
                enabled=hasSession && !busy,
                minLines=1,
                maxLines=4,
                label={ Text("Pregunta sobre la estrategia o el estado") },
            )
            Button(
                onClick=onSend,
                enabled=hasSession && !busy && input.trim().isNotEmpty(),
                modifier=Modifier.fillMaxWidth(),
            ) { Text(if(busy) "CONSULTANDO…" else "ENVIAR CONSULTA") }
            if(!hasSession) Text("Vincula el dispositivo y solicita el permiso assistant:chat para usar el chat.", color=Muted, fontSize=11.sp)
        }
    }
}

@Composable
private fun PanelCard(content: @Composable ColumnScope.() -> Unit) {
    Card(colors=CardDefaults.cardColors(containerColor=Panel), modifier=Modifier.fillMaxWidth()) {
        Column(Modifier.padding(14.dp), verticalArrangement=Arrangement.spacedBy(8.dp), content=content)
    }
}

@Composable
private fun RadarScreen(
    running: Boolean,
    connected: Boolean,
    status: String,
    pairingCode: String,
    authStatus: String,
    hasSession: Boolean,
    onPairCodeChange: (String) -> Unit,
    onPair: () -> Unit,
    onRevoke: () -> Unit,
    onToggle: () -> Unit,
) {
    PanelCard {
        Text("VINCULACIÓN DEL DISPOSITIVO", color=Cyan, style=MaterialTheme.typography.titleMedium)
        Text(authStatus, color=Muted)
        OutlinedTextField(
            value=pairingCode,
            onValueChange=onPairCodeChange,
            modifier=Modifier.fillMaxWidth(),
            singleLine=true,
            label={ Text("Código de un solo uso") },
            visualTransformation=androidx.compose.ui.text.input.PasswordVisualTransformation(),
            enabled=!hasSession,
        )
        Row(horizontalArrangement=Arrangement.spacedBy(8.dp)) {
            Button(onClick=onPair, enabled=!hasSession && pairingCode.trim().length in 32..128) {
                Text("VINCULAR")
            }
            OutlinedButton(onClick=onRevoke, enabled=hasSession) {
                Text("REVOCAR")
            }
        }
        Text("El refresh token se cifra con Android Keystore. El access token solo permanece en memoria.", color=Muted, style=MaterialTheme.typography.bodySmall)
    }
    PanelCard {
        Text(if(connected) "FEED CONECTADO" else if(running) "CONECTANDO" else "RADAR DETENIDO", style=MaterialTheme.typography.titleMedium)
        Text(status, color=Muted)
        Button(onClick=onToggle, enabled=hasSession || running) {
            Text(if(running) "DETENER" else "CONECTAR FEED")
        }
    }
    PanelCard {
        Text("MODO PAPER", color=Cyan, style=MaterialTheme.typography.labelMedium)
        Text("0.000 SOL", style=MaterialTheme.typography.headlineLarge)
        Text("Sin wallet · Sin fondos reales", color=Muted)
    }
    PanelCard {
        Text("FILTROS DE SEGURIDAD", style=MaterialTheme.typography.titleMedium)
        Text("• Datos críticos desconocidos u obsoletos: rechazo.")
        Text("• Autoridades, concentración, creador y liquidez.")
        Text("• Simulación de salida y profundidad de mercado.")
        Text("• Señales explicables; ninguna puntuación garantiza seguridad.")
    }
    PanelCard {
        Text("EVENTOS RECIENTES", style=MaterialTheme.typography.titleMedium)
        Text("El grafo solo incorpora instrucciones decodificadas de transacciones confirmadas.", color=Muted)
    }
}

@Composable
private fun WalletScreen(
    overview: JSONObject?,
    loading: Boolean,
    error: String?,
    hasSession: Boolean,
    amount: String,
    destination: String,
    onAmountChange: (String) -> Unit,
    onDestinationChange: (String) -> Unit,
    onRefresh: () -> Unit,
    onCopyAddress: (String) -> Unit,
) {
    val address = overview?.optString("deposit_address")?.takeIf { it.isNotBlank() && it != "null" }
    val balanceVerified = overview?.optBoolean("balance_verified", false) == true
    val balanceStatus = overview?.optString("balance_status", "unavailable") ?: "unavailable"
    PanelCard {
        Text("BILLETERA OPERATIVA · TURNKEY", color=Cyan, style=MaterialTheme.typography.titleMedium)
        Text(
            when {
                !hasSession -> "Vincula primero el dispositivo para consultar la cartera."
                loading -> "Consultando Turnkey y dos RPC independientes…"
                error != null -> error
                overview == null -> "Pulsa actualizar para consultar la cartera."
                overview.optString("wallet_status") != "connected" -> "Turnkey: " + overview.optString("wallet_status")
                else -> "Wallet verificada · Solana Mainnet"
            },
            color=if(error!=null) Danger else Muted,
            fontSize=12.sp,
        )
        if (address != null) {
            Text("DIRECCIÓN PÚBLICA · NO FONDEAR AÚN", color=Danger, style=MaterialTheme.typography.labelSmall)
            Text(address, color=Color.White, fontSize=12.sp)
            Button(onClick={onCopyAddress(address)}, modifier=Modifier.fillMaxWidth()) {
                Text("COPIAR DIRECCIÓN")
            }
            Text("No envíes fondos todavía. La firma y la retirada no están implementadas ni probadas; primero hay que cerrar el ciclo completo para evitar fondos bloqueados.", color=Danger, fontSize=11.sp)
        } else {
            Text("La dirección no se muestra hasta verificar la cuenta Turnkey y su asociación con PumpPilot.", color=Muted, fontSize=12.sp)
        }
        if (balanceVerified) {
            Text("SALDO CONFIRMADO POR QUÓRUM RPC", color=Cyan, style=MaterialTheme.typography.labelSmall)
            Text(String.format(java.util.Locale.US, "%.9f SOL", overview?.optDouble("sol_balance", 0.0) ?: 0.0),
                color=Good, style=MaterialTheme.typography.headlineMedium)
            Text("Slot confirmado: " + overview?.optLong("slot"), color=Muted, fontSize=11.sp)
        } else {
            Text(
                if(balanceStatus=="provider_disagreement") "Saldo oculto: los dos proveedores RPC no coinciden."
                else "Saldo no verificado por dos proveedores RPC independientes.",
                color=Danger, fontSize=12.sp,
            )
        }
        overview?.optJSONArray("providers")?.let { providers ->
            for (index in 0 until providers.length()) {
                val item = providers.optJSONObject(index) ?: continue
                Text(item.optString("provider_id") + " · " + item.optString("status") +
                    if(item.has("slot")) " · slot " + item.optLong("slot") else "",
                    color=Muted, fontSize=11.sp)
            }
        }
        OutlinedButton(onClick=onRefresh, enabled=hasSession && !loading, modifier=Modifier.fillMaxWidth()) {
            Text(if(loading) "CONSULTANDO…" else "ACTUALIZAR SALDO")
        }
    }
    PanelCard {
        Text("RETIRAR SOL", color=Cyan, style=MaterialTheme.typography.titleMedium)
        Text("La interfaz queda preparada, pero la retirada está bloqueada: el firmante de transacciones y la conciliación de retiradas aún no están implementados. No se enviará ninguna operación.", color=Muted, fontSize=12.sp)
        OutlinedTextField(
            value=amount, onValueChange=onAmountChange, modifier=Modifier.fillMaxWidth(),
            singleLine=true, label={Text("Cantidad en SOL")}, enabled=true,
        )
        OutlinedTextField(
            value=destination, onValueChange=onDestinationChange, modifier=Modifier.fillMaxWidth(),
            singleLine=true, label={Text("Dirección de destino")}, enabled=true,
        )
        Button(onClick={}, enabled=false, modifier=Modifier.fillMaxWidth()) {
            Text("RETIRADAS DESHABILITADAS")
        }
        Text("La activación requerirá límites de importe, simulación, allowlist, firma Turnkey y verificación finalizada en ambos RPC.", color=Danger, fontSize=11.sp)
    }
    PanelCard {
        Text("SEGURIDAD DE CUSTODIA", color=Cyan, style=MaterialTheme.typography.labelMedium)
        Text("La clave privada permanece en Turnkey. Neon almacena evidencias y metadatos públicos, nunca frases de recuperación, claves privadas ni tokens de firma.", color=Muted, fontSize=12.sp)
        Text("La cartera del bot es independiente de tu wallet personal.", color=Muted, fontSize=12.sp)
    }
}

@Composable
private fun WalletMapScreen(
    events: List<GraphUiEvent>,
    sessionManager: DeviceSessionManager,
    accessToken: String?,
    onSnapshot: (List<GraphUiEvent>, Long) -> Unit,
) {
    var walletId by remember { mutableStateOf("") }
    var queryStatus by remember { mutableStateOf("Consulta una cartera para cargar su vecindario.") }
    var querying by remember { mutableStateOf(false) }
    var liquidityLinks by remember { mutableStateOf(emptyList<GraphMarketLink>()) }
    val scope = rememberCoroutineScope()
    val live = events.isNotEmpty() || liquidityLinks.isNotEmpty()
    val entityIds = remember(events,liquidityLinks) {
        (events.flatMap { listOf(it.from,it.to) } + liquidityLinks.flatMap { listOf(it.from,it.to) })
            .distinct().take(16)
    }

    fun queryWallet() {
        val target = walletId.trim()
        if (accessToken.isNullOrBlank()) {
            queryStatus = "Vincula el dispositivo antes de consultar el grafo."
            return
        }
        if (target.length !in 32..64) {
            queryStatus = "Introduce una dirección Solana válida."
            return
        }
        scope.launch {
            querying = true
            queryStatus = "Consultando relaciones y evidencias…"
            try {
                val token = withContext(Dispatchers.IO) { sessionManager.currentAccessToken() }
                    ?: throw IllegalStateException("Vincula el dispositivo para consultar el grafo.")
                val response = withContext(Dispatchers.IO) {
                    sessionManager.graphNeighborhood(target, token)
                }
                val edgeArray = response.optJSONArray("edges") ?: org.json.JSONArray()
                val snapshot = mutableListOf<GraphUiEvent>()
                val marketLinks = mutableListOf<GraphMarketLink>()
                for (index in 0 until edgeArray.length()) {
                    val edge = edgeArray.optJSONObject(index) ?: continue
                    val from = edge.optString("from")
                    val to = edge.optString("to")
                    val liquidity = edge.optJSONObject("liquidity")
                    if (liquidity != null) {
                        val reserveRaw = liquidity.optString("real_quote_reserves")
                        val reserveSol = reserveRaw.toDoubleOrNull()?.div(1_000_000_000.0)
                        marketLinks += GraphMarketLink(
                            from, to, liquidity.optLong("slot", 0L), reserveSol,
                            liquidity.optBoolean("provider_quorum", false),
                            if (liquidity.isNull("observed_at")) null else try {
                                java.time.Instant.parse(liquidity.optString("observed_at")).toEpochMilli()
                                    .let { (System.currentTimeMillis() - it).coerceAtLeast(0L) }
                            } catch (_: Exception) { null },
                        )
                    }
                    val evidenceRows = edge.optJSONArray("evidence") ?: continue
                    val evidence = evidenceRows.optJSONObject(0) ?: continue
                    val providerCount = (0 until evidenceRows.length()).mapNotNull { index ->
                        evidenceRows.optJSONObject(index)?.optString("provider_id")?.takeIf { it.isNotBlank() }
                    }.distinct().size
                    val observedAt = evidence.optString("observed_at")
                    val observedMs = try {
                        java.time.Instant.parse(observedAt).toEpochMilli()
                    } catch (_: Exception) {
                        0L
                    }
                    snapshot += GraphUiEvent(
                        edge.optLong("id", 0L), from, to, edge.getString("relation"), evidence.getString("signature"),
                        evidence.optInt("event_index", 0), evidence.getString("provider_id"),
                        evidence.optLong("slot", 0L), observedMs, providerCount, providerCount >= 2, null,
                    )
                }
                liquidityLinks = marketLinks
                val cursor = response.optLong("stream_cursor", 0L).coerceAtLeast(0L)
                onSnapshot(snapshot, cursor)
                queryStatus = "Vecindario cargado · " + snapshot.size + " evidencias · cursor " + cursor
            } catch (error: Exception) {
                queryStatus = "Error consultando grafo: " + (error.message ?: "desconocido").take(120)
            } finally {
                querying = false
            }
        }
    }

    PanelCard {
        Text("WALLET GRAPH", style=MaterialTheme.typography.titleMedium, color=Cyan)
        Text("Consulta una cartera y carga sus relaciones verificadas de un salto.")
        OutlinedTextField(
            value=walletId,
            onValueChange={walletId=it},
            modifier=Modifier.fillMaxWidth(),
            singleLine=true,
            label={Text("Dirección pública Solana")},
        )
        Button(onClick={::queryWallet}, enabled=!querying && accessToken!=null && walletId.trim().length in 32..64) {
            Text(if(querying) "CONSULTANDO…" else "CONSULTAR GRAFO")
        }
        Text(queryStatus, color=Muted, fontSize=12.sp)
        Text(if(live) entityIds.size.toString()+" entidades · "+events.size+" relaciones · "+liquidityLinks.size+" pools con liquidez" else "Sin relaciones cargadas.", color=Muted, fontSize=12.sp)
        liquidityLinks.forEach { link ->
            Text(
                (link.from.take(7)+" → pool "+link.to.take(7))+
                    (link.reserveSol?.let { " · reserva real "+String.format("%.4f",it)+" SOL" } ?: " · reservas no disponibles")+
                    if(link.quoteQuorum) " · quorum RPC" else " · sin quorum",
                color=Muted,fontSize=11.sp,
            )
        }
    }
    if(live) {
        Canvas(Modifier.fillMaxWidth().height(300.dp).background(Panel, RoundedCornerShape(14.dp))) {
            val center=androidx.compose.ui.geometry.Offset(size.width/2f,size.height/2f)
            val radius=minOf(size.width*.36f,size.height*.36f)
            val positions=entityIds.mapIndexed { i,_ ->
                val angle=(2.0*Math.PI*i/entityIds.size)-Math.PI/2.0
                androidx.compose.ui.geometry.Offset(center.x+radius*kotlin.math.cos(angle).toFloat(),center.y+radius*kotlin.math.sin(angle).toFloat())
            }
            liquidityLinks.forEach { edge ->
                val a=entityIds.indexOf(edge.from); val b=entityIds.indexOf(edge.to)
                if(a>=0 && b>=0) drawLine(Good.copy(alpha=.9f),positions[a],positions[b],strokeWidth=4.dp.toPx())
            }
            events.takeLast(120).forEach { edge ->
                val a=entityIds.indexOf(edge.from); val b=entityIds.indexOf(edge.to)
                if(a>=0 && b>=0) drawLine(if(edge.relation=="sold") Danger else Cyan.copy(alpha=.65f),positions[a],positions[b],strokeWidth=2.dp.toPx())
            }
            positions.forEachIndexed { i,p ->
                drawCircle(Cyan,12.dp.toPx(),p)
                val paint=android.graphics.Paint(android.graphics.Paint.ANTI_ALIAS_FLAG).apply {
                    color=android.graphics.Color.WHITE; textSize=10.sp.toPx(); textAlign=android.graphics.Paint.Align.CENTER
                }
                drawContext.canvas.nativeCanvas.drawText(entityIds[i].take(13),p.x,p.y+27.dp.toPx(),paint)
            }
        }
        PanelCard {
            Text("RELACIONES RECIENTES", style=MaterialTheme.typography.titleSmall)
            events.takeLast(8).asReversed().forEach { e ->
                Text(e.from.take(10)+" → "+e.to.take(10)+" · "+e.relation+" · slot "+e.slot+" · "+e.providerId,fontSize=11.sp)
            }
        }
    } else {
        Canvas(Modifier.fillMaxWidth().height(250.dp).background(Panel, RoundedCornerShape(14.dp))) {
            val paint=android.graphics.Paint(android.graphics.Paint.ANTI_ALIAS_FLAG).apply {
                color=android.graphics.Color.LTGRAY; textSize=13.sp.toPx(); textAlign=android.graphics.Paint.Align.CENTER
            }
            drawContext.canvas.nativeCanvas.drawText("Esperando datos verificados",size.width/2f,size.height/2f,paint)
        }
    }
    PanelCard {
        Text("EVIDENCIA Y TRAZABILIDAD", style=MaterialTheme.typography.titleSmall)
        Text("Cada relación conserva firma, slot, proveedor, instante observado e instrucción IDL.")
        Text("No se infieren importes, PnL ni propiedad común a partir de una relación de compra o venta.", color=Muted, fontSize=12.sp)
    }
}

@Composable
private fun VirtualLabScreen(
    hasSession: Boolean,
    relayConnected: Boolean,
    relayStatus: String,
    sharedSessionId: String?,
    onStartSharing: () -> Unit,
    onStopSharing: () -> Unit,
    onScenarioSelected: (String, String, Boolean) -> Unit,
) {
    val context=LocalContext.current
    val sessionId=remember { java.util.UUID.randomUUID().toString() }
    val startedAtMs=remember { System.currentTimeMillis() }
    var consent by remember { mutableStateOf(false) }
    var selections by remember { mutableIntStateOf(0) }
    var riskExpected by remember { mutableIntStateOf(0) }
    var selected by remember { mutableStateOf("Sin escenario seleccionado") }
    val log= remember { mutableStateListOf<String>() }
    val scenarios=listOf(
        LabScenario("Compra orgánica","Debe permitir revisión si todos los controles están completos",false),
        LabScenario("Dump del creador","Debe bloquear entradas y solicitar revisión de salida",true),
        LabScenario("Retirada de liquidez","Debe bloquear nuevas entradas",true),
        LabScenario("Wallets coordinadas","Debe detectar venta correlacionada con evidencias",true),
        LabScenario("Feed con huecos","Debe bloquear hasta reconciliar los slots",true),
        LabScenario("Salida imposible","Debe bloquear si no existe ruta de venta",true),
        LabScenario("Datos críticos ausentes","Debe aplicar fail-closed",true),
        LabScenario("Autoridad mint activa","Debe bloquear el token",true),
        LabScenario("Token no transferible","Debe bloquear el token",true),
        LabScenario("Concentración extrema","Debe bloquear por concentración",true),
        LabScenario("Cotización obsoleta","Debe bloquear por quote stale",true),
        LabScenario("Impacto excesivo","Debe bloquear por impacto de salida",true),
        LabScenario("Profundidad insuficiente","Debe bloquear por profundidad ejecutable",true),
        LabScenario("Dato numérico inválido","Debe bloquear ante NaN o valores inválidos",true)
    )
    PanelCard {
        Text("LABORATORIO VIRTUAL", style=MaterialTheme.typography.titleMedium, color=Cyan)
        Text("CATÁLOGO LOCAL · SIN TRANSACCIONES", color=Muted, fontSize=12.sp)
        Text("Las pruebas del motor Rust se ejecutan en CI sin abrir el móvil. Esta pantalla permite explorar escenarios y, si lo autorizas, compartir telemetría de la sesión.")
    }
    PanelCard {
        Text("RELAY DE SESIÓN", style=MaterialTheme.typography.titleSmall, color=Cyan)
        Row(verticalAlignment=androidx.compose.ui.Alignment.CenterVertically) {
            Checkbox(checked=consent,onCheckedChange={consent=it})
            Text("Acepto compartir eventos de esta sesión con el servidor PumpPilot.")
        }
        Text("Solo se envían selecciones de escenarios, marcas de tiempo y estado del relay. No se envían claves, frases semilla ni credenciales.", color=Muted, fontSize=12.sp)
        Text(relayStatus, color=if(relayConnected) Good else Muted, fontSize=12.sp)
        if(sharedSessionId!=null) Text("Sesión: "+sharedSessionId, fontSize=11.sp)
        Row(horizontalArrangement=Arrangement.spacedBy(8.dp)) {
            Button(
                onClick=onStartSharing,
                enabled=consent && hasSession && sharedSessionId==null,
            ) { Text("INICIAR COMPARTICIÓN") }
            OutlinedButton(
                onClick=onStopSharing,
                enabled=sharedSessionId!=null,
            ) { Text("DETENER") }
        }
        if(!hasSession) Text("Primero vincula el dispositivo en la pestaña Radar.", color=Muted, fontSize=11.sp)
    }
    Row(Modifier.fillMaxWidth(),horizontalArrangement=Arrangement.spacedBy(8.dp)) {
        Metric("SELECCIONES",selections.toString(),Modifier.weight(1f))
        Metric("RIESGO ESPERADO",riskExpected.toString(),Modifier.weight(1f))
        Metric("CATÁLOGO",scenarios.size.toString(),Modifier.weight(1f))
    }
    PanelCard {
        Text("ESCENARIOS", style=MaterialTheme.typography.titleMedium)
        scenarios.forEach { scenario ->
            OutlinedButton(onClick={
                selections += 1
                if(scenario.dangerous) riskExpected += 1
                selected=scenario.name+" — "+scenario.expected
                log.add(0,"#"+selections+" · "+scenario.name+" · "+(if(scenario.dangerous) "RIESGO ESPERADO" else "REFERENCIA"))
                if(log.size>12) log.removeAt(log.lastIndex)
                onScenarioSelected(scenario.name,scenario.expected,scenario.dangerous)
            },modifier=Modifier.fillMaxWidth()) { Text("VER ESCENARIO · "+scenario.name) }
        }
    }
    PanelCard {
        Text("ÚLTIMO ESCENARIO", style=MaterialTheme.typography.titleSmall)
        Text(selected)
        Text("La ejecución pass/fail del motor Rust se realiza en CI y no requiere abrir la aplicación.", color=Muted, fontSize=12.sp)
    }
    PanelCard {
        Text("HISTORIAL DE SELECCIONES", style=MaterialTheme.typography.titleSmall)
        if(log.isEmpty()) Text("Todavía no hay escenarios seleccionados.",color=Muted)
        else log.forEach { Text(it, fontSize=12.sp) }
        OutlinedButton(onClick={
            val report=JSONObject()
                .put("schema_version",1)
                .put("session_id",sessionId)
                .put("shared_session_id",sharedSessionId)
                .put("mode","synthetic")
                .put("started_at_ms",startedAtMs)
                .put("generated_at_ms",System.currentTimeMillis())
                .put("summary",JSONObject().put("scenario_selections",selections).put("risk_expected_selections",riskExpected))
                .put("events",org.json.JSONArray().apply { log.forEach { put(it) } })
                .toString(2)
            val intent=Intent(Intent.ACTION_SEND).apply { type="application/json"; putExtra(Intent.EXTRA_TEXT,report) }
            context.startActivity(Intent.createChooser(intent,"Compartir sesión PumpPilot"))
        },modifier=Modifier.fillMaxWidth()) { Text("COMPARTIR INFORME DE SESIÓN") }
        OutlinedButton(onClick={selections=0;riskExpected=0;selected="Sin escenario seleccionado";log.clear()}) { Text("REINICIAR SESIÓN") }
    }
}

@Composable
private fun Metric(label:String,value:String,modifier:Modifier=Modifier) {
    Card(modifier=modifier,colors=CardDefaults.cardColors(containerColor=Panel)) {
        Column(Modifier.padding(10.dp)) {
            Text(label,color=Muted,fontSize=10.sp)
            Text(value,style=MaterialTheme.typography.headlineSmall)
        }
    }
}
