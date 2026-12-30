package com.uepceo.pumppilot

import android.os.Bundle
import android.content.Intent
import android.content.ClipData
import android.content.ClipboardManager
import android.widget.Toast
import android.os.Handler
import android.os.Looper
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.Image
import androidx.compose.foundation.clickable
import androidx.compose.foundation.gestures.detectTapGestures
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Home
import androidx.compose.material.icons.filled.Search
import androidx.compose.material.icons.filled.AccountBalanceWallet
import androidx.compose.material.icons.filled.Science
import androidx.compose.material.icons.filled.Settings
import androidx.compose.runtime.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.text.font.FontWeight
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
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledFuture
import java.math.BigDecimal

// Official PumpPilot brand palette (operator decision, 2026-12-27):
// black background, neon lime sampled from the logo (#B0F000 family) and
// metallic silver greys. Danger/amber stay as functional state colours.
private val BrandBlack = Color(0xFF000000)
private val BrandPanel = Color(0xFF121417)
private val BrandNeon = Color(0xFFB0F000)
private val BrandSilver = Color(0xFFA7ADB5)
private val Danger = Color(0xFFFF647C)
private val BrandGreen = Color(0xFF5BD200)

class FeedRepository(
    private val apiBaseUrl: String,
    private val client: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS).readTimeout(0, TimeUnit.MILLISECONDS)
        .pingInterval(15, TimeUnit.SECONDS).build(),
    private val scheduler: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor { runnable ->
        Thread(runnable, "pumppilot-feed-reconnect").apply { isDaemon = true }
    },
    private val reconnectPolicy: WsReconnectPolicy = WsReconnectPolicy(),
) {
    private var socket: WebSocket? = null
    private val lock = Any()
    private var resilientActive = false
    private var resilientListener: WebSocketListener? = null
    private var reconnectAttempt = 0
    private var pendingReconnect: ScheduledFuture<*>? = null
    // Incremented on every disconnect/connect cycle so callbacks from a
    // stale socket can never schedule a reconnect for a newer session.
    private var generation = 0
    private var terminalSocket: WebSocket? = null
    @Volatile private var closed = false

    private fun isValidConnect(bearerToken: String?, afterId: Long): Boolean {
        if (!apiBaseUrl.startsWith("https://") || apiBaseUrl.contains(".invalid")) return false
        if (bearerToken.isNullOrBlank() || bearerToken.length > 4096 || bearerToken.any { it.isWhitespace() }) return false
        if (afterId < 0) return false
        return true
    }

    fun connect(listener: WebSocketListener, bearerToken: String?, afterId: Long): Boolean {
        if (!isValidConnect(bearerToken, afterId)) return false
        val url = apiBaseUrl.trimEnd('/').replaceFirst("https://", "wss://") + "/v1/graph/stream?after_id=" + afterId
        val request = Request.Builder().url(url)
            .header("Authorization", "Bearer " + bearerToken)
            .build()
        synchronized(lock) { socket = client.newWebSocket(request, listener) }
        return true
    }

    /**
     * Single-shot [connect] plus auto-reconnect (audit C2): on failure or
     * close while the feed is wanted, the socket is re-opened with
     * exponential backoff ([WsReconnectPolicy]) and a fresh access token from
     * [tokenProvider] (which may refresh the session; it runs on the
     * reconnect scheduler thread, never on the UI thread). The backoff
     * resets on every successful open. Reconnecting stops on [disconnect]
     * or when [tokenProvider] can no longer produce a token (session
     * expired/revoked), reported via [onGiveUp]. Both callbacks run on
     * background threads; hop to the main thread before touching UI state.
     */
    fun connectWithReconnect(
        listener: WebSocketListener,
        initialToken: String?,
        tokenProvider: () -> String?,
        afterId: Long,
        onReconnecting: (attempt: Int, delayMs: Long) -> Unit = { _, _ -> },
        onGiveUp: (reason: String) -> Unit = {},
        // Resume cursor consulted at every reconnect attempt, so a dropped
        // socket replays only what was not already received instead of
        // restarting from the cursor captured at first connect.
        afterIdProvider: () -> Long = { afterId },
    ): Boolean {
        disconnect()
        if (closed || !isValidConnect(initialToken, afterId)) return false
        val sessionGeneration = synchronized(lock) { generation }
        // socket is null only in the brief window before connect() assigns
        // the freshly created socket; the generation check still rejects
        // callbacks from any previous session in that window.
        fun isCurrent(webSocket: WebSocket): Boolean = synchronized(lock) {
            resilientActive && generation == sessionGeneration &&
                (socket == null || socket === webSocket)
        }
        fun claimTerminal(webSocket: WebSocket): Boolean = synchronized(lock) {
            if (!resilientActive || generation != sessionGeneration) return@synchronized false
            if (terminalSocket === webSocket) return@synchronized false
            if (socket != null && socket !== webSocket) return@synchronized false
            terminalSocket = webSocket
            if (socket === webSocket) socket = null
            true
        }
        val resilientListener = object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                if (!isCurrent(webSocket)) return
                synchronized(lock) { reconnectAttempt = 0 }
                listener.onOpen(webSocket, response)
            }
            override fun onMessage(webSocket: WebSocket, text: String) {
                if (isCurrent(webSocket)) listener.onMessage(webSocket, text)
            }
            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                if (!claimTerminal(webSocket)) return
                listener.onClosed(webSocket, code, reason)
                scheduleReconnect(tokenProvider, afterIdProvider, sessionGeneration, onReconnecting, onGiveUp)
            }
            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                if (!claimTerminal(webSocket)) return
                listener.onFailure(webSocket, t, response)
                scheduleReconnect(tokenProvider, afterIdProvider, sessionGeneration, onReconnecting, onGiveUp)
            }
        }
        synchronized(lock) {
            this.resilientListener = resilientListener
            resilientActive = true
            reconnectAttempt = 0
        }
        val accepted = connect(resilientListener, initialToken, afterId)
        if (!accepted) disconnect()
        return accepted
    }

    private fun scheduleReconnect(
        tokenProvider: () -> String?,
        afterIdProvider: () -> Long,
        sessionGeneration: Int,
        onReconnecting: (attempt: Int, delayMs: Long) -> Unit,
        onGiveUp: (reason: String) -> Unit,
    ) {
        val (attempt, delayMs) = synchronized(lock) {
            if (!resilientActive || generation != sessionGeneration) return
            reconnectAttempt += 1
            reconnectAttempt to reconnectPolicy.delayForAttempt(reconnectAttempt - 1)
        }
        onReconnecting(attempt, delayMs)
        val future = try {
            scheduler.schedule(Runnable {
                val active = synchronized(lock) { resilientActive && generation == sessionGeneration }
                if (!active) return@Runnable
                val token = try { tokenProvider() } catch (_: Exception) { null }
                if (token.isNullOrBlank()) {
                    synchronized(lock) {
                        if (generation == sessionGeneration) resilientActive = false
                    }
                    onGiveUp("Sesión caducada o revocada. Vuelve a vincular el dispositivo.")
                    return@Runnable
                }
                val listener = synchronized(lock) { resilientListener }
                // Fresh resume cursor per attempt: never replay from the
                // fixed initial cursor, never go backwards.
                val resumeAfterId = try { afterIdProvider().coerceAtLeast(0L) } catch (_: Exception) { 0L }
                val opened = try {
                    listener != null && reconnectIfActive(listener, token, resumeAfterId, sessionGeneration)
                } catch (_: Exception) {
                    false
                }
                if (!opened && synchronized(lock) { resilientActive && generation == sessionGeneration }) {
                    // Local failure while the feed is still wanted: back off and try again.
                    scheduleReconnect(tokenProvider, afterIdProvider, sessionGeneration, onReconnecting, onGiveUp)
                }
            }, delayMs, TimeUnit.MILLISECONDS)
        } catch (_: Exception) {
            return // Scheduler already shut down by close().
        }
        synchronized(lock) {
            if (resilientActive && generation == sessionGeneration) pendingReconnect = future
            else future.cancel(false)
        }
    }

    /**
     * Like [connect] but only opens the socket while resilient mode is still
     * active, checked atomically with the socket swap under the same lock, so
     * a concurrent [disconnect] cannot leak a live socket after the user
     * stopped the feed.
     */
    private fun reconnectIfActive(listener: WebSocketListener, bearerToken: String, afterId: Long, sessionGeneration: Int): Boolean {
        if (!isValidConnect(bearerToken, afterId)) return false
        val url = apiBaseUrl.trimEnd('/').replaceFirst("https://", "wss://") + "/v1/graph/stream?after_id=" + afterId
        val request = Request.Builder().url(url)
            .header("Authorization", "Bearer " + bearerToken)
            .build()
        synchronized(lock) {
            if (!resilientActive || generation != sessionGeneration) return false
            socket = client.newWebSocket(request, listener)
        }
        return true
    }

    fun disconnect() {
        val toClose: WebSocket?
        synchronized(lock) {
            generation += 1
            resilientActive = false
            pendingReconnect?.cancel(false)
            pendingReconnect = null
            resilientListener = null
            toClose = socket
            socket = null
        }
        toClose?.close(1000, "user_stop")
    }

    /**
     * Terminal release for when this repository leaves composition (for
     * example after an endpoint change): socket, reconnect scheduler and
     * the OkHttp dispatcher/pool are all shut down instead of leaking.
     */
    fun close() {
        closed = true
        disconnect()
        scheduler.shutdownNow()
        client.dispatcher.executorService.shutdown()
        client.connectionPool.evictAll()
    }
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

    fun controlPaper(token: String, accountId: String, action: String, reason: String): JSONObject {
        if (!apiBaseUrl.startsWith("https://") || apiBaseUrl.contains(".invalid"))
            throw IllegalStateException("Backend HTTPS no configurado.")
        require(action == "pause" || action == "resume") { "Acción PAPER no válida." }
        val payload = JSONObject()
            .put("account_id", accountId)
            .put("action", action)
            .put("reason", reason.take(160))
        val request = Request.Builder()
            .url(apiBaseUrl.trimEnd('/') + "/v1/paper/control")
            .header("Authorization", "Bearer " + token)
            .post(payload.toString().toRequestBody("application/json; charset=utf-8".toMediaType()))
            .build()
        client.newCall(request).execute().use { response ->
            val raw = response.body?.string().orEmpty()
            if (!response.isSuccessful) {
                val detail = runCatching { JSONObject(raw).optString("message").ifBlank { raw } }.getOrNull()
                throw IllegalStateException(detail?.take(180) ?: "Control PAPER no disponible (" + response.code + ").")
            }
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

    fun close() {
        client.dispatcher.executorService.shutdown()
        client.connectionPool.evictAll()
    }
}

private object MuseReplyShareState {
    val pendingText = mutableStateOf<String?>(null)
    val pendingRequestId = mutableStateOf<String?>(null)
}

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        acceptSharedMuseReply(intent)
        setContent { PumpPilotScreen() }
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        acceptSharedMuseReply(intent)
    }

    private fun acceptSharedMuseReply(incoming: Intent?) {
        val share = incoming ?: return
        if (share.action != Intent.ACTION_SEND || share.type?.startsWith("text/") != true) return
        val shared = share.getCharSequenceExtra(Intent.EXTRA_TEXT)?.toString()?.trim().orEmpty()
        // Consume the share intent so Activity recreation cannot re-prompt or resubmit it.
        setIntent(Intent())
        if (shared.isNotEmpty() && shared.length <= 2000) {
            MuseReplyShareState.pendingRequestId.value = java.util.UUID.randomUUID().toString()
            MuseReplyShareState.pendingText.value = shared
        } else {
            Toast.makeText(this, "El mensaje compartido está vacío o supera 2.000 caracteres.", Toast.LENGTH_LONG).show()
        }
    }
}

private enum class Tab { HOME, RADAR, MAP, TRADING, WALLET, LAB, SETTINGS }

private data class LabScenario(val name:String,val expected:String,val dangerous:Boolean)


@Composable
fun PumpPilotScreen() {
    val context = LocalContext.current
    val endpointStore = remember { ApiEndpointStore(context) }
    var apiBaseUrl by remember { mutableStateOf(endpointStore.load(BuildConfig.PUMPPILOT_API_URL)) }
    var endpointStatus by remember {
        mutableStateOf(if (ApiEndpointValidator.isConfigured(apiBaseUrl)) "Endpoint HTTPS configurado" else "Backend HTTPS sin configurar")
    }
    val sessionManager = remember(apiBaseUrl) { DeviceSessionManager(context, apiBaseUrl) }
    val metaSpeechController = remember {
        MetaDatSpeechController(context) { _, _, _ -> }
    }
    val metaSpeechState by metaSpeechController.state.collectAsState()
    val eventStatusText by MetaGlassesRuntimeState.state.collectAsState()
    DisposableEffect(metaSpeechController) {
        onDispose { metaSpeechController.close() }
    }
    val repository = remember(apiBaseUrl) { FeedRepository(apiBaseUrl) }
    val scope = rememberCoroutineScope()
    var tab by remember { mutableStateOf(Tab.HOME) }
    var running by remember { mutableStateOf(false) }
    var connected by remember { mutableStateOf(false) }
    var status by remember { mutableStateOf("Backend no configurado") }
    var museReplyBusy by remember { mutableStateOf(false) }
    var museReplyError by remember { mutableStateOf<String?>(null) }
    var pairingCode by remember { mutableStateOf("") }
    var authStatus by remember { mutableStateOf("Dispositivo sin vincular") }
    var accessToken by remember { mutableStateOf<String?>(null) }
    var graphCursor by remember { mutableLongStateOf(0L) }
    // Thread-safe mirror read by the reconnect scheduler thread.
    val graphCursorRef = remember { java.util.concurrent.atomic.AtomicLong(0L) }
    fun setGraphCursor(value: Long) {
        graphCursor = value.coerceAtLeast(0L)
        graphCursorRef.set(graphCursor)
    }
    var graphEvents by remember { mutableStateOf(emptyList<GraphUiEvent>()) }
    // LRU identity retention beyond the 300-event display window, so a
    // late second provider view merges instead of duplicating.
    val graphEventBuffer = remember { GraphEventBuffer() }
    // Monotonic feed-start generation: a stop (or a newer start) while
    // credentials are still being renewed invalidates the pending start.
    var feedGeneration by remember { mutableIntStateOf(0) }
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
    val assistantClient = remember(apiBaseUrl) { AssistantChatClient(apiBaseUrl) }
    var brainHealth by remember { mutableStateOf("Sin informe") }
    var brainHealthReason by remember { mutableStateOf("") }
    var brainEntriesFrozen by remember { mutableStateOf(false) }
    var paperAccount by remember { mutableStateOf<PaperAccountSnapshot?>(null) }
    var paperControlBusy by remember { mutableStateOf(false) }
    var paperControlMessage by remember { mutableStateOf<String?>(null) }
    var paperControlError by remember { mutableStateOf<String?>(null) }
    var paperRuntimeAlive by remember { mutableStateOf<Boolean?>(null) }
    var paperRuntimeCycle by remember { mutableIntStateOf(0) }
    var paperRuntimeAgeSeconds by remember { mutableStateOf<Int?>(null) }
    var candidateSummary by remember { mutableStateOf("Candidatos: sin datos") }
    var calibrationSummary by remember { mutableStateOf("Calibración: esperando primer arranque") }
    var brainActions by remember { mutableStateOf(emptyList<String>()) }
    var pumpfunReadStatus by remember { mutableStateOf("Wallet no vinculada") }
    var pumpfunWalletLabel by remember { mutableStateOf("") }
    var pumpfunReadAt by remember { mutableStateOf("") }
    var turnkeyWalletStatus by remember { mutableStateOf("Turnkey sin configurar") }
    var turnkeyWalletLabel by remember { mutableStateOf("") }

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

    // Telemetry polls whenever a session exists, not only while the brain
    // console is expanded: the MODO PAPER panel needs the live account
    // snapshot from the same payload (audit C1).
    LaunchedEffect(accessToken, assistantClient) {
        val token = accessToken
        if (!token.isNullOrBlank()) {
            while (true) {
                try {
                    val telemetry = withContext(Dispatchers.IO) { assistantClient.telemetry(token) }
                    paperAccount = PaperAccountSnapshot.fromTelemetry(telemetry)
                    val runtime = telemetry.optJSONObject("paper_runtime")
                    paperRuntimeAlive = runtime?.optBoolean("alive", false)
                    paperRuntimeCycle = runtime?.optInt("cycle", 0) ?: 0
                    paperRuntimeAgeSeconds = if (runtime != null && !runtime.isNull("heartbeat_age_seconds")) runtime.optInt("heartbeat_age_seconds") else null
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
                kotlinx.coroutines.delay(5000)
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

    fun addGraphEvents(incoming: List<GraphUiEvent>) {
        if (incoming.isEmpty()) return
        graphEvents = graphEventBuffer.add(incoming)
        // Only real stream ids advance the cursor; neighborhood snapshot
        // rows carry eventId=0 and must not move it in either direction.
        val furthest = incoming.maxOf { it.eventId }
        if (furthest > 0L) setGraphCursor(GraphFeedState.advanceCursor(graphCursor, furthest))
    }

    fun addGraphEvent(event: GraphUiEvent) = addGraphEvents(listOf(event))

    LaunchedEffect(sessionManager) {
        val token = withContext(Dispatchers.IO) { sessionManager.currentAccessToken() }
        accessToken = token
        if (token != null) {
            authStatus = "Dispositivo vinculado. Sesión segura disponible."
            try {
                val latestCursor = withContext(Dispatchers.IO) { sessionManager.currentGraphCursor(token) }
                // Seed the shared feed with bounded recent history. This also
                // works when Radar connects before the user opens On-chain.
                setGraphCursor(GraphFeedState.initialCursor(graphCursor, latestCursor, graphEvents.isNotEmpty()))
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
                    val latestCursor = withContext(Dispatchers.IO) { sessionManager.currentGraphCursor(token) }
                    setGraphCursor(GraphFeedState.initialCursor(graphCursor, latestCursor, graphEvents.isNotEmpty()))
                } catch (_: Exception) {
                    authStatus = "Vinculado. El cursor del grafo se cargará al conectar."
                }
            } catch (error: Exception) {
                authStatus = "No se pudo vincular: " + (error.message ?: "error desconocido").take(120)
            }
        }
    }

    fun saveApiEndpoint(candidate: String) {
        if (running || accessToken != null) {
            endpointStatus = "Detén el feed y revoca la sesión antes de cambiar de backend."
            return
        }
        try {
            val normalized = ApiEndpointValidator.normalize(candidate)
            endpointStore.save(normalized)
            apiBaseUrl = normalized
            endpointStatus = "Endpoint guardado. Comprueba la conexión y vincula el dispositivo."
            authStatus = "Dispositivo sin vincular en este backend."
            status = "Backend configurado; pendiente de conexión."
            setGraphCursor(0L)
            graphEvents = emptyList()
            graphEventBuffer.clear()
        } catch (error: Exception) {
            endpointStatus = error.message ?: "URL HTTPS no válida."
        }
    }

    fun testApiEndpoint(candidate: String) {
        scope.launch {
            endpointStatus = "Comprobando HTTPS y estado de PostgreSQL…"
            try {
                val normalized = ApiEndpointValidator.normalize(candidate)
                val health = withContext(Dispatchers.IO) {
                    DeviceSessionManager(context, normalized).checkHealth()
                }
                if (health.optString("status") != "ok") {
                    throw IllegalStateException("La API no está lista: " + health.optString("status", "respuesta no válida"))
                }
                endpointStatus = "API operativa · PostgreSQL responde · " + health.optString("service", "PumpPilot")
            } catch (error: Exception) {
                endpointStatus = "Prueba fallida: " + (error.message ?: "no se pudo conectar").take(140)
            }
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
                feedGeneration += 1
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
            // Invalidate any start still renewing credentials, then stop.
            feedGeneration += 1
            repository.disconnect()
            running = false
            connected = false
            status = "Radar detenido"
            return
        }
        // Claim the feed synchronously: a second tap (or the On-chain tab
        // auto-start) while credentials renew must see running=true and
        // not launch a competing connect.
        feedGeneration += 1
        val generation = feedGeneration
        running = true
        connected = false
        status = "Renovando credenciales y preparando el canal…"
        scope.launch {
            val token = withContext(Dispatchers.IO) { sessionManager.currentAccessToken() }
            if (generation != feedGeneration) return@launch // Stopped meanwhile.
            if (token.isNullOrBlank()) {
                running = false
                accessToken = null
                authStatus = "Sesión caducada o revocada. Vuelve a vincular el dispositivo."
                status = "Vincula primero este dispositivo con un código de un solo uso."
                return@launch
            }
            accessToken = token
            // graphCursor is seeded with the bounded bootstrap window on
            // pairing/session restore and only ever advances from there.
            val cursor = graphCursor.coerceAtLeast(0L)
            val listener = object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    Handler(Looper.getMainLooper()).post {
                        if (generation != feedGeneration) return@post
                        connected = true
                        status = "WSS autenticado. Esperando nuevas relaciones verificadas."
                    }
                }
                override fun onMessage(webSocket: WebSocket, text: String) {
                    try {
                        val json = JSONObject(text)
                        if (json.optString("type") == "wallet.graph.edge") {
                            // Stream contract: from=actor wallet, to=mint,
                            // both raw base58 ids, no kind/amount fields.
                            // Pools only arrive via neighborhood
                            // trades_in/liquidity/PumpSwap links.
                            val event = GraphUiEvent(
                                json.optLong("event_id", 0L), json.getString("from"), json.getString("to"),
                                json.getString("relation"), json.getString("signature"),
                                json.optInt("event_index", 0), json.getString("provider_id"),
                                json.getLong("slot"), json.getLong("observed_at_ms"),
                                json.optInt("provider_agreement_count", 0),
                                json.optBoolean("provider_quorum", false),
                                null, // Stream sends no amount_quote.
                                fromKind = GraphEntityKind.WALLET,
                                toKind = GraphEntityKind.TOKEN,
                                programId = json.optString("program_id"),
                            )
                            Handler(Looper.getMainLooper()).post {
                                if (generation != feedGeneration) return@post
                                addGraphEvent(event)
                                status = "Grafo actualizado · " + graphEvents.size + " relaciones"
                            }
                        }
                    } catch (_: Exception) {
                        Handler(Looper.getMainLooper()).post {
                            if (generation == feedGeneration) {
                                status = "Evento WSS ignorado: formato no reconocido"
                            }
                        }
                    }
                }
                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    Handler(Looper.getMainLooper()).post {
                        if (generation != feedGeneration) return@post
                        connected = false
                        if (running) status = "Conexión WSS perdida — reintentando automáticamente…"
                    }
                }
                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    Handler(Looper.getMainLooper()).post {
                        if (generation != feedGeneration) return@post
                        connected = false
                        if (running) status = "Canal WSS cerrado — reintentando automáticamente…"
                    }
                }
            }
            if (generation != feedGeneration) return@launch
            // Auto-reconnect (audit C2): a dropped socket re-opens with
            // backoff, a fresh token and the *latest* received cursor
            // while the user keeps the feed running. It only gives up when
            // the session itself is gone.
            val accepted = repository.connectWithReconnect(
                listener = listener,
                initialToken = token,
                tokenProvider = { sessionManager.currentAccessToken() },
                afterId = cursor,
                onReconnecting = { attempt, delayMs ->
                    Handler(Looper.getMainLooper()).post {
                        if (generation == feedGeneration && running) status = "Reconectando al feed… intento " + attempt +
                            " · reintento en " + (delayMs / 1000) + "s"
                    }
                },
                onGiveUp = { reason ->
                    Handler(Looper.getMainLooper()).post {
                        if (generation != feedGeneration) return@post
                        running = false
                        connected = false
                        status = reason
                    }
                },
                afterIdProvider = { graphCursorRef.get() },
            )
            if (generation != feedGeneration) {
                repository.disconnect()
                return@launch
            }
            if (!accepted) {
                running = false
                connected = false
                status = "Endpoint HTTPS no configurado o token inválido. Conexión rechazada."
            } else {
                status = "Abriendo canal WSS autenticado…"
            }
        }
    }

    // Separate effects: a lab-socket change must never disconnect the
    // graph feed, and leaving composition (or switching endpoint, which
    // recreates these clients) releases scheduler/OkHttp resources.
    DisposableEffect(repository) {
        onDispose { repository.close() }
    }
    DisposableEffect(assistantClient) {
        onDispose { assistantClient.close() }
    }
    val currentLabSocket by rememberUpdatedState(labSocket)
    DisposableEffect(Unit) {
        onDispose { currentLabSocket?.close(1000, "app_disposed") }
    }
    MaterialTheme(colorScheme = darkColorScheme(primary=BrandNeon, background=BrandBlack, surface=BrandPanel, onSurface=Color.White)) {
        Scaffold(
            containerColor = BrandBlack,
            bottomBar = {
                NavigationBar(containerColor = BrandPanel) {
                    NavigationBarItem(selected = tab == Tab.HOME, onClick = { tab = Tab.HOME }, icon = { Icon(Icons.Default.Home, "Inicio") }, label = { Text("Inicio") })
                    NavigationBarItem(selected = tab == Tab.MAP, onClick = { tab = Tab.MAP }, icon = { Icon(Icons.Default.Search, "On-chain") }, label = { Text("On-chain") })
                    NavigationBarItem(selected = tab == Tab.TRADING, onClick = { tab = Tab.TRADING }, icon = { Icon(Icons.Default.AccountBalanceWallet, "Trading") }, label = { Text("Trading") })
                    NavigationBarItem(selected = tab == Tab.WALLET, onClick = { tab = Tab.WALLET }, icon = { Icon(Icons.Default.AccountBalanceWallet, "Wallet") }, label = { Text("Wallet") })
                    NavigationBarItem(selected = tab == Tab.LAB, onClick = { tab = Tab.LAB }, icon = { Icon(Icons.Default.Science, "Lab") }, label = { Text("Lab") })
                    NavigationBarItem(selected = tab == Tab.SETTINGS, onClick = { tab = Tab.SETTINGS }, icon = { Icon(Icons.Default.Settings, "Ajustes") }, label = { Text("Ajustes") })
                }
            },
        ) { padding ->
            Column(Modifier.fillMaxSize().verticalScroll(rememberScrollState()).padding(padding).padding(horizontal=16.dp, vertical=12.dp), verticalArrangement=Arrangement.spacedBy(12.dp)) {
                Row(Modifier.fillMaxWidth(), horizontalArrangement=Arrangement.SpaceBetween, verticalAlignment=androidx.compose.ui.Alignment.CenterVertically) {
                    Row(horizontalArrangement=Arrangement.spacedBy(10.dp), verticalAlignment=androidx.compose.ui.Alignment.CenterVertically) {
                        Image(painter=painterResource(R.drawable.pumppilot_emblem), contentDescription="PumpPilot", modifier=Modifier.height(48.dp))
                        Column(verticalArrangement=Arrangement.spacedBy(2.dp)) {
                            Text("PumpPilot", style=MaterialTheme.typography.titleLarge, color=Color.White, fontWeight=FontWeight.Bold)
                            Text("DETECT • ANALYZE • EXECUTE", style=MaterialTheme.typography.labelSmall, color=BrandNeon)
                        }
                    }
                    Surface(color=BrandNeon.copy(alpha=.12f), shape=RoundedCornerShape(50)) {
                        Text("PAPER · LIVE LOCKED", color=BrandNeon, modifier=Modifier.padding(horizontal=10.dp, vertical=6.dp), style=MaterialTheme.typography.labelSmall)
                    }
                }
                Text("SOLANA  /  PUMP.FUN  /  RESEARCH", style=MaterialTheme.typography.labelSmall, color=BrandSilver)
                when (tab) {
                    Tab.HOME -> ProfessionalDashboardScreen(
                        running, connected, accessToken != null, paperAccount, brainHealth,
                        brainEntriesFrozen, brainActions, paperRuntimeAlive, paperRuntimeCycle, paperRuntimeAgeSeconds,
                        paperControlBusy, paperControlMessage, paperControlError,
                        onPaperControl = { action ->
                            val token = accessToken
                            val accountId = paperAccount?.accountId
                            if (token.isNullOrBlank() || accountId.isNullOrBlank()) {
                                paperControlError = "Vincula el dispositivo y sincroniza una cuenta PAPER."
                            } else {
                                scope.launch {
                                    paperControlBusy = true
                                    paperControlMessage = null
                                    paperControlError = null
                                    try {
                                        val result = withContext(Dispatchers.IO) {
                                            assistantClient.controlPaper(token, accountId, action, "operator mobile $action")
                                        }
                                        paperAccount = PaperAccountSnapshot.fromTelemetry(
                                            JSONObject().put("paper_account", result.optJSONObject("paper_account"))
                                        )
                                        paperControlMessage = when (action) {
                                            "pause" -> "Pausa PAPER confirmada por el VPS."
                                            else -> "Solicitud de reanudación aceptada por el VPS."
                                        }
                                    } catch (error: Exception) {
                                        paperControlError = error.message ?: "No se pudo confirmar el control remoto."
                                    } finally {
                                        paperControlBusy = false
                                    }
                                }
                            }
                        },
                        onOpenRadar={tab=Tab.RADAR}, onOpenTrading={tab=Tab.TRADING},
                        onOpenSettings={tab=Tab.SETTINGS}, onOpenLab={tab=Tab.LAB},
                    )
                    Tab.RADAR -> RadarScreen(
                        running, connected, status, pairingCode, authStatus, accessToken != null,
                        paperAccount=paperAccount, apiBaseUrl=apiBaseUrl, endpointStatus=endpointStatus,
                        onEndpointSave={saveApiEndpoint(it)}, onEndpointTest={testApiEndpoint(it)},
                        onPairCodeChange={pairingCode=it}, onPair={pairDevice()}, onRevoke={revokeDevice()},
                        onToggle={toggleFeed()}, showSetupOnly=false,
                    )
                    Tab.MAP -> WalletMapScreen(
                        graphEvents, sessionManager, accessToken,
                        feedRunning = running, feedConnected = connected,
                        graphCursor = graphCursor,
                        onEnsureFeed = { replayCursor ->
                            if (!running) {
                                // Resume cursor never moves backwards.
                                setGraphCursor(GraphFeedState.advanceCursor(graphCursor, replayCursor))
                                toggleFeed()
                            }
                        },
                    ) { events, cursor ->
                        // Neighborhood snapshot: merge in one batch and
                        // never lower the stream cursor.
                        addGraphEvents(events)
                        setGraphCursor(GraphFeedState.advanceCursor(graphCursor, cursor))
                    }
                    Tab.TRADING -> TradingOverviewScreen(paperAccount, brainActions)
                    Tab.WALLET -> WalletManagementScreen(paperAccount)
                    Tab.LAB -> BrainConsole(
                        expanded=true, onExpandedChange={},
                        status=status, connected=connected, hasSession=accessToken!=null,
                        messages=chatMessages, input=chatInput, busy=chatBusy, error=chatError,
                        onInputChange={chatInput=it}, onSend={sendAssistantMessage()},
                        recentEvents=graphEvents.takeLast(5).reversed(),
                        healthStatus=brainHealth, healthReason=brainHealthReason,
                        entriesFrozen=brainEntriesFrozen, candidateSummary=candidateSummary,
                        calibrationSummary=calibrationSummary, actions=brainActions,
                        pumpfunReadStatus=pumpfunReadStatus, pumpfunWalletLabel=pumpfunWalletLabel,
                        pumpfunReadAt=pumpfunReadAt, turnkeyWalletStatus=turnkeyWalletStatus,
                        turnkeyWalletLabel=turnkeyWalletLabel,
                    )
                    Tab.SETTINGS -> Column(verticalArrangement=Arrangement.spacedBy(12.dp)) {
                        MetaGlassesVoicePanel(
                            metaSpeechController,
                            metaSpeechState,
                            eventStatusText,
                            onStartService = { MetaGlassesService.start(context) },
                            onStopService = { MetaGlassesService.stop(context) },
                        )
                        LocalRuntimePanel()
                        RadarScreen(
                            running, connected, status, pairingCode, authStatus, accessToken!=null,
                            paperAccount=paperAccount, apiBaseUrl=apiBaseUrl, endpointStatus=endpointStatus,
                            onEndpointSave={saveApiEndpoint(it)}, onEndpointTest={testApiEndpoint(it)},
                            onPairCodeChange={pairingCode=it}, onPair={pairDevice()}, onRevoke={revokeDevice()},
                            onToggle={toggleFeed()}, showSetupOnly=true,
                        )
                    }
                }
            }
        }
        val pendingMuseReply = MuseReplyShareState.pendingText.value
        if (pendingMuseReply != null) {
            AlertDialog(
                onDismissRequest = {
                    if (!museReplyBusy) {
                        MuseReplyShareState.pendingText.value = null
                        MuseReplyShareState.pendingRequestId.value = null
                        museReplyError = null
                    }
                },
                title = { Text("Respuesta de Muse") },
                text = {
                    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        Text("Has compartido este texto desde WhatsApp. Comprueba que el remitente es Muse y que el contenido es correcto. ¿Quieres reenviarlo al canal seguro de PumpPilot para que las gafas lo reproduzcan?")
                        Text(pendingMuseReply, color = BrandSilver)
                        museReplyError?.let { Text(it, color = Danger) }
                    }
                },
                confirmButton = {
                    TextButton(
                        enabled = !museReplyBusy,
                        onClick = {
                            museReplyBusy = true
                            museReplyError = null
                            val requestId = MuseReplyShareState.pendingRequestId.value
                                ?: java.util.UUID.randomUUID().toString().also {
                                    MuseReplyShareState.pendingRequestId.value = it
                                }
                            scope.launch {
                                try {
                                    val token = withContext(Dispatchers.IO) {
                                        sessionManager.currentAccessToken()
                                    } ?: throw IllegalStateException("Vincula el dispositivo antes de reenviar una respuesta de Muse.")
                                    val result = withContext(Dispatchers.IO) {
                                        sessionManager.submitMuseReply(requestId, pendingMuseReply, token)
                                    }
                                    if (result.optString("status") !in setOf("accepted", "duplicate")) {
                                        throw IllegalStateException("El VPS no confirmó la recepción de la respuesta.")
                                    }
                                    status = "Respuesta de Muse recibida por PumpPilot y encolada para las gafas."
                                    MuseReplyShareState.pendingText.value = null
                                    MuseReplyShareState.pendingRequestId.value = null
                                } catch (error: Exception) {
                                    museReplyError = error.message ?: "No se pudo reenviar la respuesta de Muse."
                                } finally {
                                    museReplyBusy = false
                                }
                            }
                        },
                    ) { Text(if (museReplyBusy) "ENVIANDO…" else "ENVIAR A LAS GAFAS") }
                },
                dismissButton = {
                    TextButton(
                        enabled = !museReplyBusy,
                        onClick = {
                            MuseReplyShareState.pendingText.value = null
                            MuseReplyShareState.pendingRequestId.value = null
                            museReplyError = null
                        },
                    ) { Text("CANCELAR") }
                },
            )
        }
    }

}

@Composable
private fun DashboardScreen(
    running: Boolean, connected: Boolean, hasSession: Boolean,
    paperAccount: PaperAccountSnapshot?, brainHealth: String, entriesFrozen: Boolean,
    recentActions: List<String>, paperRuntimeAlive: Boolean?, paperRuntimeCycle: Int, paperRuntimeAgeSeconds: Int?,
    paperControlBusy: Boolean, paperControlMessage: String?, paperControlError: String?,
    onPaperControl: (String) -> Unit, onOpenRadar: () -> Unit, onOpenSettings: () -> Unit, onOpenLab: () -> Unit,
) {
    val account = paperAccount
    PanelCard {
        val accountKnown = account != null
        val paused = account?.paused == true
        val frozen = account?.entriesFrozen == true
        Row(Modifier.fillMaxWidth(), horizontalArrangement=Arrangement.SpaceBetween, verticalAlignment=androidx.compose.ui.Alignment.CenterVertically) {
            Text("ESTADO DEL BOT", color=BrandNeon, style=MaterialTheme.typography.titleMedium)
            val stateLabel = when {
                !accountKnown -> "SIN SINCRONIZAR"
                paused -> "PAUSADO"
                frozen -> "BLOQUEADO"
                paperRuntimeAlive == true -> "BOT ACTIVO"
                else -> "SIN HEARTBEAT"
            }
            Surface(color=if(accountKnown && !paused && !frozen && paperRuntimeAlive == true) BrandGreen.copy(alpha=.14f) else Color(0xFF2A1215), shape=RoundedCornerShape(50)) {
                Text(stateLabel, color=if(accountKnown && !paused && !frozen && paperRuntimeAlive == true) BrandGreen else Danger, modifier=Modifier.padding(horizontal=10.dp, vertical=5.dp), style=MaterialTheme.typography.labelSmall)
            }
        }
        Text(
            when {
                paused -> "Bot PAPER pausado"
                paperRuntimeAlive == true -> "Bot trabajando · ciclo $paperRuntimeCycle"
                else -> "Cuenta PAPER · runtime no confirmado"
            },
            color=Color.White, style=MaterialTheme.typography.headlineSmall
        )
        Text(
            when {
                !accountKnown -> "Sin snapshot autenticado. No se puede controlar una cuenta cuyo estado no está confirmado."
                paused -> "La cuenta está pausada. Reanudar solo se permite si la revisión de integridad y el quorum dual-RPC lo autorizan."
                frozen -> "Las entradas están bloqueadas por: ${account?.entryFreezeCause ?: "protección del sistema"}. El control no puede retirar este bloqueo."
                paperRuntimeAlive == true -> "Heartbeat del runtime recibido hace ${paperRuntimeAgeSeconds ?: 0}s. Las entradas siguen sujetas a filtros, cuotas y bloqueos del motor."
                else -> "La cuenta PAPER está habilitada, pero no hay un heartbeat reciente del runtime. El proceso VPS no se considera activo hasta confirmarlo."
            },
            color=BrandSilver,
        )
        Button(
            onClick={onPaperControl(if(paused) "resume" else "pause")},
            enabled=accountKnown && !paperControlBusy && (paused || !frozen),
            modifier=Modifier.fillMaxWidth(),
            colors=ButtonDefaults.buttonColors(containerColor=if(paused) BrandGreen else Color(0xFF9A3448)),
        ) {
            Text(if(paperControlBusy) "SINCRONIZANDO…" else if(paused) "ENCENDER BOT · REANUDAR PAPER" else if(frozen) "ENTRADAS BLOQUEADAS" else "APAGAR BOT · PAUSAR PAPER")
        }
        if(paperControlMessage != null) Text(paperControlMessage, color=BrandGreen, style=MaterialTheme.typography.bodySmall)
        if(paperControlError != null) Text(paperControlError, color=Danger, style=MaterialTheme.typography.bodySmall)
        TextButton(onClick=onOpenSettings, modifier=Modifier.align(androidx.compose.ui.Alignment.End)) { Text("CONFIGURAR VPS") }
    }
    Row(horizontalArrangement=Arrangement.spacedBy(10.dp)) {
        DashboardMetric("SALDO PAPER", account?.let { PaperAccountSnapshot.formatSol(it.equitySol)+" SOL" } ?: "—", account?.let { "Disponible est. "+PaperAccountSnapshot.formatSol(it.estimatedAvailableCapitalSol)+" SOL" } ?: "Capital estimado")
        DashboardMetric("PNL NETO", account?.let { PaperAccountSnapshot.formatSol(it.realizedNetPnlTotalSol)+" SOL" } ?: "—", "Realizado")
    }
    Row(horizontalArrangement=Arrangement.spacedBy(10.dp)) {
        DashboardMetric("POSICIONES", account?.openPositionCount?.toString() ?: "—", "Abiertas")
        DashboardMetric("OPERACIONES", account?.closedPositionCount?.toString() ?: "—", "Cerradas")
    }
    PanelCard {
        Text("ACTIVIDAD DEL BOT", color=BrandNeon, style=MaterialTheme.typography.titleMedium)
        if(recentActions.isEmpty()) Text("Aún no hay decisiones recientes verificadas del motor.", color=BrandSilver)
        else recentActions.take(4).forEach { action ->
            Row(verticalAlignment=androidx.compose.ui.Alignment.CenterVertically, horizontalArrangement=Arrangement.spacedBy(8.dp)) {
                Icon(Icons.Default.Science, contentDescription=null, tint=BrandNeon, modifier=Modifier.size(18.dp))
                Text(action, color=Color.White, style=MaterialTheme.typography.bodySmall)
            }
        }
        Text("Las decisiones se muestran desde telemetría autenticada; no se generan eventos ficticios.", color=BrandSilver, style=MaterialTheme.typography.bodySmall)
        TextButton(onClick=onOpenLab, modifier=Modifier.align(androidx.compose.ui.Alignment.End)) { Text("ABRIR LAB") }
    }
    PanelCard {
        Text("SALUD DEL SISTEMA", color=BrandNeon, style=MaterialTheme.typography.titleMedium)
        DashboardStatusRow("Sesión del dispositivo", if(hasSession) "VINCULADA" else "SIN VINCULAR", hasSession)
        DashboardStatusRow("Radar de mercado", when { connected -> "CONECTADO"; running -> "CONECTANDO"; else -> "DETENIDO" }, connected)
        DashboardStatusRow("Estrategia", brainHealth.uppercase(), brainHealth == "healthy")
        DashboardStatusRow("Nuevas entradas", if(entriesFrozen || account?.entriesFrozen == true) "BLOQUEADAS" else "SIN CONFIRMAR", false)
        if(account==null) Text("Saldo y posiciones pendientes del snapshot PAPER autenticado.", color=BrandSilver, style=MaterialTheme.typography.bodySmall)
        else if(account.paused || account.entriesFrozen) Text("Cuenta PAPER pausada o congelada. No se habilitan entradas.", color=Danger, style=MaterialTheme.typography.bodySmall)
    }
}

@Composable
private fun RowScope.DashboardMetric(title: String, value: String, subtitle: String) {
    Card(modifier=Modifier.weight(1f), colors=CardDefaults.cardColors(containerColor=BrandPanel), shape=RoundedCornerShape(18.dp)) {
        Column(Modifier.padding(14.dp), verticalArrangement=Arrangement.spacedBy(5.dp)) {
            Text(title, color=BrandSilver, style=MaterialTheme.typography.labelSmall)
            Text(value, color=Color.White, style=MaterialTheme.typography.titleLarge)
            Text(subtitle, color=BrandSilver, style=MaterialTheme.typography.bodySmall)
        }
    }
}

@Composable
private fun DashboardStatusRow(label: String, value: String, healthy: Boolean) {
    Row(Modifier.fillMaxWidth(), horizontalArrangement=Arrangement.SpaceBetween, verticalAlignment=androidx.compose.ui.Alignment.CenterVertically) {
        Text(label, color=BrandSilver, style=MaterialTheme.typography.bodyMedium)
        Text(value, color=if(healthy) BrandGreen else Danger, style=MaterialTheme.typography.labelMedium)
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
) {
    PanelCard {
        Row(
            Modifier.fillMaxWidth().clickable { onExpandedChange(!expanded) },
            horizontalArrangement = Arrangement.SpaceBetween,
            verticalAlignment = androidx.compose.ui.Alignment.CenterVertically,
        ) {
            Column(Modifier.weight(1f)) {
                Text("PUMPPILOT · CEREBRO", color=BrandNeon, style=MaterialTheme.typography.titleMedium)
                Text(if(connected) "Supervisión on-chain conectada" else status, color=BrandSilver, fontSize=12.sp, maxLines=2)
            }
            Text(if(expanded) "−" else "+", color=BrandNeon, style=MaterialTheme.typography.headlineSmall)
        }
        if(expanded) {
            Divider(color=BrandSilver.copy(alpha=.25f))
            Text("MOTIVOS Y ACCIONES", color=BrandNeon, style=MaterialTheme.typography.labelMedium)
            Text(
                "Se muestran decisiones, reglas activadas y eventos verificables. El razonamiento interno privado no se expone.",
                color=BrandSilver, fontSize=12.sp,
            )
            Text("Calidad de estrategia: "+healthStatus, color=if(healthStatus=="critical") Danger else if(healthStatus=="degraded") Color(0xFFFFC266) else BrandGreen, fontSize=13.sp)
            if(entriesFrozen) Text("CIRCUITO DE SEGURIDAD: nuevas entradas congeladas", color=Danger, fontSize=12.sp)
            if(healthReason.isNotBlank()) Text(healthReason, color=BrandSilver, fontSize=11.sp)
            Text(candidateSummary, color=BrandSilver, fontSize=12.sp)
            Text(calibrationSummary, color=if(calibrationSummary.contains("completada")) BrandGreen else Danger, fontSize=12.sp)
            Text("PUMP.FUN · SOLO LECTURA", color=BrandNeon, style=MaterialTheme.typography.labelSmall)
            Text(pumpfunReadStatus + if(pumpfunReadAt.isNotBlank()) " · " + pumpfunReadAt else "", color=BrandSilver, fontSize=12.sp)
            if(pumpfunWalletLabel.isNotBlank()) Text("Wallet verificada: "+pumpfunWalletLabel, color=BrandSilver, fontSize=11.sp)
            Text("WALLET OPERATIVA · TURNKEY", color=BrandNeon, style=MaterialTheme.typography.labelSmall)
            Text(turnkeyWalletStatus, color=BrandSilver, fontSize=12.sp)
            if(turnkeyWalletLabel.isNotBlank()) Text("Wallet del bot: "+turnkeyWalletLabel, color=BrandSilver, fontSize=11.sp)
            if(actions.isNotEmpty()) {
                Text("ÚLTIMAS DECISIONES DEL MOTOR", color=BrandNeon, style=MaterialTheme.typography.labelSmall)
                actions.forEach { Text(it, color=BrandSilver, fontSize=11.sp) }
            }
            if(recentEvents.isEmpty()) Text("Sin eventos on-chain recientes.", color=BrandSilver, fontSize=12.sp)
            recentEvents.forEach { event ->
                Text(
                    event.from.take(8)+" → "+event.to.take(8)+" · "+event.relation+" · slot "+event.slot+
                        " · "+event.providerAgreementCount+"/2 proveedores"+(if(event.providerQuorum) " · quorum" else " · pendiente"),
                    color=BrandSilver, fontSize=11.sp,
                )
            }
            Divider(color=BrandSilver.copy(alpha=.25f))
            Text("CONSULTAR AL CEREBRO", color=BrandNeon, style=MaterialTheme.typography.labelMedium)
            messages.takeLast(8).forEach { message ->
                Text(
                    (if(message.role=="user") "TÚ · " else "PUMPPILOT · ")+message.content,
                    color=if(message.role=="user") Color.White else BrandGreen,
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
            if(!hasSession) Text("Vincula el dispositivo y solicita el permiso assistant:chat para usar el chat.", color=BrandSilver, fontSize=11.sp)
        }
    }
}

@Composable
private fun PanelCard(content: @Composable ColumnScope.() -> Unit) {
    Card(colors=CardDefaults.cardColors(containerColor=BrandPanel), modifier=Modifier.fillMaxWidth()) {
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
    paperAccount: PaperAccountSnapshot?,
    apiBaseUrl: String,
    endpointStatus: String,
    onEndpointSave: (String) -> Unit,
    onEndpointTest: (String) -> Unit,
    onPairCodeChange: (String) -> Unit,
    onPair: () -> Unit,
    onRevoke: () -> Unit,
    onToggle: () -> Unit,
    showSetupOnly: Boolean,
) {
    var endpointDraft by remember(apiBaseUrl) {
        mutableStateOf(apiBaseUrl.takeUnless { it.contains(".invalid") }.orEmpty())
    }
    if (showSetupOnly) {
    PanelCard {
        Text("CONEXIÓN CON VPS", color=BrandNeon, style=MaterialTheme.typography.titleMedium)
        OutlinedTextField(
            value = endpointDraft,
            onValueChange = { endpointDraft = it },
            modifier = Modifier.fillMaxWidth(),
            singleLine = true,
            label = { Text("API HTTPS del VPS") },
            placeholder = { Text("https://api.tudominio.com") },
            enabled = !running && !hasSession,
        )
        Text(endpointStatus, color=BrandSilver, style=MaterialTheme.typography.bodySmall)
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            Button(onClick = { onEndpointSave(endpointDraft) }, enabled = !running && !hasSession && endpointDraft.isNotBlank()) {
                Text("GUARDAR")
            }
            OutlinedButton(onClick = { onEndpointTest(endpointDraft) }, enabled = endpointDraft.isNotBlank()) {
                Text("PROBAR API")
            }
        }
        Text("Solo HTTPS. La API debe estar publicada detrás de un proxy TLS con WebSocket habilitado. El cambio de backend requiere revocar primero la sesión actual.", color=BrandSilver, style=MaterialTheme.typography.bodySmall)
    }
    PanelCard {
        Text("VINCULACIÓN DEL DISPOSITIVO", color=BrandNeon, style=MaterialTheme.typography.titleMedium)
        Text(authStatus, color=BrandSilver)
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
        Text("El refresh token se cifra con Android Keystore. El access token solo permanece en memoria.", color=BrandSilver, style=MaterialTheme.typography.bodySmall)
    }
    } else {
    PanelCard {
        Text(if(connected) "FEED CONECTADO" else if(running) "CONECTANDO" else "RADAR DETENIDO", style=MaterialTheme.typography.titleMedium)
        Text(status, color=BrandSilver)
        Button(onClick=onToggle, enabled=hasSession || running) {
            Text(if(running) "DETENER" else "CONECTAR FEED")
        }
    }
    PanelCard {
        Text("MODO PAPER", color=BrandNeon, style=MaterialTheme.typography.labelMedium)
        val account = paperAccount
        if (account == null) {
            Text("Saldo PAPER sin sincronizar", style=MaterialTheme.typography.titleLarge)
            Text("El saldo real de la cuenta PAPER aparecerá cuando la app reciba el snapshot autenticado del VPS.", color=BrandSilver)
        } else {
            Text(PaperAccountSnapshot.formatSol(account.equitySol) + " SOL", style=MaterialTheme.typography.titleLarge)
            Text("Disponible estimado " + PaperAccountSnapshot.formatSol(account.estimatedAvailableCapitalSol) + " SOL · capital inicial " + PaperAccountSnapshot.formatSol(account.startingCapitalSol) + " SOL", color=BrandSilver)
            Text("Posiciones abiertas: " + account.openPositionCount + " · Cerradas: " + account.closedPositionCount + " · Fills: " + account.fillCount, color=BrandSilver)
            Text("PnL realizado total: " + PaperAccountSnapshot.formatSol(account.realizedNetPnlTotalSol) + " SOL · 24 h: " + PaperAccountSnapshot.formatSol(account.dailyRealizedPnl24hSol) + " SOL", color=BrandSilver)
            Text("Exposición abierta (a coste): " + PaperAccountSnapshot.formatSol(account.openCostBasisExposureSol) + " SOL · sin mark-to-market", color=BrandSilver)
            if (account.paused || account.entriesFrozen) {
                Text("CUENTA PAPER EN PAUSA · nuevas entradas congeladas" + (account.entryFreezeCause?.let { " · motivo: $it" } ?: ""), color=Danger, fontSize=12.sp)
            }
            if (account.accountMode != null) Text("Cuenta: " + account.accountMode + " · solo lectura", color=BrandSilver, fontSize=12.sp)
        }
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
        Text("El grafo solo incorpora instrucciones decodificadas de transacciones confirmadas.", color=BrandSilver)
    }
    }
}

@Composable
private fun WalletMapScreen(
    events: List<GraphUiEvent>,
    sessionManager: DeviceSessionManager,
    accessToken: String?,
    feedRunning: Boolean,
    feedConnected: Boolean,
    graphCursor: Long,
    onEnsureFeed: (Long) -> Unit,
    onSnapshot: (List<GraphUiEvent>, Long) -> Unit,
) {
    var walletId by remember { mutableStateOf("") }
    var queryStatus by remember { mutableStateOf("El mapa se alimenta del stream on-chain del Collector.") }
    var querying by remember { mutableStateOf(false) }
    var liquidityLinks by remember { mutableStateOf(emptyList<GraphMarketLink>()) }
    var relationFilter by remember { mutableStateOf("all") }
    var selectedEvent by remember { mutableStateOf<GraphUiEvent?>(null) }
    val scope = rememberCoroutineScope()

    // Bootstrap a bounded historical window before following live events.
    // The WSS stream is replay-safe by monotonic event id; starting at
    // latest-200 avoids an empty graph without scanning the entire event table.
    // When Radar already owns the stream, its in-memory events are retained.
    LaunchedEffect(accessToken, feedRunning, feedConnected) {
        if (!accessToken.isNullOrBlank() && !feedRunning && !feedConnected) {
            queryStatus = "Cargando últimas relaciones on-chain…"
            try {
                val latest = withContext(Dispatchers.IO) {
                    sessionManager.currentGraphCursor(accessToken)
                }
                // Cold feed: bounded latest-200 bootstrap. Feed with
                // events already buffered: resume at the exact cursor
                // already reached, never replay or go backwards.
                val replayFrom = GraphFeedState.resumeCursor(graphCursor, latest, events.isNotEmpty())
                onEnsureFeed(replayFrom)
                queryStatus = "Histórico reciente solicitado · cursor " + replayFrom
            } catch (error: Exception) {
                queryStatus = "No se pudo preparar el histórico: " + (error.message ?: "error").take(100)
            }
        }
    }

    val filteredEvents = remember(events, relationFilter) {
        val recent = events.takeLast(240)
        if (relationFilter == "all") recent
        else recent.filter { it.relation == relationFilter }
    }
    val allEntityIds = remember(filteredEvents, liquidityLinks) {
        (filteredEvents.flatMap { listOf(it.from, it.to) } +
            liquidityLinks.flatMap { listOf(it.from, it.to) }).distinct()
    }
    val degree = remember(allEntityIds, filteredEvents, liquidityLinks) {
        allEntityIds.associateWith { id ->
            filteredEvents.count { it.from == id || it.to == id } +
                liquidityLinks.count { it.from == id || it.to == id }
        }
    }
    // Keep the most connected/recently active entities in view to avoid
    // unreadable label collisions on narrow phone screens.
    val lastActiveSlot = remember(filteredEvents, liquidityLinks) {
        val slots = mutableMapOf<String, Long>()
        for (event in filteredEvents) {
            slots[event.from] = maxOf(slots[event.from] ?: 0L, event.slot)
            slots[event.to] = maxOf(slots[event.to] ?: 0L, event.slot)
        }
        for (link in liquidityLinks) {
            slots[link.from] = maxOf(slots[link.from] ?: 0L, link.slot)
            slots[link.to] = maxOf(slots[link.to] ?: 0L, link.slot)
        }
        slots
    }
    val entityKinds = remember(filteredEvents, liquidityLinks) {
        GraphFeedState.entityKinds(filteredEvents, liquidityLinks)
    }
    val entityIds = remember(allEntityIds, degree, lastActiveSlot) {
        allEntityIds.sortedWith(
            compareByDescending<String> { degree[it] ?: 0 }
                .thenByDescending { lastActiveSlot[it] ?: 0L }
                .thenBy { it },
        ).take(GraphFeedState.MAX_VISIBLE_ENTITIES)
    }
    val rootId = entityIds.maxByOrNull { degree[it] ?: 0 }
    var selectedEntity by remember { mutableStateOf<String?>(null) }
    val live = entityIds.isNotEmpty()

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
                // Explicit node kinds from the API: raw ids carry no
                // wallet:/token:/pool: prefix to guess from.
                val nodeKinds = mutableMapOf<String, GraphEntityKind>()
                val nodeArray = response.optJSONArray("nodes")
                if (nodeArray != null) {
                    for (index in 0 until nodeArray.length()) {
                        val node = nodeArray.optJSONObject(index) ?: continue
                        val id = node.optString("id")
                        if (id.isNotBlank()) nodeKinds[id] = GraphEntityKind.fromApi(node.optString("kind"))
                    }
                }
                val edgeArray = response.optJSONArray("edges") ?: org.json.JSONArray()
                val snapshot = mutableListOf<GraphUiEvent>()
                val marketLinks = mutableListOf<GraphMarketLink>()
                for (index in 0 until edgeArray.length()) {
                    val edge = edgeArray.optJSONObject(index) ?: continue
                    val from = edge.optString("from")
                    val to = edge.optString("to")
                    if (from.isBlank() || to.isBlank()) continue
                    val relation = edge.optString("relation")
                    val fromKind = nodeKinds[from] ?: GraphEntityKind.UNKNOWN
                    val toKind = nodeKinds[to] ?: GraphEntityKind.UNKNOWN
                    // Structural token -> pool link. The pool is the
                    // bonding-curve / PumpSwap pool address from the
                    // liquidity observation, not whichever endpoint the
                    // evidence edge happens to have.
                    val liquidity = edge.optJSONObject("liquidity")
                    val pumpswap = edge.optJSONObject("pumpswap_quote")
                    val poolAddress = liquidity?.optString("curve_address")?.takeIf { it.isNotBlank() }
                        ?: pumpswap?.optString("pool_address")?.takeIf { it.isNotBlank() }
                    if (poolAddress != null) {
                        val tokenId = when {
                            fromKind == GraphEntityKind.TOKEN -> from
                            toKind == GraphEntityKind.TOKEN -> to
                            relation == "trades_in" -> from
                            else -> null
                        }
                        if (tokenId != null && tokenId != poolAddress) {
                            val reserveSol = liquidity?.optString("real_quote_reserves")
                                ?.toDoubleOrNull()?.div(1_000_000_000.0)
                            val observedRaw = liquidity?.optString("observed_at")?.takeIf { it.isNotBlank() }
                                ?: pumpswap?.optString("observed_at")?.takeIf { it.isNotBlank() }
                            val ageMs = observedRaw?.let {
                                try {
                                    (System.currentTimeMillis() -
                                        java.time.Instant.parse(it).toEpochMilli()).coerceAtLeast(0L)
                                } catch (_: Exception) { null }
                            }
                            val link = GraphMarketLink(
                                tokenId, poolAddress,
                                liquidity?.optLong("slot", 0L)?.takeIf { it > 0L }
                                    ?: pumpswap?.optLong("slot", 0L) ?: 0L,
                                reserveSol,
                                liquidity?.optBoolean("provider_quorum", false) ?: false,
                                ageMs,
                            )
                            val existingIndex = marketLinks.indexOfFirst { it.from == link.from && it.to == link.to }
                            if (existingIndex < 0) marketLinks += link
                            else if (link.slot >= marketLinks[existingIndex].slot) marketLinks[existingIndex] = link
                        }
                    }
                    val evidenceRows = edge.optJSONArray("evidence") ?: continue
                    // Keep the richest evidence row per edge (dual-provider
                    // quorum first), not merely the first row returned.
                    var best: GraphUiEvent? = null
                    for (evidenceIndex in 0 until evidenceRows.length()) {
                        val evidence = evidenceRows.optJSONObject(evidenceIndex) ?: continue
                        val signature = evidence.optString("signature")
                        if (signature.isBlank()) continue
                        val agreement = evidence.optInt("provider_agreement_count", 0)
                        val observedMs = try {
                            java.time.Instant.parse(evidence.optString("observed_at")).toEpochMilli()
                        } catch (_: Exception) { 0L }
                        val candidate = GraphUiEvent(
                            // Neighborhood edge ids are a different id
                            // space from stream source ids: 0 = unknown,
                            // so snapshots never move the stream cursor.
                            0L, from, to, relation, signature,
                            evidence.optInt("event_index", 0),
                            evidence.optString("provider_id"),
                            evidence.optLong("slot", 0L), observedMs,
                            agreement,
                            evidence.optBoolean("provider_quorum", agreement >= 2),
                            null,
                            fromKind = fromKind,
                            toKind = toKind,
                            programId = evidence.optString("program_id")
                                .takeIf { it.isNotBlank() && it != "null" } ?: "",
                        )
                        val current = best
                        best = when {
                            current == null -> candidate
                            candidate.identity == current.identity ->
                                GraphFeedState.mergeEvent(current, candidate)
                            candidate.providerAgreementCount > current.providerAgreementCount -> candidate
                            candidate.providerQuorum && !current.providerQuorum -> candidate
                            candidate.slot > current.slot -> candidate
                            else -> current
                        }
                    }
                    best?.let { snapshot += it }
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

    Column(verticalArrangement = Arrangement.spacedBy(12.dp)) {
        PanelCard {
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = androidx.compose.ui.Alignment.CenterVertically) {
                Text("ON-CHAIN LIVE GRAPH", style = MaterialTheme.typography.titleMedium, color = BrandNeon)
                Surface(
                    color = if (feedConnected) BrandGreen.copy(alpha = .14f) else Color(0xFF2A1215),
                    shape = RoundedCornerShape(50),
                ) {
                    Text(
                        if (feedConnected) "LIVE" else if (feedRunning) "CONECTANDO" else "DETENIDO",
                        color = if (feedConnected) BrandGreen else Danger,
                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 5.dp),
                        style = MaterialTheme.typography.labelSmall,
                    )
                }
            }
            Text(
                if (feedConnected) "Seguimiento autenticado · nuevas relaciones aparecen al confirmarse y persistirse."
                else if (feedRunning) "Abriendo canal WSS y recuperando el stream desde el último cursor."
                else if (accessToken == null) "Vincula el dispositivo en Radar para habilitar el seguimiento seguro."
                else "El stream está detenido. Al entrar en esta pestaña se solicita la conexión.",
                color = BrandSilver, fontSize = 12.sp,
            )
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Metric("NODOS", entityIds.size.toString(), Modifier.weight(1f))
                Spacer(Modifier.width(8.dp))
                Metric("RELACIONES", filteredEvents.size.toString(), Modifier.weight(1f))
                Spacer(Modifier.width(8.dp))
                Metric("POOLS", liquidityLinks.size.toString(), Modifier.weight(1f))
            }
            Text(
                "Ventana visual: últimas " + filteredEvents.size + " relaciones recibidas · buffer local máximo 300.",
                color = BrandSilver, fontSize = 11.sp,
            )
        }

        PanelCard {
            Text("MAPA DE RELACIONES", style = MaterialTheme.typography.titleSmall, color = BrandNeon)
            Row(
                Modifier.horizontalScroll(rememberScrollState()),
                horizontalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                listOf(
                    "all" to "Todo", "bought" to "Compras", "sold" to "Ventas",
                    "created" to "Creados", "trades_in" to "Pools",
                    "funded_by" to "Funding", "cluster_candidate" to "Hipótesis",
                ).forEach { (value, label) ->
                    FilterChip(
                        selected = relationFilter == value,
                        onClick = { relationFilter = value },
                        label = { Text(label) },
                    )
                }
            }
            if (live) {
                Canvas(
                    Modifier.fillMaxWidth().height(460.dp)
                        .background(Color(0xFF000000), RoundedCornerShape(14.dp))
                        .pointerInput(entityIds, degree, selectedEntity) {
                            detectTapGestures { tap ->
                                val centerX = size.width / 2f
                                val centerY = size.height / 2f
                                val radiusX = size.width * .32f
                                val radiusY = size.height * .34f
                                val root = rootId
                                val others = entityIds.filter { it != root }
                                val hit = buildMap<String, androidx.compose.ui.geometry.Offset> {
                                    if (root != null) put(root, androidx.compose.ui.geometry.Offset(centerX, centerY))
                                    others.forEachIndexed { index, id ->
                                        val angle = (2.0 * Math.PI * index / maxOf(others.size, 1)) - Math.PI / 2.0
                                        put(id, androidx.compose.ui.geometry.Offset(
                                            centerX + radiusX * kotlin.math.cos(angle).toFloat(),
                                            centerY + radiusY * kotlin.math.sin(angle).toFloat(),
                                        ))
                                    }
                                }.entries.minByOrNull { (_, point) ->
                                    kotlin.math.hypot((point.x - tap.x).toDouble(), (point.y - tap.y).toDouble())
                                }
                                selectedEntity = hit?.takeIf { (_, point) ->
                                    kotlin.math.hypot((point.x - tap.x).toDouble(), (point.y - tap.y).toDouble()) <= 28.dp.toPx()
                                }?.key
                            }
                        },
                ) {
                    val center = androidx.compose.ui.geometry.Offset(size.width / 2f, size.height / 2f)
                    val root = rootId
                    val others = entityIds.filter { it != root }
                    val radiusX = size.width * .32f
                    val radiusY = size.height * .34f
                    val positions = mutableMapOf<String, androidx.compose.ui.geometry.Offset>()
                    if (root != null) positions[root] = center
                    others.forEachIndexed { index, id ->
                        val angle = (2.0 * Math.PI * index / maxOf(others.size, 1)) - Math.PI / 2.0
                        positions[id] = androidx.compose.ui.geometry.Offset(
                            center.x + radiusX * kotlin.math.cos(angle).toFloat(),
                            center.y + radiusY * kotlin.math.sin(angle).toFloat(),
                        )
                    }
                    filteredEvents.takeLast(180).forEach { edge ->
                        val a = positions[edge.from]; val b = positions[edge.to]
                        if (a != null && b != null) {
                            val color = when (edge.relation) {
                                "bought" -> BrandGreen
                                "sold" -> Danger
                                "created" -> Color(0xFFD7DBE0)
                                "trades_in" -> Color(0xFFB0F000)
                                "funded_by" -> Color(0xFFD4F542)
                                "cluster_candidate" -> Color(0xFFFFD166)
                                else -> BrandNeon
                            }
                            // Single-provider evidence is visually weaker:
                            // lower alpha and dashed, never presented as
                            // dual-provider confirmed.
                            val dashed = if (edge.relation == "cluster_candidate" || !edge.providerQuorum)
                                androidx.compose.ui.graphics.PathEffect.dashPathEffect(floatArrayOf(7.dp.toPx(), 5.dp.toPx()))
                            else null
                            drawLine(
                                color.copy(alpha = if (edge.providerQuorum) .85f else .38f),
                                a, b,
                                strokeWidth = if (edge.providerQuorum) 2.dp.toPx() else 1.4.dp.toPx(),
                                pathEffect = dashed,
                            )
                        }
                    }
                    liquidityLinks.forEach { edge ->
                        val a = positions[edge.from]; val b = positions[edge.to]
                        if (a != null && b != null) drawLine(BrandGreen.copy(alpha = .9f), a, b, strokeWidth = 2.5.dp.toPx())
                    }
                    positions.forEach { (id, point) ->
                        val isRoot = id == root
                        val isSelected = id == selectedEntity
                        val nodeColor = when (entityKinds[id]) {
                            GraphEntityKind.WALLET, GraphEntityKind.CREATOR -> BrandNeon
                            GraphEntityKind.TOKEN -> Color(0xFFD7DBE0)
                            GraphEntityKind.POOL -> BrandGreen
                            else -> Color(0xFFD4F542)
                        }
                        if (isRoot || isSelected) drawCircle(nodeColor.copy(alpha = .20f), if (isSelected) 27.dp.toPx() else 22.dp.toPx(), point)
                        drawCircle(nodeColor, if (isRoot || isSelected) 9.dp.toPx() else 6.dp.toPx(), point)
                        val paint = android.graphics.Paint(android.graphics.Paint.ANTI_ALIAS_FLAG).apply {
                            color = android.graphics.Color.WHITE
                            textSize = 9.sp.toPx()
                            textAlign = android.graphics.Paint.Align.CENTER
                        }
                        val label = if (id.length > 8) id.take(4) + "…" + id.takeLast(2) else id
                        drawContext.canvas.nativeCanvas.drawText(label, point.x, point.y + 17.dp.toPx(), paint)
                    }
                }
                Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                    Text("● Wallet", color = BrandNeon, fontSize = 10.sp)
                    Text("● Token", color = Color(0xFFD7DBE0), fontSize = 10.sp)
                    Text("● Pool", color = BrandGreen, fontSize = 10.sp)
                    Text("● Sin clasificar", color = Color(0xFFD4F542), fontSize = 10.sp)
                    Text("● Compra", color = BrandGreen, fontSize = 10.sp)
                    Text("● Venta", color = Danger, fontSize = 10.sp)
                    Text("● Creado", color = Color(0xFFD7DBE0), fontSize = 10.sp)
                    Text("┄ Sin quorum/Hipótesis", color = Color(0xFFFFD166), fontSize = 10.sp)
                }
            } else {
                Box(
                    Modifier.fillMaxWidth().height(260.dp).background(Color(0xFF000000), RoundedCornerShape(14.dp)),
                    contentAlignment = androidx.compose.ui.Alignment.Center,
                ) {
                    Column(horizontalAlignment = androidx.compose.ui.Alignment.CenterHorizontally) {
                        Text(
                            when {
                                accessToken == null -> "Dispositivo sin vincular"
                                feedConnected -> "Conectado · aún sin relaciones en la ventana"
                                feedRunning -> "Conectando con el stream on-chain…"
                                else -> "Stream detenido"
                            },
                            color = Color.White,
                        )
                        Text("El mapa no genera nodos ni conexiones sintéticas.", color = BrandSilver, fontSize = 11.sp)
                    }
                }
            }
        }

        selectedEntity?.let { entity ->
            val related = filteredEvents.filter { it.from == entity || it.to == entity }
            PanelCard {
                Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                    Text("ENTIDAD SELECCIONADA", color = BrandNeon, style = MaterialTheme.typography.titleSmall)
                    TextButton(onClick = { selectedEntity = null }) { Text("Cerrar") }
                }
                Text(entity, color = Color.White, fontSize = 11.sp)
                Text(
                    "Tipo: " + when (entityKinds[entity]) {
                        GraphEntityKind.WALLET -> "wallet"
                        GraphEntityKind.TOKEN -> "token"
                        GraphEntityKind.POOL -> "pool/curva"
                        GraphEntityKind.CREATOR -> "creador"
                        else -> "sin clasificar por la API"
                    } + " · " + related.size.toString() + " relaciones observadas en la ventana visible · " +
                        (degree[entity] ?: 0).toString() + " conexiones contabilizadas.",
                    color = BrandSilver, fontSize = 11.sp,
                )
                related.takeLast(5).asReversed().forEach { edge ->
                    Text(
                        edge.from.take(8) + " → " + edge.to.take(8) + " · " + edge.relation +
                            " · slot " + edge.slot +
                            if (edge.providerQuorum) " · quorum dual" else " · evidencia individual",
                        color = Color.White, fontSize = 10.sp,
                    )
                }
                liquidityLinks.filter { it.from == entity || it.to == entity }.forEach { link ->
                    Text(
                        "Pool: " + link.from.take(8) + " → " + link.to.take(8) + " · slot " + link.slot +
                            (link.reserveSol?.let { " · reserva " + String.format("%.4f", it) + " SOL" } ?: "") +
                            if (link.quoteQuorum) " · quorum RPC" else " · sin quorum RPC",
                        color = BrandGreen, fontSize = 10.sp,
                    )
                }
            }
        }

        if (filteredEvents.isNotEmpty()) {
            PanelCard {
                Text("ACTIVIDAD ON-CHAIN", style = MaterialTheme.typography.titleSmall, color = BrandNeon)
                filteredEvents.takeLast(12).asReversed().forEach { event ->
                    Column(
                        Modifier.fillMaxWidth().clickable { selectedEvent = event }.padding(vertical = 5.dp),
                        verticalArrangement = Arrangement.spacedBy(2.dp),
                    ) {
                        Text(
                            event.from.take(9) + " → " + event.to.take(9) + " · " + event.relation,
                            color = Color.White, fontSize = 12.sp,
                        )
                        Text(
                            "slot " + event.slot + " · " + event.providerId +
                                (if (event.providerQuorum) " · quorum dual" else " · evidencia individual"),
                            color = BrandSilver, fontSize = 10.sp,
                        )
                    }
                    Divider(color = Color.White.copy(alpha = .06f))
                }
            }
        }
        selectedEvent?.let { event ->
            PanelCard {
                Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                    Text("DETALLE DE EVIDENCIA", color = BrandNeon, style = MaterialTheme.typography.titleSmall)
                    TextButton(onClick = { selectedEvent = null }) { Text("Cerrar") }
                }
                Text(event.from + " → " + event.to, fontSize = 11.sp)
                Text("Relación: " + event.relation + " · slot " + event.slot, fontSize = 11.sp)
                Text("Firma: " + event.signature, fontSize = 10.sp)
                Text("Instrucción: " + event.eventIndex + " · proveedor: " + event.providerId, fontSize = 10.sp)
                Text(
                    if (event.providerQuorum) "Confirmación de dos proveedores · acuerdo " + event.providerAgreementCount
                    else "No consta quorum dual para esta evidencia · acuerdo " + event.providerAgreementCount,
                    color = if (event.providerQuorum) BrandGreen else BrandSilver, fontSize = 11.sp,
                )
                if (event.programId.isNotBlank()) {
                    Text("Programa: " + event.programId, color = BrandSilver, fontSize = 10.sp)
                }
                Text(
                    if (event.observedAtMs > 0L) "Observado: " + java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss", java.util.Locale.getDefault()).format(java.util.Date(event.observedAtMs)) + " UTC"
                    else "Instante observado no disponible",
                    color = BrandSilver, fontSize = 10.sp,
                )
            }
        }

        PanelCard {
            Text("EXPLORAR UNA WALLET", style = MaterialTheme.typography.titleSmall, color = BrandNeon)
            Text("Carga el vecindario histórico de una dirección pública. El cursor del stream nunca retrocede por una consulta de vecindario.", color = BrandSilver, fontSize = 11.sp)
            OutlinedTextField(
                value = walletId, onValueChange = { walletId = it },
                modifier = Modifier.fillMaxWidth(), singleLine = true,
                label = { Text("Dirección pública Solana") },
            )
            Button(
                onClick = ::queryWallet,
                enabled = !querying && accessToken != null && walletId.trim().length in 32..64,
            ) { Text(if (querying) "CONSULTANDO…" else "CARGAR VECINDARIO") }
            Text(queryStatus, color = BrandSilver, fontSize = 11.sp)
            liquidityLinks.take(8).forEach { link ->
                Text(
                    link.from.take(7) + " → pool " + link.to.take(7) +
                        (link.reserveSol?.let { " · reserva " + String.format("%.4f", it) + " SOL" } ?: " · reserva no disponible") +
                        if (link.quoteQuorum) " · quorum RPC" else " · sin quorum",
                    color = BrandSilver, fontSize = 10.sp,
                )
            }
        }
        PanelCard {
            Text("INTEGRIDAD DE EVIDENCIA", style = MaterialTheme.typography.titleSmall)
            Text("Las líneas representan instrucciones observadas; el color no expresa propiedad común.", color = BrandSilver, fontSize = 11.sp)
            Text("Funding confirmado, hipótesis de cluster y enlaces estructurales de pool se distinguen de los swaps. No se infiere propiedad común por proximidad temporal.", color = BrandSilver, fontSize = 11.sp)
        }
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
        Text("LABORATORIO VIRTUAL", style=MaterialTheme.typography.titleMedium, color=BrandNeon)
        Text("CATÁLOGO LOCAL · SIN TRANSACCIONES", color=BrandSilver, fontSize=12.sp)
        Text("Las pruebas del motor Rust se ejecutan en CI sin abrir el móvil. Esta pantalla permite explorar escenarios y, si lo autorizas, compartir telemetría de la sesión.")
    }
    PanelCard {
        Text("RELAY DE SESIÓN", style=MaterialTheme.typography.titleSmall, color=BrandNeon)
        Row(verticalAlignment=androidx.compose.ui.Alignment.CenterVertically) {
            Checkbox(checked=consent,onCheckedChange={consent=it})
            Text("Acepto compartir eventos de esta sesión con el servidor PumpPilot.")
        }
        Text("Solo se envían selecciones de escenarios, marcas de tiempo y estado del relay. No se envían claves, frases semilla ni credenciales.", color=BrandSilver, fontSize=12.sp)
        Text(relayStatus, color=if(relayConnected) BrandGreen else BrandSilver, fontSize=12.sp)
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
        if(!hasSession) Text("Primero vincula el dispositivo en la pestaña Radar.", color=BrandSilver, fontSize=11.sp)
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
        Text("La ejecución pass/fail del motor Rust se realiza en CI y no requiere abrir la aplicación.", color=BrandSilver, fontSize=12.sp)
    }
    PanelCard {
        Text("HISTORIAL DE SELECCIONES", style=MaterialTheme.typography.titleSmall)
        if(log.isEmpty()) Text("Todavía no hay escenarios seleccionados.",color=BrandSilver)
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
    Card(modifier=modifier,colors=CardDefaults.cardColors(containerColor=BrandPanel)) {
        Column(Modifier.padding(10.dp)) {
            Text(label,color=BrandSilver,fontSize=10.sp)
            Text(value,style=MaterialTheme.typography.headlineSmall)
        }
    }
}



@Composable
private fun WalletManagementScreen(paperAccount: PaperAccountSnapshot?) {
    val context = LocalContext.current
    val scope = rememberCoroutineScope()
    val addressStore = remember { WalletAddressStore(context) }
    val providerStore = remember { SolanaProviderConfigStore(context) }
    val balanceClient = remember { SolanaBalanceClient() }
    var publicKey by remember { mutableStateOf(addressStore.load().orEmpty()) }
    var savedAddress by remember { mutableStateOf(addressStore.load()) }
    var balance by remember { mutableStateOf("—") }
    var status by remember { mutableStateOf("Configura la dirección pública de la wallet operativa.") }
    var busy by remember { mutableStateOf(false) }

    Column(verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Text("SALDO PAPER · VPS", color = BrandNeon, style = MaterialTheme.typography.titleMedium)
                if (paperAccount == null) {
                    Text("Saldo PAPER sin sincronizar: esperando telemetría autenticada del VPS.", color = BrandSilver)
                } else {
                    Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                        Text("Saldo", color = BrandSilver)
                        Text(PaperAccountSnapshot.formatSol(paperAccount.equitySol) + " SOL", color = Color.White, style = MaterialTheme.typography.titleLarge)
                    }
                    Text(
                        "Disponible estimado " + PaperAccountSnapshot.formatSol(paperAccount.estimatedAvailableCapitalSol) +
                            " SOL · reserva " + PaperAccountSnapshot.formatSol(paperAccount.reserveSol) +
                            " SOL · PnL realizado " + PaperAccountSnapshot.formatSol(paperAccount.realizedNetPnlTotalSol) + " SOL",
                        color = BrandSilver, fontSize = 12.sp,
                    )
                    Text(
                        "Posiciones abiertas " + paperAccount.openPositionCount +
                            " · cerradas " + paperAccount.closedPositionCount +
                            " · capital inicial " + PaperAccountSnapshot.formatSol(paperAccount.startingCapitalSol) + " SOL",
                        color = BrandSilver, fontSize = 12.sp,
                    )
                }
            }
        }
        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Text("CARTERA OPERATIVA", color = BrandNeon, style = MaterialTheme.typography.titleMedium)
                Text("Solo se guarda la dirección pública. No introduzcas aquí una recovery phrase ni una clave privada.", color = BrandSilver)
                OutlinedTextField(
                    value = publicKey,
                    onValueChange = { publicKey = it.trim() },
                    label = { Text("Dirección pública Solana") },
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth(),
                )
                Button(
                    onClick = {
                        runCatching { addressStore.save(publicKey); savedAddress = publicKey; balance = "—"; status = "Dirección pública guardada localmente. Aún debes verificarla contra Turnkey antes de depositar." }
                            .onFailure { status = it.message ?: "No se pudo guardar la dirección." }
                    },
                    enabled = WalletAddressStore.isValidSolanaPublicKey(publicKey),
                    modifier = Modifier.fillMaxWidth(),
                ) { Text("GUARDAR DIRECCIÓN") }
                if (savedAddress != null) {
                    Text("Dirección configurada", color = BrandSilver, fontSize = 12.sp)
                    Text(savedAddress.orEmpty(), color = Color.White, fontSize = 12.sp)
                    OutlinedButton(
                        onClick = {
                            val clipboard = context.getSystemService(android.content.Context.CLIPBOARD_SERVICE) as ClipboardManager
                            clipboard.setPrimaryClip(ClipData.newPlainText("PumpPilot wallet", savedAddress))
                            Toast.makeText(context, "Dirección copiada", Toast.LENGTH_SHORT).show()
                        },
                        modifier = Modifier.fillMaxWidth(),
                    ) { Text("COPIAR DIRECCIÓN DE DEPÓSITO") }
                    Button(
                        onClick = {
                            busy = true
                            status = "Consultando saldo en dos proveedores independientes…"
                            scope.launch {
                                try {
                                    val result = withContext(Dispatchers.IO) {
                                        val providers = providerStore.load()
                                            ?: throw IllegalStateException("Configura primero los dos RPC Solana.")
                                        balanceClient.getQuorumBalance(savedAddress.orEmpty(), providers)
                                    }
                                    balance = BigDecimal.valueOf(result.lamports).movePointLeft(9).stripTrailingZeros().toPlainString()
                                    status = "Saldo confirmado por dos proveedores · slot conservador ${result.slot}"
                                } catch (error: Exception) {
                                    balance = "—"
                                    status = error.message ?: "No se pudo verificar el saldo."
                                } finally {
                                    busy = false
                                }
                            }
                        },
                        enabled = !busy && savedAddress != null,
                        modifier = Modifier.fillMaxWidth(),
                    ) { Text(if (busy) "CONSULTANDO…" else "CONSULTAR SALDO") }
                    Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                        Text("Saldo SOL", color = BrandSilver)
                        Text(balance, color = Color.White, style = MaterialTheme.typography.titleLarge)
                    }
                    Text(
                        "No deposites hasta comprobar que esta dirección coincide exactamente con la wallet operativa de Turnkey y que los RPC configurados pertenecen a la red correcta.",
                        color = Danger,
                        fontSize = 12.sp,
                    )
                    OutlinedButton(onClick = {
                        addressStore.clear()
                        publicKey = ""
                        savedAddress = null
                        balance = "—"
                        status = "Dirección local eliminada."
                    }, modifier = Modifier.fillMaxWidth()) { Text("BORRAR DIRECCIÓN") }
                }
            }
        }
        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Text("DEPÓSITOS Y RETIRADAS", color = BrandNeon, style = MaterialTheme.typography.titleMedium)
                Text("Depósito: copia la dirección pública anterior y verifica la red antes de enviar SOL.", color = BrandSilver)
                Text(
                    "Las retiradas seguirán deshabilitadas hasta completar la firma Turnkey integrada en Android, la simulación exacta, el envío y la conciliación finalizada en cadena.",
                    color = BrandSilver,
                    fontSize = 12.sp,
                )
                Text(status, color = BrandSilver, fontSize = 12.sp)
            }
        }
    }
}
