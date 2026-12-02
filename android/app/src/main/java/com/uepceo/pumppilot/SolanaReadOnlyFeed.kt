package com.uepceo.pumppilot

import android.content.Context
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONObject
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Read-only ingestion of raw Pump.fun program logs from two independently configured
 * Solana WebSocket providers. It does not decode trades, evaluate strategies, sign,
 * create orders, or broadcast transactions. Raw observations are stored before interpretation.
 */
class SolanaReadOnlyFeed(
    context: Context,
    private val config: SolanaProviderConfig,
    private val onStatus: (String) -> Unit = {},
) : AutoCloseable {
    private val appContext = context.applicationContext
    private val eventStore = LocalRuntimeStore(appContext)
    private val eventStoreLock = Any()
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .pingInterval(20, TimeUnit.SECONDS)
        .build()
    private val rpcClient = OkHttpClient.Builder()
        .connectTimeout(8, TimeUnit.SECONDS)
        .readTimeout(8, TimeUnit.SECONDS)
        .callTimeout(10, TimeUnit.SECONDS)
        .build()
    private val scheduler: ScheduledExecutorService = Executors.newScheduledThreadPool(2)
    private val closed = AtomicBoolean(false)
    private val providers = listOf(
        Provider("primary", config.primaryRpcUrl, config.primaryWsUrl),
        Provider("secondary", config.secondaryRpcUrl, config.secondaryWsUrl),
    )

    init {
        config.validate()
        synchronized(eventStoreLock) {
            eventStore.readRecentProviderQuorum().forEach(eventQuorum::restore)
        }
    }

    @Synchronized
    fun start() {
        check(!closed.get()) { "Feed has been closed" }
        providers.forEach { provider ->
            connect(provider)
            probeRpc(provider)
        }
        scheduler.scheduleAtFixedRate({ providers.forEach { probeRpc(it) } }, 15, 15, TimeUnit.SECONDS)
        onStatus("Conectando a dos proveedores Solana · solo lectura")
    }

    @Synchronized
    private fun connect(provider: Provider) {
        if (closed.get() || provider.connecting.getAndSet(true)) return
        val request = Request.Builder().url(provider.wsUrl).build()
        provider.socket = client.newWebSocket(request, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                provider.failures = 0
                provider.connecting.set(false)
                provider.connected = true
                listOf(PUMP_FUN_PROGRAM_ID, PumpTransactionDecoder.PUMP_AMM_PROGRAM).forEachIndexed { index, programId ->
                    webSocket.send(
                        JSONObject()
                            .put("jsonrpc", "2.0")
                            .put("id", SUBSCRIPTION_ID + index)
                            .put("method", "logsSubscribe")
                            .put("params", org.json.JSONArray().put(
                                JSONObject().put("mentions", org.json.JSONArray().put(programId)),
                            ).put(JSONObject().put("commitment", "confirmed")))
                            .toString(),
                    )
                    backfillRecentSignatures(provider, programId)
                }
                reportHealth()
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                val observation = parseLogNotification(text) ?: return
                val inserted = synchronized(eventStoreLock) {
                    if (closed.get()) false else {
                        val quorum = eventStore.recordProviderObservation(provider.id, observation.signature, observation.slot, System.currentTimeMillis())
                        eventQuorum.restore(quorum)
                        eventStore.insertObservedEvent(
                        ObservedEvent(
                            providerId = provider.id,
                            signature = observation.signature,
                            eventIndex = 0,
                            slot = observation.slot,
                            observedAtMs = System.currentTimeMillis(),
                            eventType = "pumpfun_program_log",
                            payload = observation.rawJson,
                        ),
                    )
                    }
                }
                if (inserted) fetchAndStoreDecodedTransaction(provider, observation)
                reportHealth()
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                webSocket.close(1000, null)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                provider.connected = false
                provider.connecting.set(false)
                scheduleReconnect(provider)
                reportHealth()
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                provider.connected = false
                provider.connecting.set(false)
                scheduleReconnect(provider)
                reportHealth()
            }
        })
    }

    @Synchronized
    private fun scheduleReconnect(provider: Provider) {
        if (closed.get() || provider.reconnectScheduled.getAndSet(true)) return
        provider.failures = (provider.failures + 1).coerceAtMost(8)
        val delaySeconds = (1L shl provider.failures).coerceAtMost(60L)
        scheduler.schedule({
            provider.reconnectScheduled.set(false)
            connect(provider)
        }, delaySeconds, TimeUnit.SECONDS)
    }

    private fun probeRpc(provider: Provider) {
        if (closed.get()) return
        val body = JSONObject()
            .put("jsonrpc", "2.0")
            .put("id", 1)
            .put("method", "getSlot")
            .put("params", org.json.JSONArray().put(JSONObject().put("commitment", "confirmed")))
            .toString()
            .toRequestBody(JSON_MEDIA_TYPE)
        val request = Request.Builder().url(provider.rpcUrl).post(body).build()
        rpcClient.newCall(request).enqueue(object : okhttp3.Callback {
            override fun onFailure(call: okhttp3.Call, error: java.io.IOException) {
                provider.rpcSlot = null
                reportHealth()
            }

            override fun onResponse(call: okhttp3.Call, response: Response) {
                response.use {
                    val slot = runCatching {
                        if (!it.isSuccessful) null
                        else JSONObject(it.body?.string().orEmpty()).optLong("result", -1L).takeIf { value -> value > 0L }
                    }.getOrNull()
                    if (slot != null) {
                        val previous = provider.lastRpcSlot
                        if (previous != null && slot < previous) provider.slotRegression = true
                        if (previous == null || slot >= previous) provider.lastRpcSlot = slot
                    }
                    provider.rpcSlot = slot
                    reportHealth()
                }
            }
        })
    }

    /**
     * Fetches the confirmed transaction from the same provider that observed the log.
     * Raw logs are retained regardless of RPC/decoder outcome; unknown layouts stay raw.
     */
    private fun fetchAndStoreDecodedTransaction(provider: Provider, observation: LogObservation) {
        if (closed.get() || !provider.decodingInFlight.add(observation.signature)) return
        val body = JSONObject()
            .put("jsonrpc", "2.0")
            .put("id", 2)
            .put("method", "getTransaction")
            .put("params", org.json.JSONArray()
                .put(observation.signature)
                .put(JSONObject()
                    .put("commitment", "confirmed")
                    .put("encoding", "json")
                    .put("maxSupportedTransactionVersion", 0)))
            .toString()
            .toRequestBody(JSON_MEDIA_TYPE)
        val request = Request.Builder().url(provider.rpcUrl).post(body).build()
        rpcClient.newCall(request).enqueue(object : okhttp3.Callback {
            override fun onFailure(call: okhttp3.Call, error: java.io.IOException) {
                provider.decodingInFlight.remove(observation.signature)
            }

            override fun onResponse(call: okhttp3.Call, response: Response) {
                try {
                    response.use {
                        if (closed.get() || !it.isSuccessful) return
                        val raw = it.body?.string().orEmpty()
                        if (raw.isBlank() || raw.length > MAX_TRANSACTION_RESPONSE_CHARS) return
                        val decoded = PumpTransactionDecoder.decodeRpcResponse(raw)
                        if (decoded.isEmpty()) return
                        synchronized(eventStoreLock) {
                            if (closed.get()) return
                            decoded.forEach { event ->
                                val payload = JSONObject(event.toJson())
                                    .put("signature", observation.signature)
                                    .put("slot", observation.slot)
                                    .put("observed_at_ms", System.currentTimeMillis())
                                    .toString()
                                eventStore.insertObservedEvent(
                                    ObservedEvent(
                                        providerId = provider.id,
                                        signature = observation.signature,
                                        eventIndex = DECODED_EVENT_INDEX_BASE + event.eventIndex,
                                        slot = observation.slot,
                                        observedAtMs = System.currentTimeMillis(),
                                        eventType = "pumpfun_instruction_decoded",
                                        payload = payload,
                                    ),
                                )
                            }
                        }
                    }
                } finally {
                    provider.decodingInFlight.remove(observation.signature)
                }
            }
        })
    }

    private fun reportHealth() {
        if (closed.get()) return
        val online = providers.count { it.connected }
        val slots = providers.mapNotNull { it.rpcSlot }
        val slotSpread = if (slots.size == 2) kotlin.math.abs(slots[0] - slots[1]) else null
        val rpcStatus = when {
            providers.any { it.slotRegression } -> "Regresión de slot detectada; proveedor no fiable"
            slots.size != 2 -> "RPC pendiente/no disponible"
            slotSpread!! > MAX_SLOT_SPREAD -> "RPC divergente ($slotSpread slots); datos no fiables"
            else -> "RPC alineados · diferencia $slotSpread slots"
        }
        val backfill = providers.map { it.backfillStatus }.distinct().joinToString("/")\n        onStatus("WebSocket $online/2 · $rpcStatus · ${eventQuorum.summary()} · $backfill · solo observación")
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        providers.forEach {
            it.socket?.close(1000, "user_stop")
            it.connected = false
        }
        scheduler.shutdownNow()
        client.dispatcher.cancelAll()
        rpcClient.dispatcher.cancelAll()
        client.connectionPool.evictAll()
        rpcClient.connectionPool.evictAll()
        synchronized(eventStoreLock) { eventStore.close() }
        onStatus("Feed Solana detenido")
    }

    private class Provider(val id: String, val rpcUrl: String, val wsUrl: String) {
        @Volatile var socket: WebSocket? = null
        @Volatile var connected: Boolean = false
        @Volatile var rpcSlot: Long? = null
        @Volatile var lastRpcSlot: Long? = null
        @Volatile var slotRegression: Boolean = false
        @Volatile var failures: Int = 0
        val connecting = AtomicBoolean(false)
        val reconnectScheduled = AtomicBoolean(false)
        val decodingInFlight: MutableSet<String> = ConcurrentHashMap.newKeySet()\n        val backfillInFlight: MutableSet<String> = ConcurrentHashMap.newKeySet()\n        @Volatile var backfillStatus: String = "backfill pendiente"
    }

    data class LogObservation(val signature: String, val slot: Long, val programId: String, val rawJson: String)

    companion object {
        const val PUMP_FUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        private const val SUBSCRIPTION_ID = 4102
        private const val MAX_SLOT_SPREAD = 32L
        private const val DECODED_EVENT_INDEX_BASE = 1000
        private const val BACKFILL_EVENT_INDEX = 1\n        private const val BACKFILL_EVENT_INDEX = 2000\n        private const val MAX_BACKFILL_SIGNATURES = 100\n        private const val MAX_BACKFILL_RESPONSE_CHARS = 1_000_000
        private const val MAX_TRANSACTION_RESPONSE_CHARS = 2_000_000
        private const val MAX_BACKFILL_RESPONSE_CHARS = 2_000_000
        private const val BACKFILL_PAGE_SIZE = 1000
        private const val MAX_BACKFILL_PAGES = 3
        private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()

        data class BackfillSignature(val signature: String, val slot: Long)\n\n        fun parseSignatureBackfillResponse(raw: String): List<BackfillSignature> {\n            return try {\n                val root = JSONObject(raw)\n                if (!root.isNull("error")) return emptyList()\n                val result = root.optJSONArray("result") ?: return emptyList()\n                if (result.length() > MAX_BACKFILL_SIGNATURES) return emptyList()\n                buildList {\n                    for (index in 0 until result.length()) {\n                        val item = result.optJSONObject(index) ?: continue\n                        if (!item.isNull("err")) continue\n                        val signature = item.optString("signature")\n                        val slot = item.optLong("slot", -1L)\n                        if (signature.length in 80..100 && signature.all { it in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" } && slot > 0L) {\n                            add(BackfillSignature(signature, slot))\n                        }\n                    }\n                }\n            } catch (_: Exception) { emptyList() }\n        }\n\n        /** Strictly accepts logsNotification payloads; subscription acknowledgements and errors are ignored. */
        fun parseLogNotification(raw: String): LogObservation? {
            return try {
                val root = JSONObject(raw)
                if (root.optString("method") != "logsNotification") return null
                val result = root.getJSONObject("params").getJSONObject("result")
                val context = result.getJSONObject("context")
                val value = result.getJSONObject("value")
                if (!value.isNull("err")) return null
                val signature = value.optString("signature")
                val slot = context.optLong("slot", -1L)
                if (signature.length !in 80..100 || slot <= 0L) return null
                if (!signature.all { it in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" }) return null
                val logs = value.optJSONArray("logs") ?: return null
                if (logs.length() !in 1..200) return null
                val programId = (0 until logs.length()).asSequence()
                    .map { logs.optString(it) }
                    .firstNotNullOfOrNull { line ->
                        when {
                            line.contains(PUMP_FUN_PROGRAM_ID) -> PUMP_FUN_PROGRAM_ID
                            line.contains(PumpTransactionDecoder.PUMP_AMM_PROGRAM) -> PumpTransactionDecoder.PUMP_AMM_PROGRAM
                            else -> null
                        }
                    } ?: return null
                LogObservation(signature, slot, programId, raw.take(64_000))
            } catch (_: Exception) {
                null
            }
        }
    }
}
