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
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Read-only ingestion of Pump.fun/PumpSwap program observations from two independent
 * Solana providers. It never signs, builds, or broadcasts transactions.
 */
class SolanaReadOnlyFeed(
    context: Context,
    private val config: SolanaProviderConfig,
    private val onStatus: (String) -> Unit = {},
    private val onDecoded: (DecodedFeedEvent) -> Unit = {},
) : AutoCloseable {
    private val eventStore = LocalRuntimeStore(context.applicationContext)
    private val eventStoreLock = Any()
    private val eventQuorum = ProviderEventQuorum()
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
        scheduler.scheduleAtFixedRate({ providers.forEach(::probeRpc) }, 15, 15, TimeUnit.SECONDS)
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
                        val record = eventStore.recordProviderObservation(
                            provider.id, observation.signature, observation.slot, System.currentTimeMillis(),
                        )
                        eventQuorum.restore(record)
                        eventStore.insertObservedEvent(
                            ObservedEvent(
                                providerId = provider.id,
                                signature = observation.signature,
                                eventIndex = RAW_EVENT_INDEX,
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
        rpcClient.newCall(Request.Builder().url(provider.rpcUrl).post(body).build())
            .enqueue(object : okhttp3.Callback {
                override fun onFailure(call: okhttp3.Call, error: java.io.IOException) {
                    provider.rpcSlot = null
                    reportHealth()
                }

                override fun onResponse(call: okhttp3.Call, response: Response) {
                    response.use {
                        val slot = runCatching {
                            if (!it.isSuccessful) null
                            else JSONObject(it.body?.string().orEmpty()).optLong("result", -1L)
                                .takeIf { value -> value > 0L }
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
     * Bounded recent-signature recovery. The RPC response is metadata, not a fabricated
     * logsNotification. If the page is full while recovering an existing cursor, the
     * cursor is deliberately not advanced: the gap is marked incomplete rather than lost.
     */
    private fun backfillRecentSignatures(provider: Provider, programId: String) {
        if (closed.get() || !provider.backfillInFlight.add(programId)) return
        val cursor: BackfillCursor?
        val progress: BackfillProgress?
        synchronized(eventStoreLock) {
            cursor = eventStore.readBackfillCursor(provider.id, programId)
            progress = eventStore.readBackfillProgress(provider.id, programId)
        }
        if (cursor == null) {
            requestBackfillPage(provider, programId, null, null, null, null, 0, true)
            return
        }
        val target = progress?.targetSignature ?: cursor.signature
        requestBackfillPage(
            provider, programId, target, progress?.beforeSignature,
            progress?.newestSignature, progress?.newestSlot, 0, false,
        )
    }

    private fun requestBackfillPage(
        provider: Provider,
        programId: String,
        targetSignature: String?,
        beforeSignature: String?,
        newestSignature: String?,
        newestSlot: Long?,
        pagesThisRun: Int,
        seedOnly: Boolean,
    ) {
        if (closed.get()) {
            finishBackfill(provider, programId, false)
            return
        }
        val options = JSONObject().put("commitment", "confirmed").put("limit", MAX_BACKFILL_SIGNATURES)
        if (targetSignature != null) options.put("until", targetSignature)
        if (beforeSignature != null) options.put("before", beforeSignature)
        val body = JSONObject()
            .put("jsonrpc", "2.0").put("id", 3)
            .put("method", "getSignaturesForAddress")
            .put("params", org.json.JSONArray().put(programId).put(options))
            .toString().toRequestBody(JSON_MEDIA_TYPE)
        rpcClient.newCall(Request.Builder().url(provider.rpcUrl).post(body).build())
            .enqueue(object : okhttp3.Callback {
                override fun onFailure(call: okhttp3.Call, error: java.io.IOException) {
                    provider.backfillStatus = "backfill RPC error"
                    finishBackfill(provider, programId, false)
                }

                override fun onResponse(call: okhttp3.Call, response: Response) {
                    var continueLater = false
                    var recursivePageStarted = false
                    try {
                        response.use {
                            if (closed.get() || !it.isSuccessful) return
                            val raw = it.body?.string().orEmpty()
                            if (raw.isBlank() || raw.length > MAX_BACKFILL_RESPONSE_CHARS) {
                                provider.backfillStatus = "backfill respuesta inválida"
                                return
                            }
                            val root = JSONObject(raw)
                            if (!root.isNull("error")) {
                                provider.backfillStatus = "backfill RPC rechazado"
                                return
                            }
                            val rows = root.optJSONArray("result")
                            if (rows == null || rows.length() == 0) {
                                if (!seedOnly && newestSignature != null && newestSlot != null) {
                                    synchronized(eventStoreLock) {
                                        eventStore.saveBackfillCursor(
                                            BackfillCursor(provider.id, programId, newestSignature, newestSlot),
                                            System.currentTimeMillis(),
                                        )
                                        eventStore.clearBackfillProgress(provider.id, programId)
                                    }
                                }
                                provider.backfillStatus = "backfill al día"
                                return
                            }
                            val first = rows.optJSONObject(0)
                            val latestSignature = newestSignature ?: first?.optString("signature").orEmpty()
                            val latestSlot = newestSlot ?: first?.optLong("slot", -1L)?.takeIf { value -> value > 0L }
                            if (seedOnly) {
                                if (latestSignature.isNotBlank() && latestSlot != null) {
                                    synchronized(eventStoreLock) {
                                        eventStore.saveBackfillCursor(
                                            BackfillCursor(provider.id, programId, latestSignature, latestSlot),
                                            System.currentTimeMillis(),
                                        )
                                    }
                                    provider.backfillStatus = "backfill baseline set"
                                } else provider.backfillStatus = "backfill baseline inválida"
                                return
                            }

                            val entries = parseSignatureBackfillResponse(raw)
                            entries.forEach { entry ->
                                val observedAt = System.currentTimeMillis()
                                val inserted = synchronized(eventStoreLock) {
                                    if (closed.get()) false else {
                                        val record = eventStore.recordProviderObservation(
                                            provider.id, entry.signature, entry.slot, observedAt,
                                        )
                                        eventQuorum.restore(record)
                                        eventStore.insertObservedEvent(
                                            ObservedEvent(
                                                providerId = provider.id,
                                                signature = entry.signature,
                                                eventIndex = BACKFILL_EVENT_INDEX,
                                                slot = entry.slot,
                                                observedAtMs = observedAt,
                                                eventType = "pumpfun_backfill_signature",
                                                payload = JSONObject()
                                                    .put("signature", entry.signature)
                                                    .put("slot", entry.slot)
                                                    .put("source", "getSignaturesForAddress")
                                                    .put("program_id", programId)
                                                    .toString(),
                                            ),
                                        )
                                    }
                                }
                                if (inserted) fetchAndStoreDecodedTransaction(
                                    provider, LogObservation(entry.signature, entry.slot, programId, ""),
                                )
                            }

                            val pageFull = rows.length() >= MAX_BACKFILL_SIGNATURES
                            val oldest = rows.optJSONObject(rows.length() - 1)
                            val oldestSignature = oldest?.optString("signature").orEmpty()
                            if (pageFull) {
                                if (oldestSignature.isBlank()) {
                                    provider.backfillStatus = "backfill incompleto: cursor retenido"
                                    continueLater = true
                                } else {
                                    synchronized(eventStoreLock) {
                                        eventStore.saveBackfillProgress(
                                            BackfillProgress(
                                                provider.id, programId, requireNotNull(targetSignature),
                                                oldestSignature, latestSignature, latestSlot,
                                            ),
                                            System.currentTimeMillis(),
                                        )
                                    }
                                    if (pagesThisRun + 1 < MAX_BACKFILL_PAGES_PER_RUN) {
                                        recursivePageStarted = true
                                        requestBackfillPage(
                                            provider, programId, targetSignature, oldestSignature,
                                            latestSignature, latestSlot, pagesThisRun + 1, false,
                                        )
                                    } else {
                                        provider.backfillStatus = "backfill continúa en segundo plano"
                                        continueLater = true
                                    }
                                }
                            } else {
                                if (latestSignature.isNotBlank() && latestSlot != null) {
                                    synchronized(eventStoreLock) {
                                        eventStore.saveBackfillCursor(
                                            BackfillCursor(provider.id, programId, latestSignature, latestSlot),
                                            System.currentTimeMillis(),
                                        )
                                        eventStore.clearBackfillProgress(provider.id, programId)
                                    }
                                }
                                provider.backfillStatus = "backfill recuperado (${entries.size})"
                            }
                        }
                    } finally {
                        when {
                            continueLater -> finishBackfill(provider, programId, true)
                            recursivePageStarted -> Unit
                            else -> finishBackfill(provider, programId, false)
                        }
                    }
                }
            })
    }

    private fun finishBackfill(provider: Provider, programId: String, scheduleRetry: Boolean) {
        provider.backfillInFlight.remove(programId)
        if (scheduleRetry && !closed.get()) {
            scheduler.schedule(
                { backfillRecentSignatures(provider, programId) },
                BACKFILL_CONTINUATION_DELAY_SECONDS,
                TimeUnit.SECONDS,
            )
        }
        reportHealth()
    }

    /**
     * Hydrates a transaction from the observing provider first, then the independent RPC.
     * Raw quorum provenance remains tied to the provider that observed the signature;
     * transaction-fetch provenance is recorded separately in the decoded payload.
     */
    private fun fetchAndStoreDecodedTransaction(provider: Provider, observation: LogObservation) {
        if (closed.get() || !provider.decodingInFlight.add(observation.signature)) return
        fetchTransactionAttempt(provider, provider, observation, 0)
    }

    private fun fetchTransactionAttempt(
        evidenceProvider: Provider,
        fetchProvider: Provider,
        observation: LogObservation,
        attempt: Int,
    ) {
        if (closed.get()) {
            evidenceProvider.decodingInFlight.remove(observation.signature)
            return
        }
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
        rpcClient.newCall(Request.Builder().url(fetchProvider.rpcUrl).post(body).build())
            .enqueue(object : okhttp3.Callback {
                override fun onFailure(call: okhttp3.Call, error: java.io.IOException) {
                    retryWithPeerOrFinish(evidenceProvider, fetchProvider, observation, attempt)
                }

                override fun onResponse(call: okhttp3.Call, response: Response) {
                    var decodedSuccessfully = false
                    try {
                        response.use {
                            if (!closed.get() && it.isSuccessful) {
                                val raw = it.body?.string().orEmpty()
                                if (raw.isNotBlank() && raw.length <= MAX_TRANSACTION_RESPONSE_CHARS) {
                                    val decoded = PumpTransactionDecoder.decodeRpcResponse(raw)
                                    if (decoded.isNotEmpty()) {
                                        synchronized(eventStoreLock) {
                                            if (!closed.get()) {
                                                decoded.forEach { event ->
                                                    val observedAtMs = System.currentTimeMillis()
                                                    val payload = JSONObject(event.toJson())
                                                        .put("signature", observation.signature)
                                                        .put("slot", observation.slot)
                                                        .put("observed_at_ms", observedAtMs)
                                                        .put("transaction_fetch_provider", fetchProvider.id)
                                                        .put("evidence_provider", evidenceProvider.id)
                                                        .toString()
                                                    val stored = eventStore.insertObservedEvent(
                                                        ObservedEvent(
                                                            providerId = evidenceProvider.id,
                                                            signature = observation.signature,
                                                            eventIndex = DECODED_EVENT_INDEX_BASE + event.eventIndex,
                                                            slot = observation.slot,
                                                            observedAtMs = observedAtMs,
                                                            eventType = "pumpfun_instruction_decoded",
                                                            payload = payload,
                                                        ),
                                                    )
                                                    if (stored) {
                                                        val quorum = eventStore.readRecentProviderQuorum()
                                                            .firstOrNull { it.signature == observation.signature }
                                                        if (quorum != null) onDecoded(
                                                            DecodedFeedEvent(
                                                                providerId = evidenceProvider.id,
                                                                signature = observation.signature,
                                                                slot = observation.slot,
                                                                observedAtMs = observedAtMs,
                                                                instruction = event,
                                                                quorum = quorum,
                                                                quorumUpdatedAtMs = eventStore.readProviderQuorumUpdatedAtMs(observation.signature),
                                                            ),
                                                        )
                                                    }
                                                }
                                                decodedSuccessfully = true
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    } finally {
                        if (decodedSuccessfully || attempt >= 1 || closed.get()) {
                            evidenceProvider.decodingInFlight.remove(observation.signature)
                        } else {
                            retryWithPeerOrFinish(evidenceProvider, fetchProvider, observation, attempt)
                        }
                    }
                }
            })
    }

    private fun retryWithPeerOrFinish(
        evidenceProvider: Provider,
        failedProvider: Provider,
        observation: LogObservation,
        attempt: Int,
    ) {
        if (closed.get() || attempt >= 1) {
            evidenceProvider.decodingInFlight.remove(observation.signature)
            return
        }
        val peer = providers.firstOrNull { it !== failedProvider }
        if (peer == null) {
            evidenceProvider.decodingInFlight.remove(observation.signature)
            return
        }
        fetchTransactionAttempt(evidenceProvider, peer, observation, attempt + 1)
    }

    private fun reportHealth() {
        if (closed.get()) return
        val online = providers.count { it.connected }
        val slots = providers.mapNotNull { it.rpcSlot }
        val spread = if (slots.size == 2) kotlin.math.abs(slots[0] - slots[1]) else null
        val rpcStatus = when {
            providers.any { it.slotRegression } -> "regresión de slot"
            slots.size != 2 -> "RPC pendiente"
            spread!! > MAX_SLOT_SPREAD -> "RPC divergentes ($spread)"
            else -> "RPC alineados"
        }
        val backfill = providers.map { it.backfillStatus }.distinct().joinToString("/")
        onStatus("WebSocket $online/2 · $rpcStatus · ${eventQuorum.summary()} · $backfill · solo observación")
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
        @Volatile var backfillStatus: String = "backfill pendiente"
        val connecting = AtomicBoolean(false)
        val reconnectScheduled = AtomicBoolean(false)
        val decodingInFlight: MutableSet<String> = ConcurrentHashMap.newKeySet()
        val backfillInFlight: MutableSet<String> = ConcurrentHashMap.newKeySet()
    }

    data class DecodedFeedEvent(
        val providerId: String,
        val signature: String,
        val slot: Long,
        val observedAtMs: Long,
        val instruction: PumpTransactionDecoder.DecodedInstruction,
        val quorum: ProviderQuorumRecord?,
        val quorumUpdatedAtMs: Long,
    )

    data class LogObservation(
        val signature: String,
        val slot: Long,
        val programId: String,
        val rawJson: String,
    )

    data class BackfillSignature(val signature: String, val slot: Long)

    companion object {
        const val PUMP_FUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        private const val SUBSCRIPTION_ID = 4102
        private const val MAX_SLOT_SPREAD = 32L
        private const val RAW_EVENT_INDEX = 0
        private const val DECODED_EVENT_INDEX_BASE = 1000
        private const val BACKFILL_EVENT_INDEX = 2000
        private const val MAX_BACKFILL_SIGNATURES = 100
        private const val MAX_BACKFILL_RESPONSE_CHARS = 1_000_000
        private const val MAX_BACKFILL_PAGES_PER_RUN = 3
        private const val BACKFILL_CONTINUATION_DELAY_SECONDS = 30L
        private const val MAX_TRANSACTION_RESPONSE_CHARS = 2_000_000
        private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()

        fun parseSignatureBackfillResponse(raw: String): List<BackfillSignature> {
            return try {
                val root = JSONObject(raw)
                if (!root.isNull("error")) return emptyList()
                val result = root.optJSONArray("result") ?: return emptyList()
                if (result.length() > MAX_BACKFILL_SIGNATURES) return emptyList()
                buildList {
                    for (index in 0 until result.length()) {
                        val item = result.optJSONObject(index) ?: continue
                        if (!item.isNull("err")) continue
                        val signature = item.optString("signature")
                        val slot = item.optLong("slot", -1L)
                        if (signature.length in 80..100 &&
                            signature.all { it in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" } &&
                            slot > 0L
                        ) add(BackfillSignature(signature, slot))
                    }
                }
            } catch (_: Exception) {
                emptyList()
            }
        }

        /** Ignores subscription acknowledgements, failed transactions and malformed notifications. */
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
