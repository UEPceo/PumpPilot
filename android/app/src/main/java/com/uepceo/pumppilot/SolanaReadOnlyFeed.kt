package com.uepceo.pumppilot

import android.content.Context
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONObject
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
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
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .pingInterval(20, TimeUnit.SECONDS)
        .build()
    private val scheduler: ScheduledExecutorService = Executors.newScheduledThreadPool(2)
    private val closed = AtomicBoolean(false)
    private val providers = listOf(
        Provider("primary", config.primaryWsUrl),
        Provider("secondary", config.secondaryWsUrl),
    )

    init { config.validate() }

    @Synchronized
    fun start() {
        check(!closed.get()) { "Feed has been closed" }
        providers.forEach { connect(it) }
        onStatus("Conectando a dos proveedores Solana · solo lectura")
    }

    @Synchronized
    private fun connect(provider: Provider) {
        if (closed.get() || provider.connecting.getAndSet(true)) return
        val request = Request.Builder().url(provider.url).build()
        provider.socket = client.newWebSocket(request, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                provider.failures = 0
                provider.connecting.set(false)
                provider.connected = true
                webSocket.send(
                    JSONObject()
                        .put("jsonrpc", "2.0")
                        .put("id", SUBSCRIPTION_ID)
                        .put("method", "logsSubscribe")
                        .put("params", org.json.JSONArray().put(
                            JSONObject().put("mentions", org.json.JSONArray().put(PUMP_FUN_PROGRAM_ID)),
                        ).put(JSONObject().put("commitment", "confirmed")))
                        .toString(),
                )
                reportHealth()
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                val observation = parseLogNotification(text) ?: return
                val store = LocalRuntimeStore(appContext)
                try {
                    store.insertObservedEvent(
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
                } finally {
                    store.close()
                }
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

    private fun reportHealth() {
        val online = providers.count { it.connected }
        onStatus("Proveedores Solana conectados: $online/2 · observación sin operaciones")
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        providers.forEach {
            it.socket?.close(1000, "user_stop")
            it.connected = false
        }
        scheduler.shutdownNow()
        client.dispatcher.cancelAll()
        client.connectionPool.evictAll()
        onStatus("Feed Solana detenido")
    }

    private class Provider(val id: String, val url: String) {
        @Volatile var socket: WebSocket? = null
        @Volatile var connected: Boolean = false
        @Volatile var failures: Int = 0
        val connecting = AtomicBoolean(false)
        val reconnectScheduled = AtomicBoolean(false)
    }

    data class LogObservation(val signature: String, val slot: Long, val rawJson: String)

    companion object {
        const val PUMP_FUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        private const val SUBSCRIPTION_ID = 4102

        /** Strictly accepts logsNotification payloads; subscription acknowledgements and errors are ignored. */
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
                val mentionsProgram = (0 until logs.length()).any { index ->
                    logs.optString(index).contains(PUMP_FUN_PROGRAM_ID)
                }
                if (!mentionsProgram) return null
                LogObservation(signature, slot, raw.take(64_000))
            } catch (_: Exception) {
                null
            }
        }
    }
}
