package com.uepceo.pumppilot

import android.content.Context
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONObject
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
 * Reconnect supervisor for the authenticated event stream. The callback must
 * return true only after handing an event to a durable/local delivery layer.
 */
class DeviceEventConnection(
    context: Context,
    private val sessions: DeviceSessionManager,
    private val onEvent: (JSONObject) -> Boolean,
    private val onStatus: (String) -> Unit = {},
) : AutoCloseable {
    private val dedupe = DeviceEventDeduplicator(context)
    private val executor = ScheduledThreadPoolExecutor(1)
    private val stopped = AtomicBoolean(false)
    private val started = AtomicBoolean(false)
    private val reconnectScheduled = AtomicBoolean(false)
    private val authBlocked = AtomicBoolean(false)
    private val socket = AtomicReference<WebSocket?>(null)
    @Volatile private var failures = 0

    fun start() {
        if (stopped.get()) return
        if (started.compareAndSet(false, true) || authBlocked.compareAndSet(true, false)) {
            executor.execute { connect() }
        }
    }

    private fun connect() {
        if (stopped.get()) return
        val token = try {
            sessions.currentAccessToken()
        } catch (_: Exception) {
            onStatus("No se pudo renovar la sesión del dispositivo; reintentando.")
            scheduleReconnect()
            return
        }
        if (token.isNullOrBlank()) {
            onStatus("Dispositivo sin sesión autenticada.")
            scheduleReconnect()
            return
        }
        try {
            val next = sessions.openDeviceEventsSocket(dedupe.lastCursor(), token, object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    failures = 0
                    socket.set(webSocket)
                    onStatus("Alertas de PumpPilot conectadas.")
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    try {
                        val envelope = JSONObject(text)
                        if (envelope.optString("type") != "monitor.event") {
                            webSocket.close(1008, "unsupported event envelope")
                            return
                        }
                        val event = envelope.optJSONObject("event") ?: run {
                            webSocket.close(1008, "missing event payload")
                            return
                        }
                        val eventType = event.optString("event_type")
                        val source = event.optString("source")
                        val validMonitorEvent = source == "monitor" && eventType in setOf(
                            "monitor.alert.opened", "monitor.alert.escalated", "monitor.alert.recovered"
                        )
                        val validMuseReply = source == "muse" && eventType == "muse.reply.received"
                        if (event.optInt("schema_version", -1) != 1 ||
                            (!validMonitorEvent && !validMuseReply)) {
                            webSocket.close(1008, "invalid monitor event")
                            return
                        }
                        if (!dedupe.shouldDeliver(event)) {
                            dedupe.advanceCursorIfAlreadyDelivered(event)
                            return
                        }
                        if (!onEvent(event) || !dedupe.markDelivered(event)) {
                            webSocket.close(1011, "event delivery not committed locally")
                            return
                        }
                        val eventId = event.optString("event_id", "")
                        executor.execute {
                            try { sessions.acknowledgeDeviceEvent(eventId, token) } catch (_: Exception) { }
                        }
                    } catch (_: Exception) {
                        // Replay from the last locally committed cursor on a fresh socket.
                        webSocket.close(1011, "invalid device event envelope")
                    }
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    socket.compareAndSet(webSocket, null)
                    if (!stopped.get()) onStatus("Canal de alertas cerrado; reconectando.")
                    scheduleReconnect()
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    socket.compareAndSet(webSocket, null)
                    if (response?.code == 410) {
                        val minimum = try {
                            JSONObject(response.body?.string().orEmpty()).optLong("min_cursor", -1L)
                        } catch (_: Exception) { -1L }
                        if (minimum > 0L && dedupe.resetCursor(minimum - 1L)) {
                            onStatus("Historial anterior caducado; resincronizando desde el cursor $minimum.")
                        } else {
                            onStatus("Cursor de alertas caducado; reintentando resincronización.")
                        }
                        scheduleReconnect()
                        return
                    }
                    if (response?.code == 401 || response?.code == 403) {
                        onStatus("Vuelve a vincular PumpPilot con el scope events:read para recibir alertas.")
                        authBlocked.set(true)
                        return
                    }
                    onStatus("Canal de alertas no disponible; reintentando.")
                    scheduleReconnect()
                }
            })
            socket.set(next)
        } catch (_: Exception) {
            scheduleReconnect()
        }
    }

    private fun scheduleReconnect() {
        if (stopped.get() || !reconnectScheduled.compareAndSet(false, true)) return
        failures = (failures + 1).coerceAtMost(6)
        val base = (1L shl (failures - 1)).coerceAtMost(30L)
        val delay = base * 1000L + ThreadLocalRandom.current().nextLong(0L, 501L)
        executor.schedule({
            reconnectScheduled.set(false)
            connect()
        }, delay, TimeUnit.MILLISECONDS)
    }

    override fun close() {
        if (!stopped.compareAndSet(false, true)) return
        socket.getAndSet(null)?.close(1000, "device event stream stopped")
        executor.shutdownNow()
        onStatus("Alertas de PumpPilot detenidas.")
    }
}
