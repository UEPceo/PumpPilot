package com.uepceo.pumppilot

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.IBinder
import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import org.json.JSONObject

/**
 * User-started connected-device foreground service.
 *
 * DAT Speech and the authenticated alert socket live here rather than in the
 * Activity/Compose tree, so leaving the screen or removing the task does not
 * tear down the session. A process death/force-stop is deliberately not
 * auto-restarted: microphone capture must be explicitly re-enabled by user.
 */
class MetaGlassesService : Service() {
    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private var sessions: DeviceSessionManager? = null
    private var output: VoiceOutputEngine? = null
    private var speech: MetaDatSpeechController? = null
    private var adapter: GlassesSpeechInputAdapter? = null
    private var events: DeviceEventConnection? = null
    private var presenter: GlassesAlertPresenter? = null
    private var speechStateJob: Job? = null

    override fun onCreate() {
        super.onCreate()
        createNotificationChannels()
        MetaGlassesRuntimeState.set("Servicio de gafas iniciado.")
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_START -> {
                startForeground(NOTIFICATION_ID, buildForegroundNotification("Conectando con Ray-Ban Meta…"))
                startRuntime()
            }
            ACTION_STOP -> {
                stopRuntime()
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
            }
            else -> {
                stopRuntime()
                stopSelf()
            }
        }
        return START_NOT_STICKY
    }

    private fun startRuntime() {
        if (events != null || speech != null) {
            events?.start()
            speech?.startSpeech()
            updateStatus("Reanudando voz y alertas de PumpPilot.")
            return
        }
        val apiBaseUrl = ApiEndpointStore(applicationContext).load(BuildConfig.PUMPPILOT_API_URL)
        if (!ApiEndpointValidator.isConfigured(apiBaseUrl)) {
            updateStatus("Configura primero el endpoint HTTPS de PumpPilot.")
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
            return
        }

        val deviceSessions = DeviceSessionManager(applicationContext, apiBaseUrl)
        val voiceOutput = VoiceOutputEngine(applicationContext)
        var repairCoordinator: MuseRepairVoiceCoordinator? = null
        val voiceController = VoiceController(deviceSessions, voiceOutput) { report ->
            repairCoordinator?.ask(report)
        }
        val coordinator = MuseRepairVoiceCoordinator(
            delegate = voiceController,
            speak = { text, interrupt -> voiceOutput.speak(text, interrupt) },
            submit = { requestId, report, token ->
                val result = deviceSessions.requestMuseRepair(requestId, report, token)
                val queued = result.optString("status") in setOf("queued", "accepted", "duplicate")
                if (queued) postMuseRepairHandoffNotification(report)
                queued
            },
        )
        repairCoordinator = coordinator
        val speechAdapter = GlassesSpeechInputAdapter(
            coordinator,
            { deviceSessions.currentAccessToken() },
        ) { result ->
            if (result is VoiceExecutionResult.Unavailable) {
                updateStatus("Consulta de voz o solicitud de reparación no disponible; revisa la conexión.")
            }
        }
        val alertPresenter = GlassesAlertPresenter(voiceOutput)
        val eventConnection = DeviceEventConnection(
            applicationContext,
            deviceSessions,
            onEvent = { event ->
                val isMuseReply = event.optString("source") == "muse" &&
                    event.optString("event_type") == "muse.reply.received"
                val spoken = if (isMuseReply) {
                    val reply = VoiceResponseRenderer.sanitizeSpeech(event.optString("summary"), 1600)
                    voiceOutput.speak("Muse responde: $reply", false)
                } else {
                    alertPresenter.present(event)
                }
                if (!isMuseReply && spoken && event.optString("severity").equals("critical", ignoreCase = true) &&
                    event.optString("event_type") in setOf("monitor.alert.opened", "monitor.alert.escalated")) {
                    coordinator.ask(event)
                }
                spoken || postAlertNotification(event)
            },
            onStatus = ::updateStatus,
        )
        val speechController = MetaDatSpeechController(applicationContext) { text, isFinal, confidence ->
            speechAdapter.onTranscription(text, isFinal, confidence)
        }

        sessions = deviceSessions
        output = voiceOutput
        adapter = speechAdapter
        presenter = alertPresenter
        events = eventConnection
        speech = speechController

        speechController.initialize()
        speechStateJob?.cancel()
        speechStateJob = serviceScope.launch {
            speechController.state.collect(::updateStatus)
        }
        speechController.startSpeech()
        eventConnection.start()
        updateStatus("Servicio activo · voz y alertas en segundo plano.")
    }

    private fun postAlertNotification(event: JSONObject): Boolean {
        return try {
            if (Build.VERSION.SDK_INT >= 33 &&
                checkSelfPermission(android.Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
                return false
            }
            val severity = event.optString("severity", "warning").lowercase()
            val critical = severity == "critical"
            val freshness = GlassesAlertPresenter.freshnessPrefix(event) ?: return false
            val title = event.optString("title", "Alerta de PumpPilot").take(100)
            val baseSummary = event.optString("summary", "Hay una alerta operativa.").take(220)
            val summary = listOf(freshness.takeIf { it.isNotBlank() }, baseSummary)
                .filterNotNull().joinToString(". ")
            val notification = Notification.Builder(
                this,
                if (critical) CRITICAL_ALERT_CHANNEL else ALERT_CHANNEL,
            )
                .setSmallIcon(android.R.drawable.stat_notify_error)
                .setContentTitle("PumpPilot · $title")
                .setContentText(summary)
                .setStyle(Notification.BigTextStyle().bigText(summary))
                .setCategory(Notification.CATEGORY_EVENT)
                .setAutoCancel(true)
                .build()
            getSystemService(NotificationManager::class.java)
                .notify(event.optString("event_id").hashCode(), notification)
            true
        } catch (error: SecurityException) {
            Log.w(TAG, "Notification permission unavailable for monitor event")
            false
        } catch (error: Exception) {
            Log.w(TAG, "Unable to post monitor notification", error)
            false
        }
    }

    private fun postMuseRepairHandoffNotification(report: JSONObject): Boolean {
        return try {
            if (Build.VERSION.SDK_INT >= 33 && checkSelfPermission(android.Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) return false
            val summary = report.optString("summary", "Sin detalle").take(800)
            val message = buildString {
                append("PumpPilot - diagnóstico para Muse\n")
                append("Severidad: ").append(report.optString("severity", "unknown")).append("\n")
                append("Incidencia: ").append(report.optString("title", "Incidencia")).append("\n")
                append("Fecha: ").append(report.optString("occurred_at", "desconocida")).append("\n")
                append("Detalle: ").append(summary).append("\n")
                append("Acción solicitada: diagnosticar y reparar. No autoriza cambios destructivos ni trading.")
            }
            val shareIntent = Intent(Intent.ACTION_SEND).apply { type = "text/plain"; putExtra(Intent.EXTRA_SUBJECT, "PumpPilot - diagnóstico para Muse"); putExtra(Intent.EXTRA_TEXT, message) }
            val chooser = Intent.createChooser(shareIntent, "Enviar informe a Muse por WhatsApp")
            val pending = PendingIntent.getActivity(this, report.optString("event_id").hashCode(), chooser, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)
            val notification = Notification.Builder(this, ALERT_CHANNEL)
                .setSmallIcon(android.R.drawable.ic_dialog_info)
                .setContentTitle("PumpPilot - informe preparado para Muse")
                .setContentText("Solicitud guardada. WhatsApp todavía no ha enviado el mensaje.")
                .setStyle(Notification.BigTextStyle().bigText("Abre Compartir informe, selecciona WhatsApp y el contacto Muse. El envío requiere tu confirmación en WhatsApp."))
                .addAction(android.R.drawable.ic_menu_share, "Compartir informe", pending)
                .setAutoCancel(true).setCategory(Notification.CATEGORY_MESSAGE).build()
            getSystemService(NotificationManager::class.java).notify(("muse-" + report.optString("event_id")).hashCode(), notification)
            true
        } catch (error: Exception) {
            Log.w(TAG, "Unable to post Muse WhatsApp handoff notification", error)
            false
        }
    }

    private fun updateStatus(value: String) {
        MetaGlassesRuntimeState.set(value)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            runCatching {
                getSystemService(NotificationManager::class.java).notify(
                    NOTIFICATION_ID,
                    buildForegroundNotification(value.take(180)),
                )
            }
        }
    }

    private fun stopRuntime() {
        events?.close()
        events = null
        speechStateJob?.cancel()
        speechStateJob = null
        speech?.close()
        speech = null
        adapter?.close()
        adapter = null
        output?.close()
        output = null
        presenter = null
        sessions = null
        MetaGlassesRuntimeState.set("Voz y alertas detenidas.")
    }

    override fun onTaskRemoved(rootIntent: Intent?) {
        // Keep the user-started foreground service alive when its UI task is swiped away.
        super.onTaskRemoved(rootIntent)
    }

    override fun onDestroy() {
        stopRuntime()
        serviceScope.cancel()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun createNotificationChannels() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return
        val manager = getSystemService(NotificationManager::class.java)
        manager.createNotificationChannel(
            NotificationChannel(SERVICE_CHANNEL, "PumpPilot · conexión con gafas", NotificationManager.IMPORTANCE_LOW)
                .apply { description = "Servicio iniciado por el usuario para voz y alertas Meta." },
        )
        manager.createNotificationChannel(
            NotificationChannel(ALERT_CHANNEL, "PumpPilot · alertas", NotificationManager.IMPORTANCE_DEFAULT)
                .apply { description = "Avisos operativos enviados por el monitor de PumpPilot." },
        )
        manager.createNotificationChannel(
            NotificationChannel(CRITICAL_ALERT_CHANNEL, "PumpPilot · alertas críticas", NotificationManager.IMPORTANCE_HIGH)
                .apply { description = "Incidencias críticas del monitor de PumpPilot." },
        )
    }

    private fun buildForegroundNotification(status: String): Notification {
        val openApp = PendingIntent.getActivity(
            this, 0, Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val stopIntent = PendingIntent.getService(
            this, 1, Intent(this, MetaGlassesService::class.java).setAction(ACTION_STOP),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val builder = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            Notification.Builder(this, SERVICE_CHANNEL)
        } else {
            @Suppress("DEPRECATION")
            Notification.Builder(this)
        }
        return builder
            .setSmallIcon(android.R.drawable.ic_btn_speak_now)
            .setContentTitle("PumpPilot · Ray-Ban Meta")
            .setContentText(status)
            .setContentIntent(openApp)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "Detener", stopIntent)
            .setOngoing(true)
            .setCategory(Notification.CATEGORY_SERVICE)
            .build()
    }

    companion object {
        const val ACTION_START = "com.uepceo.pumppilot.glasses.START"
        const val ACTION_STOP = "com.uepceo.pumppilot.glasses.STOP"
        private const val TAG = "MetaGlassesService"
        private const val SERVICE_CHANNEL = "pumppilot_glasses_service"
        private const val ALERT_CHANNEL = "pumppilot_glasses_alerts"
        private const val CRITICAL_ALERT_CHANNEL = "pumppilot_glasses_critical"
        private const val NOTIFICATION_ID = 4201

        fun start(context: Context) {
            val intent = Intent(context, MetaGlassesService::class.java).setAction(ACTION_START)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun stop(context: Context) {
            context.startService(Intent(context, MetaGlassesService::class.java).setAction(ACTION_STOP))
        }
    }
}

object MetaGlassesRuntimeState {
    private val mutable = kotlinx.coroutines.flow.MutableStateFlow("Voz y alertas detenidas.")
    val state = mutable
    fun set(value: String) { mutable.value = value }
}
