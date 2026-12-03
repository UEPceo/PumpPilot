package com.uepceo.pumppilot

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Intent
import android.os.Build
import android.os.IBinder

/** User-started on-device service. Pump/PumpSwap ingestion and decoding remain strictly read-only. */
class LocalRuntimeService : Service() {
    companion object {
        const val ACTION_START = "com.uepceo.pumppilot.runtime.START"
        const val ACTION_PAUSE = "com.uepceo.pumppilot.runtime.PAUSE"
        const val ACTION_STOP = "com.uepceo.pumppilot.runtime.STOP"
        private const val CHANNEL_ID = "pumppilot_local_runtime"
        private const val NOTIFICATION_ID = 4101
    }

    private lateinit var store: LocalRuntimeStore
    private var feed: SolanaReadOnlyFeed? = null

    override fun onCreate() {
        super.onCreate()
        store = LocalRuntimeStore(applicationContext)
        createNotificationChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_START -> {
                startForeground(NOTIFICATION_ID, buildNotification())
                val config = SolanaProviderConfigStore(applicationContext).load()
                if (config == null) {
                    store.setState(LocalRuntimeStore.PAUSED, "Configura dos proveedores Solana en la aplicación antes de iniciar el feed")
                    stopForeground(STOP_FOREGROUND_REMOVE)
                    stopSelf()
                } else {
                    runCatching {
                        feed?.close()
                        feed = SolanaReadOnlyFeed(
                            applicationContext,
                            config,
                            onStatus = { health ->
                                if (store.readState().status == LocalRuntimeStore.ACTIVE) {
                                    store.setState(LocalRuntimeStore.ACTIVE, health)
                                }
                            },
                            onDecoded = { observation ->
                                runCatching {
                                    LocalStrategyInputAssembler.build(observation, System.currentTimeMillis())
                                        ?.let(store::insertStrategyDecision)
                                }
                            },
                        ).also { it.start() }
                        store.setState(LocalRuntimeStore.ACTIVE, "Feed Solana iniciado · Pump/PumpSwap · solo lectura")
                    }.onFailure { error ->
                        feed?.close()
                        feed = null
                        store.setState(LocalRuntimeStore.PAUSED, "No se pudo iniciar el feed: ${error.message.orEmpty().take(120)}")
                        stopForeground(STOP_FOREGROUND_REMOVE)
                        stopSelf()
                    }
                }
            }
            ACTION_PAUSE -> {
                feed?.close()
                feed = null
                store.setState(LocalRuntimeStore.PAUSED, "Pausado por el usuario")
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
            }
            ACTION_STOP -> {
                feed?.close()
                feed = null
                store.setState(LocalRuntimeStore.STOPPED, "Detenido por el usuario")
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
            }
            else -> {
                feed?.close()
                feed = null
                store.pauseIfInterrupted()
                stopSelf()
            }
        }
        return START_NOT_STICKY
    }

    override fun onDestroy() {
        runCatching {
            feed?.close()
            feed = null
            if (store.readState().status == LocalRuntimeStore.ACTIVE) {
                store.setState(LocalRuntimeStore.PAUSED, "Servicio interrumpido; reinicio manual requerido")
            }
            store.close()
        }
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(CHANNEL_ID, "PumpPilot local runtime", NotificationManager.IMPORTANCE_LOW)
                .apply { description = "Feed Solana iniciado por el usuario; modo de solo lectura"; setShowBadge(false) }
            getSystemService(NotificationManager::class.java).createNotificationChannel(channel)
        }
    }

    private fun buildNotification(): Notification {
        val openApp = PendingIntent.getActivity(
            this, 0, Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val builder = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            Notification.Builder(this, CHANNEL_ID)
        } else {
            @Suppress("DEPRECATION")
            Notification.Builder(this)
        }
        val pauseIntent = PendingIntent.getService(
            this, 1, Intent(this, LocalRuntimeService::class.java).setAction(ACTION_PAUSE),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val stopIntent = PendingIntent.getService(
            this, 2, Intent(this, LocalRuntimeService::class.java).setAction(ACTION_STOP),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        return builder.setSmallIcon(android.R.drawable.ic_media_play)
            .setContentTitle("PumpPilot · feed local")
            .setContentText("Pump.fun / PumpSwap · Solana · solo lectura")
            .setContentIntent(openApp)
            .addAction(android.R.drawable.ic_media_pause, "Pausar", pauseIntent)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "Detener", stopIntent)
            .setOngoing(true).setCategory(Notification.CATEGORY_SERVICE).build()
    }
}
