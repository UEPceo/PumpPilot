package com.uepceo.pumppilot

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Intent
import android.os.Build
import android.os.IBinder

/**
 * User-started foreground container for the future on-device market/paper runtime.
 * M1 deliberately does not connect to RPC, create orders, sign, or broadcast transactions.
 */
class LocalRuntimeService : Service() {
    companion object {
        const val ACTION_START = "com.uepceo.pumppilot.runtime.START"
        const val ACTION_PAUSE = "com.uepceo.pumppilot.runtime.PAUSE"
        const val ACTION_STOP = "com.uepceo.pumppilot.runtime.STOP"

        private const val CHANNEL_ID = "pumppilot_local_runtime"
        private const val NOTIFICATION_ID = 4101
    }

    private lateinit var store: LocalRuntimeStore

    override fun onCreate() {
        super.onCreate()
        store = LocalRuntimeStore(applicationContext)
        createNotificationChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_START -> {
                // Android requires the foreground promotion immediately after a user-started request.
                startForeground(NOTIFICATION_ID, buildNotification())
                store.setState(
                    LocalRuntimeStore.ACTIVE,
                    "Local runtime container active; market feed and paper engine are not connected yet",
                )
            }
            ACTION_PAUSE -> {
                store.setState(LocalRuntimeStore.PAUSED, "Paused by user")
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
            }
            ACTION_STOP -> {
                store.setState(LocalRuntimeStore.STOPPED, "Stopped by user")
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
            }
            else -> {
                // Never restore a previous run implicitly.
                store.pauseIfInterrupted()
                stopSelf()
            }
        }
        return START_NOT_STICKY
    }

    override fun onDestroy() {
        runCatching {
            if (store.readState().status == LocalRuntimeStore.ACTIVE) {
                store.setState(LocalRuntimeStore.PAUSED, "Runtime service ended; manual restart required")
            }
            store.close()
        }
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "PumpPilot local runtime",
                NotificationManager.IMPORTANCE_LOW,
            ).apply {
                description = "Visible status of the user-started local runtime"
                setShowBadge(false)
            }
            getSystemService(NotificationManager::class.java).createNotificationChannel(channel)
        }
    }

    private fun buildNotification(): Notification {
        val openApp = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java),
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
        return builder
            .setSmallIcon(android.R.drawable.ic_media_play)
            .setContentTitle("PumpPilot · runtime local")
            .setContentText("Contenedor activo · feed y motor aún no conectados")
            .setContentIntent(openApp)
            .addAction(android.R.drawable.ic_media_pause, "Pausar", pauseIntent)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "Detener", stopIntent)
            .setOngoing(true)
            .setCategory(Notification.CATEGORY_SERVICE)
            .build()
    }
}
