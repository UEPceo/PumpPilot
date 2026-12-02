package com.uepceo.pumppilot

import android.app.Application

class PumpPilotApplication : Application() {
    override fun onCreate() {
        super.onCreate()
        // Run once per process, not on Activity recreation: interrupted sessions stay PAUSED.
        LocalRuntimeStore(applicationContext).use { it.pauseIfInterrupted() }
    }
}
