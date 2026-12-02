package com.uepceo.pumppilot

import android.content.Context
import android.content.Intent
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.unit.dp
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.padding
import kotlinx.coroutines.delay

private val RuntimeCyan = Color(0xFF53D8E8)
private val RuntimeMuted = Color(0xFF94A3B8)
private val RuntimePanel = Color(0xFF111827)

@Composable
fun LocalRuntimePanel() {
    val context = LocalContext.current
    val store = remember(context) { LocalRuntimeStore(context) }
    var snapshot by remember { mutableStateOf(RuntimeSnapshot(LocalRuntimeStore.STOPPED, 0L, "Local state ready")) }

    LaunchedEffect(store) {
        while (true) {
            snapshot = store.readState()
            delay(1000)
        }
    }
    DisposableEffect(store) {
        onDispose { store.close() }
    }

    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = RuntimePanel),
    ) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Text("RUNTIME LOCAL · ANDROID", color = RuntimeCyan)
            Text(
                when (snapshot.status) {
                    LocalRuntimeStore.ACTIVE -> "CONTENEDOR ACTIVO · SIN FEED NI MOTOR"
                    LocalRuntimeStore.PAUSED -> "PAUSADO"
                    else -> "DETENIDO"
                },
                color = Color.White,
            )
            Text(snapshot.reason, color = RuntimeMuted)
            Text(
                "M1: persistencia SQLite y ciclo de vida. No hay trading, firma ni envío de transacciones.",
                color = RuntimeMuted,
            )
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                Button(
                    onClick = { sendRuntimeCommand(context, LocalRuntimeService.ACTION_START) },
                    enabled = snapshot.status != LocalRuntimeStore.ACTIVE,
                ) { Text("INICIAR") }
                OutlinedButton(
                    onClick = { sendRuntimeCommand(context, LocalRuntimeService.ACTION_PAUSE) },
                    enabled = snapshot.status == LocalRuntimeStore.ACTIVE,
                ) { Text("PAUSAR") }
                OutlinedButton(
                    onClick = { sendRuntimeCommand(context, LocalRuntimeService.ACTION_STOP) },
                    enabled = snapshot.status != LocalRuntimeStore.STOPPED,
                ) { Text("DETENER") }
            }
        }
    }
}

private fun sendRuntimeCommand(context: Context, action: String) {
    val intent = Intent(context, LocalRuntimeService::class.java).setAction(action)
    when (action) {
        LocalRuntimeService.ACTION_START -> {
            if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }
        else -> context.startService(intent)
    }
}
