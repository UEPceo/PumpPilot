package com.uepceo.pumppilot

import android.content.Context
import android.content.Intent
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.unit.dp

private val RuntimeCyan = Color(0xFF53D8E8)
private val RuntimeMuted = Color(0xFF94A3B8)
private val RuntimePanel = Color(0xFF111827)

@Composable
fun LocalRuntimePanel() {
    val context = LocalContext.current
    val repository = remember(context) { LocalRuntimeRepository(context) }
    val configStore = remember(context) { SolanaProviderConfigStore(context) }
    val savedConfig = remember(context) { configStore.load() }
    var primaryRpc by remember { mutableStateOf(savedConfig?.primaryRpcUrl.orEmpty()) }
    var primaryWs by remember { mutableStateOf(savedConfig?.primaryWsUrl.orEmpty()) }
    var secondaryRpc by remember { mutableStateOf(savedConfig?.secondaryRpcUrl.orEmpty()) }
    var secondaryWs by remember { mutableStateOf(savedConfig?.secondaryWsUrl.orEmpty()) }
    var expanded by remember { mutableStateOf(savedConfig == null) }
    var configReady by remember { mutableStateOf(savedConfig != null) }
    var configStatus by remember { mutableStateOf(if (savedConfig == null) "Dos proveedores aún no configurados" else "Dos proveedores guardados cifrados") }
    val snapshot by repository.observeRuntimeState().collectAsState(
        initial = RuntimeSnapshot(LocalRuntimeStore.STOPPED, 0L, "Estado local listo"),
    )
    val recentEvents by repository.observeRecentEvents(limit = 20).collectAsState(initial = emptyList())
    val memorySummary by repository.observeMemorySummary().collectAsState(
        initial = RuntimeMemorySummary(0, 0, 0, 0, 0),
    )
    DisposableEffect(repository) { onDispose { repository.close() } }

    Card(modifier = Modifier.fillMaxWidth(), colors = CardDefaults.cardColors(containerColor = RuntimePanel)) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Text("OBSERVACIÓN LOCAL · ANDROID", color = RuntimeCyan)
            Text(
                when (snapshot.status) {
                    LocalRuntimeStore.ACTIVE -> "FEED LOCAL ACTIVO · SOLO LECTURA"
                    LocalRuntimeStore.PAUSED -> "PAUSADO · SIN INGESTA"
                    else -> "DESACTIVADO"
                },
                color = Color.White,
            )
            Text(snapshot.reason, color = RuntimeMuted)
            Text(configStatus, color = RuntimeMuted)
            Button(
                onClick = {
                    sendRuntimeCommand(
                        context,
                        if (snapshot.status == LocalRuntimeStore.ACTIVE) LocalRuntimeService.ACTION_STOP
                        else LocalRuntimeService.ACTION_START,
                    )
                },
                enabled = configReady || snapshot.status == LocalRuntimeStore.ACTIVE,
                modifier = Modifier.fillMaxWidth(),
            ) {
                Text(if (snapshot.status == LocalRuntimeStore.ACTIVE) "DETENER FEED LOCAL" else "INICIAR FEED LOCAL")
            }
            Text(
                "Este control solo inicia o detiene la observación local de Solana en el teléfono. No controla el runtime VPS ni autoriza operaciones. Esta versión no firma ni envía transacciones: el modo de ejecución LIVE permanece bloqueado hasta superar sus verificaciones.",
                color = RuntimeMuted,
            )
            OutlinedButton(onClick = { expanded = !expanded }, modifier = Modifier.fillMaxWidth()) {
                Text(if (expanded) "OCULTAR PROVEEDORES" else "CONFIGURAR PROVEEDORES SOLANA")
            }
            if (expanded) {
                Text("Proveedor principal", color = RuntimeCyan)
                OutlinedTextField(primaryRpc, { primaryRpc = it }, label = { Text("RPC HTTPS") }, modifier = Modifier.fillMaxWidth(), singleLine = true)
                OutlinedTextField(primaryWs, { primaryWs = it }, label = { Text("WebSocket WSS") }, modifier = Modifier.fillMaxWidth(), singleLine = true)
                Text("Proveedor secundario (debe ser independiente)", color = RuntimeCyan)
                OutlinedTextField(secondaryRpc, { secondaryRpc = it }, label = { Text("RPC HTTPS") }, modifier = Modifier.fillMaxWidth(), singleLine = true)
                OutlinedTextField(secondaryWs, { secondaryWs = it }, label = { Text("WebSocket WSS") }, modifier = Modifier.fillMaxWidth(), singleLine = true)
                Text("Las URL, incluidas las claves de proveedor, se cifran con Android Keystore. No introduzcas aquí claves privadas ni frases semilla.", color = RuntimeMuted)
                Button(
                    onClick = {
                        runCatching {
                            configStore.save(SolanaProviderConfig(primaryRpc.trim(), primaryWs.trim(), secondaryRpc.trim(), secondaryWs.trim()))
                            configReady = true
                            configStatus = "Configuración válida y cifrada en este dispositivo"
                            expanded = false
                        }.onFailure { configStatus = it.message ?: "Configuración no válida" }
                    },
                    modifier = Modifier.fillMaxWidth(),
                ) { Text("GUARDAR CONFIGURACIÓN") }
                OutlinedButton(
                    onClick = {
                        configStore.clear()
                        configReady = false
                        primaryRpc = ""; primaryWs = ""; secondaryRpc = ""; secondaryWs = ""
                        configStatus = "Configuración eliminada"
                    },
                    modifier = Modifier.fillMaxWidth(),
                ) { Text("ELIMINAR CREDENCIALES") }
            }
            Text(
                "Feed de solo lectura: recibe eventos Pump/PumpSwap, recupera firmas perdidas y decodifica instrucciones compatibles. No firma ni envía operaciones.",
                color = RuntimeMuted,
            )
            Text(NativeEngine.status(), color = if (NativeEngine.status().startsWith("Motor Rust JNI cargado")) RuntimeCyan else RuntimeMuted)
        }
    }
    Card(modifier = Modifier.fillMaxWidth(), colors = CardDefaults.cardColors(containerColor = RuntimePanel)) {
        Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(6.dp)) {
            Text("MEMORIA LOCAL · DATOS PERSISTENTES", color = RuntimeCyan)
            Text(
                "Aprendizajes: ${memorySummary.learnedRecords} · Decisiones: ${memorySummary.decisions}",
                color = Color.White,
            )
            Text(
                "Eventos: ${memorySummary.observedEvents} · Paper fills: ${memorySummary.paperFills} · Posiciones abiertas: ${memorySummary.openPositions}",
                color = RuntimeMuted,
            )
            Text(
                "Estos registros permanecen en el dispositivo. Para sobrevivir a una desinstalación, exporta la copia cifrada en el panel inferior.",
                color = RuntimeMuted,
            )
        }
    }
    if (recentEvents.isNotEmpty()) {
        Card(modifier = Modifier.fillMaxWidth(), colors = CardDefaults.cardColors(containerColor = RuntimePanel)) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(6.dp)) {
                Text("EVIDENCIA LOCAL RECIENTE · ${recentEvents.size}", color = RuntimeCyan)
                recentEvents.take(6).forEach { event ->
                    Text(
                        "${event.eventType} · ${event.providerId} · slot ${event.slot} · ${event.signature.take(12)}…",
                        color = Color.White,
                    )
                }
            }
        }
    } else {
        Text("Aún no hay eventos locales guardados. Configura los dos RPC e inicia el feed.", color = RuntimeMuted)
    }
    PortableLearningMemoryPanel()
}

private fun sendRuntimeCommand(context: Context, action: String) {
    val intent = Intent(context, LocalRuntimeService::class.java).setAction(action)
    when (action) {
        LocalRuntimeService.ACTION_START -> {
            if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.O) context.startForegroundService(intent)
            else context.startService(intent)
        }
        else -> context.startService(intent)
    }
}
