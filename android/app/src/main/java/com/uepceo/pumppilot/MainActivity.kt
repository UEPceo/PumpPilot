package com.uepceo.pumppilot

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.layout.*
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.unit.dp
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import java.util.concurrent.TimeUnit

class FeedRepository(private val url: String, private val client: OkHttpClient = OkHttpClient.Builder()
    .connectTimeout(5, TimeUnit.SECONDS).readTimeout(0, TimeUnit.MILLISECONDS)
    .pingInterval(15, TimeUnit.SECONDS).build()) {
    private var socket: WebSocket? = null
    fun connect(listener: WebSocketListener): Boolean {
        if (!url.startsWith("wss://") || url.contains(".invalid/")) return false
        socket = client.newWebSocket(Request.Builder().url(url).build(), listener)
        return true
    }
    fun disconnect() { socket?.close(1000, "user_stop"); socket = null }
}

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) { super.onCreate(savedInstanceState); setContent { PumpPilotScreen() } }
}

@Composable
fun PumpPilotScreen() {
    var running by remember { mutableStateOf(false) }
    var status by remember { mutableStateOf("Backend no configurado") }
    MaterialTheme(colorScheme = darkColorScheme(primary=Color(0xFF53D8E8), background=Color(0xFF080D1A), surface=Color(0xFF111827), onSurface=Color.White)) {
        Surface(Modifier.fillMaxSize()) {
            Column(Modifier.fillMaxSize().padding(20.dp), verticalArrangement=Arrangement.spacedBy(16.dp)) {
                Text("PUMPPILOT", style=MaterialTheme.typography.titleLarge)
                Text("SOLANA  /  PUMP.FUN  /  ANDROID NATIVO", style=MaterialTheme.typography.labelSmall)
                Card(Modifier.fillMaxWidth()) { Column(Modifier.padding(18.dp)) {
                    Text("MODO PAPER", style=MaterialTheme.typography.labelMedium)
                    Text("0.000 SOL", style=MaterialTheme.typography.headlineLarge)
                    Text("Sin wallet · Sin fondos reales")
                } }
                Card(Modifier.fillMaxWidth()) { Column(Modifier.padding(18.dp), verticalArrangement=Arrangement.spacedBy(8.dp)) {
                    Text(if (running) "RADAR ACTIVADO" else "RADAR DETENIDO", style=MaterialTheme.typography.titleMedium)
                    Text(status)
                    Button(onClick={running=!running;status=if(running)"Esperando despliegue del servicio de eventos" else "Radar detenido"}) { Text(if(running)"DETENER" else "INICIAR RADAR") }
                } }
                Text("FILTROS DE SEGURIDAD", style=MaterialTheme.typography.titleMedium)
                Text("• Datos críticos desconocidos u obsoletos: rechazo.")
                Text("• Mint/freeze authority, liquidez y concentración.")
                Text("• Riesgo de creador, slippage y pérdida diaria.")
                Text("• Indicadores y patrones son contexto, no garantías.")
                Text("EVENTOS RECIENTES", style=MaterialTheme.typography.titleMedium)
                Text("Sin eventos verificados. No se muestran datos ficticios.")
                Spacer(Modifier.weight(1f))
                Text("Ejecución real no implementada · Nunca compartas claves privadas", style=MaterialTheme.typography.bodySmall)
            }
        }
    }
}
