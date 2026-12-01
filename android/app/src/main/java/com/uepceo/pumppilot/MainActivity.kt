package com.uepceo.pumppilot

import android.os.Bundle
import android.os.Handler
import android.os.Looper
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.layout.*
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.unit.dp
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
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
    val context = LocalContext.current
    val repository = remember { FeedRepository(BuildConfig.PUMPPILOT_WS_URL) }
    var running by remember { mutableStateOf(false) }
    var connected by remember { mutableStateOf(false) }
    var status by remember { mutableStateOf("Backend no configurado") }
    DisposableEffect(repository) { onDispose { repository.disconnect() } }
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
                    Text(if (connected) "FEED CONECTADO" else if(running) "CONECTANDO" else "RADAR DETENIDO", style=MaterialTheme.typography.titleMedium)
                    Text(status)
                    Button(onClick={
                        if (running) { repository.disconnect(); running=false; connected=false; status="Radar detenido" }
                        else {
                            running=true
                            val accepted=repository.connect(object:WebSocketListener(){
                                override fun onOpen(webSocket:WebSocket,response:Response){Handler(Looper.getMainLooper()).post{connected=true;status="Canal WSS abierto. Esperando contrato de eventos del backend."}}
                                override fun onFailure(webSocket:WebSocket,t:Throwable,response:Response?){context.mainExecutor.execute{connected=false;running=false;status="Error de conexión: "+(t.message?: "desconocido")}}
                                override fun onClosed(webSocket:WebSocket,code:Int,reason:String){context.mainExecutor.execute{connected=false;running=false;status="Canal cerrado"}}
                            })
                            if(!accepted){running=false;status="Endpoint WSS no configurado. No se ha intentado conectar."}
                            else status="Abriendo conexión segura WSS…"
                        }
                    }) { Text(if(running)"DETENER" else "CONECTAR FEED") }
                } }
                Text("FILTROS DE SEGURIDAD", style=MaterialTheme.typography.titleMedium)
                Text("• Datos críticos desconocidos u obsoletos: rechazo.")
                Text("• Mint/freeze authority, liquidez y concentración.")
                Text("• Riesgo de creador, slippage y pérdida diaria.")
                Text("• Indicadores y patrones son contexto, no garantías.")
                Text("EVENTOS RECIENTES", style=MaterialTheme.typography.titleMedium)
                Text("Sin eventos verificados. El parser de eventos se conectará al contrato del colector.")
                Spacer(Modifier.weight(1f))
                Text("Ejecución real no implementada · Nunca compartas claves privadas", style=MaterialTheme.typography.bodySmall)
            }
        }
    }
}
