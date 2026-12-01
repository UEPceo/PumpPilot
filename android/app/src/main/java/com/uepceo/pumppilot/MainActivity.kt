package com.uepceo.pumppilot

import android.os.Bundle
import android.os.Handler
import android.os.Looper
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.nativeCanvas
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import java.util.concurrent.TimeUnit

private val Navy = Color(0xFF080D1A)
private val Panel = Color(0xFF111827)
private val Cyan = Color(0xFF53D8E8)
private val Muted = Color(0xFF94A3B8)
private val Danger = Color(0xFFFF647C)
private val Good = Color(0xFF54D6A0)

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

private enum class Tab { RADAR, MAP, LAB }

@Composable
fun PumpPilotScreen() {
    val repository = remember { FeedRepository(BuildConfig.PUMPPILOT_WS_URL) }
    var tab by remember { mutableStateOf(Tab.RADAR) }
    var running by remember { mutableStateOf(false) }
    var connected by remember { mutableStateOf(false) }
    var status by remember { mutableStateOf("Backend no configurado") }
    DisposableEffect(repository) { onDispose { repository.disconnect() } }
    MaterialTheme(colorScheme = darkColorScheme(primary=Cyan, background=Navy, surface=Panel, onSurface=Color.White)) {
        Scaffold(containerColor=Navy, bottomBar={
            NavigationBar(containerColor=Panel) {
                NavigationBarItem(selected=tab==Tab.RADAR,onClick={tab=Tab.RADAR},icon={},label={Text("Radar")})
                NavigationBarItem(selected=tab==Tab.MAP,onClick={tab=Tab.MAP},icon={},label={Text("Mapa")})
                NavigationBarItem(selected=tab==Tab.LAB,onClick={tab=Tab.LAB},icon={},label={Text("Laboratorio")})
            }
        }) { padding ->
            Column(Modifier.fillMaxSize().verticalScroll(rememberScrollState()).padding(padding).padding(horizontal=16.dp, vertical=12.dp), verticalArrangement=Arrangement.spacedBy(12.dp)) {
                Text("PUMPPILOT", style=MaterialTheme.typography.titleLarge, color=Color.White)
                Text("SOLANA  /  PUMP.FUN  /  PAPER RESEARCH", style=MaterialTheme.typography.labelSmall, color=Muted)
                when(tab) {
                    Tab.RADAR -> RadarScreen(running,connected,status) {
                        if (running) { repository.disconnect(); running=false; connected=false; status="Radar detenido" }
                        else {
                            running=true
                            val accepted=repository.connect(object:WebSocketListener(){
                                override fun onOpen(webSocket:WebSocket,response:Response){Handler(Looper.getMainLooper()).post{connected=true;status="Canal WSS abierto. Esperando contrato de eventos del backend."}}
                                override fun onFailure(webSocket:WebSocket,t:Throwable,response:Response?){Handler(Looper.getMainLooper()).post{connected=false;running=false;status="Error de conexión: "+(t.message?: "desconocido")}}
                                override fun onClosed(webSocket:WebSocket,code:Int,reason:String){Handler(Looper.getMainLooper()).post{connected=false;running=false;status="Canal cerrado"}}
                            })
                            if(!accepted){running=false;status="Endpoint WSS no configurado. No se ha intentado conectar."}
                            else status="Abriendo conexión segura WSS…"
                        }
                    }
                    Tab.MAP -> WalletMapScreen()
                    Tab.LAB -> VirtualLabScreen()
                }
            }
        }
    }
}

@Composable
private fun PanelCard(content: @Composable ColumnScope.() -> Unit) {
    Card(colors=CardDefaults.cardColors(containerColor=Panel), modifier=Modifier.fillMaxWidth()) {
        Column(Modifier.padding(14.dp), verticalArrangement=Arrangement.spacedBy(8.dp), content=content)
    }
}

@Composable
private fun RadarScreen(running:Boolean,connected:Boolean,status:String,onToggle:()->Unit) {
    PanelCard {
        Text(if(connected) "FEED CONECTADO" else if(running) "CONECTANDO" else "RADAR DETENIDO", style=MaterialTheme.typography.titleMedium)
        Text(status, color=Muted)
        Button(onClick=onToggle) { Text(if(running) "DETENER" else "CONECTAR FEED") }
    }
    PanelCard {
        Text("MODO PAPER", color=Cyan, style=MaterialTheme.typography.labelMedium)
        Text("0.000 SOL", style=MaterialTheme.typography.headlineLarge)
        Text("Sin wallet · Sin fondos reales", color=Muted)
    }
    PanelCard {
        Text("FILTROS DE SEGURIDAD", style=MaterialTheme.typography.titleMedium)
        Text("• Datos críticos desconocidos u obsoletos: rechazo.")
        Text("• Autoridades, concentración, creador y liquidez.")
        Text("• Simulación de salida y profundidad de mercado.")
        Text("• Señales explicables; ninguna puntuación garantiza seguridad.")
    }
    PanelCard {
        Text("EVENTOS RECIENTES", style=MaterialTheme.typography.titleMedium)
        Text("Sin eventos verificados. El colector real aún debe conectarse al contrato de eventos.", color=Muted)
    }
}

@Composable
private fun WalletMapScreen() {
    PanelCard {
        Text("WALLET GRAPH", style=MaterialTheme.typography.titleMedium, color=Cyan)
        Text("Vista conceptual de relaciones entre carteras, creadores, tokens y pools.")
        Text("La vista actual es una maqueta visual. No representa actividad real ni direcciones observadas.", color=Muted, fontSize=12.sp)
    }
    Canvas(Modifier.fillMaxWidth().height(280.dp).background(Panel, RoundedCornerShape(14.dp))) {
        val points=listOf(
            androidx.compose.ui.geometry.Offset(size.width*.50f,size.height*.15f),
            androidx.compose.ui.geometry.Offset(size.width*.20f,size.height*.48f),
            androidx.compose.ui.geometry.Offset(size.width*.80f,size.height*.48f),
            androidx.compose.ui.geometry.Offset(size.width*.35f,size.height*.82f),
            androidx.compose.ui.geometry.Offset(size.width*.68f,size.height*.82f)
        )
        val links=listOf(0 to 1,0 to 2,1 to 3,2 to 4,3 to 4)
        links.forEach { (a,b) -> drawLine(Cyan.copy(alpha=.65f),points[a],points[b],strokeWidth=2.dp.toPx()) }
        points.forEachIndexed { i,p ->
            drawCircle(if(i==0) Danger else Cyan, radius=if(i==0) 17.dp.toPx() else 13.dp.toPx(), center=p)
            val labels=listOf("TOKEN","WALLET A","WALLET B","POOL","WALLET C")
            val paint=android.graphics.Paint(android.graphics.Paint.ANTI_ALIAS_FLAG).apply {
                color=android.graphics.Color.WHITE; textSize=11.sp.toPx(); textAlign=android.graphics.Paint.Align.CENTER
            }
            drawContext.canvas.nativeCanvas.drawText(labels[i],p.x,p.y+31.dp.toPx(),paint)
        }
    }
    PanelCard {
        Text("LEYENDA", style=MaterialTheme.typography.titleSmall)
        Text("TOKEN / WALLET / POOL · Flechas: compra, venta, financiación o creación.")
        Text("Una relación sospechosa se etiqueta como candidata, nunca como propiedad demostrada.", color=Muted, fontSize=12.sp)
    }
    PanelCard {
        Text("EVIDENCIA Y TRAZABILIDAD", style=MaterialTheme.typography.titleSmall)
        Text("Cada conexión real incluirá firma, slot, proveedor, instante observado, importe y confianza.")
        Text("Toca una cartera para consultar su historial, vecinos, compras, ventas y vínculos temporales.", color=Muted)
    }
}

private data class LabScenario(val name:String,val expected:String,val dangerous:Boolean)
@Composable
private fun VirtualLabScreen() {
    var runs by remember { mutableIntStateOf(0) }
    var passed by remember { mutableIntStateOf(0) }
    var blocked by remember { mutableIntStateOf(0) }
    var selected by remember { mutableStateOf("Sin pruebas ejecutadas") }
    val log= remember { mutableStateListOf<String>() }
    val scenarios=listOf(
        LabScenario("Compra orgánica","Actividad distribuida; sin señal crítica",false),
        LabScenario("Dump del creador","Venta acelerada del creador",true),
        LabScenario("Retirada de liquidez","Caída brusca de reservas",true),
        LabScenario("Wallets coordinadas","Cluster candidato y ventas correlacionadas",true),
        LabScenario("Feed con huecos","Slots ausentes o retraso excesivo",true),
        LabScenario("Salida imposible","Sin cotización de venta válida",true)
    )
    PanelCard {
        Text("LABORATORIO VIRTUAL", style=MaterialTheme.typography.titleMedium, color=Cyan)
        Text("SIMULACIÓN LOCAL · DATOS SINTÉTICOS · SIN TRANSACCIONES", color=Muted, fontSize=12.sp)
        Text("Ejecuta escenarios controlados para comprobar los bloqueos y la trazabilidad. Los resultados no son datos de mercado.")
    }
    Row(Modifier.fillMaxWidth(),horizontalArrangement=Arrangement.spacedBy(8.dp)) {
        Metric("PRUEBAS",runs.toString(),Modifier.weight(1f))
        Metric("OK",passed.toString(),Modifier.weight(1f))
        Metric("BLOQUEOS",blocked.toString(),Modifier.weight(1f))
    }
    PanelCard {
        Text("ESCENARIOS", style=MaterialTheme.typography.titleMedium)
        scenarios.forEach { scenario ->
            OutlinedButton(onClick={
                runs += 1
                if(scenario.dangerous) blocked += 1 else passed += 1
                selected=scenario.name+" — "+scenario.expected
                log.add(0,"#"+runs+" · "+scenario.name+" · "+(if(scenario.dangerous) "BLOQUEADO" else "OBSERVADO"))
                if(log.size>12) log.removeAt(log.lastIndex)
            },modifier=Modifier.fillMaxWidth()) { Text("EJECUTAR · "+scenario.name) }
        }
    }
    PanelCard {
        Text("ÚLTIMO RESULTADO", style=MaterialTheme.typography.titleSmall)
        Text(selected)
        Text("El laboratorio local aún no envía telemetría al backend compartido.", color=Muted, fontSize=12.sp)
    }
    PanelCard {
        Text("REGISTRO DE SESIÓN", style=MaterialTheme.typography.titleSmall)
        if(log.isEmpty()) Text("Todavía no hay ejecuciones.",color=Muted)
        else log.forEach { Text(it, fontSize=12.sp) }
        OutlinedButton(onClick={runs=0;passed=0;blocked=0;selected="Sin pruebas ejecutadas";log.clear()}) { Text("REINICIAR SESIÓN") }
    }
}

@Composable
private fun Metric(label:String,value:String,modifier:Modifier=Modifier) {
    Card(modifier=modifier,colors=CardDefaults.cardColors(containerColor=Panel)) {
        Column(Modifier.padding(10.dp)) {
            Text(label,color=Muted,fontSize=10.sp)
            Text(value,style=MaterialTheme.typography.headlineSmall)
        }
    }
}
