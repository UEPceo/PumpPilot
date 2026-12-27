package com.uepceo.pumppilot

import androidx.compose.foundation.Image
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp

private val BrandPanel = Color(0xFF121417)
private val BrandPanelRaised = Color(0xFF1E2126)
private val BrandNeon = Color(0xFFB0F000)
private val BrandSilver = Color(0xFFA7ADB5)
private val BrandGreen = Color(0xFF5BD200)
private val TradingDanger = Color(0xFFFF647C)
private val TradingAmber = Color(0xFFFFC266)
private val BrandBlack = Color(0xFF000000)

@Composable
fun ProfessionalDashboardScreen(
    running: Boolean,
    connected: Boolean,
    hasSession: Boolean,
    paperAccount: PaperAccountSnapshot?,
    brainHealth: String,
    entriesFrozen: Boolean,
    recentActions: List<String>,
    paperRuntimeAlive: Boolean?,
    paperRuntimeCycle: Int,
    paperRuntimeAgeSeconds: Int?,
    paperControlBusy: Boolean,
    paperControlMessage: String?,
    paperControlError: String?,
    onPaperControl: (String) -> Unit,
    onOpenRadar: () -> Unit,
    onOpenTrading: () -> Unit,
    onOpenSettings: () -> Unit,
    onOpenLab: () -> Unit,
) {
    val account = paperAccount
    val known = account != null
    val paused = account?.paused == true
    val frozen = account?.entriesFrozen == true || entriesFrozen
    val runtimeConfirmed = paperRuntimeAlive == true
    val state = when {
        !known -> "SIN SINCRONIZAR"
        paused -> "PAPER PAUSADO"
        frozen -> "ENTRADAS BLOQUEADAS"
        runtimeConfirmed -> "PAPER ACTIVO"
        else -> "HEARTBEAT AUSENTE"
    }
    val stateColor = when {
        !known || frozen -> TradingAmber
        paused -> TradingAmber
        runtimeConfirmed -> BrandGreen
        else -> TradingDanger
    }

    Column(verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Card(
            modifier = Modifier.fillMaxWidth(),
            shape = RoundedCornerShape(22.dp),
            colors = CardDefaults.cardColors(containerColor = BrandPanel),
        ) {
            Column {
                Image(
                    painter = painterResource(R.drawable.pumppilot_banner),
                    contentDescription = "PumpPilot — Detect, Analyze, Execute",
                    modifier = Modifier.fillMaxWidth().height(92.dp).clip(RoundedCornerShape(topStart = 22.dp, topEnd = 22.dp)),
                    contentScale = ContentScale.Crop,
                )
                Column(Modifier.padding(18.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
                Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                    Column(verticalArrangement = Arrangement.spacedBy(3.dp)) {
                        Text("CENTRO DE CONTROL", color = BrandNeon, style = MaterialTheme.typography.labelMedium, fontWeight = FontWeight.SemiBold)
                        Text("PumpPilot", color = Color.White, style = MaterialTheme.typography.headlineMedium, fontWeight = FontWeight.Bold)
                        Text("Solana · Pump.fun · Quant research", color = BrandSilver, style = MaterialTheme.typography.bodySmall)
                    }
                    StatusPill(state, stateColor)
                }
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    SignalChip("SESIÓN", if (hasSession) "VINCULADA" else "SIN VINCULAR", hasSession, Modifier.weight(1f))
                    SignalChip("FEED", if (connected) "CONECTADO" else if (running) "CONECTANDO" else "DETENIDO", connected, Modifier.weight(1f))
                    SignalChip("LIVE", "BLOQUEADO", false, Modifier.weight(1f))
                }
                Text(
                    when {
                        !known -> "Esperando snapshot autenticado de la cuenta PAPER. El control remoto permanece deshabilitado."
                        paused -> "La cuenta PAPER está pausada. Puedes solicitar su reanudación si los controles de integridad lo permiten."
                        frozen -> "El motor mantiene las nuevas entradas congeladas por protección: " + (account?.entryFreezeCause ?: "causa no especificada") + "."
                        runtimeConfirmed -> "Heartbeat confirmado hace " + (paperRuntimeAgeSeconds ?: 0) + " s · ciclo " + paperRuntimeCycle + "."
                        else -> "La cuenta está sincronizada, pero no existe un heartbeat reciente. El runtime VPS no se considera activo."
                    },
                    color = BrandSilver,
                    style = MaterialTheme.typography.bodySmall,
                )
                Button(
                    onClick = { onPaperControl(if (paused) "resume" else "pause") },
                    enabled = known && !paperControlBusy && (paused || !frozen),
                    modifier = Modifier.fillMaxWidth().height(52.dp),
                    shape = RoundedCornerShape(14.dp),
                    colors = ButtonDefaults.buttonColors(
                        containerColor = if (paused) BrandGreen else TradingDanger,
                        contentColor = BrandBlack,
                        disabledContainerColor = BrandPanelRaised,
                        disabledContentColor = BrandSilver,
                    ),
                ) {
                    Text(
                        when {
                            paperControlBusy -> "SINCRONIZANDO CON VPS…"
                            !known -> "CONTROL NO DISPONIBLE"
                            frozen && !paused -> "ENTRADAS BLOQUEADAS"
                            paused -> "REANUDAR PAPER"
                            else -> "PAUSAR PAPER"
                        },
                        fontWeight = FontWeight.Bold,
                    )
                }
                if (!paperControlMessage.isNullOrBlank()) Text(paperControlMessage, color = BrandGreen, style = MaterialTheme.typography.bodySmall)
                if (!paperControlError.isNullOrBlank()) Text(paperControlError, color = TradingDanger, style = MaterialTheme.typography.bodySmall)
                }
            }
        }

        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            TradingMetric("DISPONIBLE ESTIMADO", account?.estimatedAvailableCapitalSol?.let { PaperAccountSnapshot.formatSol(it) + " SOL" } ?: "—", "Sin mark-to-market", Modifier.weight(1f))
            TradingMetric("PNL NETO REALIZADO", account?.realizedNetPnlTotalSol?.let { PaperAccountSnapshot.formatSol(it) + " SOL" } ?: "—", "Acumulado reportado", Modifier.weight(1f))
        }
        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            TradingMetric("POSICIONES ABIERTAS", account?.openPositionCount?.toString() ?: "—", "Exposición en curso", Modifier.weight(1f))
            TradingMetric("OPERACIONES CERRADAS", account?.closedPositionCount?.toString() ?: "—", "Historial PAPER", Modifier.weight(1f))
        }

        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), shape = RoundedCornerShape(18.dp), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                SectionHeading("ACTIVIDAD DEL MOTOR", "Decisiones recibidas por telemetría")
                if (recentActions.isEmpty()) {
                    Text("Todavía no hay decisiones recientes verificadas.", color = BrandSilver, style = MaterialTheme.typography.bodySmall)
                } else {
                    recentActions.take(4).forEachIndexed { index, action ->
                        Row(horizontalArrangement = Arrangement.spacedBy(9.dp)) {
                            Text((index + 1).toString().padStart(2, '0'), color = BrandNeon, fontWeight = FontWeight.Bold, fontSize = 12.sp)
                            Text(action, color = Color.White, style = MaterialTheme.typography.bodySmall)
                        }
                    }
                }
            }
        }

        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), shape = RoundedCornerShape(18.dp), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                SectionHeading("SALUD DEL SISTEMA", "Conectividad y protecciones")
                HealthLine("Sesión Android", if (hasSession) "VINCULADA" else "SIN VINCULAR", hasSession)
                HealthLine("Feed on-chain", if (connected) "CONECTADO" else if (running) "CONECTANDO" else "DETENIDO", connected)
                HealthLine("Estrategia", brainHealth.uppercase(), brainHealth == "healthy")
                HealthLine("Nuevas entradas", if (entriesFrozen || frozen) "BLOQUEADAS" else "SUJETAS A GATES", false)
                HealthLine("Runtime PAPER", if (runtimeConfirmed) "HEARTBEAT OK" else "NO CONFIRMADO", runtimeConfirmed)
            }
        }

        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), shape = RoundedCornerShape(18.dp), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                SectionHeading("ACCESOS RÁPIDOS", "Navegación operativa")
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    QuickAction("RADAR", "Feed y conexión", onOpenRadar, Modifier.weight(1f))
                    QuickAction("TRADING", "Resultados PAPER", onOpenTrading, Modifier.weight(1f))
                }
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    QuickAction("LAB", "Inteligencia", onOpenLab, Modifier.weight(1f))
                    QuickAction("AJUSTES", "VPS y seguridad", onOpenSettings, Modifier.weight(1f))
                }
            }
        }
        Spacer(Modifier.height(4.dp))
    }
}

@Composable
fun TradingOverviewScreen(paperAccount: PaperAccountSnapshot?, recentActions: List<String>) {
    val account = paperAccount
    Column(verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), shape = RoundedCornerShape(20.dp), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(18.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Text("TRADING", color = BrandNeon, style = MaterialTheme.typography.labelMedium, fontWeight = FontWeight.Bold)
                Text("Rendimiento PAPER", color = Color.White, style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)
                Text("Solo cifras procedentes del snapshot autenticado del VPS. No se muestran resultados LIVE.", color = BrandSilver, style = MaterialTheme.typography.bodySmall)
                StatusPill(
                    when {
                        account == null -> "SIN DATOS"
                        account.paused -> "PAUSADO"
                        account.entriesFrozen -> "ENTRADAS BLOQUEADAS"
                        else -> "MODO " + (account.accountMode ?: "PAPER").uppercase()
                    },
                    if (account != null && !account.paused && !account.entriesFrozen) BrandGreen else TradingAmber,
                )
            }
        }
        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            TradingMetric("EQUITY REPORTADA", account?.equitySol?.let { PaperAccountSnapshot.formatSol(it) + " SOL" } ?: "—", "No implica valoración MTM", Modifier.weight(1f))
            TradingMetric("PNL NETO REALIZADO", account?.realizedNetPnlTotalSol?.let { PaperAccountSnapshot.formatSol(it) + " SOL" } ?: "—", "Acumulado", Modifier.weight(1f))
        }
        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            TradingMetric("PNL 24 H", account?.dailyRealizedPnl24hSol?.let { PaperAccountSnapshot.formatSol(it) + " SOL" } ?: "—", "Realizado", Modifier.weight(1f))
            TradingMetric("COSTE ABIERTO", account?.openCostBasisExposureSol?.let { PaperAccountSnapshot.formatSol(it) + " SOL" } ?: "—", "Base de coste", Modifier.weight(1f))
        }
        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            TradingMetric("ABIERTAS", account?.openPositionCount?.toString() ?: "—", "Posiciones", Modifier.weight(1f))
            TradingMetric("CERRADAS", account?.closedPositionCount?.toString() ?: "—", "Operaciones", Modifier.weight(1f))
        }
        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            TradingMetric("FILLS", account?.fillCount?.toString() ?: "—", "Ejecuciones PAPER", Modifier.weight(1f))
            TradingMetric("RESERVA", account?.reserveSol?.let { PaperAccountSnapshot.formatSol(it) + " SOL" } ?: "—", "Capital reservado", Modifier.weight(1f))
        }
        Card(colors = CardDefaults.cardColors(containerColor = BrandPanel), shape = RoundedCornerShape(18.dp), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(9.dp)) {
                SectionHeading("ÚLTIMAS DECISIONES", "Telemetría del motor")
                if (recentActions.isEmpty()) Text("Sin decisiones verificadas disponibles.", color = BrandSilver, style = MaterialTheme.typography.bodySmall)
                else recentActions.take(8).forEach { Text(it, color = Color.White, style = MaterialTheme.typography.bodySmall) }
            }
        }
        Card(colors = CardDefaults.cardColors(containerColor = BrandPanelRaised), shape = RoundedCornerShape(18.dp), modifier = Modifier.fillMaxWidth()) {
            Column(Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(5.dp)) {
                Text("LECTURA CORRECTA", color = BrandNeon, fontWeight = FontWeight.Bold, style = MaterialTheme.typography.labelMedium)
                Text("El capital disponible es una estimación basada en importes realizados y exposición a coste. No representa saldo on-chain ni valoración de mercado de posiciones abiertas.", color = BrandSilver, style = MaterialTheme.typography.bodySmall)
            }
        }
    }
}

@Composable
private fun TradingMetric(title: String, value: String, subtitle: String, modifier: Modifier = Modifier) {
    Card(modifier = modifier, colors = CardDefaults.cardColors(containerColor = BrandPanel), shape = RoundedCornerShape(16.dp)) {
        Column(Modifier.padding(13.dp), verticalArrangement = Arrangement.spacedBy(5.dp)) {
            Text(title, color = BrandSilver, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.SemiBold)
            Text(value, color = Color.White, style = MaterialTheme.typography.titleLarge, fontWeight = FontWeight.Bold, maxLines = 1)
            Text(subtitle, color = BrandSilver, style = MaterialTheme.typography.bodySmall)
        }
    }
}

@Composable
private fun StatusPill(label: String, tint: Color) {
    Surface(color = tint.copy(alpha = 0.13f), shape = RoundedCornerShape(50)) {
        Text(label, color = tint, modifier = Modifier.padding(horizontal = 10.dp, vertical = 7.dp), style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Bold)
    }
}

@Composable
private fun SignalChip(label: String, value: String, good: Boolean, modifier: Modifier = Modifier) {
    val tint = if (good) BrandGreen else TradingAmber
    Surface(color = BrandPanelRaised, shape = RoundedCornerShape(12.dp), modifier = modifier) {
        Column(Modifier.padding(horizontal = 9.dp, vertical = 8.dp), verticalArrangement = Arrangement.spacedBy(2.dp)) {
            Text(label, color = BrandSilver, style = MaterialTheme.typography.labelSmall)
            Text(value, color = tint, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Bold, maxLines = 1)
        }
    }
}

@Composable
private fun SectionHeading(title: String, subtitle: String) {
    Column(verticalArrangement = Arrangement.spacedBy(2.dp)) {
        Text(title, color = BrandNeon, style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
        Text(subtitle, color = BrandSilver, style = MaterialTheme.typography.bodySmall)
    }
}

@Composable
private fun HealthLine(label: String, value: String, healthy: Boolean) {
    Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
        Text(label, color = BrandSilver, style = MaterialTheme.typography.bodySmall)
        Text(value, color = if (healthy) BrandGreen else TradingAmber, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Bold)
    }
}

@Composable
private fun QuickAction(label: String, detail: String, onClick: () -> Unit, modifier: Modifier = Modifier) {
    OutlinedButton(onClick = onClick, modifier = modifier, shape = RoundedCornerShape(13.dp)) {
        Column(Modifier.fillMaxWidth(), verticalArrangement = Arrangement.spacedBy(3.dp)) {
            Text(label, color = BrandNeon, fontWeight = FontWeight.Bold, style = MaterialTheme.typography.labelMedium)
            Text(detail, color = BrandSilver, style = MaterialTheme.typography.labelSmall)
        }
    }
}
