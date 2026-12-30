package com.uepceo.pumppilot

import org.json.JSONArray
import org.json.JSONObject

/** Deterministic rendering of the typed collector responses; no model inference. */
object VoiceResponseEngine {
    fun render(command: ParsedVoiceCommand, response: JSONObject): String = when (command.operation) {
        VoiceOperation.GET_STATUS -> status(response)
        VoiceOperation.GET_BALANCE -> balance(response)
        VoiceOperation.GET_POSITIONS -> positions(response)
        VoiceOperation.GET_PNL -> pnl(response)
        VoiceOperation.GET_LAST_TRADE -> lastTrade(response)
        VoiceOperation.GET_ALERTS -> alerts(response)
        VoiceOperation.GET_MARKET -> market(response)
        VoiceOperation.ASK_ASSISTANT -> assistant(response)
    }

    fun statusNeedsRepair(json: JSONObject): Boolean {
        val runtime = json.optJSONObject("paper_runtime")
        val alive = runtime?.optBoolean("alive", false) == true
        val health = json.optString("strategy_health_status", "unavailable").lowercase()
        val knownHealthy = health in setOf("healthy", "ok", "ready")
        val lastError = runtime?.optString("last_error", "").orEmpty().isNotBlank()
        return !alive || !knownHealthy || lastError
    }

    fun statusRepairReport(json: JSONObject, spokenStatus: String): JSONObject {
        val runtime = json.optJSONObject("paper_runtime")
        val health = json.optString("strategy_health_status", "unavailable")
        val reason = json.optString("strategy_health_reason", "")
        val runtimeStatus = if (runtime == null) "missing" else
            "alive=${runtime.optBoolean("alive", false)}, reported_status=${runtime.optString("reported_status", "unknown")}, " +
                "heartbeat_age_seconds=${runtime.optInt("heartbeat_age_seconds", -1)}, last_error=${runtime.optString("last_error", "")}"
        return JSONObject()
            .put("schema_version", 1)
            .put("event_id", "status-" + java.util.UUID.randomUUID().toString())
            .put("event_type", "status.diagnostic")
            .put("severity", if (health in setOf("critical", "unavailable") || runtime?.optBoolean("alive", false) != true) "critical" else "warning")
            .put("occurred_at", java.time.Instant.now().toString())
            .put("title", "Get status detectó una incidencia")
            .put("summary", "Estado hablado: $spokenStatus. strategy_health_status=$health; strategy_health_reason=$reason; paper_runtime=$runtimeStatus")
            .put("source", "pumppilot-android")
    }

    private fun status(json: JSONObject): String {
        val runtime = json.optJSONObject("paper_runtime")
        val alive = runtime?.optBoolean("alive", false) == true
        val health = json.optString("strategy_health_status", "unavailable")
        val frozen = json.optBoolean("entries_frozen", true)
        val state = if (alive) "runtime PAPER activo" else "runtime PAPER no confirmado"
        val gate = if (frozen) "entradas congeladas" else "entradas no congeladas"
        return "$state. Salud de estrategia: ${safe(health)}. $gate."
    }

    private fun balance(json: JSONObject): String {
        val account = json.optJSONObject("paper_account")
            ?: return "El saldo PAPER no está disponible."
        val available = account.optString("estimated_available_capital_sol", "")
        val equity = account.optString("equity_sol", "")
        if (available.isBlank() || equity.isBlank()) return "El saldo PAPER no está disponible."
        return "Capital disponible estimado: ${safe(available)} SOL. Equity realizado: ${safe(equity)} SOL. Las posiciones abiertas se valoran a coste, sin mark-to-market."
    }

    private fun positions(json: JSONObject): String {
        val items = json.optJSONArray("positions") ?: JSONArray()
        if (items.length() == 0) return "No hay posiciones PAPER abiertas."
        val parts = (0 until minOf(items.length(), 3)).mapNotNull { index ->
            val item = items.optJSONObject(index) ?: return@mapNotNull null
            val mint = item.optString("mint", "")
            val cost = item.optString("remaining_cost_basis_sol", "")
            if (mint.isBlank()) null else "token ${shortId(mint)}, coste ${safe(cost)} SOL"
        }
        val suffix = if (items.length() > 3) " y ${items.length() - 3} más" else ""
        return "${items.length()} posiciones PAPER abiertas: ${parts.joinToString("; ")}$suffix. Valoradas a coste, no a precio de mercado."
    }

    private fun pnl(json: JSONObject): String {
        val account = json.optJSONObject("paper_account")
            ?: return "El PnL realizado PAPER no está disponible."
        val total = account.optString("realized_net_pnl_total_sol", "")
        val daily = account.optString("daily_realized_pnl_24h_sol", "")
        if (total.isBlank()) return "El PnL realizado PAPER no está disponible."
        val dayText = if (daily.isBlank()) "" else " En las últimas 24 horas: ${safe(daily)} SOL."
        return "PnL neto realizado PAPER acumulado: ${safe(total)} SOL.$dayText Es simulación, no beneficio on-chain."
    }

    private fun lastTrade(json: JSONObject): String {
        if (json.optString("status") != "ok") return "No hay una operación PAPER cerrada disponible."
        val mint = shortId(json.optString("mint", ""))
        val pnl = safe(json.optString("realized_net_pnl_sol", "desconocido"))
        val fills = json.optInt("fill_count", 0)
        return "Última operación PAPER cerrada del token $mint. PnL neto realizado: $pnl SOL. Registra $fills fills. Es simulación, no ejecución on-chain."
    }

    private fun alerts(json: JSONObject): String {
        val events = json.optJSONArray("events") ?: JSONArray()
        if (events.length() == 0) return "No hay alertas recientes disponibles."
        val latest = events.optJSONObject(events.length() - 1)
            ?: return "Hay eventos, pero no se pueden interpretar."
        val freshness = GlassesAlertPresenter.freshnessPrefix(latest)
            ?: return "La fecha de la última alerta no se puede verificar; no la presentaré como actual."
        val title = latest.optString("title", "Alerta")
        val summary = latest.optString("summary", "Sin resumen")
        return if (latest.optString("event_type") == "monitor.alert.recovered") {
            val ageText = freshness.takeIf { it.isNotBlank() }?.let { " $it" } ?: ""
            "Recuperación del monitor$ageText: ${VoiceResponseRenderer.sanitizeSpeech(title, 120)}. ${VoiceResponseRenderer.sanitizeSpeech(summary, 240)}"
        } else {
            val freshnessText = freshness.takeIf { it.isNotBlank() }?.plus(". ") ?: ""
            VoiceResponseRenderer.renderAlert(
                latest.optString("severity", "unknown"), title, freshnessText + summary
            )
        }
    }

    private fun assistant(json: JSONObject): String {
        val answer = json.optString("answer", "").trim()
        if (answer.isBlank()) return "El asistente no ha devuelto una respuesta disponible."
        return "Respuesta del asistente, no una confirmación operativa: ${VoiceResponseRenderer.sanitizeSpeech(answer, 900)}"
    }

    private fun market(json: JSONObject): String {
        val flows = json.optJSONArray("flows") ?: JSONArray()
        if (flows.length() == 0) return "No hay flujo de mercado observado en la ventana solicitada."
        val flow = flows.optJSONObject(0) ?: return "El flujo de mercado no está disponible."
        val buys = flow.optInt("buy_events", 0)
        val sells = flow.optInt("sell_events", 0)
        val buyers = flow.optInt("unique_buyers", 0)
        val sellers = flow.optInt("unique_sellers", 0)
        val agreement = flow.optString("provider_agreement_coverage_pct", "desconocida")
        return "Flujo observado: $buys compras y $sells ventas, $buyers compradores y $sellers vendedores únicos. Coincidencia de proveedores: $agreement por ciento. No hay precio, liquidez ni profundidad ejecutable en esta respuesta."
    }

    private fun shortId(value: String): String =
        if (value.length > 10) value.take(5) + "…" + value.takeLast(4) else safe(value)

    private fun safe(value: String): String =
        value.replace(Regex("[\\r\\n\\p{Cntrl}]"), " ").take(100)
}
