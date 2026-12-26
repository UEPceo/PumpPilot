package com.uepceo.pumppilot

import org.json.JSONObject
import java.math.BigDecimal
import java.math.RoundingMode

/**
 * Read-only PAPER account figures served inside the device telemetry payload
 * (`GET /v1/strategy/telemetry`, scope `strategy:read`). Balances arrive as
 * decimal strings in SOL. Open positions are carried at cost, never
 * mark-to-market, so the available capital is an estimate — the server labels
 * it `realized_only_no_mark_to_market` and the UI must not present it as a
 * live wallet balance.
 *
 * Parsing never throws: a missing `paper_account` object yields null, and a
 * malformed number yields a null field (rendered as "—").
 */
data class PaperAccountSnapshot(
    val accountId: String?,
    val accountMode: String?,
    val paused: Boolean,
    val entriesFrozen: Boolean,
    val entryFreezeCause: String?,
    val startingCapitalSol: String?,
    val equitySol: String?,
    val reserveSol: String?,
    val realizedNetPnlTotalSol: String?,
    val openCostBasisExposureSol: String?,
    val estimatedAvailableCapitalSol: String?,
    val dailyRealizedPnl24hSol: String?,
    val openPositionCount: Int,
    val closedPositionCount: Int,
    val fillCount: Int,
) {
    companion object {
        fun fromTelemetry(telemetry: JSONObject): PaperAccountSnapshot? {
            val obj = telemetry.optJSONObject("paper_account") ?: return null
            return PaperAccountSnapshot(
                accountId = obj.optString("account_id").takeIf { it.isNotBlank() },
                accountMode = obj.optString("account_mode").takeIf { it.isNotBlank() },
                paused = obj.optBoolean("paused", false),
                entriesFrozen = obj.optBoolean("entries_frozen", false),
                entryFreezeCause = obj.optString("entry_freeze_cause").takeIf { it.isNotBlank() },
                startingCapitalSol = parseDecimalString(obj.optString("starting_capital_sol")),
                equitySol = parseDecimalString(obj.optString("equity_sol"))
                    ?: derivedEquity(obj),
                reserveSol = parseDecimalString(obj.optString("reserve_sol")),
                realizedNetPnlTotalSol = parseDecimalString(obj.optString("realized_net_pnl_total_sol")),
                openCostBasisExposureSol = parseDecimalString(obj.optString("open_cost_basis_exposure_sol")),
                estimatedAvailableCapitalSol = parseDecimalString(obj.optString("estimated_available_capital_sol")),
                dailyRealizedPnl24hSol = parseDecimalString(obj.optString("daily_realized_pnl_24h_sol")),
                openPositionCount = obj.optInt("open_position_count", 0).coerceAtLeast(0),
                closedPositionCount = obj.optInt("closed_position_count", 0).coerceAtLeast(0),
                fillCount = obj.optInt("fill_count", 0).coerceAtLeast(0),
            )
        }

        /** Older servers omit equity_sol: equity is starting capital plus realized PnL. */
        private fun derivedEquity(obj: JSONObject): String? {
            val starting = parseDecimalString(obj.optString("starting_capital_sol")) ?: return null
            val realized = parseDecimalString(obj.optString("realized_net_pnl_total_sol")) ?: return null
            return try {
                BigDecimal(starting).add(BigDecimal(realized)).toPlainString()
            } catch (_: NumberFormatException) {
                null
            }
        }

        /** Returns the raw decimal string only if it parses, else null. Never throws. */
        fun parseDecimalString(raw: String?): String? {
            if (raw.isNullOrBlank()) return null
            return try {
                BigDecimal(raw.trim())
                raw.trim()
            } catch (_: NumberFormatException) {
                null
            }
        }

        /** Human-readable SOL amount with at most 4 decimals; "—" when unknown. */
        fun formatSol(raw: String?): String {
            val parsed = parseDecimalString(raw) ?: return "—"
            return try {
                BigDecimal(parsed).setScale(4, RoundingMode.HALF_UP).stripTrailingZeros().toPlainString()
            } catch (_: NumberFormatException) {
                "—"
            }
        }
    }
}
