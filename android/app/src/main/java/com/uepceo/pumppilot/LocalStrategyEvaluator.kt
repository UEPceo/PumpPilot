package com.uepceo.pumppilot

sealed interface LocalEvaluationResult {
    data class Blocked(val reason: String) : LocalEvaluationResult
    data class Assessed(val assessment: NativeAssessment) : LocalEvaluationResult
}

/** Identity and timing envelope tying a market snapshot to the exact dual-provider event. */
data class StrategyEvidenceEnvelope(
    val tokenMint: String,
    val signature: String,
    val slot: Long,
    val observedAtMs: Long,
    val snapshot: NativeTokenSnapshot,
)

/**
 * Fail-closed gate between provider evidence and Rust.
 *
 * The legacy overload remains for compatibility but cannot establish event identity;
 * it therefore only accepts a complete snapshot after validating the dual-provider quorum.
 * Production callers should use the envelope overload so signature, slot and mint are bound.
 */
object LocalStrategyEvaluator {
    private const val MAX_SOURCE_LAG_MS = 2_000L
    private const val MAX_EVIDENCE_AGE_MS = 2_000L

    fun evaluate(
        snapshot: NativeTokenSnapshot,
        quorum: ProviderQuorumRecord?,
    ): LocalEvaluationResult {
        val quorumError = validateQuorum(quorum) ?: validateSnapshot(snapshot)
        if (quorumError != null) return LocalEvaluationResult.Blocked(quorumError)
        return assess(snapshot)
    }

    fun evaluate(
        evidence: StrategyEvidenceEnvelope,
        quorum: ProviderQuorumRecord?,
        nowMs: Long = System.currentTimeMillis(),
    ): LocalEvaluationResult {
        if (evidence.tokenMint.isBlank()) return LocalEvaluationResult.Blocked("Falta mint")
        if (evidence.signature.isBlank()) return LocalEvaluationResult.Blocked("Falta firma de procedencia")
        if (evidence.slot <= 0L) return LocalEvaluationResult.Blocked("Slot inválido")
        if (evidence.observedAtMs <= 0L || nowMs < evidence.observedAtMs) {
            return LocalEvaluationResult.Blocked("Marca temporal inválida")
        }
        if (nowMs - evidence.observedAtMs > MAX_EVIDENCE_AGE_MS) {
            return LocalEvaluationResult.Blocked("La evidencia está obsoleta")
        }
        val record = quorum ?: return LocalEvaluationResult.Blocked("No hay evidencia de quorum")
        if (record.signature != evidence.signature) {
            return LocalEvaluationResult.Blocked("La firma no coincide con el quorum")
        }
        if (record.primarySlot != evidence.slot || record.secondarySlot != evidence.slot) {
            return LocalEvaluationResult.Blocked("El slot del snapshot no coincide con ambos proveedores")
        }
        val error = validateQuorum(record) ?: validateSnapshot(evidence.snapshot)
        if (error != null) return LocalEvaluationResult.Blocked(error)
        return assess(evidence.snapshot)
    }

    private fun validateQuorum(quorum: ProviderQuorumRecord?): String? {
        if (quorum == null) return "No hay evidencia de quorum"
        if (quorum.conflict) return "Conflicto entre proveedores"
        val primary = quorum.primarySlot ?: return "Falta proveedor principal"
        val secondary = quorum.secondarySlot ?: return "Falta proveedor secundario"
        if (primary != secondary) return "Los proveedores discrepan en el slot"
        return null
    }

    private fun validateSnapshot(snapshot: NativeTokenSnapshot): String? {
        if (snapshot.sourceLagMs !in 0..MAX_SOURCE_LAG_MS) return "La evidencia está obsoleta"
        if (snapshot.ageSeconds < 0L) return "Antigüedad de mercado inválida"
        if (snapshot.liquiditySol == null || !snapshot.liquiditySol.isFinite() || snapshot.liquiditySol <= 0.0)
            return "Falta liquidez válida"
        if (snapshot.marketCapSol == null || !snapshot.marketCapSol.isFinite() || snapshot.marketCapSol <= 0.0)
            return "Falta capitalización válida"
        if (snapshot.mintAuthorityActive == null || snapshot.freezeAuthorityActive == null)
            return "Faltan flags de autoridad"
        if (snapshot.top10HolderPct == null || !snapshot.top10HolderPct.isFinite() ||
            snapshot.top10HolderPct !in 0.0..100.0) return "Falta concentración de holders válida"
        if (snapshot.creatorRugRate == null || !snapshot.creatorRugRate.isFinite() ||
            snapshot.creatorRugRate !in 0.0..1.0) return "Falta historial del creador válido"
        if (snapshot.buySellRatio == null || !snapshot.buySellRatio.isFinite() || snapshot.buySellRatio < 0.0)
            return "Falta ratio compra/venta válido"
        if (snapshot.volume5mSol == null || !snapshot.volume5mSol.isFinite() || snapshot.volume5mSol < 0.0)
            return "Falta volumen 5m válido"
        if (snapshot.volume1hSol == null || !snapshot.volume1hSol.isFinite() || snapshot.volume1hSol < 0.0)
            return "Falta volumen 1h válido"
        return null
    }

    private fun assess(snapshot: NativeTokenSnapshot): LocalEvaluationResult =
        runCatching { NativeEngine.assess(snapshot) }
            .fold(
                onSuccess = { LocalEvaluationResult.Assessed(it) },
                onFailure = { LocalEvaluationResult.Blocked("Motor Rust no disponible: ${it.javaClass.simpleName}") },
            )
}
