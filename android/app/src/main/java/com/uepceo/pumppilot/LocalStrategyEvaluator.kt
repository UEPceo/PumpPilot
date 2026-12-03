package com.uepceo.pumppilot

sealed interface LocalEvaluationResult {
    data class Blocked(val reason: String) : LocalEvaluationResult
    data class Assessed(val assessment: NativeAssessment) : LocalEvaluationResult
}

/**
 * Fail-closed gate between provider evidence and the Rust evaluator.
 * It requires matching observations from both independent providers and every
 * critical field consumed by the base Rust assessment. Missing data is never
 * converted into a zero/false default and never reaches JNI.
 */
object LocalStrategyEvaluator {
    private const val MAX_SOURCE_LAG_MS = 2_000L

    fun evaluate(
        snapshot: NativeTokenSnapshot,
        quorum: ProviderQuorumRecord?,
    ): LocalEvaluationResult {
        if (quorum == null) return LocalEvaluationResult.Blocked("No hay evidencia de quorum")
        if (quorum.signature.isBlank()) return LocalEvaluationResult.Blocked("La firma de evidencia está vacía")
        if (quorum.conflict) return LocalEvaluationResult.Blocked("Conflicto entre proveedores")
        val primary = quorum.primarySlot
            ?: return LocalEvaluationResult.Blocked("Falta proveedor principal")
        val secondary = quorum.secondarySlot
            ?: return LocalEvaluationResult.Blocked("Falta proveedor secundario")
        if (primary != secondary) return LocalEvaluationResult.Blocked("Los proveedores discrepan en el slot")
        if (snapshot.sourceLagMs !in 0..MAX_SOURCE_LAG_MS) {
            return LocalEvaluationResult.Blocked("La evidencia está obsoleta")
        }

        val liquidity = snapshot.liquiditySol
            ?: return LocalEvaluationResult.Blocked("Falta liquidez verificada")
        val marketCap = snapshot.marketCapSol
            ?: return LocalEvaluationResult.Blocked("Falta capitalización verificada")
        snapshot.mintAuthorityActive
            ?: return LocalEvaluationResult.Blocked("Falta estado de mint authority")
        snapshot.freezeAuthorityActive
            ?: return LocalEvaluationResult.Blocked("Falta estado de freeze authority")
        val top10HolderPct = snapshot.top10HolderPct
            ?: return LocalEvaluationResult.Blocked("Falta concentración de holders")
        val creatorRugRate = snapshot.creatorRugRate
            ?: return LocalEvaluationResult.Blocked("Falta riesgo histórico del creador")

        if (!liquidity.isFinite() || liquidity < 0.0 ||
            !marketCap.isFinite() || marketCap <= 0.0 ||
            !top10HolderPct.isFinite() || top10HolderPct !in 0.0..100.0 ||
            !creatorRugRate.isFinite() || creatorRugRate !in 0.0..1.0
        ) {
            return LocalEvaluationResult.Blocked("El snapshot contiene valores fuera de rango")
        }

        return LocalEvaluationResult.Assessed(NativeEngine.assess(snapshot))
    }
}
