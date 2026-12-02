package com.uepceo.pumppilot

sealed interface LocalEvaluationResult {
    data class Blocked(val reason: String) : LocalEvaluationResult
    data class Assessed(val assessment: NativeAssessment) : LocalEvaluationResult
}

/**
 * Fail-closed gate between provider evidence and the Rust evaluator.
 * It deliberately requires the same confirmed slot from both independent providers.
 */
object LocalStrategyEvaluator {
    private const val MAX_SOURCE_LAG_MS = 2_000L

    fun evaluate(
        snapshot: NativeTokenSnapshot,
        quorum: ProviderQuorumRecord?,
    ): LocalEvaluationResult {
        if (quorum == null) return LocalEvaluationResult.Blocked("No hay evidencia de quorum")
        if (quorum.conflict) return LocalEvaluationResult.Blocked("Conflicto entre proveedores")
        val primary = quorum.primarySlot
            ?: return LocalEvaluationResult.Blocked("Falta proveedor principal")
        val secondary = quorum.secondarySlot
            ?: return LocalEvaluationResult.Blocked("Falta proveedor secundario")
        if (primary != secondary) return LocalEvaluationResult.Blocked("Los proveedores discrepan en el slot")
        if (snapshot.sourceLagMs !in 0..MAX_SOURCE_LAG_MS) {
            return LocalEvaluationResult.Blocked("La evidencia está obsoleta")
        }
        return LocalEvaluationResult.Assessed(NativeEngine.assess(snapshot))
    }
}
