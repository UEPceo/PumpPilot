package com.uepceo.pumppilot

import org.json.JSONArray
import org.json.JSONObject

/**
 * Converts a confirmed Pump/PumpSwap instruction into the first, provenance-bearing
 * StrategyInput draft. It intentionally does not manufacture market, ownership,
 * candle, execution-cost or account values that the on-device feed does not provide.
 */
object LocalStrategyInputAssembler {
    const val SCHEMA_VERSION = 1
    const val MAX_QUORUM_AGE_MS = 2_000L

    private val requiredComponents = listOf(
        "token_snapshot",
        "onchain_graph",
        "launch_behaviour",
        "token_control_and_ownership_risk",
        "ohlcv_history",
        "execution_readiness",
        "account_risk_snapshot",
    )

    /**
     * Waits until both RPCs have observed the same signature before creating a decision.
     * Disagreement or stale quorum is recorded as WATCH; absent components always block.
     */
    fun build(observation: SolanaReadOnlyFeed.DecodedFeedEvent, nowMs: Long): StrategyDecision? {
        val quorum = observation.quorum ?: return null
        if (quorum.signature != observation.signature) return null
        if (quorum.primarySlot == null || quorum.secondarySlot == null) return null

        val blockers = mutableListOf<String>()
        if (quorum.conflict) blockers += "provider_quorum_conflict"
        if (quorum.primarySlot != quorum.secondarySlot ||
            quorum.primarySlot != observation.slot
        ) blockers += "provider_slot_disagreement"

        val quorumAgeMs = nowMs - observation.quorumUpdatedAtMs
        if (observation.quorumUpdatedAtMs <= 0L || quorumAgeMs !in 0L..MAX_QUORUM_AGE_MS) {
            blockers += "provider_quorum_stale_or_future"
        }
        if (observation.observedAtMs <= 0L || observation.observedAtMs > nowMs ||
            nowMs - observation.observedAtMs > MAX_QUORUM_AGE_MS
        ) blockers += "decoded_observation_stale_or_future"

        // These are mandatory StrategyInput components, not optional feature defaults.
        blockers += requiredComponents.map { "missing_$it" }

        val instruction = observation.instruction
        val sourceEvidence = JSONObject()
            .put("provider_id", observation.providerId)
            .put("signature", observation.signature)
            .put("slot", observation.slot)
            .put("observed_at_ms", observation.observedAtMs)
            .put("program_id", instruction.programId)
            .put("instruction_name", instruction.instructionName)
            .put("relation", instruction.relation)
            .put("actor_wallet", instruction.actorWallet)
            .put("mint", instruction.mint)
            .put("accounts", JSONObject(instruction.accounts))
            .put("decoder_version", PumpTransactionDecoder.VERSION)

        val components = JSONObject()
        requiredComponents.forEach { name ->
            components.put(name, JSONObject().put("status", "missing").put("data", JSONObject.NULL))
        }

        val strategyInputDraft = JSONObject()
            .put("schema_version", SCHEMA_VERSION)
            .put("mint", instruction.mint)
            .put("generated_at_ms", nowMs)
            .put("status", "partial")
            .put("components", components)

        val payload = JSONObject()
            .put("schema_version", SCHEMA_VERSION)
            .put("source_evidence", sourceEvidence)
            .put("provider_quorum", JSONObject()
                .put("signature", quorum.signature)
                .put("primary_slot", quorum.primarySlot)
                .put("secondary_slot", quorum.secondarySlot)
                .put("conflict", quorum.conflict)
                .put("updated_at_ms", observation.quorumUpdatedAtMs)
                .put("age_ms", quorumAgeMs))
            .put("strategy_input_draft", strategyInputDraft)
            .put("missing_evidence", JSONArray(blockers))
            .put("entry_authorized", false)
            .put("execution_mode", "READ_ONLY")

        return StrategyDecision(
            decisionId = "feed:${observation.signature}:${instruction.eventIndex}",
            tokenMint = instruction.mint,
            observedSlot = observation.slot,
            createdAtMs = nowMs,
            outcome = "WATCH",
            reason = blockers.joinToString(","),
            evidencePayload = payload.toString(),
        )
    }
}
