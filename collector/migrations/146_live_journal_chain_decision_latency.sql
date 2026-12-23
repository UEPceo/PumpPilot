-- Batch 4 excellence (2026-12-23): LIVE journal hash chain, the
-- unsigned-simulation event type the runner already emits, and
-- persisted decision->intent latency. (145 is reserved by a parallel
-- batch; this migration is 146.)
--
-- 1) Hash chain: every live_execution_events row appended after this
-- migration carries prev_hash (previous chain_hash, last legacy
-- event_hash, or the execution genesis hash) and chain_hash over the
-- canonical event content, appended under the execution row lock in
-- the same transaction as the status transition it evidences.
-- Legacy rows keep NULL chain columns (the append-only trigger
-- forbids backfilling them) and form a prefix anchored by event_hash.
-- The partial unique index makes a fork (two successors of one
-- prev_hash) impossible even for a writer bypassing the row lock.
ALTER TABLE live_execution_events
    ADD COLUMN IF NOT EXISTS prev_hash TEXT
        CHECK (prev_hash IS NULL OR prev_hash ~ '^[0-9a-f]{64}$'),
    ADD COLUMN IF NOT EXISTS chain_hash TEXT
        CHECK (chain_hash IS NULL OR chain_hash ~ '^[0-9a-f]{64}$'),
    ADD CONSTRAINT live_execution_events_chain_pair
        CHECK ((prev_hash IS NULL) = (chain_hash IS NULL));

CREATE UNIQUE INDEX IF NOT EXISTS live_execution_events_prev_hash_unique
    ON live_execution_events(execution_id, prev_hash)
    WHERE prev_hash IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS live_execution_events_chain_hash_unique
    ON live_execution_events(chain_hash)
    WHERE chain_hash IS NOT NULL;

-- 2) The runner journals unsigned_dual_simulation_passed before
-- signing, but neither validate_event nor this CHECK allowed it, so
-- the append always failed. Allow exactly that one extra type.
ALTER TABLE live_execution_events
    DROP CONSTRAINT IF EXISTS live_execution_events_event_type_check;
ALTER TABLE live_execution_events
    ADD CONSTRAINT live_execution_events_event_type_check
        CHECK (event_type IN (
            'plan_reserved','gate_passed','gate_denied','turnkey_signed',
            'unsigned_dual_simulation_passed','dual_simulation_passed',
            'broadcast_accepted','provider_finalized','balances_reconciled',
            'execution_failed','recovery_observed'));

-- 3) Decision->intent latency, persisted at intent creation instead
-- of being computed for the staleness gate and discarded. Entry
-- intents: observation observed_at_ms -> intent creation (the API
-- already bounds observation age to 120 s). Exit intents: caller
-- decision timestamp -> intent creation, when the caller supplies
-- one; legacy/directive rows stay NULL and are counted as missing
-- in the stratified aggregation, never as zero.
ALTER TABLE paper_localnet_candidate_intents
    ADD COLUMN IF NOT EXISTS decision_observed_at_ms BIGINT
        CHECK (decision_observed_at_ms IS NULL OR decision_observed_at_ms > 0),
    ADD COLUMN IF NOT EXISTS decision_to_intent_ms INTEGER
        CHECK (decision_to_intent_ms IS NULL
               OR decision_to_intent_ms BETWEEN 0 AND 120000);
CREATE INDEX IF NOT EXISTS paper_localnet_intents_decision_latency_idx
    ON paper_localnet_candidate_intents(account_id, decision_observed_at_ms)
    WHERE decision_to_intent_ms IS NOT NULL;

ALTER TABLE paper_exit_intents
    ADD COLUMN IF NOT EXISTS decision_observed_at_ms BIGINT
        CHECK (decision_observed_at_ms IS NULL OR decision_observed_at_ms > 0),
    ADD COLUMN IF NOT EXISTS decision_to_intent_ms INTEGER
        CHECK (decision_to_intent_ms IS NULL
               OR decision_to_intent_ms BETWEEN 0 AND 604800000);
CREATE INDEX IF NOT EXISTS paper_exit_intents_decision_latency_idx
    ON paper_exit_intents(account_id, decision_observed_at_ms)
    WHERE decision_to_intent_ms IS NOT NULL;
