-- Accelerated learning recalibration log (2026-12-28).
--
-- Event-driven recalibration of the NetEdgeLearner: every
-- RECALIBRATION_OUTCOME_INTERVAL (5) newly sealed real outcomes, the
-- paper runtime recomputes the full learning state (per-bucket and
-- pooled-regime assessments with the exact `assess` math, plus the
-- expanding walk-forward / OOS graduation report) and records it
-- here. Until now that state was only produced lazily, inside a
-- candidate evaluation, and left no durable record: whether the
-- system "knew" about a graduation-relevant outcome depended on a
-- candidate happening to reach the quant stage.
--
-- This table is a log of computations, never an input: no
-- authorization path reads it. `assess` / `learner_edge_for` keep
-- reading the learner's live state exactly as before, and every
-- graduation criterion (cohort size, HAC LCB, per-bucket minimums,
-- walk-forward gate) is unchanged. The recalibration only shortens
-- the time between "the outcomes exist" and "a full recalibration
-- is computed and on record".
--
-- One row per (account, outcome_count): a retried record for the
-- same count is the same event, so the insert is idempotent.

CREATE TABLE IF NOT EXISTS paper_learning_recalibrations (
  recalibration_id BIGSERIAL PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  -- Sealed real outcomes recorded by the learner when the
  -- recalibration ran (learner.recorded_count()).
  outcome_count BIGINT NOT NULL CHECK (outcome_count > 0),
  -- The event interval that fired this recalibration.
  trigger_interval BIGINT NOT NULL CHECK (trigger_interval > 0),
  -- Outcome count covered by the previous recorded recalibration
  -- (0 when this is the first one).
  previous_outcome_count BIGINT NOT NULL CHECK (previous_outcome_count >= 0),
  -- sha256 of the learner snapshot document the report was computed
  -- from: the report is reproducible from exactly those inputs.
  inputs_digest TEXT NOT NULL CHECK (length(inputs_digest) BETWEEN 1 AND 128),
  -- The full recalibration report (schema documented in
  -- docs/ACCELERATED_LEARNING_RECALIBRATION.md). Diagnostic only.
  report JSONB NOT NULL CHECK (jsonb_typeof(report) = 'object'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (account_id, outcome_count)
);

CREATE INDEX IF NOT EXISTS paper_learning_recalibrations_latest_idx
  ON paper_learning_recalibrations (account_id, outcome_count DESC);
