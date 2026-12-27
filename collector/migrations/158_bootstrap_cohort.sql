-- PAPER cohort bootstrap (P1-P3, proposal 2026-12-27). A bounded lane
-- that labels calibration-research entries whose ONLY blocking reasons
-- are the two unproven-edge annotations
-- (calibration_mode_edge_uncalibrated +
-- strategy_edge_not_yet_proven_research_sample_only), so the first
-- validated cohort can exist at all (issue #500). The lane ships
-- DISABLED: activation is phase P4 and requires a separate operator
-- decision; nothing in this migration enables it, and no entry path
-- changes behaviour while the singleton row stays disabled.
--
-- Labels propagate intent -> decision -> position -> sealed outcome
-- v2 and can never be dropped downstream: the CHECKs below fail closed
-- if a bootstrap label ever appears without its edge exception, off a
-- research account, or outside calibration mode.
--
-- The bootstrap notional counter is GROSS (accumulated at entry, never
-- recycled by closes), the conservative reading of the calibration
-- 1.0 SOL aggregate cap, mirroring paper_calibration_mode semantics.

CREATE TABLE IF NOT EXISTS paper_bootstrap_mode (
  id SMALLINT PRIMARY KEY CHECK (id = 1),
  enabled BOOLEAN NOT NULL DEFAULT FALSE,
  enabled_at TIMESTAMPTZ,
  enabled_by TEXT CHECK (enabled_by IS NULL OR length(enabled_by) BETWEEN 1 AND 128),
  enable_reason TEXT CHECK (enable_reason IS NULL OR length(enable_reason) BETWEEN 8 AND 280),
  -- Fixed per-trade size: no edge means no confidence to scale with.
  size_sol NUMERIC(38,18) NOT NULL DEFAULT 0.25 CHECK (size_sol > 0),
  -- Kill criteria (proposal section 5.2): pause at half the calibration
  -- loss budget, or after five consecutive losing bootstrap closes.
  kill_max_realized_loss_sol NUMERIC(38,18) NOT NULL DEFAULT 0.25
    CHECK (kill_max_realized_loss_sol > 0),
  max_consecutive_losses INTEGER NOT NULL DEFAULT 5
    CHECK (max_consecutive_losses > 0),
  trades_opened INTEGER NOT NULL DEFAULT 0 CHECK (trades_opened >= 0),
  notional_opened_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (notional_opened_sol >= 0),
  realized_loss_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (realized_loss_sol >= 0),
  consecutive_losses INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_losses >= 0),
  disabled_at TIMESTAMPTZ,
  disabled_reason TEXT CHECK (disabled_reason IS NULL OR length(disabled_reason) BETWEEN 1 AND 280),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((NOT enabled) OR (enabled_at IS NOT NULL))
);

INSERT INTO paper_bootstrap_mode (id, enabled, disabled_reason)
VALUES (1, FALSE, 'bootstrap_lane_not_activated')
ON CONFLICT (id) DO NOTHING;

-- Decision labels. edge_exception names the single meta-gate exception;
-- it is only ever the bootstrap value, and it is inseparable from the
-- cohort label.
ALTER TABLE paper_decisions
  ADD COLUMN IF NOT EXISTS cohort_source TEXT NOT NULL DEFAULT 'normal'
    CHECK (cohort_source IN ('normal','bootstrap'));
ALTER TABLE paper_decisions
  ADD COLUMN IF NOT EXISTS edge_exception TEXT
    CHECK (edge_exception IS NULL OR edge_exception = 'bootstrap_no_cohort');
ALTER TABLE paper_decisions
  ADD CONSTRAINT paper_decisions_bootstrap_labels_paired
  CHECK ((cohort_source = 'bootstrap') = (edge_exception IS NOT NULL));
ALTER TABLE paper_decisions
  ADD CONSTRAINT paper_decisions_bootstrap_research_calibration_only
  CHECK (cohort_source <> 'bootstrap' OR (research_mode AND calibration_mode));

ALTER TABLE paper_positions
  ADD COLUMN IF NOT EXISTS cohort_source TEXT NOT NULL DEFAULT 'normal'
    CHECK (cohort_source IN ('normal','bootstrap'));
ALTER TABLE paper_positions
  ADD CONSTRAINT paper_positions_bootstrap_research_calibration_only
  CHECK (cohort_source <> 'bootstrap' OR (calibration_mode AND position_mode = 'research'));

-- Sealed outcome v2 rows carry the label of the position they close, so
-- the learner's cohort is separable into bootstrap / normal views
-- forever, including after the lane graduates or is killed.
ALTER TABLE paper_edge_outcomes
  ADD COLUMN IF NOT EXISTS cohort_source TEXT NOT NULL DEFAULT 'normal'
    CHECK (cohort_source IN ('normal','bootstrap'));

-- Observations carry the same labels (like calibration_mode in 068):
-- a bootstrap-labelled decision demoted to Watch by a later gate still
-- shows its cohort in the audit trail.
ALTER TABLE paper_strategy_observations
  ADD COLUMN IF NOT EXISTS cohort_source TEXT NOT NULL DEFAULT 'normal'
    CHECK (cohort_source IN ('normal','bootstrap'));
ALTER TABLE paper_strategy_observations
  ADD COLUMN IF NOT EXISTS edge_exception TEXT
    CHECK (edge_exception IS NULL OR edge_exception = 'bootstrap_no_cohort');
ALTER TABLE paper_strategy_observations
  ADD CONSTRAINT paper_strategy_observations_bootstrap_labels_paired
  CHECK ((cohort_source = 'bootstrap') = (edge_exception IS NOT NULL));

-- Localnet candidate intents are the durable intent of the entry path:
-- the label is fixed at intent creation and replayed verbatim into the
-- ledger entry when the validated round trip is imported.
ALTER TABLE paper_localnet_candidate_intents
  ADD COLUMN IF NOT EXISTS cohort_source TEXT NOT NULL DEFAULT 'normal'
    CHECK (cohort_source IN ('normal','bootstrap'));
ALTER TABLE paper_localnet_candidate_intents
  ADD COLUMN IF NOT EXISTS edge_exception TEXT
    CHECK (edge_exception IS NULL OR edge_exception = 'bootstrap_no_cohort');
ALTER TABLE paper_localnet_candidate_intents
  ADD CONSTRAINT paper_localnet_candidate_intents_bootstrap_labels_paired
  CHECK ((cohort_source = 'bootstrap') = (edge_exception IS NOT NULL));

-- P2 shadow registry: every deep evaluation whose blocking reasons are
-- exactly a subset of the two edge annotations is recorded here with
-- its full evidence, whether or not the lane is enabled. This measures
-- the real rate of bootstrap-eligible candidates on live production
-- before any activation decision (P4). It authorizes nothing.
CREATE TABLE IF NOT EXISTS paper_bootstrap_shadow_observations (
  shadow_id BIGSERIAL PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  observation_id TEXT NOT NULL CHECK (length(observation_id) BETWEEN 1 AND 128),
  mint TEXT NOT NULL CHECK (length(mint) BETWEEN 1 AND 128),
  action TEXT NOT NULL CHECK (action IN ('Reject','Watch','EnterPaper','EnterPaperResearch')),
  score SMALLINT NOT NULL CHECK (score BETWEEN 0 AND 100),
  stages_passed SMALLINT NOT NULL CHECK (stages_passed BETWEEN 0 AND 7),
  stages_total SMALLINT NOT NULL CHECK (stages_total = 7),
  veto_codes JSONB NOT NULL CHECK (jsonb_typeof(veto_codes) = 'array'),
  evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence) = 'object'),
  observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (account_id, observation_id)
);
CREATE INDEX IF NOT EXISTS paper_bootstrap_shadow_observations_time_idx
  ON paper_bootstrap_shadow_observations(observed_at_ms DESC);
CREATE INDEX IF NOT EXISTS paper_bootstrap_shadow_observations_mint_time_idx
  ON paper_bootstrap_shadow_observations(mint, observed_at_ms DESC);
