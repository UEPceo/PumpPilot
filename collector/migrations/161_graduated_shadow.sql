-- Graduated-token shadow queue (M3 of the entry-discovery analysis
-- system, design + terrain dossier 2026-12-27; operator decision
-- 2026-12-27 22:00 CET: observe graduated PumpSwap tokens with the
-- SAME preselection gates as the curve route, in analysis mode, for
-- a 7-day measurement window).
--
-- The curve funnel's measured problem is simultaneity at birth:
-- the modal curve candidate is missing 4 evidence pieces at once,
-- two of them structural in the first minutes of life (no DEX pair,
-- no candle history). Graduated tokens already pass in front of the
-- collector's sensors (~915 PumpSwap mints/day seen in market
-- snapshots, ~524 with hourly volume >= $10k), but they are never
-- turned into candidates, so their conversion under the same gates
-- is unmeasurable from inside. This migration is the persistence of
-- that measurement:
--
-- * paper_graduated_shadow_mode -- singleton control row, same
--   shape as paper_bootstrap_mode. Seeded ENABLED because the
--   operator authorized this exact measurement; the window starts
--   when this migration applies (deploy time) and the loop disables
--   the row itself when the window elapses. Disabling the row (or
--   the COLLECTOR_GRADUATED_SHADOW_ENABLED env switch) returns the
--   system to exactly its pre-M3 behaviour.
-- * paper_graduated_shadow_observations -- one row per shadow
--   evaluation of one graduated mint: the full preselection evidence
--   row (identical construction to candidate discovery), the verdict
--   of the UNMODIFIED discovery router (assess_candidate) and the
--   per-gate raw values the M1 daily report turns into distances.
--
-- This is a shadow: shadow_authorizes is pinned FALSE by a CHECK,
-- the table is written only by collector/graduated_shadow.py, and
-- nothing anywhere reads it on an authorization path (no decisions,
-- no intents, no positions, no edge outcomes, no learner input).
-- The real paper_candidate_queue is never written by M3.

CREATE TABLE IF NOT EXISTS paper_graduated_shadow_mode (
  id SMALLINT PRIMARY KEY CHECK (id = 1),
  enabled BOOLEAN NOT NULL DEFAULT FALSE,
  window_started_at TIMESTAMPTZ,
  window_days INTEGER NOT NULL DEFAULT 7 CHECK (window_days BETWEEN 1 AND 30),
  disabled_at TIMESTAMPTZ,
  disabled_reason TEXT CHECK (disabled_reason IS NULL OR length(disabled_reason) BETWEEN 1 AND 280),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((NOT enabled) OR (window_started_at IS NOT NULL))
);

INSERT INTO paper_graduated_shadow_mode (id, enabled, window_started_at, window_days)
VALUES (1, TRUE, now(), 7)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS paper_graduated_shadow_observations (
  shadow_id BIGSERIAL PRIMARY KEY,
  -- Inseparable shadow labelling: every row is the graduated cohort
  -- and authorizes nothing, enforced at the database level like
  -- demand_shadow_snapshots (batch 12).
  cohort_source TEXT NOT NULL DEFAULT 'graduated_shadow'
    CHECK (cohort_source = 'graduated_shadow'),
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  mint TEXT NOT NULL CHECK (length(mint) BETWEEN 1 AND 128),
  pair_address TEXT CHECK (pair_address IS NULL OR length(pair_address) BETWEEN 1 AND 128),
  market_venue TEXT NOT NULL DEFAULT 'pumpswap' CHECK (market_venue = 'pumpswap'),
  -- Verdict of the unmodified discovery preselection router.
  candidate_state TEXT NOT NULL
    CHECK (candidate_state IN ('awaiting_engine_input','awaiting_evidence','blocked')),
  engine_handoff BOOLEAN NOT NULL DEFAULT FALSE,
  preselection_score SMALLINT NOT NULL CHECK (preselection_score BETWEEN 0 AND 100),
  missing_evidence JSONB NOT NULL CHECK (jsonb_typeof(missing_evidence) = 'array'),
  -- Raw per-gate values (the distances the M1 report publishes).
  market_data_age_ms BIGINT,
  dual_provider_flow_events INTEGER NOT NULL DEFAULT 0 CHECK (dual_provider_flow_events >= 0),
  unique_buyers_5m INTEGER NOT NULL DEFAULT 0 CHECK (unique_buyers_5m >= 0),
  unique_sellers_5m INTEGER NOT NULL DEFAULT 0 CHECK (unique_sellers_5m >= 0),
  candles_1m_count INTEGER NOT NULL DEFAULT 0 CHECK (candles_1m_count >= 0),
  graph_edge_count INTEGER NOT NULL DEFAULT 0 CHECK (graph_edge_count >= 0),
  graph_evidence_count INTEGER NOT NULL DEFAULT 0 CHECK (graph_evidence_count >= 0),
  launch_completeness TEXT NOT NULL DEFAULT 'partial',
  volume_h1_usd NUMERIC(38,18),
  liquidity_usd NUMERIC(38,18),
  evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence) = 'object'),
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS paper_graduated_shadow_observations_time_idx
  ON paper_graduated_shadow_observations(observed_at DESC);
CREATE INDEX IF NOT EXISTS paper_graduated_shadow_observations_mint_time_idx
  ON paper_graduated_shadow_observations(mint, observed_at DESC);
