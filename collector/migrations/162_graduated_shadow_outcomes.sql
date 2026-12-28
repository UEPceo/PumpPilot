-- Graduated shadow outcome tracking (M3 follow-up of the
-- entry-discovery analysis system; operator decision 2026-12-28
-- 07:30 CET: "add shadow result tracking to M3, so the 100-entry
-- milestone arrives with a quality exam, not just a count").
--
-- Migration 161's queue judges graduated PumpSwap tokens with the
-- curve route's gates and records which evaluations reach
-- engine_handoff ("entradas en sombra"). Until now nothing followed
-- those entries: the count toward 100 said how OFTEN the terrain
-- produces a complete preselection, never whether the entries were
-- any good. This migration is the persistence of that follow-up:
--
-- * paper_graduated_shadow_outcomes -- one row per (shadow entry,
--   horizon): the counterfactual price-path label of a graduated
--   shadow entry, built with the SAME discipline as the curve
--   shadow labels (paper_strategy_shadow_outcomes): same-pair DEX
--   snapshot path, entry = first snapshot within 120 s of the
--   evaluation, exit = first snapshot at/after the horizon within a
--   120 s grace, >= 3 samples, max snapshot gap <= 120 s, horizons
--   300/900/3600 s. On top of the gross path return it stores the
--   hypothetical NET return after the repo's own flat cost model
--   (2.06% round-trip haircut + 0.5% exit slippage, the constants
--   build_bucket_prior.py applies) and, per horizon, the result of
--   three shadow exit rules evaluated on the same path (time exit,
--   fixed target/stop, trailing stop) as an exit_rules JSONB.
--
-- This is a shadow of a shadow, and the labelling says so: every
-- row carries cohort_source='graduated_shadow' and
-- shadow_authorizes=FALSE pinned by CHECKs, exactly like migration
-- 161. A net return here is a price-path label minus a flat cost
-- haircut -- it is NOT PnL, NOT an executable outcome, and it is
-- never read by any authorization path, by the realized-trade
-- learner, or by the educational prior's pool (a separate
-- population from the curve shadow outcomes; mixing them would
-- need its own design). The table is written only by
-- collector/graduated_shadow_outcomes.py.
--
-- No foreign keys, deliberately: a label copies everything it
-- needs (prices, snapshot ids, times) at label time, so pruning
-- snapshots or shadow observations under their own retention can
-- never block on -- or cascade into -- these rows.

CREATE TABLE IF NOT EXISTS paper_graduated_shadow_outcomes (
  shadow_outcome_id BIGSERIAL PRIMARY KEY,
  -- Inseparable shadow labelling, same pins as migration 161.
  cohort_source TEXT NOT NULL DEFAULT 'graduated_shadow'
    CHECK (cohort_source = 'graduated_shadow'),
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  -- The M3 shadow entry this label follows (paper_graduated_shadow_
  -- observations.shadow_id with engine_handoff = TRUE).
  shadow_id BIGINT NOT NULL CHECK (shadow_id > 0),
  mint TEXT NOT NULL CHECK (length(mint) BETWEEN 1 AND 128),
  pair_address TEXT NOT NULL CHECK (length(pair_address) BETWEEN 1 AND 128),
  market_venue TEXT NOT NULL DEFAULT 'pumpswap' CHECK (market_venue = 'pumpswap'),
  horizon_seconds INTEGER NOT NULL CHECK (horizon_seconds IN (300, 900, 3600)),
  entry_observed_at TIMESTAMPTZ NOT NULL,
  entry_snapshot_id BIGINT NOT NULL,
  exit_snapshot_id BIGINT NOT NULL,
  entry_price_usd NUMERIC(38,18) NOT NULL CHECK (entry_price_usd > 0),
  exit_price_usd NUMERIC(38,18) NOT NULL CHECK (exit_price_usd > 0),
  max_price_usd NUMERIC(38,18) NOT NULL CHECK (max_price_usd > 0),
  min_price_usd NUMERIC(38,18) NOT NULL CHECK (min_price_usd > 0),
  sample_count INTEGER NOT NULL CHECK (sample_count >= 3),
  max_gap_seconds INTEGER NOT NULL CHECK (max_gap_seconds BETWEEN 0 AND 120),
  -- Gross price-path return (no costs): the curve labels' quantity.
  shadow_return_fraction NUMERIC(24,12) NOT NULL,
  -- Hypothetical net return: gross minus the flat cost haircut
  -- below. A label, never a fill: see the header comment.
  net_return_fraction NUMERIC(24,12) NOT NULL,
  cost_haircut_fraction NUMERIC(24,12) NOT NULL
    CHECK (cost_haircut_fraction >= 0),
  max_favorable_excursion_fraction NUMERIC(24,12) NOT NULL
    CHECK (max_favorable_excursion_fraction >= 0),
  max_adverse_excursion_fraction NUMERIC(24,12) NOT NULL
    CHECK (max_adverse_excursion_fraction <= 0),
  -- Per-rule shadow exits on this same path:
  -- {time|target_stop|trailing: {exit_price_usd, exit_offset_seconds,
  --  exit_reason, gross_return_fraction, net_return_fraction}}.
  exit_rules JSONB NOT NULL CHECK (jsonb_typeof(exit_rules) = 'object'),
  label_source TEXT NOT NULL DEFAULT 'dex_snapshot_same_pair_path'
    CHECK (label_source = 'dex_snapshot_same_pair_path'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (max_price_usd >= min_price_usd),
  UNIQUE (shadow_id, horizon_seconds)
);
CREATE INDEX IF NOT EXISTS paper_graduated_shadow_outcomes_entry_time_idx
  ON paper_graduated_shadow_outcomes(entry_observed_at DESC);
CREATE INDEX IF NOT EXISTS paper_graduated_shadow_outcomes_mint_time_idx
  ON paper_graduated_shadow_outcomes(mint, entry_observed_at DESC);
