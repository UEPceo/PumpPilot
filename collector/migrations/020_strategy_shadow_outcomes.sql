-- Shadow labels are counterfactual price-path observations, never executed fills or PnL.
CREATE TABLE IF NOT EXISTS paper_strategy_shadow_outcomes (
  account_id UUID NOT NULL,
  observation_id TEXT NOT NULL,
  mint TEXT NOT NULL,
  pair_address TEXT NOT NULL,
  horizon_seconds INTEGER NOT NULL CHECK (horizon_seconds IN (300,900,3600)),
  observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms > 0),
  entry_snapshot_id BIGINT NOT NULL REFERENCES collector_market_snapshots(snapshot_id),
  exit_snapshot_id BIGINT NOT NULL REFERENCES collector_market_snapshots(snapshot_id),
  entry_price_usd NUMERIC(38,18) NOT NULL CHECK (entry_price_usd > 0),
  exit_price_usd NUMERIC(38,18) NOT NULL CHECK (exit_price_usd > 0),
  max_price_usd NUMERIC(38,18) NOT NULL CHECK (max_price_usd > 0),
  min_price_usd NUMERIC(38,18) NOT NULL CHECK (min_price_usd > 0),
  sample_count INTEGER NOT NULL CHECK (sample_count >= 3),
  max_gap_seconds INTEGER NOT NULL CHECK (max_gap_seconds BETWEEN 0 AND 120),
  shadow_return_fraction NUMERIC(24,12) NOT NULL,
  max_favorable_excursion_fraction NUMERIC(24,12) NOT NULL,
  max_adverse_excursion_fraction NUMERIC(24,12) NOT NULL,
  indicator_features JSONB,
  decision_action TEXT NOT NULL CHECK (decision_action IN ('Reject','Watch','EnterPaper','EnterPaperResearch')),
  decision_score SMALLINT NOT NULL CHECK (decision_score BETWEEN 0 AND 100),
  label_source TEXT NOT NULL DEFAULT 'dexscreener_same_pair_snapshot_path'
    CHECK (label_source = 'dexscreener_same_pair_snapshot_path'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(account_id,observation_id,horizon_seconds),
  FOREIGN KEY(account_id,observation_id)
    REFERENCES paper_strategy_observations(account_id,observation_id),
  CHECK (max_price_usd >= min_price_usd),
  CHECK (max_favorable_excursion_fraction >= 0),
  CHECK (max_adverse_excursion_fraction <= 0),
  CHECK (indicator_features IS NULL OR CASE
    WHEN jsonb_typeof(indicator_features)='object'
      AND jsonb_typeof(indicator_features->'values')='array'
    THEN jsonb_array_length(indicator_features->'values')=16
      AND indicator_features->>'version'='1'
    ELSE FALSE END)
);
CREATE INDEX IF NOT EXISTS paper_strategy_shadow_outcomes_mint_time_idx
  ON paper_strategy_shadow_outcomes(mint,observed_at_ms DESC);
