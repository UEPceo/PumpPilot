-- Preserve source provenance while allowing verified 1m OHLCV counterfactual labels.
ALTER TABLE paper_strategy_shadow_outcomes
  ALTER COLUMN entry_snapshot_id DROP NOT NULL,
  ALTER COLUMN exit_snapshot_id DROP NOT NULL;

ALTER TABLE paper_strategy_shadow_outcomes
  ADD COLUMN IF NOT EXISTS entry_candle_opened_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS exit_candle_opened_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS candle_timeframe_seconds SMALLINT;

ALTER TABLE paper_strategy_shadow_outcomes
  DROP CONSTRAINT IF EXISTS paper_strategy_shadow_outcomes_label_source_check;

ALTER TABLE paper_strategy_shadow_outcomes
  ADD CONSTRAINT paper_strategy_shadow_outcomes_label_source_check
  CHECK (
    (
      label_source = 'dexscreener_same_pair_snapshot_path'
      AND entry_snapshot_id IS NOT NULL AND exit_snapshot_id IS NOT NULL
      AND entry_candle_opened_at IS NULL AND exit_candle_opened_at IS NULL
      AND candle_timeframe_seconds IS NULL
    )
    OR
    (
      label_source = 'geckoterminal_1m_ohlcv_same_pair_path'
      AND entry_snapshot_id IS NULL AND exit_snapshot_id IS NULL
      AND entry_candle_opened_at IS NOT NULL AND exit_candle_opened_at IS NOT NULL
      AND candle_timeframe_seconds = 60
    )
  );

ALTER TABLE paper_strategy_shadow_outcomes
  ADD CONSTRAINT paper_strategy_shadow_outcomes_entry_candle_fkey
  FOREIGN KEY (pair_address,candle_timeframe_seconds,entry_candle_opened_at)
  REFERENCES collector_ohlcv_candles(pair_address,timeframe_seconds,candle_opened_at);

ALTER TABLE paper_strategy_shadow_outcomes
  ADD CONSTRAINT paper_strategy_shadow_outcomes_exit_candle_fkey
  FOREIGN KEY (pair_address,candle_timeframe_seconds,exit_candle_opened_at)
  REFERENCES collector_ohlcv_candles(pair_address,timeframe_seconds,candle_opened_at);
