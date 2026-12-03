-- Preserve explicit, auditable exit-cause provenance per simulated sell fill.
-- NULL means the runtime did not provide a verified cause; never infer one from PnL.
ALTER TABLE paper_fills
  ADD COLUMN IF NOT EXISTS exit_reason TEXT,
  ADD COLUMN IF NOT EXISTS exit_context JSONB NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE paper_fills
  DROP CONSTRAINT IF EXISTS paper_fills_exit_reason_check;
ALTER TABLE paper_fills
  ADD CONSTRAINT paper_fills_exit_reason_check
  CHECK (
    exit_reason IS NULL OR
    exit_reason IN (
      'stop_loss', 'take_profit', 'trailing_stop', 'time_stop',
      'signal_reversal', 'liquidity_risk', 'risk_limit', 'manual', 'unknown'
    )
  );

ALTER TABLE paper_fills
  DROP CONSTRAINT IF EXISTS paper_fills_exit_provenance_side_check;
ALTER TABLE paper_fills
  ADD CONSTRAINT paper_fills_exit_provenance_side_check
  CHECK (side = 'sell' OR (exit_reason IS NULL AND exit_context = '{}'::jsonb));
