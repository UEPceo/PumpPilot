-- Persist the dual-provider mint metadata that qualifies quote-only PAPER evidence.
ALTER TABLE collector_jupiter_route_quotes
  ADD COLUMN IF NOT EXISTS token_decimals SMALLINT
    CHECK (token_decimals IS NULL OR token_decimals BETWEEN 0 AND 18),
  ADD COLUMN IF NOT EXISTS token_decimals_verified BOOLEAN NOT NULL DEFAULT FALSE;
