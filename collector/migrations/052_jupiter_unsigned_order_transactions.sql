-- Permit recording Jupiter-assembled unsigned order transactions for PAPER assessment.
-- This does not sign, simulate, submit, or authorize any transaction.
ALTER TABLE collector_jupiter_route_quotes
  ADD COLUMN IF NOT EXISTS buy_transaction_sha256 TEXT,
  ADD COLUMN IF NOT EXISTS sell_transaction_sha256 TEXT;

ALTER TABLE collector_jupiter_route_quotes
  DROP CONSTRAINT IF EXISTS collector_jupiter_route_quotes_transaction_built_check;

ALTER TABLE collector_jupiter_route_quotes
  ADD CONSTRAINT collector_jupiter_route_quotes_transaction_hashes_check
  CHECK (
    (buy_transaction_sha256 IS NULL OR buy_transaction_sha256 ~ '^[0-9a-f]{64}$')
    AND (sell_transaction_sha256 IS NULL OR sell_transaction_sha256 ~ '^[0-9a-f]{64}$')
    AND transaction_built = (
      buy_transaction_sha256 IS NOT NULL AND sell_transaction_sha256 IS NOT NULL
    )
  );
