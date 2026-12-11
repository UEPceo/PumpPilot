-- Intent queue for isolated localnet PAPER simulations.
-- Intents are not fills, positions, orders, or Mainnet execution authorization.
CREATE TABLE IF NOT EXISTS paper_localnet_candidate_intents (
  intent_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  observation_id TEXT NOT NULL,
  mint TEXT NOT NULL CHECK (length(mint) BETWEEN 32 AND 44),
  idempotency_key TEXT NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 1 AND 160),
  strategy_action TEXT NOT NULL
    CHECK (strategy_action IN ('EnterPaper','EnterPaperResearch')),
  strategy_input_digest CHAR(64) NOT NULL
    CHECK (strategy_input_digest ~ '^[0-9a-f]{64}$'),
  strategy_input_envelope TEXT NOT NULL
    CHECK (octet_length(strategy_input_envelope) BETWEEN 2 AND 48000),
  route_venue TEXT NOT NULL CHECK (route_venue='pumpswap'),
  pool_address TEXT NOT NULL CHECK (length(pool_address) BETWEEN 32 AND 44),
  route_slot BIGINT NOT NULL CHECK (route_slot > 0),
  route_observed_at_ms BIGINT NOT NULL CHECK (route_observed_at_ms > 0),
  quote_input_raw BIGINT NOT NULL CHECK (quote_input_raw > 0),
  buy_token_amount_raw BIGINT NOT NULL CHECK (buy_token_amount_raw > 0),
  minimum_buy_token_raw BIGINT NOT NULL CHECK (minimum_buy_token_raw > 0),
  minimum_sell_quote_raw BIGINT NOT NULL CHECK (minimum_sell_quote_raw > 0),
  quote_age_ms INTEGER NOT NULL CHECK (quote_age_ms BETWEEN 0 AND 120000),
  route_fingerprint_sha256 CHAR(64) NOT NULL
    CHECK (route_fingerprint_sha256 ~ '^[0-9a-f]{64}$'),
  status TEXT NOT NULL DEFAULT 'queued'
    CHECK (status IN ('queued','claimed','completed','failed','expired')),
  attempt_count SMALLINT NOT NULL DEFAULT 0 CHECK (attempt_count BETWEEN 0 AND 1),
  result JSONB,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  claimed_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  FOREIGN KEY (account_id, observation_id)
    REFERENCES paper_strategy_observations(account_id, observation_id),
  UNIQUE (account_id, observation_id)
);
CREATE INDEX IF NOT EXISTS paper_localnet_candidate_intents_queue_idx
  ON paper_localnet_candidate_intents(status, created_at, intent_id)
  WHERE status='queued';
CREATE UNIQUE INDEX IF NOT EXISTS paper_localnet_candidate_intents_active_mint_idx
  ON paper_localnet_candidate_intents(account_id, mint)
  WHERE status IN ('queued','claimed');
