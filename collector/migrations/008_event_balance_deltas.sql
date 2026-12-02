CREATE TABLE IF NOT EXISTS collector_event_balance_deltas (
  id BIGSERIAL PRIMARY KEY,
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL,
  event_index INTEGER NOT NULL,
  program_id TEXT NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  actor_wallet TEXT NOT NULL,
  mint TEXT NOT NULL,
  relation TEXT NOT NULL CHECK (relation IN ('bought','sold')),
  token_delta_raw NUMERIC,
  token_decimals SMALLINT,
  quote_mint TEXT,
  quote_delta_raw NUMERIC,
  quote_decimals SMALLINT,
  quote_delta_attribution TEXT,
  wallet_lamport_delta_raw BIGINT,
  transaction_fee_lamports BIGINT,
  actor_paid_fee_lamports BIGINT,
  fee_payer_wallet TEXT,
  direction_consistent BOOLEAN,
  quote_direction_consistent BOOLEAN,
  balance_status TEXT NOT NULL CHECK (balance_status IN (
    'complete','token_delta_missing','direction_mismatch','quote_delta_ambiguous',
    'quote_delta_missing','quote_direction_mismatch','invalid_balances','meta_missing'
  )),
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  observed_at TIMESTAMPTZ,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(signature,event_index,program_id)
);
CREATE INDEX IF NOT EXISTS collector_balance_wallet_mint_idx
  ON collector_event_balance_deltas(actor_wallet,mint,slot);
CREATE INDEX IF NOT EXISTS collector_balance_status_idx
  ON collector_event_balance_deltas(balance_status,received_at);
