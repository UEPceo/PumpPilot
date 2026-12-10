-- Durable Mainnet LIVE execution journal; isolated from PAPER, Devnet and localnet.
-- Every LIVE execution is reserved by idempotency_key before anything is
-- signed, so a retry replays the same execution instead of creating a second
-- one. A SELL references the BUY it closes via closes_execution_id, which is
-- what enforces exact-quantity exits and open-position accounting.
CREATE TABLE IF NOT EXISTS live_executions (
  execution_id UUID PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 16 AND 128),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  cluster TEXT NOT NULL CHECK (cluster = 'mainnet-beta'),
  wallet TEXT NOT NULL CHECK (length(wallet) BETWEEN 32 AND 64),
  venue TEXT NOT NULL CHECK (venue IN ('jupiter', 'pump', 'pumpswap')),
  leg TEXT NOT NULL CHECK (leg IN ('buy', 'sell')),
  pool TEXT NOT NULL CHECK (length(pool) BETWEEN 32 AND 64),
  input_mint TEXT NOT NULL CHECK (length(input_mint) BETWEEN 32 AND 64),
  output_mint TEXT NOT NULL CHECK (length(output_mint) BETWEEN 32 AND 64),
  input_amount_raw NUMERIC(20,0) NOT NULL CHECK (input_amount_raw > 0),
  minimum_output_raw NUMERIC(20,0) NOT NULL CHECK (minimum_output_raw > 0),
  closes_execution_id UUID REFERENCES live_executions(execution_id),
  status TEXT NOT NULL CHECK (status IN ('planned','signed','simulated','broadcast','finalized','reconciled','failed','unknown')),
  unsigned_transaction_sha256 TEXT CHECK (unsigned_transaction_sha256 IS NULL OR length(unsigned_transaction_sha256)=64),
  signed_transaction_sha256 TEXT CHECK (signed_transaction_sha256 IS NULL OR length(signed_transaction_sha256)=64),
  signature TEXT UNIQUE,
  request_evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
  final_evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
  failure_code TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finalized_at TIMESTAMPTZ,
  reconciled_at TIMESTAMPTZ,
  CHECK (input_mint <> output_mint),
  CHECK (leg <> 'sell' OR closes_execution_id IS NOT NULL),
  CHECK (failure_code IS NULL OR length(failure_code) BETWEEN 1 AND 96)
);
CREATE INDEX IF NOT EXISTS live_executions_status_idx ON live_executions(status,updated_at);
CREATE INDEX IF NOT EXISTS live_executions_account_idx ON live_executions(account_id,reconciled_at DESC);
CREATE INDEX IF NOT EXISTS live_executions_closes_idx ON live_executions(closes_execution_id);
CREATE TABLE IF NOT EXISTS live_execution_events (
  event_id BIGSERIAL PRIMARY KEY,
  execution_id UUID NOT NULL REFERENCES live_executions(execution_id),
  event_hash TEXT NOT NULL CHECK (length(event_hash)=64),
  event_type TEXT NOT NULL CHECK (event_type IN ('plan_reserved','gate_passed','turnkey_signed','dual_simulation_passed','broadcast_accepted','provider_finalized','balances_reconciled','execution_failed','recovery_observed','gate_denied')),
  provider TEXT NOT NULL DEFAULT 'local' CHECK (length(provider) BETWEEN 1 AND 64),
  signature TEXT,
  slot BIGINT CHECK (slot IS NULL OR slot > 0),
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (execution_id,event_hash)
);
CREATE OR REPLACE FUNCTION reject_live_execution_event_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'live_execution_events_are_append_only'; END; $$;
DROP TRIGGER IF EXISTS live_execution_events_immutable ON live_execution_events;
CREATE TRIGGER live_execution_events_immutable BEFORE UPDATE OR DELETE ON live_execution_events FOR EACH ROW EXECUTE FUNCTION reject_live_execution_event_mutation();
