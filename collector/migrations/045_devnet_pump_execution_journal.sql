-- Durable Devnet-only Pump/PumpSwap execution journal; isolated from PAPER and LIVE.
CREATE TABLE IF NOT EXISTS devnet_pump_executions (
  execution_id UUID PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 16 AND 128),
  cluster TEXT NOT NULL CHECK (cluster = 'devnet'),
  venue TEXT NOT NULL CHECK (venue IN ('pump','pumpswap')),
  leg TEXT NOT NULL CHECK (leg IN ('buy','sell')),
  wallet TEXT NOT NULL CHECK (length(wallet) BETWEEN 32 AND 64),
  market_address TEXT NOT NULL CHECK (length(market_address) BETWEEN 32 AND 64),
  mint TEXT NOT NULL CHECK (length(mint) BETWEEN 32 AND 64),
  quote_mint TEXT NOT NULL CHECK (length(quote_mint) BETWEEN 32 AND 64),
  input_amount_raw NUMERIC(20,0) NOT NULL CHECK (input_amount_raw > 0),
  minimum_output_raw NUMERIC(20,0) NOT NULL CHECK (minimum_output_raw > 0),
  status TEXT NOT NULL CHECK (status IN (
    'planned','signed','simulated','broadcast','finalized','reconciled','failed','unknown'
  )),
  unsigned_transaction_sha256 TEXT CHECK (unsigned_transaction_sha256 IS NULL OR length(unsigned_transaction_sha256)=64),
  signed_transaction_sha256 TEXT CHECK (signed_transaction_sha256 IS NULL OR length(signed_transaction_sha256)=64),
  signed_transaction_base64 TEXT,
  signature TEXT UNIQUE,
  request_evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
  final_evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
  failure_code TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finalized_at TIMESTAMPTZ,
  reconciled_at TIMESTAMPTZ,
  CHECK (mint <> quote_mint),
  CHECK (failure_code IS NULL OR length(failure_code) BETWEEN 1 AND 96)
);
CREATE INDEX IF NOT EXISTS devnet_pump_executions_status_idx
  ON devnet_pump_executions(status, updated_at);
CREATE TABLE IF NOT EXISTS devnet_pump_execution_events (
  event_id BIGSERIAL PRIMARY KEY,
  execution_id UUID NOT NULL REFERENCES devnet_pump_executions(execution_id),
  event_hash TEXT NOT NULL CHECK (length(event_hash)=64),
  event_type TEXT NOT NULL CHECK (event_type IN (
    'plan_reserved','turnkey_signed','dual_simulation_passed','broadcast_attempted',
    'broadcast_accepted','provider_finalized','balances_reconciled','execution_failed','recovery_observed'
  )),
  provider TEXT NOT NULL DEFAULT 'local' CHECK (length(provider) BETWEEN 1 AND 64),
  signature TEXT,
  slot BIGINT CHECK (slot IS NULL OR slot > 0),
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (execution_id, event_hash)
);
CREATE OR REPLACE FUNCTION reject_devnet_pump_event_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'devnet_pump_execution_events_are_append_only';
END;
$$;
DROP TRIGGER IF EXISTS devnet_pump_execution_events_immutable ON devnet_pump_execution_events;
CREATE TRIGGER devnet_pump_execution_events_immutable
  BEFORE UPDATE OR DELETE ON devnet_pump_execution_events
  FOR EACH ROW EXECUTE FUNCTION reject_devnet_pump_event_mutation();
