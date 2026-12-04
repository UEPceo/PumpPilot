-- Durable Devnet-only Orca swap journal. This is separate from PAPER and LIVE ledgers.
CREATE TABLE IF NOT EXISTS devnet_orca_executions (
  execution_id UUID PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 16 AND 128),
  cluster TEXT NOT NULL CHECK (cluster = 'devnet'),
  wallet TEXT NOT NULL CHECK (length(wallet) BETWEEN 32 AND 64),
  pool TEXT NOT NULL CHECK (length(pool) BETWEEN 32 AND 64),
  input_mint TEXT NOT NULL CHECK (length(input_mint) BETWEEN 32 AND 64),
  output_mint TEXT NOT NULL CHECK (length(output_mint) BETWEEN 32 AND 64),
  input_amount_raw NUMERIC(20,0) NOT NULL CHECK (input_amount_raw > 0),
  minimum_output_raw NUMERIC(20,0) NOT NULL CHECK (minimum_output_raw > 0),
  status TEXT NOT NULL CHECK (status IN (
    'planned','signed','simulated','broadcast','finalized','reconciled','failed','unknown'
  )),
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
  CHECK (failure_code IS NULL OR length(failure_code) BETWEEN 1 AND 96)
);

CREATE INDEX IF NOT EXISTS devnet_orca_executions_status_idx
  ON devnet_orca_executions(status, updated_at);

CREATE TABLE IF NOT EXISTS devnet_orca_execution_events (
  event_id BIGSERIAL PRIMARY KEY,
  execution_id UUID NOT NULL REFERENCES devnet_orca_executions(execution_id),
  event_hash TEXT NOT NULL CHECK (length(event_hash)=64),
  event_type TEXT NOT NULL CHECK (event_type IN (
    'plan_reserved','turnkey_signed','dual_simulation_passed','broadcast_accepted',
    'provider_finalized','balances_reconciled','execution_failed','recovery_observed'
  )),
  provider TEXT NOT NULL DEFAULT 'local' CHECK (length(provider) BETWEEN 1 AND 64),
  signature TEXT,
  slot BIGINT CHECK (slot IS NULL OR slot > 0),
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (execution_id, event_hash)
);

CREATE OR REPLACE FUNCTION reject_devnet_orca_event_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'devnet_orca_execution_events_are_append_only';
END;
$$;

DROP TRIGGER IF EXISTS devnet_orca_execution_events_immutable ON devnet_orca_execution_events;
CREATE TRIGGER devnet_orca_execution_events_immutable
  BEFORE UPDATE OR DELETE ON devnet_orca_execution_events
  FOR EACH ROW EXECUTE FUNCTION reject_devnet_orca_event_mutation();
