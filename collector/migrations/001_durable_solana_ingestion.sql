-- Durable ingestion boundary. Apply with a migration runner before starting worker.
-- Raw provider notifications are committed before any transaction lookup or decode.
CREATE TABLE IF NOT EXISTS collector_raw_notifications (
  id BIGSERIAL PRIMARY KEY,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL CHECK (slot >= 0),
  program_id TEXT NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  decode_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (decode_status IN ('pending','decoded','no_matching_instruction','failed_transaction','transaction_unavailable','decode_error')),
  decoder_version TEXT,
  raw_payload JSONB NOT NULL,
  UNIQUE(provider_id, signature, program_id)
);
CREATE INDEX IF NOT EXISTS collector_raw_slot_idx ON collector_raw_notifications(slot);
CREATE INDEX IF NOT EXISTS collector_raw_signature_idx ON collector_raw_notifications(signature);
CREATE INDEX IF NOT EXISTS collector_raw_pending_idx ON collector_raw_notifications(decode_status, received_at)
  WHERE decode_status IN ('pending','transaction_unavailable','decode_error');

CREATE TABLE IF NOT EXISTS collector_decoded_events (
  id BIGSERIAL PRIMARY KEY,
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL CHECK (slot >= 0),
  event_index INTEGER NOT NULL CHECK (event_index >= 0),
  program_id TEXT NOT NULL,
  instruction_name TEXT NOT NULL,
  relation TEXT NOT NULL CHECK (relation IN ('created','bought','sold')),
  actor_wallet TEXT NOT NULL,
  mint TEXT NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  observed_at TIMESTAMPTZ,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  decoder_version TEXT NOT NULL,
  account_map JSONB NOT NULL,
  UNIQUE(signature, event_index, program_id)
);
CREATE INDEX IF NOT EXISTS collector_decoded_wallet_time_idx ON collector_decoded_events(actor_wallet, observed_at DESC);
CREATE INDEX IF NOT EXISTS collector_decoded_mint_time_idx ON collector_decoded_events(mint, observed_at DESC);
CREATE INDEX IF NOT EXISTS collector_decoded_slot_idx ON collector_decoded_events(slot, event_index);

-- This checkpoint is provider-specific; a slot seen by one source is not proof
-- that a second source has complete coverage.
CREATE TABLE IF NOT EXISTS collector_provider_checkpoints (
  provider_id TEXT PRIMARY KEY REFERENCES collector_feeds(provider_id),
  latest_seen_slot BIGINT NOT NULL DEFAULT 0,
  last_notification_at TIMESTAMPTZ,
  last_reconciled_slot BIGINT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
