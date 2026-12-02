-- Preserve independent provider observations even when canonical events are deduplicated.
CREATE TABLE IF NOT EXISTS collector_decoded_event_sources (
  id BIGSERIAL PRIMARY KEY,
  signature TEXT NOT NULL,
  slot BIGINT NOT NULL CHECK (slot >= 0),
  event_index INTEGER NOT NULL CHECK (event_index >= 0),
  program_id TEXT NOT NULL,
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  instruction_name TEXT NOT NULL,
  relation TEXT NOT NULL CHECK (relation IN ('created','bought','sold')),
  actor_wallet TEXT NOT NULL,
  mint TEXT NOT NULL,
  decoder_version TEXT NOT NULL,
  observed_at TIMESTAMPTZ,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  account_map JSONB NOT NULL,
  UNIQUE(provider_id,signature,event_index,program_id)
);
CREATE INDEX IF NOT EXISTS collector_event_sources_signature_idx
  ON collector_decoded_event_sources(signature,event_index,program_id);
CREATE INDEX IF NOT EXISTS collector_event_sources_provider_slot_idx
  ON collector_decoded_event_sources(provider_id,slot);
