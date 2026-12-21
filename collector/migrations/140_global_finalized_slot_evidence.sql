-- Durable, idempotent evidence for a bounded finalized global slot scan.
-- Rows are research provenance only; this migration does not promote checkpoints.
CREATE TABLE IF NOT EXISTS collector_global_finalized_slot_scans (
  scan_id UUID PRIMARY KEY,
  range_digest TEXT NOT NULL UNIQUE CHECK (length(range_digest)=64),
  anchor_slot BIGINT NOT NULL CHECK (anchor_slot > 0),
  anchor_blockhash TEXT NOT NULL,
  start_slot BIGINT NOT NULL CHECK (start_slot > 0),
  end_slot BIGINT NOT NULL CHECK (end_slot >= start_slot),
  produced_slots BIGINT[] NOT NULL,
  block_provider_ids TEXT[] NOT NULL CHECK (cardinality(block_provider_ids)=2),
  provider_slot_lists JSONB NOT NULL,
  skipped_ranges JSONB NOT NULL DEFAULT '[]'::jsonb,
  status TEXT NOT NULL DEFAULT 'enumerated'
    CHECK (status IN ('enumerated','conflicted','invalidated')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (start_slot=anchor_slot+1)
);

CREATE TABLE IF NOT EXISTS collector_global_finalized_slot_evidence (
  slot BIGINT NOT NULL CHECK (slot > 0),
  blockhash TEXT NOT NULL,
  previous_blockhash TEXT NOT NULL,
  parent_slot BIGINT NOT NULL CHECK (parent_slot >= 0),
  signature_count INTEGER NOT NULL CHECK (signature_count >= 0),
  signature_digest TEXT NOT NULL CHECK (length(signature_digest)=64),
  pump_transactions JSONB NOT NULL,
  block_provider_ids TEXT[] NOT NULL CHECK (cardinality(block_provider_ids)=2),
  decode_provider_ids TEXT[] NOT NULL DEFAULT '{}'::text[],
  terminal_outcomes JSONB NOT NULL DEFAULT '{}'::jsonb,
  evidence_digest TEXT NOT NULL CHECK (length(evidence_digest)=64),
  status TEXT NOT NULL DEFAULT 'enumerated'
    CHECK (status IN (
      'enumerated','terminal_decode_gap','complete',
      'provider_disagreement','evidence_conflict','invalidated'
    )),
  gap_reason TEXT,
  observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(slot,blockhash)
);

CREATE INDEX IF NOT EXISTS collector_global_finalized_slot_status_idx
  ON collector_global_finalized_slot_evidence(status,slot);

CREATE TABLE IF NOT EXISTS collector_global_finalized_slot_skips (
  scan_id UUID NOT NULL REFERENCES collector_global_finalized_slot_scans(scan_id) ON DELETE CASCADE,
  start_slot BIGINT NOT NULL CHECK (start_slot > 0),
  end_slot BIGINT NOT NULL CHECK (end_slot >= start_slot),
  before_slot BIGINT NOT NULL CHECK (before_slot >= 0),
  after_slot BIGINT NOT NULL CHECK (after_slot > before_slot),
  before_blockhash TEXT NOT NULL,
  after_blockhash TEXT NOT NULL,
  PRIMARY KEY(scan_id,start_slot,end_slot),
  CHECK (start_slot=before_slot+1),
  CHECK (end_slot=after_slot-1)
);

-- Supports bounded latest-per-mint snapshot verification against the append-only
-- journal. This is additive and is not used by normal ingestion paths.
CREATE INDEX IF NOT EXISTS collector_runtime_trade_event_journal_mint_latest_idx
  ON collector_runtime_trade_event_journal
    (runtime_id,(event_payload->>'mint'),slot DESC,transaction_index DESC,event_index DESC);
