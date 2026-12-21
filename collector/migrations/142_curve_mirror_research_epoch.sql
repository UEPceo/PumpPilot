-- A new CurveMirror research epoch starts at a dual-provider finalized block.
-- Legacy journal rows remain append-only, but are outside the new epoch's mint scope.
ALTER TABLE collector_runtime_trade_event_cursors
  ADD COLUMN IF NOT EXISTS active_epoch_id UUID,
  ADD COLUMN IF NOT EXISTS epoch_anchor_slot BIGINT NOT NULL DEFAULT 0
    CHECK (epoch_anchor_slot >= 0),
  ADD COLUMN IF NOT EXISTS epoch_anchor_blockhash TEXT,
  ADD COLUMN IF NOT EXISTS epoch_mint_scope_policy TEXT NOT NULL DEFAULT 'legacy_unscoped'
    CHECK (epoch_mint_scope_policy IN ('legacy_unscoped','post_anchor_verified_launches')),
  ADD COLUMN IF NOT EXISTS epoch_consumer_authorized BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS epoch_status TEXT NOT NULL DEFAULT 'legacy_invalidated'
    CHECK (epoch_status IN ('legacy_invalidated','active_research','invalidated'));

CREATE TABLE IF NOT EXISTS collector_runtime_trade_event_epochs (
  epoch_id UUID PRIMARY KEY,
  runtime_id TEXT NOT NULL REFERENCES collector_runtime_trade_event_cursors(runtime_id) ON DELETE CASCADE,
  anchor_slot BIGINT NOT NULL CHECK (anchor_slot > 0),
  anchor_blockhash TEXT NOT NULL,
  anchor_evidence_digest TEXT NOT NULL CHECK (length(anchor_evidence_digest)=64),
  anchor_signature_count INTEGER NOT NULL CHECK (anchor_signature_count >= 0),
  anchor_signature_digest TEXT NOT NULL CHECK (length(anchor_signature_digest)=64),
  anchor_pump_transactions JSONB NOT NULL,
  block_provider_ids TEXT[] NOT NULL CHECK (cardinality(block_provider_ids)=2),
  block_operator_ids TEXT[] NOT NULL CHECK (cardinality(block_operator_ids)=2),
  block_endpoint_hosts TEXT[] NOT NULL CHECK (cardinality(block_endpoint_hosts)=2),
  provider_finalized_slots JSONB NOT NULL,
  mint_scope_policy TEXT NOT NULL
    CHECK (mint_scope_policy='post_anchor_verified_launches'),
  consumer_authorized BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (consumer_authorized=FALSE),
  status TEXT NOT NULL DEFAULT 'active_research'
    CHECK (status IN ('active_research','invalidated')),
  snapshot_generation_at_bootstrap BIGINT NOT NULL CHECK (snapshot_generation_at_bootstrap >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  invalidated_at TIMESTAMPTZ,
  invalidation_reason TEXT,
  UNIQUE(runtime_id,anchor_slot,anchor_blockhash)
);

CREATE INDEX IF NOT EXISTS collector_runtime_trade_event_epochs_runtime_status_idx
  ON collector_runtime_trade_event_epochs(runtime_id,status,anchor_slot DESC);

ALTER TABLE collector_runtime_trade_event_cursors
  ADD CONSTRAINT collector_runtime_trade_event_cursor_epoch_fk
  FOREIGN KEY(active_epoch_id) REFERENCES collector_runtime_trade_event_epochs(epoch_id)
  DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE collector_global_finalized_slot_evidence
  DROP CONSTRAINT IF EXISTS collector_global_finalized_slot_evidence_status_check;
ALTER TABLE collector_global_finalized_slot_evidence
  ADD CONSTRAINT collector_global_finalized_slot_evidence_status_check
  CHECK (status IN (
    'enumerated','terminal_decode_gap','complete',
    'provider_disagreement','evidence_conflict','invalidated','trusted_anchor'
  ));

-- No old checkpoint is promoted by this migration. Epoch bootstrap is an
-- explicit authenticated operator action backed by a fresh finalized witness.
