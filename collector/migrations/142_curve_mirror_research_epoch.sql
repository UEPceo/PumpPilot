-- A new CurveMirror research epoch starts at a dual-provider finalized block.
-- Legacy journal rows remain append-only, but are outside the new epoch's mint scope.
ALTER TABLE collector_runtime_trade_event_cursors
  ADD COLUMN IF NOT EXISTS active_epoch_id UUID,
  ADD COLUMN IF NOT EXISTS epoch_anchor_slot BIGINT NOT NULL DEFAULT 0
    CHECK (epoch_anchor_slot >= 0),
  ADD COLUMN IF NOT EXISTS epoch_anchor_blockhash TEXT,
  ADD COLUMN IF NOT EXISTS epoch_mint_scope_policy TEXT NOT NULL DEFAULT 'legacy_unscoped'
    CHECK (epoch_mint_scope_policy IN ('legacy_unscoped','post_anchor_verified_launches')),
  ADD COLUMN IF NOT EXISTS epoch_consumer_authorized BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (epoch_consumer_authorized=FALSE),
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

-- Snapshot eligibility depends on launch creation provenance and finalized
-- dual-provider decode completion. Mutations to those facts must fence paged
-- snapshot restore even when the mirror-state rows themselves do not change.
CREATE OR REPLACE FUNCTION collector_bump_trade_event_epoch_scope_generation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE evidence_slot BIGINT;
BEGIN
  IF TG_TABLE_NAME='token_launches' THEN
    IF TG_OP='DELETE' THEN
      evidence_slot := OLD.created_slot;
    ELSIF TG_OP='UPDATE' THEN
      evidence_slot := GREATEST(COALESCE(OLD.created_slot,0),COALESCE(NEW.created_slot,0));
    ELSE
      evidence_slot := NEW.created_slot;
    END IF;
  ELSIF TG_TABLE_NAME='collector_decoded_events' THEN
    IF TG_OP='DELETE' THEN
      evidence_slot := OLD.slot;
    ELSIF TG_OP='UPDATE' THEN
      evidence_slot := GREATEST(COALESCE(OLD.slot,0),COALESCE(NEW.slot,0));
    ELSE
      evidence_slot := NEW.slot;
    END IF;
  ELSE
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
  END IF;

  IF evidence_slot IS NOT NULL AND evidence_slot > 0 THEN
    UPDATE collector_runtime_trade_event_cursors
    SET snapshot_generation=snapshot_generation+1,
        checkpoint_updated_at=now()
    WHERE active_epoch_id IS NOT NULL
      AND epoch_status='active_research'
      AND epoch_anchor_slot < evidence_slot;
  END IF;
  IF TG_OP='DELETE' THEN RETURN OLD; END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS collector_trade_event_epoch_launch_scope_insert
  ON token_launches;
CREATE TRIGGER collector_trade_event_epoch_launch_scope_insert
AFTER INSERT ON token_launches
FOR EACH ROW EXECUTE FUNCTION collector_bump_trade_event_epoch_scope_generation();

DROP TRIGGER IF EXISTS collector_trade_event_epoch_launch_scope_update
  ON token_launches;
CREATE TRIGGER collector_trade_event_epoch_launch_scope_update
AFTER UPDATE OF created_slot,completeness,program_id ON token_launches
FOR EACH ROW
WHEN (OLD.created_slot IS DISTINCT FROM NEW.created_slot
      OR OLD.completeness IS DISTINCT FROM NEW.completeness
      OR OLD.program_id IS DISTINCT FROM NEW.program_id)
EXECUTE FUNCTION collector_bump_trade_event_epoch_scope_generation();

CREATE TRIGGER collector_trade_event_epoch_launch_scope_delete
AFTER DELETE ON token_launches
FOR EACH ROW EXECUTE FUNCTION collector_bump_trade_event_epoch_scope_generation();

DROP TRIGGER IF EXISTS collector_trade_event_epoch_create_decode_generation
  ON collector_decoded_events;
CREATE TRIGGER collector_trade_event_epoch_create_decode_generation
AFTER INSERT ON collector_decoded_events
FOR EACH ROW
WHEN (NEW.relation='created')
EXECUTE FUNCTION collector_bump_trade_event_epoch_scope_generation();

DROP TRIGGER IF EXISTS collector_trade_event_epoch_create_decode_update_generation
  ON collector_decoded_events;
CREATE TRIGGER collector_trade_event_epoch_create_decode_update_generation
AFTER UPDATE OF mint,slot,relation,program_id ON collector_decoded_events
FOR EACH ROW
WHEN (OLD.relation='created' OR NEW.relation='created')
EXECUTE FUNCTION collector_bump_trade_event_epoch_scope_generation();

CREATE TRIGGER collector_trade_event_epoch_create_decode_delete_generation
AFTER DELETE ON collector_decoded_events
FOR EACH ROW
WHEN (OLD.relation='created')
EXECUTE FUNCTION collector_bump_trade_event_epoch_scope_generation();
