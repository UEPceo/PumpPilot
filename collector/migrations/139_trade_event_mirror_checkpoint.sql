-- Versioned, fork-aware checkpoint metadata for the bounded CurveMirror snapshot.
-- Legacy snapshots are deliberately invalid until a verified journal prefix is rebuilt.
ALTER TABLE collector_runtime_trade_event_cursors
  ADD COLUMN IF NOT EXISTS checkpoint_version INTEGER NOT NULL DEFAULT 1
    CHECK (checkpoint_version >= 1),
  ADD COLUMN IF NOT EXISTS snapshot_generation BIGINT NOT NULL DEFAULT 0
    CHECK (snapshot_generation >= 0),
  ADD COLUMN IF NOT EXISTS safe_prefix_slot BIGINT NOT NULL DEFAULT 0
    CHECK (safe_prefix_slot >= 0),
  ADD COLUMN IF NOT EXISTS safe_prefix_transaction_index BIGINT NOT NULL DEFAULT 0
    CHECK (safe_prefix_transaction_index >= 0),
  ADD COLUMN IF NOT EXISTS safe_prefix_event_index INTEGER NOT NULL DEFAULT 0
    CHECK (safe_prefix_event_index >= 0),
  ADD COLUMN IF NOT EXISTS safe_prefix_valid BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS checkpoint_invalidated BOOLEAN NOT NULL DEFAULT TRUE,
  ADD COLUMN IF NOT EXISTS invalidation_reason TEXT NOT NULL DEFAULT 'legacy_checkpoint_requires_verification',
  ADD COLUMN IF NOT EXISTS provider_quorum_state JSONB NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS slot_coverage_state JSONB NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS checkpoint_updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- The old latest-per-mint table has no fork lineage. Never trust a pre-checkpoint snapshot.
UPDATE collector_runtime_trade_event_cursors
SET checkpoint_invalidated=TRUE,
    safe_prefix_valid=FALSE,
    invalidation_reason=COALESCE(invalidation_reason,'legacy_checkpoint_requires_verification'),
    checkpoint_updated_at=now();

CREATE OR REPLACE FUNCTION collector_bump_trade_event_snapshot_generation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE target_runtime TEXT;
BEGIN
  target_runtime := CASE WHEN TG_OP='DELETE' THEN OLD.runtime_id ELSE NEW.runtime_id END;
  UPDATE collector_runtime_trade_event_cursors
  SET snapshot_generation=snapshot_generation+1,
      checkpoint_updated_at=now()
  WHERE runtime_id=target_runtime;
  IF TG_OP='DELETE' THEN RETURN OLD; END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS collector_trade_event_snapshot_generation
  ON collector_runtime_trade_event_mirror_state;
CREATE TRIGGER collector_trade_event_snapshot_generation
AFTER INSERT OR UPDATE OR DELETE ON collector_runtime_trade_event_mirror_state
FOR EACH ROW EXECUTE FUNCTION collector_bump_trade_event_snapshot_generation();
