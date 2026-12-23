-- Batch 10 (2026-12-23): launch-repair backoff must survive restarts.
-- Before this, every transient cooldown lived in a process-local dict
-- and the unresolved paging path had no cooldown at all, so a poison
-- mint could hold a repair slot and spend free-tier grants every poll
-- forever, and each deploy reset all transient cooldowns at once.
-- Persisted attempt/failure counters + next_attempt_at make the
-- backoff geometric and restart-proof; 'failed' is the terminal state
-- for deterministic failures (reopened only by new evidence in code,
-- never by the mere passage of time). Evidence bar unchanged.
ALTER TABLE launch_repair_progress
  ADD COLUMN IF NOT EXISTS attempt_count INTEGER NOT NULL DEFAULT 0
    CHECK (attempt_count >= 0),
  ADD COLUMN IF NOT EXISTS consecutive_failures INTEGER NOT NULL DEFAULT 0
    CHECK (consecutive_failures >= 0),
  ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS last_attempt_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS failed_reason TEXT;
ALTER TABLE launch_repair_progress
  DROP CONSTRAINT IF EXISTS launch_repair_progress_status_check;
ALTER TABLE launch_repair_progress
  ADD CONSTRAINT launch_repair_progress_status_check
  CHECK (status IN ('paging','origin_reached','exhausted','failed'));
CREATE INDEX IF NOT EXISTS idx_launch_repair_next_attempt
  ON launch_repair_progress (next_attempt_at)
  WHERE status <> 'failed';
