-- Deep launch-repair pagination progress (2026-12-17).
-- Candidate mints routinely have >5,000 transactions, so a bounded
-- 5-page walk from the newest signature never reaches the create.
-- Persist the paging cursor (and the oldest successful signature seen
-- so far) per mint so each poll resumes where the previous one stopped
-- instead of restarting from the newest page and failing closed at the
-- same bound forever. Evidence bar unchanged: only a dual-decoded
-- create promotes completeness to 'complete'.
CREATE TABLE IF NOT EXISTS launch_repair_progress (
  mint TEXT PRIMARY KEY,
  cursor_signature TEXT,
  oldest_signature TEXT,
  oldest_slot BIGINT,
  pages_scanned INTEGER NOT NULL DEFAULT 0 CHECK (pages_scanned >= 0),
  signatures_scanned BIGINT NOT NULL DEFAULT 0 CHECK (signatures_scanned >= 0),
  status TEXT NOT NULL DEFAULT 'paging'
    CHECK (status IN ('paging','origin_reached','exhausted')),
  last_reason TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
