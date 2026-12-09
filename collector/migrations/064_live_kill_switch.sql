-- Global LIVE kill switch (audit 2026-12-09 §6 F1).
--
-- A single durable latch that halts LIVE entries immediately, even mid-cycle.
-- Engaging it disarms every live_execution_controls row and freezes every
-- paper account (the only trading loop that exists today), so the Rust paper
-- daemon stops evaluating entries on its next cycle read. Releasing the
-- switch does NOT unfreeze paper accounts and does NOT re-arm live controls:
-- resuming needs the existing audited paths (operator unpause / risk review
-- for paper accounts; a separately audited arming path for LIVE, not yet
-- implemented). Every transition is appended to live_kill_switch_events.
-- The switch defaults to released; nothing here arms LIVE.
CREATE TABLE IF NOT EXISTS live_kill_switch (
  switch_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (switch_id = 1),
  engaged BOOLEAN NOT NULL DEFAULT FALSE,
  engaged_at TIMESTAMPTZ,
  engaged_by TEXT,
  reason TEXT,
  released_at TIMESTAMPTZ,
  released_by TEXT,
  release_reason TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (engaged = (engaged_at IS NOT NULL)),
  CHECK (engaged = (engaged_by IS NOT NULL)),
  CHECK (engaged = (reason IS NOT NULL)),
  CHECK ((NOT engaged) OR (released_at IS NULL AND released_by IS NULL AND release_reason IS NULL))
);
INSERT INTO live_kill_switch(switch_id) VALUES(1) ON CONFLICT(switch_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS live_kill_switch_events (
  event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_type TEXT NOT NULL CHECK (event_type IN ('engaged', 'released')),
  operator_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS live_kill_switch_events_created_idx
  ON live_kill_switch_events(created_at DESC);
