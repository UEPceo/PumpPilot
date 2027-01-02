-- LR-B anticipatory launch pre-repair log (pre-registered
-- 2027-01-02, daily-work measurement
-- spot-launch-repair-medicion-2027-01-02).
--
-- The main launch-repair path spends its whole budget paging a
-- dozen "monster" mints (122k-993k signatures) that never
-- complete, while the cheap class -- young mints whose create is
-- already decoded, so the zero-page shortcut can complete the
-- launch immediately -- waits behind every mature candidate.
-- LR-B pre-repairs at most one such young mint per hour, only in
-- polls where a repair slot's capacity would otherwise be lost,
-- so a young mint that later matures or heats up already has a
-- complete launch instead of joining the monster queue then.
--
-- Attribution must stay separate from the main path and from the
-- simultaneity-claim lever (deployed the same morning): coverage
-- terminal rows belong to the claim lever, launch finalisations
-- on young mints to LR-B. This table is that separation. One row
-- per LR-B attempt, written BEFORE the attempt runs (a row with
-- outcome_reason NULL marks an attempt interrupted by a crash or
-- deploy), one attempt per mint ever (PRIMARY KEY), and the
-- persisted max(attempted_at) is what enforces the hourly cap
-- across restarts. An LR-B completion additionally writes
-- last_reason='complete_launch_lr_b' in launch_repair_progress,
-- never 'complete_launch', so main-path finalisation counts are
-- untouched. pages_scanned records the pages the attempt actually
-- consumed (0 by construction; any deviation stays visible).
CREATE TABLE IF NOT EXISTS launch_repair_lr_b_attempts (
  mint TEXT PRIMARY KEY,
  attempted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  candles_1m_count INTEGER NOT NULL,
  buys_m5 DOUBLE PRECISION,
  outcome_reason TEXT,
  completed BOOLEAN NOT NULL DEFAULT FALSE,
  pages_scanned INTEGER NOT NULL DEFAULT 0 CHECK (pages_scanned >= 0)
);
