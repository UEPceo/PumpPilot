-- PAPER calibration mode (D1). Explicit, DB-backed, bounded entry exemption
-- for uncalibrated edge on research accounts only. The mode is seeded
-- DISABLED; enabling requires an operator UPDATE with a reason (see
-- docs/CALIBRATION_MODE.md). It never touches LIVE: no LIVE path is created
-- here, and the LIVE kill switch / arming state (migrations 065/066) is
-- untouched. Migration 067 is the live execution journal (PR #2, in flight);
-- 068 is the next free number.
CREATE TABLE IF NOT EXISTS paper_calibration_mode (
  id SMALLINT PRIMARY KEY CHECK (id = 1),
  enabled BOOLEAN NOT NULL DEFAULT FALSE,
  enabled_at TIMESTAMPTZ,
  enabled_by TEXT CHECK (enabled_by IS NULL OR length(enabled_by) BETWEEN 1 AND 128),
  enable_reason TEXT CHECK (enable_reason IS NULL OR length(enable_reason) BETWEEN 8 AND 280),
  expires_at TIMESTAMPTZ,
  max_trades INTEGER NOT NULL DEFAULT 30 CHECK (max_trades > 0),
  max_notional_sol NUMERIC(38,18) NOT NULL DEFAULT 1.0 CHECK (max_notional_sol > 0),
  max_loss_sol NUMERIC(38,18) NOT NULL DEFAULT 0.5 CHECK (max_loss_sol > 0),
  trades_opened INTEGER NOT NULL DEFAULT 0 CHECK (trades_opened >= 0),
  notional_opened_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (notional_opened_sol >= 0),
  realized_loss_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (realized_loss_sol >= 0),
  disabled_at TIMESTAMPTZ,
  disabled_reason TEXT CHECK (disabled_reason IS NULL OR length(disabled_reason) BETWEEN 1 AND 280),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((NOT enabled) OR (enabled_at IS NOT NULL AND expires_at IS NOT NULL)),
  CHECK (expires_at IS NULL OR enabled_at IS NULL OR expires_at > enabled_at)
);

INSERT INTO paper_calibration_mode (id, enabled)
VALUES (1, FALSE)
ON CONFLICT (id) DO NOTHING;

-- Every persisted calibration entry is labelled at the ledger boundary.
-- Calibration entries are research-only by construction: the CHECKs below
-- fail closed if a calibration flag ever arrives on a validated decision
-- or position.
ALTER TABLE paper_decisions
  ADD COLUMN IF NOT EXISTS calibration_mode BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE paper_positions
  ADD COLUMN IF NOT EXISTS calibration_mode BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE paper_decisions
  ADD CONSTRAINT paper_decisions_calibration_research_only
  CHECK (NOT calibration_mode OR research_mode);
ALTER TABLE paper_positions
  ADD CONSTRAINT paper_positions_calibration_research_only
  CHECK (NOT calibration_mode OR position_mode = 'research');

-- Preselection observations carry the same label (stage 5 passed via the
-- calibration exemption), even when a later gate demotes the decision to
-- Watch. The walk-forward report reads this column to measure the
-- calibration cohort separately. No research-only CHECK here: an
-- observation may record a calibration exemption on a Watch decision.
ALTER TABLE paper_strategy_observations
  ADD COLUMN IF NOT EXISTS calibration_mode BOOLEAN NOT NULL DEFAULT FALSE;
