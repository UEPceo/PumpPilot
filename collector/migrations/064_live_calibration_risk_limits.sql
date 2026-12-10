-- LIVE calibration risk limits (USD), approved by the user 2026-12-09.
--
-- Two months of LIVE calibration, $50-$100 initial capital, moderate-aggressive
-- appetite. The approved numbers (fractions of initial capital; USD at the
-- $100 design point) are:
--   per-trade notional               10%  ($10.00 at $100, $5.00 at $50)
--   max open positions               1    (same real maximum as PAPER, PR #373)
--   max aggregate open exposure      10%  ($10.00 / $5.00)
--   open exposure per bucket         10%  ($10.00 / $5.00)
--   cumulative realized loss/bucket  20%  ($20.00 / $10.00)
--   daily loss limit                 10%  ($10.00 / $5.00)
--   total loss limit (automatic halt) 50% ($50.00 / $25.00)
--   calibration window               60 days
-- Full reasoning lives in docs/LIVE_CALIBRATION_RISK.md and in the Rust gate
-- (engine/src/live_risk.rs), which mirrors these limits.
--
-- Enforcement is two-layer and fail-closed:
--   1. The Rust gate (engine/src/live_risk.rs) decides before an entry.
--   2. This schema is authoritative for persisted state: collector/live_risk.py
--      re-validates every open under the account-row lock and owns the halt
--      latch. No row here means no entries: risk state is created only by the
--      explicit operator `initialize` step, never automatically.
--
-- The total-loss halt is a latch: only an explicit operator re-arm with a
-- recorded reason clears it (collector/live_risk.py `rearm_live_risk`), and
-- re-arming re-baselines the loss limits at the realized loss to date. The
-- halt deliberately does NOT rewrite live_execution_controls.mode: that row
-- owns the arming audit (armed_by_user/armed_at), and clearing it would
-- destroy the arming record. The entry gate requires mode='armed' AND
-- halted=FALSE, so a halted account cannot trade however its mode reads.
-- Nothing here arms LIVE, signs, broadcasts, or moves funds. PAPER limits
-- are untouched.

CREATE TABLE IF NOT EXISTS live_calibration_risk_state (
  account_id UUID PRIMARY KEY REFERENCES paper_accounts(account_id),
  -- Policy: fixed at initialize time by the operator, inside the approved range.
  initial_capital_usd NUMERIC(12,2) NOT NULL
    CHECK (initial_capital_usd >= 50 AND initial_capital_usd <= 100),
  max_trade_notional_usd NUMERIC(12,2) NOT NULL CHECK (max_trade_notional_usd > 0),
  max_open_positions INTEGER NOT NULL DEFAULT 1 CHECK (max_open_positions >= 1),
  max_aggregate_exposure_usd NUMERIC(12,2) NOT NULL CHECK (max_aggregate_exposure_usd > 0),
  max_bucket_open_exposure_usd NUMERIC(12,2) NOT NULL CHECK (max_bucket_open_exposure_usd > 0),
  max_bucket_realized_loss_usd NUMERIC(12,2) NOT NULL CHECK (max_bucket_realized_loss_usd > 0),
  daily_loss_limit_usd NUMERIC(12,2) NOT NULL CHECK (daily_loss_limit_usd > 0),
  total_loss_limit_usd NUMERIC(12,2) NOT NULL CHECK (total_loss_limit_usd > 0),
  calibration_window_days INTEGER NOT NULL
    CHECK (calibration_window_days >= 1 AND calibration_window_days <= 90),
  calibration_started_at TIMESTAMPTZ NOT NULL,
  -- State: cumulative realized PnL is the permanent record and is never reset.
  realized_net_pnl_usd NUMERIC(14,2) NOT NULL DEFAULT 0,
  -- Loss limits are measured against this baseline; only a re-arm moves it.
  loss_baseline_usd NUMERIC(14,2) NOT NULL DEFAULT 0,
  realized_net_pnl_usd_day NUMERIC(14,2) NOT NULL DEFAULT 0,
  pnl_day DATE,
  closed_trades INTEGER NOT NULL DEFAULT 0 CHECK (closed_trades >= 0),
  -- Total-loss latch. The only halt reason is the total-loss limit: the
  -- daily block clears at the next UTC day and the bucket block clears on
  -- re-arm, so neither needs a latch column.
  halted BOOLEAN NOT NULL DEFAULT FALSE,
  halt_reason TEXT CHECK (halt_reason IS NULL OR halt_reason = 'total_loss_limit'),
  halted_at TIMESTAMPTZ,
  rearmed_by TEXT,
  rearmed_at TIMESTAMPTZ,
  rearm_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (max_trade_notional_usd <= max_aggregate_exposure_usd),
  CHECK (max_bucket_open_exposure_usd <= max_aggregate_exposure_usd),
  CHECK (daily_loss_limit_usd <= total_loss_limit_usd),
  CHECK (max_bucket_realized_loss_usd <= total_loss_limit_usd),
  CHECK ((halted AND halt_reason IS NOT NULL AND halted_at IS NOT NULL)
      OR (NOT halted AND halt_reason IS NULL AND halted_at IS NULL))
);

COMMENT ON TABLE live_calibration_risk_state IS
  'LIVE calibration risk policy + state per account (USD). No row means no LIVE entries. The total-loss halt latch lives here; only an explicit operator re-arm clears it.';
COMMENT ON COLUMN live_calibration_risk_state.realized_net_pnl_usd IS
  'Cumulative realized net PnL (net of all measured costs). Never reset; re-arm re-baselines loss_baseline_usd instead.';
COMMENT ON COLUMN live_calibration_risk_state.loss_baseline_usd IS
  'Realized PnL at the last (re-)baseline. The total-loss limit applies to further losses below this value.';

-- Cumulative realized *loss* per learner bucket (positive = lost). Wins do
-- not reduce it; only a re-arm resets it. Open exposure per bucket is
-- derived from live_calibration_positions, never stored separately.
CREATE TABLE IF NOT EXISTS live_calibration_bucket_state (
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  bucket TEXT NOT NULL CHECK (length(bucket) BETWEEN 1 AND 128),
  realized_loss_usd NUMERIC(14,2) NOT NULL DEFAULT 0 CHECK (realized_loss_usd >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (account_id, bucket)
);

COMMENT ON TABLE live_calibration_bucket_state IS
  'Per-bucket cumulative realized loss for LIVE calibration. A bucket at or above max_bucket_realized_loss_usd stops being funded.';

-- Open LIVE calibration positions. The single source of truth for open
-- exposure: the entry gate counts open rows here, it never trusts a
-- caller-supplied exposure figure.
CREATE TABLE IF NOT EXISTS live_calibration_positions (
  position_id TEXT PRIMARY KEY CHECK (length(position_id) BETWEEN 1 AND 128),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  bucket TEXT NOT NULL CHECK (length(bucket) BETWEEN 1 AND 128),
  notional_usd NUMERIC(12,2) NOT NULL CHECK (notional_usd > 0),
  status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
  realized_net_pnl_usd NUMERIC(14,2),
  idempotency_key TEXT NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 1 AND 128),
  opened_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  closed_at TIMESTAMPTZ,
  CHECK ((status = 'closed') = (realized_net_pnl_usd IS NOT NULL AND closed_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS live_calibration_positions_account_idx
  ON live_calibration_positions(account_id, status, opened_at DESC);

-- Append-only audit trail for LIVE calibration risk decisions. Close
-- idempotency keys are unique here so a retried close replays the stored
-- outcome instead of double-counting realized PnL.
CREATE TABLE IF NOT EXISTS live_calibration_risk_events (
  event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  event_type TEXT NOT NULL CHECK (event_type IN (
    'initialized', 'position_opened', 'position_closed',
    'daily_loss_limit_hit', 'bucket_loss_limit_hit', 'total_loss_halt', 'rearmed'
  )),
  operator TEXT,
  reason TEXT,
  amount_usd NUMERIC(14,2),
  bucket TEXT,
  position_id TEXT,
  idempotency_key TEXT UNIQUE CHECK (idempotency_key IS NULL OR length(idempotency_key) BETWEEN 1 AND 128),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS live_calibration_risk_events_account_idx
  ON live_calibration_risk_events(account_id, created_at DESC);
