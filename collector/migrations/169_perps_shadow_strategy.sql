-- Perps shadow strategy runtime (design spec section 5/7 phase P3
-- mechanics, run in shadow on P1-collected data; operator scope
-- expansion 2026-12-28 22:16 CET: implement the perps strategy, its
-- actuation paths and everything needed for the bot to work toward
-- verifiable net profitability in perps).
--
-- What this is: a simulation ledger over data our own collector
-- sampled (migration 168). Signals are computed from collected
-- funding/OI/book/premium series, fills are simulated against
-- collected snapshots with venue costs (taker fees, hourly funding
-- actually collected, book-derived slippage), positions are carried
-- by a local risk mirror of Hyperliquid's isolated-margin math, and
-- every closed position seals a net outcome in the section 5.4
-- shape. There are no orders, no keys and no venue interaction in
-- this domain: the runtime reads only the perps_* tables.
--
-- What this is not: an authorization path. Positions and outcomes
-- carry shadow_authorizes pinned FALSE by CHECK, exactly like the
-- graduated shadow; nothing anywhere reads these tables to
-- authorize anything, and execution_ready stays false. Promotion
-- out of shadow is an evidence decision under the promotion
-- framework in the spec addendum, never a flag flip alone.
--
-- * perps_shadow_mode -- singleton control + the domain's own risk
--   caps (spec 5.3): paper equity, margin per position, leverage
--   (default 1x, research ceiling 3x enforced by CHECK), max open
--   positions, max aggregate notional, max realized shadow loss
--   (the domain kill switch: the loop disables the row itself when
--   the realized loss reaches the cap). Seeded DISABLED.
-- * perps_shadow_positions -- open simulated positions with the
--   full entry evidence (features + fee state pin) and the live
--   risk-mirror state (cumulative funding, min margin ratio, min
--   distance to liquidation, buffer breach flag).
-- * perps_shadow_outcomes -- sealed outcomes (spec 5.4): one row
--   per closed position, immutable in spirit (the runtime never
--   updates them), with liquidation as its own outcome class.

CREATE TABLE IF NOT EXISTS perps_shadow_mode (
  id SMALLINT PRIMARY KEY CHECK (id = 1),
  enabled BOOLEAN NOT NULL DEFAULT FALSE,
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue IN ('hyperliquid')),
  paper_equity_usd NUMERIC(20, 2) NOT NULL DEFAULT 10000
    CHECK (paper_equity_usd > 0),
  margin_per_position_usd NUMERIC(20, 2) NOT NULL DEFAULT 250
    CHECK (margin_per_position_usd > 0),
  leverage INTEGER NOT NULL DEFAULT 1
    CHECK (leverage BETWEEN 1 AND 3),
  max_open_positions INTEGER NOT NULL DEFAULT 4
    CHECK (max_open_positions BETWEEN 1 AND 16),
  max_aggregate_notional_usd NUMERIC(20, 2) NOT NULL DEFAULT 3000
    CHECK (max_aggregate_notional_usd > 0),
  max_realized_loss_usd NUMERIC(20, 2) NOT NULL DEFAULT 250
    CHECK (max_realized_loss_usd > 0),
  started_at TIMESTAMPTZ,
  disabled_at TIMESTAMPTZ,
  disabled_reason TEXT
    CHECK (disabled_reason IS NULL OR length(disabled_reason) BETWEEN 1 AND 280),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((NOT enabled) OR (started_at IS NOT NULL)),
  CHECK (margin_per_position_usd * leverage
         <= max_aggregate_notional_usd)
);

INSERT INTO perps_shadow_mode (id, enabled)
VALUES (1, FALSE)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS perps_shadow_positions (
  position_id BIGSERIAL PRIMARY KEY,
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue = 'hyperliquid'),
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  strategy TEXT NOT NULL
    CHECK (strategy IN ('premium_reversion', 'funding_contrarian',
                        'momentum_control')),
  asset TEXT NOT NULL CHECK (length(asset) BETWEEN 1 AND 32),
  side TEXT NOT NULL CHECK (side IN ('long', 'short')),
  leverage INTEGER NOT NULL CHECK (leverage BETWEEN 1 AND 3),
  margin_mode TEXT NOT NULL DEFAULT 'isolated'
    CHECK (margin_mode = 'isolated'),
  margin_usd NUMERIC(24, 8) NOT NULL CHECK (margin_usd > 0),
  size NUMERIC(28, 10) NOT NULL CHECK (size > 0),
  entry_time TIMESTAMPTZ NOT NULL,
  entry_price NUMERIC(28, 10) NOT NULL CHECK (entry_price > 0),
  entry_mark_px NUMERIC(28, 10) NOT NULL CHECK (entry_mark_px > 0),
  entry_fee_usd NUMERIC(24, 8) NOT NULL CHECK (entry_fee_usd >= 0),
  entry_slippage_bps NUMERIC(18, 6) NOT NULL CHECK (entry_slippage_bps >= 0),
  stop_price NUMERIC(28, 10) CHECK (stop_price IS NULL OR stop_price > 0),
  max_hold_until TIMESTAMPTZ NOT NULL,
  funding_paid_usd NUMERIC(24, 8) NOT NULL DEFAULT 0,
  funding_hours_applied INTEGER NOT NULL DEFAULT 0
    CHECK (funding_hours_applied >= 0),
  min_margin_ratio NUMERIC(18, 8),
  min_dist_liq_pct NUMERIC(18, 8),
  buffer_breached BOOLEAN NOT NULL DEFAULT FALSE,
  features JSONB NOT NULL DEFAULT '{}'::jsonb,
  fee_state JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (venue, asset, strategy)
);

CREATE TABLE IF NOT EXISTS perps_shadow_outcomes (
  outcome_id BIGSERIAL PRIMARY KEY,
  -- The id of the transient position row this outcome sealed. NOT a
  -- foreign key: sealing deletes the position row, and the sealed
  -- outcome (the evidence) must survive that delete unchanged.
  position_id BIGINT NOT NULL UNIQUE,
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue = 'hyperliquid'),
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  strategy TEXT NOT NULL
    CHECK (strategy IN ('premium_reversion', 'funding_contrarian',
                        'momentum_control')),
  asset TEXT NOT NULL CHECK (length(asset) BETWEEN 1 AND 32),
  side TEXT NOT NULL CHECK (side IN ('long', 'short')),
  leverage INTEGER NOT NULL CHECK (leverage BETWEEN 1 AND 3),
  margin_mode TEXT NOT NULL DEFAULT 'isolated'
    CHECK (margin_mode = 'isolated'),
  margin_usd NUMERIC(24, 8) NOT NULL CHECK (margin_usd > 0),
  size NUMERIC(28, 10) NOT NULL CHECK (size > 0),
  entry_time TIMESTAMPTZ NOT NULL,
  exit_time TIMESTAMPTZ NOT NULL,
  entry_price NUMERIC(28, 10) NOT NULL CHECK (entry_price > 0),
  exit_price NUMERIC(28, 10) NOT NULL CHECK (exit_price > 0),
  gross_pnl_usd NUMERIC(24, 8) NOT NULL,
  entry_fee_usd NUMERIC(24, 8) NOT NULL CHECK (entry_fee_usd >= 0),
  exit_fee_usd NUMERIC(24, 8) NOT NULL CHECK (exit_fee_usd >= 0),
  funding_paid_usd NUMERIC(24, 8) NOT NULL,
  net_pnl_usd NUMERIC(24, 8) NOT NULL,
  net_r NUMERIC(18, 8) NOT NULL,
  exit_reason TEXT NOT NULL CHECK (exit_reason IN (
    'signal_reversed', 'signal_normalized', 'time_stop', 'price_stop',
    'buffer_exit', 'liquidated_book', 'liquidated_backstop',
    'data_gap')),
  outcome_class TEXT NOT NULL CHECK (outcome_class IN (
    'closed', 'liquidated_book', 'liquidated_backstop')),
  min_margin_ratio NUMERIC(18, 8),
  min_dist_liq_pct NUMERIC(18, 8),
  buffer_breached BOOLEAN NOT NULL DEFAULT FALSE,
  features JSONB NOT NULL DEFAULT '{}'::jsonb,
  fee_state JSONB NOT NULL DEFAULT '{}'::jsonb,
  sealed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (exit_time >= entry_time),
  CHECK ((outcome_class = 'closed')
         = (exit_reason NOT IN ('liquidated_book', 'liquidated_backstop')))
);

CREATE INDEX IF NOT EXISTS perps_shadow_outcomes_bucket_idx
  ON perps_shadow_outcomes (strategy, asset, leverage, entry_time);
