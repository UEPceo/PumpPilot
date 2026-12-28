-- Perps P1 data foundation (design spec docs/PERPS_MODULE_DESIGN_SPEC.md
-- section 6.2/7, PR #767; operator decision 2026-12-28 21:40 CET to
-- implement the perps module, starting with the read-only collection
-- the P2 research gate depends on).
--
-- The offline P1 research (2026-12-27) proved momentum on majors has
-- no demonstrable net OOS edge (0/288 buckets graduated), so this
-- track does NOT advance to any PAPER operation with momentum. What
-- it needs is its own forward data: the venue serves no free history
-- of open interest, order book or third-party liquidations, so the
-- strategy families designed around them (F4 OI-confirmed momentum,
-- F6 post-liquidation-cascade reversion) are only evaluable on data
-- our own collector samples from now on. This migration is that
-- collector's persistence:
--
-- * perps_collection_mode -- singleton control row, same shape as
--   paper_graduated_shadow_mode. Seeded DISABLED: merging this
--   migration changes nothing at runtime. The collection starts only
--   when the deployment step enables the row (and the
--   COLLECTOR_PERPS_ENABLED env switch registers the loop at all);
--   either control alone stops the collection, and the loop disables
--   the row itself when the venue-liveness gate trips.
-- * perps_asset_snapshots -- one row per asset per context poll:
--   open interest, funding, premium, mark/oracle/mid, day volume,
--   straight from Hyperliquid's metaAndAssetCtxs.
-- * perps_funding_history -- the venue's hourly funding settlements
--   (rate + premium), backfilled and kept complete; this is the
--   funding leg every future perps outcome must reconcile against.
-- * perps_l2_snapshots -- top-of-book and depth aggregates from
--   l2Book polls: best bid/ask, spread, depth and imbalance at
--   +/-10 and +/-25 bps. Aggregates only; raw levels are not stored.
-- * perps_collection_health -- one row per collection cycle with the
--   data-quality verdicts (funding continuity, mark/oracle coherence,
--   snapshot freshness, venue liveness) the P1 -> P2 gate audits.
--
-- Read-only domain: no keys, no orders, no ledger. Nothing anywhere
-- reads these tables on an authorization path; execution_ready for
-- the perps domain stays false (spec section 1).

CREATE TABLE IF NOT EXISTS perps_collection_mode (
  id SMALLINT PRIMARY KEY CHECK (id = 1),
  enabled BOOLEAN NOT NULL DEFAULT FALSE,
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue IN ('hyperliquid')),
  assets TEXT[] NOT NULL DEFAULT ARRAY['BTC','ETH','SOL','HYPE'],
  started_at TIMESTAMPTZ,
  disabled_at TIMESTAMPTZ,
  disabled_reason TEXT
    CHECK (disabled_reason IS NULL OR length(disabled_reason) BETWEEN 1 AND 280),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((NOT enabled) OR (started_at IS NOT NULL)),
  CHECK (cardinality(assets) BETWEEN 1 AND 16)
);

INSERT INTO perps_collection_mode (id, enabled)
VALUES (1, FALSE)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS perps_asset_snapshots (
  snapshot_id BIGSERIAL PRIMARY KEY,
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue = 'hyperliquid'),
  asset TEXT NOT NULL CHECK (length(asset) BETWEEN 1 AND 32),
  observed_at TIMESTAMPTZ NOT NULL,
  funding_rate NUMERIC(24, 12),
  open_interest NUMERIC(28, 8),
  open_interest_usd NUMERIC(28, 8),
  mark_px NUMERIC(28, 10) CHECK (mark_px IS NULL OR mark_px > 0),
  oracle_px NUMERIC(28, 10) CHECK (oracle_px IS NULL OR oracle_px > 0),
  mid_px NUMERIC(28, 10) CHECK (mid_px IS NULL OR mid_px > 0),
  premium NUMERIC(24, 12),
  prev_day_px NUMERIC(28, 10) CHECK (prev_day_px IS NULL OR prev_day_px > 0),
  day_ntl_vlm NUMERIC(28, 8),
  impact_bid_px NUMERIC(28, 10) CHECK (impact_bid_px IS NULL OR impact_bid_px > 0),
  impact_ask_px NUMERIC(28, 10) CHECK (impact_ask_px IS NULL OR impact_ask_px > 0),
  max_leverage INTEGER CHECK (max_leverage IS NULL OR max_leverage BETWEEN 1 AND 100),
  sz_decimals INTEGER CHECK (sz_decimals IS NULL OR sz_decimals BETWEEN 0 AND 12),
  margin_table_id INTEGER,
  collected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (venue, asset, observed_at)
);

CREATE INDEX IF NOT EXISTS perps_asset_snapshots_asset_time_idx
  ON perps_asset_snapshots (asset, observed_at DESC);

CREATE TABLE IF NOT EXISTS perps_funding_history (
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue = 'hyperliquid'),
  asset TEXT NOT NULL CHECK (length(asset) BETWEEN 1 AND 32),
  funding_time TIMESTAMPTZ NOT NULL,
  funding_rate NUMERIC(24, 12) NOT NULL,
  premium NUMERIC(24, 12),
  collected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (venue, asset, funding_time)
);

CREATE TABLE IF NOT EXISTS perps_l2_snapshots (
  l2_id BIGSERIAL PRIMARY KEY,
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue = 'hyperliquid'),
  asset TEXT NOT NULL CHECK (length(asset) BETWEEN 1 AND 32),
  observed_at TIMESTAMPTZ NOT NULL,
  best_bid_px NUMERIC(28, 10) CHECK (best_bid_px IS NULL OR best_bid_px > 0),
  best_ask_px NUMERIC(28, 10) CHECK (best_ask_px IS NULL OR best_ask_px > 0),
  mid_px NUMERIC(28, 10) CHECK (mid_px IS NULL OR mid_px > 0),
  spread_bps NUMERIC(18, 6) CHECK (spread_bps IS NULL OR spread_bps >= 0),
  bid_depth_10bps_usd NUMERIC(28, 8),
  ask_depth_10bps_usd NUMERIC(28, 8),
  bid_depth_25bps_usd NUMERIC(28, 8),
  ask_depth_25bps_usd NUMERIC(28, 8),
  imbalance_25bps NUMERIC(12, 8)
    CHECK (imbalance_25bps IS NULL OR imbalance_25bps BETWEEN -1 AND 1),
  bid_levels INTEGER CHECK (bid_levels IS NULL OR bid_levels >= 0),
  ask_levels INTEGER CHECK (ask_levels IS NULL OR ask_levels >= 0),
  collected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (venue, asset, observed_at)
);

CREATE INDEX IF NOT EXISTS perps_l2_snapshots_asset_time_idx
  ON perps_l2_snapshots (asset, observed_at DESC);

CREATE TABLE IF NOT EXISTS perps_collection_health (
  health_id BIGSERIAL PRIMARY KEY,
  venue TEXT NOT NULL DEFAULT 'hyperliquid'
    CHECK (venue = 'hyperliquid'),
  cycle_started_at TIMESTAMPTZ NOT NULL,
  cycle_finished_at TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ok', 'degraded', 'failed')),
  assets_polled INTEGER NOT NULL CHECK (assets_polled >= 0),
  snapshots_written INTEGER NOT NULL CHECK (snapshots_written >= 0),
  funding_rows_written INTEGER NOT NULL CHECK (funding_rows_written >= 0),
  l2_written INTEGER NOT NULL CHECK (l2_written >= 0),
  funding_gap_assets TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
  coherence_max_dev_bps NUMERIC(18, 6),
  venue_liveness_ok BOOLEAN NOT NULL DEFAULT TRUE,
  detail JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (cycle_finished_at >= cycle_started_at)
);

CREATE INDEX IF NOT EXISTS perps_collection_health_time_idx
  ON perps_collection_health (cycle_started_at DESC);
