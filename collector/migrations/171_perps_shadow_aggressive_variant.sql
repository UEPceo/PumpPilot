-- Perps shadow: pre-registered aggressive variant arm (operator
-- order 2026-12-29 01:09 CET: "agresivo en perps, pero sin
-- sacrificar rentabilidad"; spec addendum 2026-12-29).
--
-- The variant is a second, separately-bucketed arm of the SAME
-- shadow experiment, never a replacement of the strict baseline:
--
-- * perps_shadow_mode gains the variant's own switch and leverage
--   tier (aggressive_enabled seeded FALSE -- activation is a
--   separate, verified step, exactly like the domain's other
--   switches; aggressive_leverage defaults to 2x, inside the
--   existing 1..3 research ceiling enforced by CHECK).
-- * positions and outcomes gain a `variant` axis ('strict' |
--   'aggressive', default 'strict': every row sealed before this
--   migration IS the strict baseline). The learner bucket becomes
--   strategy | variant | asset | vol_regime | leverage, so the
--   aggressive arm accrues its own cohort and is compared against
--   the baseline under the identical promotion gates.
-- * the one-open-position uniqueness widens to
--   (venue, asset, strategy, variant): the two arms may coexist in
--   the same market as two arms of one experiment.
--
-- What deliberately does NOT change: every domain cap stays shared
-- and identical (max open positions, max aggregate notional, the
-- realized-loss kill switch sums BOTH arms -- the variant has no
-- ruin budget of its own), the section 5.3 distance-to-liquidation
-- gate is untouched, and shadow_authorizes stays pinned FALSE.
-- No orders, no keys, no venue interaction: this is still the
-- shadow ledger of migration 169 over collected data.

ALTER TABLE perps_shadow_mode
  ADD COLUMN IF NOT EXISTS aggressive_enabled BOOLEAN NOT NULL
    DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS aggressive_leverage INTEGER NOT NULL
    DEFAULT 2 CHECK (aggressive_leverage BETWEEN 1 AND 3);

ALTER TABLE perps_shadow_positions
  ADD COLUMN IF NOT EXISTS variant TEXT NOT NULL DEFAULT 'strict'
    CHECK (variant IN ('strict', 'aggressive'));

ALTER TABLE perps_shadow_positions
  DROP CONSTRAINT IF EXISTS perps_shadow_positions_venue_asset_strategy_key;

ALTER TABLE perps_shadow_positions
  ADD CONSTRAINT perps_shadow_positions_venue_asset_strategy_variant_key
    UNIQUE (venue, asset, strategy, variant);

ALTER TABLE perps_shadow_outcomes
  ADD COLUMN IF NOT EXISTS variant TEXT NOT NULL DEFAULT 'strict'
    CHECK (variant IN ('strict', 'aggressive'));

DROP INDEX IF EXISTS perps_shadow_outcomes_bucket_idx;

CREATE INDEX IF NOT EXISTS perps_shadow_outcomes_bucket_idx
  ON perps_shadow_outcomes (strategy, variant, asset, leverage,
                            entry_time);
