-- Perps shadow: strategy adaptation to the completed
-- 100-operation calibration (operator orders 2027-01-01:
-- "Deten la sombra de perps: la calibracion de 100 esta
-- completa" and "Vamos a solucionar la estrategia y adaptarla
-- a los resultados de la calibracion"; pre-registration in
-- docs/PERPS_STRATEGY_ADAPTATION_2027-01-01.md).
--
-- Two mechanical changes; no rule lives in this file:
--
-- * perps_shadow_mode gains `entries_enabled` (default TRUE:
--   behaviour is unchanged until an operator flips it). The
--   cycle carries and seals open positions whenever `enabled`
--   is true; entries additionally require `entries_enabled`.
--   This is the durable stopped state of the shadow: flipping
--   `enabled` to FALSE exits the loop and would strand the
--   open book unmanaged, which is why the 2027-01-01 stop was
--   first applied as interim position/notional caps and is
--   completed by this column.
--
-- * The variant axis widens from ('strict', 'aggressive') to
--   ('strict', 'aggressive', 'confirmed', 'guarded'): the
--   adapted arms of the same shadow experiment (F5 confirmed,
--   F3 guarded), each with its own learner bucket under the
--   identical promotion gates. Rows sealed before this
--   migration keep their labels; nothing is rewritten.
--
-- What deliberately does NOT change: every domain cap, the
-- realized-loss kill switch, the section 5.3 gate, and
-- shadow_authorizes pinned FALSE.

ALTER TABLE perps_shadow_mode
  ADD COLUMN IF NOT EXISTS entries_enabled BOOLEAN NOT NULL
    DEFAULT TRUE;

ALTER TABLE perps_shadow_positions
  DROP CONSTRAINT IF EXISTS perps_shadow_positions_variant_check;

ALTER TABLE perps_shadow_positions
  ADD CONSTRAINT perps_shadow_positions_variant_check
    CHECK (variant IN ('strict', 'aggressive', 'confirmed',
                       'guarded'));

ALTER TABLE perps_shadow_outcomes
  DROP CONSTRAINT IF EXISTS perps_shadow_outcomes_variant_check;

ALTER TABLE perps_shadow_outcomes
  ADD CONSTRAINT perps_shadow_outcomes_variant_check
    CHECK (variant IN ('strict', 'aggressive', 'confirmed',
                       'guarded'));
