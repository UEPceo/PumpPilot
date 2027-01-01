-- Perps shadow: bounded calibration cohorts (operator order
-- 2027-01-01 18:21 CET: "Lanza la segunda calibracion de perps
-- con la estrategia adaptada"; pre-registration in
-- docs/PERPS_CALIBRATION_2_2027-01-01.md).
--
-- Two mechanical columns on the mode row; no rule lives in
-- this file:
--
-- * `cohort_started_at` (NULL = no bounded cohort, the legacy
--   behaviour): when set, a calibration cohort is running from
--   that instant. A position belongs to the cohort iff its
--   entry_time >= cohort_started_at; positions opened before it
--   (e.g. the one inherited from the first calibration) keep
--   belonging to the earlier sample even when they seal after
--   the cohort starts. While a cohort is active the domain kill
--   switch reads the COHORT's realized sum (outcomes with
--   entry_time >= cohort_started_at), so the pre-registered
--   250 USD cap applies to the cohort itself instead of being
--   part-spent by the previous calibration's realized total.
--
-- * `cohort_max_entries` (NULL = unbounded): the cohort's
--   pre-registered entry budget (100 for the second
--   calibration). When the cohort's entry count (sealed cohort
--   outcomes + open cohort positions) reaches it, the cycle
--   stops evaluating entries and only carries/seals the open
--   book -- the same carry-only shape as entries_enabled=FALSE,
--   reached by counting instead of by an operator flip.
--
-- What deliberately does NOT change: every domain cap
-- (max_open_positions, max_aggregate_notional_usd,
-- max_realized_loss_usd, margins, leverages), the section 5.3
-- gate, the promotion gates, and shadow_authorizes pinned
-- FALSE. With both columns NULL every query and gate behaves
-- exactly as before this migration.

ALTER TABLE perps_shadow_mode
  ADD COLUMN IF NOT EXISTS cohort_started_at
    TIMESTAMP WITH TIME ZONE;

ALTER TABLE perps_shadow_mode
  ADD COLUMN IF NOT EXISTS cohort_max_entries INTEGER;
