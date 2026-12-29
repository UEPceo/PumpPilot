-- Micro-regime degraded mode for provider-pair desync episodes
-- (operator decision 2026-12-29; design in
-- docs/FEED_DESYNC_DEGRADED_MODE.md, bounded micro proposal).
--
-- Why: the measured micro regime (cause slot_dispersion, dispersion
-- 34-49 slots against the 32 bound, seconds-to-minutes long) closes
-- PAPER observation readiness even while one feed is individually
-- healthy and ahead. The operator authorized activating the bounded
-- micro variant of the degraded-mode design: while an episode stays
-- inside the micro envelope (cause slot_dispersion, max dispersion
-- <= 64, total duration <= 10 min, one unique shadow feed for >= 5
-- consecutive cycles, no integrity block on either feed), the pair's
-- observation readiness may be prepared from the single shadow feed.
--
-- What this is not: an evidence or execution authorization path.
-- shadow_authorizes stays pinned FALSE by the migration-170 CHECK:
-- nothing in these columns lets single-feed data satisfy the 2-of-2
-- evidence quorum (candidate evidence, confirmations, mainnet
-- execution evidence, holder quorum all keep requiring both
-- providers). The degraded columns record a readiness-preparation
-- state machine only: whether the mode entered, on which feed, why
-- it exited, and the post-episode reconciliation verdict.
--
-- Entry is at most once per episode: every exit is permanent for
-- that episode (degraded_barred), exactly as the design's exit list
-- prescribes. An episode that leaves the micro envelope
-- (dispersion > 64, duration > 10 min, any integrity block) is
-- reclassified as collapse for degraded purposes and can never
-- enter.

ALTER TABLE provider_desync_episodes
  ADD COLUMN IF NOT EXISTS degraded_active BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS degraded_provider_id TEXT,
  ADD COLUMN IF NOT EXISTS degraded_entered_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS degraded_exited_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS degraded_exit_reason TEXT
    CHECK (degraded_exit_reason IS NULL OR degraded_exit_reason IN (
      'pair_recovered', 'dispersion_over_limit', 'episode_over_duration',
      'shadow_lost', 'shadow_changed', 'shadow_slot_frozen',
      'shadow_integrity_block', 'integrity_block_seen', 'mode_disabled')),
  ADD COLUMN IF NOT EXISTS degraded_barred BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS degraded_barred_reason TEXT
    CHECK (degraded_barred_reason IS NULL OR degraded_barred_reason IN (
      'dispersion_over_limit', 'episode_over_duration',
      'integrity_block_seen', 'shadow_lost', 'shadow_changed',
      'shadow_slot_frozen', 'shadow_integrity_block')),
  ADD COLUMN IF NOT EXISTS degraded_cycles INTEGER NOT NULL DEFAULT 0
    CHECK (degraded_cycles >= 0),
  ADD COLUMN IF NOT EXISTS degraded_shadow_streak INTEGER NOT NULL DEFAULT 0
    CHECK (degraded_shadow_streak >= 0),
  ADD COLUMN IF NOT EXISTS degraded_last_shadow_slot BIGINT,
  ADD COLUMN IF NOT EXISTS degraded_frozen_cycles INTEGER NOT NULL DEFAULT 0
    CHECK (degraded_frozen_cycles >= 0),
  ADD COLUMN IF NOT EXISTS degraded_reconciliation TEXT
    CHECK (degraded_reconciliation IS NULL OR degraded_reconciliation IN (
      'confirmed', 'diverged', 'unprovable')),
  ADD CONSTRAINT provider_desync_episodes_degraded_shape CHECK (
    (degraded_active = FALSE OR (degraded_entered_at IS NOT NULL
                                 AND degraded_provider_id IS NOT NULL))
    AND (degraded_exited_at IS NULL OR degraded_entered_at IS NOT NULL)
    AND (degraded_cycles = 0 OR degraded_entered_at IS NOT NULL));
