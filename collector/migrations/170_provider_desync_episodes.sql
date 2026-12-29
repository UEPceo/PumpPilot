-- Provider-pair desync episodes: duration/frequency instrumentation
-- plus the single-healthy-feed shadow counterfactual (block A,
-- 2026-12-29; design in docs/FEED_DESYNC_DEGRADED_MODE.md).
--
-- Why: on 2026-12-28 solana-public's subscription service delivered
-- slots ~8.500 behind its own HTTP head for hours while publicnode
-- stayed exact. The pair gate held readiness false -- correctly --
-- but nothing durable recorded the episode: duration, cause, which
-- provider lagged, or how long a hypothetical single-feed mode
-- would have been ready. This table is that record. It exists so a
-- future degraded-mode decision can be made on accumulated data
-- instead of impressions.
--
-- What this is not: an authorization path. shadow_authorizes is
-- pinned FALSE by CHECK, exactly like the graduated and perps
-- shadows; nothing reads this table to decide readiness, and the
-- quorum (2-of-2) and the 32-slot dispersion bound are untouched.
-- The collector's feed_desync loop writes an episode only while the
-- pair is unhealthy or transitioning; the healthy steady state
-- writes nothing.
--
-- One row per continuous pair failure. ended_at NULL = open.
-- shadow_ready_samples counts the cycles inside the episode where
-- exactly one feed was individually healthy (the counterfactual
-- single-feed mode would have been ready); shadow_provider_id
-- names that feed on the latest such cycle.

CREATE TABLE IF NOT EXISTS provider_desync_episodes (
  id BIGSERIAL PRIMARY KEY,
  started_at TIMESTAMPTZ NOT NULL,
  ended_at TIMESTAMPTZ,
  cause TEXT NOT NULL CHECK (cause IN (
    'slot_dispersion', 'feed_unhealthy', 'pair_unprovable')),
  lagging_provider_id TEXT,
  shadow_provider_id TEXT,
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  samples INTEGER NOT NULL DEFAULT 0 CHECK (samples >= 0),
  shadow_ready_samples INTEGER NOT NULL DEFAULT 0
    CHECK (shadow_ready_samples >= 0),
  max_slot_dispersion INTEGER CHECK (
    max_slot_dispersion IS NULL OR max_slot_dispersion >= 0),
  last_slot_dispersion INTEGER CHECK (
    last_slot_dispersion IS NULL OR last_slot_dispersion >= 0),
  lagging_last_slot BIGINT,
  healthy_last_slot BIGINT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (ended_at IS NULL OR ended_at >= started_at),
  CHECK (shadow_ready_samples <= samples)
);

CREATE INDEX IF NOT EXISTS provider_desync_episodes_started_idx
  ON provider_desync_episodes (started_at DESC);

-- At most one open episode at a time: an episode is a property of
-- the pair, not of a provider.
CREATE UNIQUE INDEX IF NOT EXISTS provider_desync_episodes_open_unique
  ON provider_desync_episodes ((1)) WHERE ended_at IS NULL;
