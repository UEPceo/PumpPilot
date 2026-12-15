-- Read-only observations of Jito's public landed-tip distribution.
-- This table is telemetry only: percentiles are not route-specific landing guarantees
-- and are never directly converted into an executable tip recommendation.
CREATE TABLE IF NOT EXISTS collector_jito_tip_floor_observations (
    observed_at TIMESTAMPTZ PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    p25_lamports BIGINT NOT NULL CHECK (p25_lamports >= 0),
    p50_lamports BIGINT NOT NULL CHECK (p50_lamports >= 0),
    p75_lamports BIGINT NOT NULL CHECK (p75_lamports >= 0),
    p95_lamports BIGINT NOT NULL CHECK (p95_lamports >= 0),
    p99_lamports BIGINT NOT NULL CHECK (p99_lamports >= 0),
    ema_p50_lamports BIGINT NOT NULL CHECK (ema_p50_lamports >= 0),
    source TEXT NOT NULL DEFAULT 'jito_public_tip_floor'
        CHECK (source = 'jito_public_tip_floor'),
    CHECK (p25_lamports <= p50_lamports
       AND p50_lamports <= p75_lamports
       AND p75_lamports <= p95_lamports
       AND p95_lamports <= p99_lamports)
);

CREATE INDEX IF NOT EXISTS collector_jito_tip_floor_observations_recorded_idx
    ON collector_jito_tip_floor_observations (recorded_at DESC);
