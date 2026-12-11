-- Persistent per-method, per-day CU usage for the Alchemy tiebreaker (PR 4).
-- The in-memory monthly budget gate (collector/alchemy_tiebreak.py) stays
-- the fast path (no DB round-trip in the hot path); this table is the
-- durable audit trail and the restart floor for that counter. One row per
-- UTC day and method. The dashboard remains the authoritative meter: this
-- table counts attempted calls charged to the budget, which is what the
-- gate enforces.
CREATE TABLE IF NOT EXISTS collector_tiebreaker_cu_usage (
  usage_day DATE NOT NULL,
  method TEXT NOT NULL,
  cu_spent BIGINT NOT NULL DEFAULT 0,
  call_count BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (usage_day, method),
  CONSTRAINT collector_tiebreaker_cu_usage_method
    CHECK (method IN ('getTransaction', 'getSlot')),
  CONSTRAINT collector_tiebreaker_cu_usage_cu_spent_non_negative
    CHECK (cu_spent >= 0),
  CONSTRAINT collector_tiebreaker_cu_usage_call_count_non_negative
    CHECK (call_count >= 0)
);
