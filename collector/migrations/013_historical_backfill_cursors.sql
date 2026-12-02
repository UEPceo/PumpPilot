-- Durable per-provider, per-program historical scan cursor.
CREATE TABLE IF NOT EXISTS collector_backfill_cursors (
  provider_id TEXT NOT NULL REFERENCES collector_feeds(provider_id),
  program_id TEXT NOT NULL,
  before_signature TEXT,
  pages_completed BIGINT NOT NULL DEFAULT 0 CHECK (pages_completed >= 0),
  signatures_seen BIGINT NOT NULL DEFAULT 0 CHECK (signatures_seen >= 0),
  complete BOOLEAN NOT NULL DEFAULT FALSE,
  last_page_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(provider_id, program_id)
);
