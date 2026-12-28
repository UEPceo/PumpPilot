-- Graduated watchlist: anticipation layer for the M3 shadow queue
-- (entry-discovery analysis system; operator decision 2026-12-28:
-- "implement the rest of the measures you mentioned", i.e. the
-- anticipation strategy applied to graduated tokens).
--
-- M3's measured bottleneck is not judgement but timing: at shadow
-- evaluation time the market snapshot of a graduated mint is a
-- phase lottery (measured 2026-12-28 on the live M3 table: age
-- median 72 s, p90 256 s, against the router's 75 s freshness
-- gate), so most first evaluations read awaiting_evidence on a
-- piece the collector already produces -- just not for this mint
-- at this minute. The watchlist is the preparation layer:
--
-- * Membership is earned by SUSTAINED activity, not a spike: a
--   PumpSwap mint qualifies when its hourly-max volume_h1_usd was
--   at or above the M3 universe floor ($10k) in at least 4 of the
--   last 6 hourly buckets, it is present right now (latest
--   snapshot <= 30 min, volume and liquidity at/above their
--   floors). Measured on production 2026-12-28 (quiet morning
--   hours): 22 mints met the persistence bar, median sustained
--   volume ~$57k -- a focused set, not the ~529-mint universe.
-- * Membership is an EPISODE (joined_at / left_at), so every M3
--   shadow observation can be attributed to watchlist vs rest by
--   mint + time interval. A mint leaves after 3 hours with no
--   above-floor snapshot (hysteresis against the 4-of-6 join).
-- * While watching, the mint's evidence is kept fresh IN HOUSE:
--   its market snapshots ride a bounded lane of the existing
--   DexScreener claim (same 30-mint batches, same request rate;
--   allocation only, like batches 32/43/53/60), so an M3 cycle
--   finds the pieces already measured instead of racing them.
--
-- This is analysis persistence only: the table is written only by
-- collector/graduated_watchlist.py, read by the market observer's
-- claim (poll selection) and by offline measurement. It is never
-- read on an authorization path, it does not change any gate, and
-- the loop that maintains it runs only while the authorized M3
-- measurement window (paper_graduated_shadow_mode) is open.

CREATE TABLE IF NOT EXISTS paper_graduated_watchlist (
  id BIGSERIAL PRIMARY KEY,
  mint TEXT NOT NULL CHECK (length(mint) BETWEEN 1 AND 128),
  pair_address TEXT CHECK (pair_address IS NULL OR length(pair_address) BETWEEN 1 AND 128),
  -- The qualification snapshot that earned the episode: hours
  -- above the floor, median sustained volume, latest volume /
  -- liquidity, score. Auditable and revisable by construction.
  qualification JSONB NOT NULL CHECK (jsonb_typeof(qualification) = 'object'),
  joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  left_at TIMESTAMPTZ,
  leave_reason TEXT CHECK (leave_reason IS NULL OR length(leave_reason) BETWEEN 1 AND 280),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((left_at IS NULL) = (leave_reason IS NULL))
);
-- At most one open episode per mint.
CREATE UNIQUE INDEX IF NOT EXISTS paper_graduated_watchlist_open_mint_idx
  ON paper_graduated_watchlist(mint) WHERE left_at IS NULL;
CREATE INDEX IF NOT EXISTS paper_graduated_watchlist_mint_time_idx
  ON paper_graduated_watchlist(mint, joined_at DESC);
