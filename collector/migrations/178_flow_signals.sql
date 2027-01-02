-- On-chain flow detection in shadow (operator order 2027-01-02;
-- design and pre-registered evaluation in
-- docs/FLOW_DETECTION_SHADOW.md).
--
-- Why: spot evidence capacity is the binding constraint of the
-- bot (slot coverage completes ~1 mint/day, launch ~39/day), so
-- which mints receive dual evidence first is a direct lever
-- against the simultaneity blockade. The existing anticipation
-- signal, hot_demand_rising, rides on the hot-loop counters
-- (organic_buyers_30s, unique_buyers_5m) whose source -- the
-- dual-provider reconciled router flow -- is structurally ~0, so
-- the anticipation layer is effectively inert. This system
-- rebuilds anticipation on the decoded event stream, the one
-- flow source that actually arrives (~5,900 events/day, median
-- decode lag 6 s).
--
-- What this is not: an authorization path. shadow_authorizes is
-- pinned FALSE by CHECK, exactly like the graduated/perps shadows
-- and the opportunity-age snapshots; nothing in the decision
-- runtime reads these tables. The only use a detector can earn
-- under the pre-registration is evidence prioritization (a ranked
-- mint list a future change may let claims read); no verdict of
-- this system ever authorizes an entry.
--
-- One row per emitted signal, deduplicated on
-- (detector, detector_version, mint, window_end): the producer
-- (collector/flow_signals.py) is restart-safe and re-runnable, and
-- a re-run over the same window must not double-count a burst.
-- Forward labels (ret/mfe/mae at 5/15/60 min) are filled in place
-- by the same producer in later passes from price series already
-- collected (market snapshots, curve quotes, trade-event
-- reserves); label_status keeps unlabeled signals visible instead
-- of silently dropping them, because label coverage is itself a
-- judged metric of the pre-registration.
--
-- collector_flow_signal_state is the producer watermark: a
-- singleton row (id=1) with the last evaluated window end, so the
-- 2-minute host timer can die and restart without re-emitting or
-- skipping windows.

CREATE TABLE IF NOT EXISTS collector_flow_signals (
  id BIGSERIAL PRIMARY KEY,
  detector TEXT NOT NULL,
  detector_version INTEGER NOT NULL DEFAULT 1 CHECK (detector_version >= 1),
  kind TEXT NOT NULL,
  direction TEXT NOT NULL CHECK (direction IN ('positive', 'risk')),
  mint TEXT NOT NULL,
  detected_at TIMESTAMPTZ NOT NULL,
  window_start TIMESTAMPTZ NOT NULL,
  window_end TIMESTAMPTZ NOT NULL,
  magnitude DOUBLE PRECISION NOT NULL,
  features JSONB NOT NULL DEFAULT '{}'::jsonb,
  shadow_authorizes BOOLEAN NOT NULL DEFAULT FALSE
    CHECK (shadow_authorizes = FALSE),
  price_t0 DOUBLE PRECISION,
  price_source TEXT,
  ret_5m DOUBLE PRECISION,
  ret_15m DOUBLE PRECISION,
  ret_60m DOUBLE PRECISION,
  mfe_60m DOUBLE PRECISION,
  mae_60m DOUBLE PRECISION,
  label_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (label_status IN ('pending', 'partial', 'complete', 'no_price_t0')),
  labeled_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (detector, detector_version, mint, window_end)
);

CREATE INDEX IF NOT EXISTS collector_flow_signals_mint_time_idx
  ON collector_flow_signals (mint, detected_at DESC);

CREATE INDEX IF NOT EXISTS collector_flow_signals_detector_time_idx
  ON collector_flow_signals (detector, detected_at DESC);

CREATE INDEX IF NOT EXISTS collector_flow_signals_label_idx
  ON collector_flow_signals (label_status, detected_at);

CREATE TABLE IF NOT EXISTS collector_flow_signal_state (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  last_window_end TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
