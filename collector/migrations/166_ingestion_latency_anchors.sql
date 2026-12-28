-- Ingestion latency anchors (latency census, 2026-12-28).
--
-- The canonical T0-T10 registry in collector/latency_aggregation.py
-- recorded T2/T3/T4/T5 as missing instants: the ingestion pipeline
-- persisted only received_at (raw durable), last_decode_attempt_at
-- (overwritten per attempt) and the decoded rows' own received_at,
-- so stage attribution for receive -> decode -> hydration -> commit
-- was only possible in instrumented windows, never in regime.
--
-- These three nullable columns close the registry without touching
-- any decision: they are observability only, written by the decode
-- attempt path in collector/worker.py and read by offline census
-- tooling. No authorization, gate or freshness check reads them.
--
--   decode_first_claimed_at  T3 decode_worker_started: first time a
--                            decode phase claims the row
--                            (mark_decode_attempt_started, COALESCE
--                            so retries never move it).
--   hydration_ready_at       T4 dual_rpc_hydration_ready: first
--                            attempt whose provider transaction set
--                            completed the A/B pair (stamped with the
--                            durable raw_transaction write).
--   decoded_committed_at     T5 decoded_evidence_committed_quorum:
--                            the terminal UPDATE that flips the row
--                            to 'decoded' under a complete pair.
--
-- T2 (raw_durable_and_queued) is the pre-existing received_at:
-- the batch INSERT never overrides it, so it is the durable-commit
-- instant of the raw row. Metadata-only ADD COLUMN (no default, no
-- validated constraint): instant even on the populated table.
ALTER TABLE collector_raw_notifications
  ADD COLUMN IF NOT EXISTS decode_first_claimed_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS hydration_ready_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS decoded_committed_at TIMESTAMPTZ;
