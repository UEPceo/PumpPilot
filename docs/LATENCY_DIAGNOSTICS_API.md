# Persisted latency diagnostics API

The internal read-only endpoint `GET /internal/v1/paper/latency-diagnostics` aggregates persisted `paper_strategy_observations.evidence->'latency_trace'` rows for exactly one PAPER account. It is authenticated with the existing internal PAPER HMAC (empty GET body); it returns aggregate statistics only and never returns mints, observation IDs, signatures, or raw event payloads.

Required query parameters: `account_id` (UUID), `start_ms`, and `end_ms` (UTC wall-clock epoch milliseconds). The window must be ordered, non-future, and no wider than seven days. Optional `limit` defaults to 500 and is hard-capped at 1,000 rows. The query filters by account and `observed_at_ms`, orders deterministically by `observed_at_ms DESC, observation_id DESC`, and fetches at most limit+1 rows through the existing account/time index. The extra row sets `partial=true` / `truncated=true`; it is not included in aggregates.

Percentiles use nearest-rank without interpolation. Empty populations return null p50/p95/p99/max. Scalar stage units remain explicit. Collector and refresh server timing maps are expanded into separate millisecond stages; the original and refresh event receive-to-decision distributions are separate and only accept persisted `same_boot_and_time_namespace` monotonic durations. UTC timestamps are never subtracted to synthesize monotonic latency. Slot coverage remains separated by mint/global scope and offsets +0/+1/+2.

This endpoint is diagnostic only. It does not change candidate decisions, quotes, sizing, fills, PAPER authorization, or LIVE authorization. No schema migration or deployed database operation is required.
