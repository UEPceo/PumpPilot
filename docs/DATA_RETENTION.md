# PumpPilot data retention and disk-pressure policy

## Objectives

Keep the VPS disk bounded without destroying evidence needed for PAPER
reconciliation, execution-cost attribution, replay, or out-of-sample research.
Retention is table-specific; age alone is never sufficient authorization to
delete trading evidence.

## Automated controls currently enabled

- `collector.raw_retention` runs inside the supervised collector.
  - Retryable `pending` and `transaction_unavailable` notifications older
    than `COLLECTOR_PENDING_EXPIRY_HOURS` (default 48 h) are first marked
    `expired`; this preserves an auditable terminal transition.
  - Only terminal raw-notification statuses are deleted, in batches bounded
    by `COLLECTOR_RAW_RETENTION_BATCH` (default 2,000, maximum 5,000),
    after `COLLECTOR_RAW_RETENTION_HOURS` (default 48 h).
  - `decode_error` is quarantined and is not automatically expired or
    deleted. It can represent a decoder defect and requires review.
  - Invalid retention settings fail closed. The loop is supervised and
    retries after database errors.
- PostgreSQL autovacuum for `collector_raw_notifications` is tuned by
  migration 074 to vacuum/analyze earlier. VACUUM reuses dead-tuple space
  internally; it does not necessarily return filesystem space to the OS.
- Docker `json-file` logs are capped per container at 20 MiB per file and
  five files. This bounds log growth for API, collector, runtime, and
  localnet/research services without deleting application database records.

## Protected evidence

No automated retention job may delete or rewrite:

- `paper_accounts`, `paper_positions`, `paper_fills`,
  `paper_edge_outcomes`, or any PAPER ledger/reconciliation/integrity event.
- Live execution attempts, transaction journals, signed/broadcast provenance,
  fee/rent/Jito evidence, or provider-integrity alerts.
- Decoded market events, wallet graph evidence, quote history, strategy
  observations, candidate-intent history, or localnet round-trip journals.
- Decoder-error quarantine rows.

These datasets support audit, replay, temporal evaluation, and reconciliation.
Their retention requires a separate archival design with verified export,
checksums, restore tests, and explicit operator approval.

## Operational guidance

1. Inspect table sizes and dead tuples before changing retention windows.
2. Keep raw-notification retention configurable within the code-enforced
   24 h–14 d range. Do not lower it to compensate for an ingestion backlog;
   fix retry/provider capacity first.
3. Monitor Docker container log sizes and PostgreSQL volume usage separately.
4. Use PostgreSQL autovacuum and bounded batches during normal operation.
   Do not run `VACUUM FULL` on the live trading database: it takes strong
   locks and requires additional disk headroom.
5. A backup is not an archive until restore has been tested. Never remove the
   only backup or the only copy of execution evidence to reclaim disk.

## Current scope and follow-up

This change bounds container logs and makes the existing raw-retention policy
explicit in Compose. It does not purge quote, decoded-event, graph, candidate,
or PAPER history. Those tables need measured growth rates, dependency/FK
analysis, and an archival/replay contract before any retention window is
introduced.
