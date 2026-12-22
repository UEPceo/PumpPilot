# Durable CurveMirror checkpoint protocol

Migration 139 adds checkpoint metadata to the per-runtime cursor: schema version, snapshot generation, safe-prefix cursor and validity, invalidation state/reason, provider-quorum and slot-coverage evidence containers, and update time. Existing snapshots are explicitly invalidated because the previous latest-per-mint format has no fork lineage. They must not be trusted after upgrade.

A database trigger increments `snapshot_generation` on every insert, update or delete in the bounded latest-per-mint table. The authenticated snapshot-read API returns this generation and the checkpoint metadata in the same repeatable-read transaction as the page. The daemon requires checkpoint version 1, a non-invalidated checkpoint, a valid safe prefix at or beyond the ingest cursor, and identical cursor/count/version/generation/safe-prefix metadata across every page, followed by a final empty-page fence to detect writes after a short final page. Any mismatch fails restoration before mirror observations become valid.

The authenticated invalidation endpoint accepts only named reasons (fork rollback, provider disagreement, late hydration, slot-coverage revision, or explicit operator invalidation). It locks the runtime cursor, removes latest-per-mint rows at or after the affected slot, decrements the stored count, marks the checkpoint invalid, and clears safe-prefix validity in one transaction. The append-only journal is retained. The generation trigger records the snapshot mutation.

**Important limitation:** checkpoint promotion is not automatic. The explicit `--advance-checkpoint` path runs a journal-prefix verifier that proves contiguous slot lineage, provider quorum, terminal decode agreement and exact journal reconciliation. Only after those checks pass does it rebuild the bounded latest-per-mint projection from the append-only journal and atomically publish the safe prefix. A failed proof leaves the checkpoint invalid. The feed remains opt-in/disabled by default; do not enable it as a result of this change.

CurveMirror remains research-only. It is not a fill, does not alter StrategyInput, gates, quotes, sizing, PAPER fills or LIVE authorization. No deployed migration or database operation is performed by this PR.


## Fresh research epoch bootstrap (migration 142)

Migration 139 intentionally invalidated every legacy checkpoint because the old snapshot has no verifiable fork lineage. Migration 142 adds a separate research-epoch boundary; it does not restore trust to the old snapshot.

An epoch can be initialized only from a freshly acquired dual-provider finalized block witness. The bootstrap rejects a slot that is not strictly newer than the existing durable cursor and maximum journal slot. It persists the full anchor identity and provider provenance, retains the append-only journal, deletes the legacy latest-per-mint snapshot, and moves the cursor to (anchor_slot, 0, 0) in one serializable transaction. Exact retries are idempotent; another active epoch or changed anchor evidence is rejected.

The new epoch has a strict mint scope: post_anchor_verified_launches. A mint is eligible only when its Pump launch record is complete, created_slot is strictly greater than the anchor, the matching decoded create instruction exists, and the create transaction is present in a complete finalized slot witness with terminal decoded outcomes from both configured A/B providers. The anchor slot itself is excluded. Unknown, incomplete, pre-anchor and unverifiable mints are never inserted into the epoch snapshot. The append-only journal is retained for audit and range reconciliation even when an event's mint is outside the snapshot scope.

The explicit checkpoint verifier also rebuilds the materialized latest-per-mint table from the journal after the full range and event proof succeeds; it does not trust a stale projection when late launch/finalized evidence made earlier journal rows eligible. Snapshot reads independently re-check mint eligibility. For legacy bounded snapshots, the database trigger increments snapshot_generation on each materialized-row mutation. For active research epochs, launch and create-decode mutations also bump the cursor generation through migration 142 triggers. In addition, the page API derives the returned snapshot_generation from a deterministic 60-bit content fingerprint of the bounded eligible latest-per-mint view (newest 50,000 mints by event order, derived from the journal plus current launch/finalized dual-provider evidence) inside the same repeatable-read transaction as the page. The content fence covers eligibility changes caused by finalized evidence that do not mutate the legacy materialized table or cursor. The journal query is supported by migration 141's runtime/mint/latest-event index. The Rust daemon requires the same generation, count, cursor and safe-prefix metadata on every page and at the final empty-page fence. Finalized-evidence revisions invalidate the affected checkpoint and epoch transactionally. Evidence conflicts, late hydration and rollback invalidate both the checkpoint and epoch. The Rust daemon additionally requires consumer_authorized=true before restore; migration 142 enforces false for every research epoch. Therefore a bootstrapped epoch is an empty, valid research boundary, not a CurveMirror consumer and not a StrategyInput/PAPER/LIVE source.

The one-shot CLI is read-only unless --persist is explicitly supplied:

    python -m collector.global_slot_coverage_cli \
      --runtime-id <runtime-id> \
      --bootstrap-research-epoch \
      --anchor-slot <finalized-slot> \
      --persist

This command is not scheduled or wired into the Collector worker. No migration execution, VPS/database operation, feed activation or consumer authorization is performed by this change.
