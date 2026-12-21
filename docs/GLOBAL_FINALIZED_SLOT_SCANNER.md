# Global finalized slot scanner and CurveMirror prefix verification

## Acquisition

`collector.finalized_slot_scanner` has two read-only entry points:

- `scan_finalized_slot`: exactly one requested slot. It obtains an independent `getSlot(finalized)` watermark and a full `getBlock(finalized)` response from each reviewed provider, then reconciles the complete ordered transaction signature set, block identity and Pump-touching transaction indexes.
- `scan_finalized_range`: a bounded range starting exactly at `anchor_slot + 1`. It obtains `getSlot(finalized)` and `getBlocks(finalized)` independently from both providers, requires identical strictly ordered produced-slot lists, then obtains and reconciles every produced block. A range is returned only when its final slot is itself a produced block; trailing skipped slots cannot be certified without a following produced block.

Bounds: at most 256 slot numbers and 16 produced blocks per range by default; 256 KiB for each getBlocks response; 8 MiB for each getBlock response; 8 s total request timeout by default; one slot is reconciled at a time; each RPC call obtains a grant from the existing shared per-provider limiter. 429 responses feed the existing shared cooldown. No retries, hidden range scans, or new rate budget are created.

A skipped interval is recorded only when the child block's `parentSlot` and `previousBlockhash` match the previous produced block (or supplied anchor). A missing block, watermark gap, list disagreement, timeout, response cap, decode gap or parent discontinuity remains unresolved. An empty getBlocks result is not proof of an empty range because no later parent link closes the interval.

## Provider roles

Block-witness providers and terminal-decode providers are independent roles. The two block witnesses must map to different reviewed operators and different endpoint hosts. Terminal transaction classification explicitly requires the configured A/B decode quorum; C/D fallback block witnesses never replace A/B raw-notification evidence.

## Durable evidence

Migrations 140 and 141 add:

- range records with anchor, exact produced-slot list, dual provider slot lists, digest and skipped intervals; unresolved ranges retain bounded gap reason and provider diagnostics instead of inferring empty slots;
- per-slot immutable block identity, full signature digest, Pump transaction set, block/decode provider IDs, canonical operator IDs, normalized endpoint hosts, per-provider finalized watermarks, terminal outcomes and normalized dual-provider TradeEvent sets;
- an expression index built concurrently for bounded latest-per-mint snapshot verification against the append-only runtime journal.

`persist_finalized_range` revalidates the range and parent chain before an idempotent transaction. `persist_unresolved_range` durably records bounded failures and provider disagreements. Replays with changed slot lists, changed evidence for the same block identity, or a different blockhash for an already observed slot mark evidence conflicted and invalidate affected runtime checkpoints. Transient timeouts remain unresolved without being misclassified as provider disagreement. Evidence is never silently overwritten.

`persist_terminal_decode_outcomes` reads each expected (signature, program, provider) raw notification. Every expected A/B row must exist and be terminal; mixed program-level statuses fail closed. For `decoded` rows it requires the retained hydrated `raw_transaction`, verifies its signature and slot, decodes Pump TradeEvent CPIs independently for each provider, and persists only normalized event summaries. The full raw payload is not copied. Both providers must agree on the exact event set.

## Research epoch bootstrap

The one-shot collector.global_slot_coverage_cli can establish a new empty research epoch from one dual-provider finalized block:

- scan_finalized_slot obtains both providers' finalized watermarks and full block witnesses. The anchor must be newer than both the durable ingest cursor and every existing journal row; an arbitrary supplied blockhash is never accepted.
- The anchor evidence is stored with status trusted_anchor. Transactions in the anchor slot are outside the epoch; the new mint scope starts strictly at anchor_slot + 1.
- Bootstrap clears the invalidated latest-per-mint snapshot but retains the append-only legacy journal. It moves the ingest cursor to (anchor_slot,0,0) and atomically records epoch ID, anchor provenance, scope policy and snapshot generation.
- The only permitted scope is post_anchor_verified_launches: a mint must have a complete Pump launch record with created_slot > anchor, a matching decoded created instruction, and a matching transaction in a complete finalized slot record; each mirrored trade must also have slot >= created_slot whose A/B terminal outcomes are both decoded. Every mirrored trade slot must be at or after the mint's verified created_slot. Unknown or pre-anchor mints remain outside the snapshot.
- Journal events remain auditable even when a mint is outside the epoch scope; only eligible mints enter the latest-per-mint mirror snapshot. Snapshot reads re-check eligibility. Launch and create-decode changes bump snapshot generation so a paged restore cannot silently mix eligibility versions; finalized-evidence revisions invalidate the affected checkpoint and epoch transactionally.
- The bootstrap marks the empty epoch's anchor as a valid research safe prefix, but consumer_authorized=false is a database-enforced invariant. The Rust daemon refuses to restore or consume a research-only epoch. This is not a strategy/PAPER/LIVE data source.

Explicit operator invocation:

    python -m collector.global_slot_coverage_cli \
      --runtime-id <runtime-id> \
      --bootstrap-research-epoch \
      --anchor-slot <finalized-slot> \
      --persist

Without --persist, the command only verifies the anchor and writes nothing. The persistent form is opt-in and is not run by the worker or by this change.

## Checkpoint extension

`verify_and_advance_runtime_checkpoint` is intentionally stricter than a generic bootstrap. It requires the range anchor to equal an already trusted, non-invalidated safe prefix. It then verifies:

1. every produced block in the range has reconciled dual-provider evidence and terminal A/B decode outcomes;
2. produced-block parent/hash lineage and all skipped intervals are consistent;
3. every decoded Pump transaction has the same independently decoded TradeEvent set from A/B, with exact slot/transaction positions;
4. the append-only journal contains exactly those corroborated events for the range, with no uncovered or duplicate events;
5. the latest-per-mint snapshot equals the bounded latest 50,000 mints recomputed from the journal, and its stored count matches.

The cursor row is locked in a repeatable-read transaction while snapshot generation and content are checked. Only then can the verifier atomically advance the safe prefix. A late terminal-classification revision invalidates any checkpoint that covered the affected slot. Provider or block evidence conflicts invalidate checkpoints as well.

## Operator invocation

The one-shot entry point is `python -m collector.global_slot_coverage_cli`. It is not imported by the normal worker and is never scheduled. It requires a valid existing checkpoint and the matching completed block evidence at that anchor.

- Without flags it performs a bounded read-only scan and writes nothing.
- `--persist` stores successful range evidence and terminal A/B decode summaries; if acquisition is unresolved, it stores the gap diagnostics without advancing a checkpoint.
- `--advance-checkpoint` is a separate explicit opt-in, requires `--persist`, and runs the full journal/snapshot verifier.

Example shape (values must come from the trusted runtime checkpoint and an intended finalized endpoint):

```bash
python -m collector.global_slot_coverage_cli \
  --runtime-id <runtime-id> \
  --end-slot <finalized-produced-slot>
```

Adding `--persist --advance-checkpoint` explicitly requests the corresponding database writes. The CLI refuses to start from an invalidated or untrusted anchor.

## Bootstrap limitation — not solved by this change

Migration 139 deliberately invalidated legacy snapshots. This verifier does not bless an arbitrary anchor, nor does it reconstruct a missing trusted prefix from incomplete historical data. Existing invalidated deployments therefore cannot promote a safe prefix merely by scanning forward. A separate, reviewed bootstrap procedure must establish a trustworthy initial anchor and rebuild the mirror from a complete journal prefix (or a new empty research epoch with explicitly bounded mint scope) before this extension path can be used.

Until that bootstrap exists and has been validated against production evidence, keep `safe_prefix_valid=false`, keep the CurveMirror feed disabled, and do not use this evidence for StrategyInput, PAPER fills or LIVE authorization. No worker is scheduled, no migration is executed, and no VPS/database is modified by this code.
