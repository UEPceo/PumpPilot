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

## Empty research-epoch bootstrap

A separate, explicit bootstrap path now supports a **new pristine research runtime** without pretending that an invalidated legacy history can be recovered.

`bootstrap_empty_runtime_checkpoint` accepts only a runtime whose ingest cursor, journal, bounded mirror snapshot, snapshot generation and prior safe-prefix metadata are all empty. It requires a persisted single-slot block witness from two independent finalized providers and requires the anchor's A/B terminal decode pass to complete. It never resets an existing runtime.

The one-shot CLI invocation is:

```bash
python -m collector.global_slot_coverage_cli \
  --runtime-id <new-research-runtime-id> \
  --anchor-slot <dual-provider-finalized-slot> \
  --bootstrap-empty-epoch --persist
```

The operation:
1. obtains one finalized block from each configured independent provider and reconciles block identity, full signature digest and Pump transaction positions;
2. persists that block evidence without advancing any checkpoint;
3. requires terminal A/B classification and exact decoded TradeEvent agreement for every Pump-touching transaction in the anchor block;
4. initializes the empty runtime's safe prefix at the anchor, with the entire anchor slot excluded;
5. starts the research epoch at `anchor_slot + 1`. Only later, fully verified journal events belong to the epoch. The bounded latest-per-mint snapshot remains capped at 50,000 mints.

The first post-anchor TradeEvent for a mint supplies the on-chain reserve snapshot from that event; no pre-anchor history is fabricated. A mint with no post-anchor TradeEvent is absent from the mirror. This creates a bounded *forward-only research universe*, not a historical backfill or a claim that the mirror represents every existing mint at the anchor instant.

On daemon restore, the feed resume cursor is the verified safe-prefix tuple (the maximum of the ingest cursor and safe prefix), not a null/zero cursor. This is essential for an empty epoch: it prevents the daemon from requesting the entire historical feed from slot zero and begins observation strictly after the anchor.

The existing range scanner and `verify_and_advance_runtime_checkpoint` then extend this anchor in bounded ranges. Every later range still requires dual finalized block witnesses, parent/hash lineage, complete A/B terminal decode, exact journal reconciliation and snapshot recomputation before safe-prefix advancement.

### What this does not solve

Migration 139 deliberately invalidated legacy snapshots. The new path does not bless or repair a legacy runtime, reconstruct its missing pre-anchor journal, or recover old mint states. Use a new research runtime ID. If the runtime is non-empty, the bootstrap fails closed. A bootstrap success is not a strategy signal, executable quote, PAPER fill, or LIVE authorization.

CurveMirror remains disabled from StrategyInput and execution until the complete forward evidence path is independently validated. No worker is scheduled, no migration is executed, and no VPS/database is modified by this code.
