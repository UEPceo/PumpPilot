# Global finalized slot scanner — acquisition contract

## Scope

`collector.finalized_slot_scanner.scan_finalized_slot` acquires and reconciles exactly one requested slot. It is an isolated read-only acquisition layer, not a continuously running scanner.

For each of exactly two reviewed providers it performs:
1. `getSlot(commitment=finalized)` against that provider.
2. Rejects the provider if the finalized watermark is below the requested slot or unavailable.
3. `getBlock(slot, commitment=finalized, encoding=json, transactionDetails=full, rewards=false, maxSupportedTransactionVersion=1)`.
4. Rejects null, oversized, malformed, incomplete, or identity-invalid block evidence.
5. Reconciles full ordered transaction signatures, block identity, previous blockhash, parent slot, and Pump-touching transaction indexes across the independent witnesses.

The request is bounded to one slot, two providers, at most two concurrent HTTP requests, an eight-MiB response cap per RPC response, and an eight-second total request timeout by default. There are no hidden retries or range scans. The caller must acquire the shared provider rate-limit grants before invoking the function. It must not bypass the existing per-provider rate scheduler.

## Quorum separation

Block-witness providers and terminal-decode providers are different evidence roles.

- Block witnesses may be the configured A/B pair or an independently reviewed fallback pair when the scanner's caller has explicitly authorized that pair.
- Terminal decode proof must separately name exactly two reviewed, independent provider IDs. For production raw-notification completeness this remains the configured A/B pair (`publicnode` and `solana-public`).
- A C/D fallback block witness never substitutes for A/B raw decode evidence.

`attach_terminal_decode_outcomes` therefore requires an explicit `decode_provider_ids` argument. It does not derive the decode quorum from the block witness identities.

## Unresolved states

A missing watermark, watermark behind the target, timeout, HTTP/RPC error, null block, response cap, malformed envelope, incomplete block shape, provider disagreement, or terminal decode gap remains incomplete. None is interpreted as an empty block or empty slot.

A produced-block parent jump can classify intervening slot numbers as skipped only after parent-slot and previous-blockhash continuity is proven. It does not create synthetic block rows.

## Deliberate non-goals

This layer does not:
- enumerate a range or run a background loop;
- write coverage rows, journal events, or checkpoints;
- infer terminal decode outcomes from missing journal rows;
- promote `safe_prefix_valid`;
- restore or rebuild CurveMirror snapshots;
- enable the feed, worker, migration, PAPER fills, or LIVE execution.

A caller integrating persistence must make each slot transition idempotent and transactional, persist explicit unresolved states, and advance a global safe prefix only when finalized block lineage, complete Pump transaction enumeration, and terminal A/B decode outcomes all reconcile against the append-only journal cursor. Until that separate integration exists, checkpoint restore remains fail-closed.
