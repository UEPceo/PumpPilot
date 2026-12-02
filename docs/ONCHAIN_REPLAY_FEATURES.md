# On-chain evidence features for market replay

This block reconstructs event-level features from persisted, decoded Pump/PumpSwap events and independent provider source records. It is designed to enrich the real-market snapshot replay without treating incomplete evidence as a positive signal.

Features include unique buyers/sellers and buy/sell event counts over rolling 30-second and five-minute windows, creator selling within 60 seconds when creator identity is known, and event-level two-provider agreement coverage over five minutes.

Important semantic limits:
- The canonical decoded event table has one row per event. Independent corroboration is calculated from `collector_decoded_event_sources`, not inferred from the canonical row's provider ID.
- Quote deltas in `collector_event_balance_deltas` are owner-level transaction balance changes and may include other instructions. They are not instruction-level swap amounts. This module deliberately returns `quote_volume_usd=null`.
- Holder concentration, token authority state, pool reserves, executable depth and size-specific sell quotes are not supplied by these rolling event features. They remain unavailable and must keep the full strategy evaluator fail-closed.
- No missing feature is filled with zero, and no wallet cluster is treated as proven ownership.

The next replay integration should combine these features with timestamped market snapshots and the full Rust decision evaluator. Until all critical risk and exitability evidence is present, the result must be watch/reject rather than an invented paper fill.


## Replay integration

The real-market replay now loads the bounded decoded-event history once for the candidate cohort and evaluates each candidate at its own historical entry timestamp. It records unique buyers and sellers over 30 seconds and five minutes, event-level provider agreement, and creator-sale status in the trade trace.

A candidate is allowed through this on-chain research gate only when:
- At least two unique buyers appeared in the previous 30 seconds.
- Unique buyers exceed unique sellers in that same window.
- Every observed canonical event in the five-minute window has two-provider corroboration (100% agreement coverage).
- Creator identity is known and no creator sale occurred in the prior 60 seconds.

Missing event history, unknown creator identity, or missing provider agreement is treated as insufficient evidence and excludes the candidate. A single-source or mismatched event cohort is rejected.

This is not yet a full Rust StrategyInput adapter. It provides only the on-chain features available from the current collector. Existing Rust LaunchBehaviour and ExecutionReadiness fields can consume some of these values, but creator bundle share, first-block external buyers, sniper concentration, wash-trade classification, holder concentration, token-control state and executable sell depth are not inferred here. The seven-stage Rust evaluator must continue to reject/watch when those critical fields are absent. The replay filter is not a substitute for that evaluator.

The replay trace now also emits these measured values under a rust_strategy_evidence object using the existing LaunchBehaviour and ExecutionReadiness field names. Fields not supplied by the collector are explicitly null, sell_quote_fresh is false, and rust_entry_authorized is false. This preserves a clear adapter contract without fabricating the missing inputs needed to pass the Rust evaluator.
