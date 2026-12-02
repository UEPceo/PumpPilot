# On-chain evidence features for market replay

This block reconstructs event-level features from persisted, decoded Pump/PumpSwap events and independent provider source records. It is designed to enrich the real-market snapshot replay without treating incomplete evidence as a positive signal.

Features include unique buyers/sellers and buy/sell event counts over rolling 30-second and five-minute windows, creator selling within 60 seconds when creator identity is known, and event-level two-provider agreement coverage over five minutes.

Important semantic limits:
- The canonical decoded event table has one row per event. Independent corroboration is calculated from `collector_decoded_event_sources`, not inferred from the canonical row's provider ID.
- Quote deltas in `collector_event_balance_deltas` are owner-level transaction balance changes and may include other instructions. They are not instruction-level swap amounts. This module deliberately returns `quote_volume_usd=null`.
- Holder concentration, token authority state, pool reserves, executable depth and size-specific sell quotes are not supplied by these rolling event features. They remain unavailable and must keep the full strategy evaluator fail-closed.
- No missing feature is filled with zero, and no wallet cluster is treated as proven ownership.

The next replay integration should combine these features with timestamped market snapshots and the full Rust decision evaluator. Until all critical risk and exitability evidence is present, the result must be watch/reject rather than an invented paper fill.
