# High-confidence coordinated wash-trading evidence

PumpPilot must not label a wallet as manipulative merely because it buys and sells in the same five-minute launch window. That pattern also occurs in ordinary scalping and is not sufficient evidence of wash trading.

The strategy evidence gate now requires all of the following before emitting `wash_trade_suspected=true`:

1. Complete, non-truncated launch-window observations and a healthy feed.
2. Exact transaction-signature matches between token balance deltas and capital-flow events.
3. Two-provider reconciliation for every matched flow.
4. At least three distinct wallets that each buy and subsequently sell at least 80% of their observed bought amount.
5. Synchronized buys within 15 seconds and sells within 30 seconds.
6. A provider-confirmed common funding ancestor shared by at least two of those round-tripping wallets. The ancestry trace follows provider-confirmed direct SOL/WSOL transfers for at most two hops over seven days, with at most 20 incoming edges per wallet and a 256-wallet candidate cap.

A single-wallet buy/sell cycle or a multi-wallet cycle without the shared-funder evidence is not sufficient to classify manipulation. Missing, truncated, unmatched, unreconciled, or unavailable funding evidence remains unknown where it prevents a reliable decision. This deliberately prioritizes precision over recall; it can miss coordinated wash patterns that use unrelated funders, deeper than two-hop funding, transfers older than seven days, or longer timing windows. The ancestry is evidence of observed transfer paths, not proof of beneficial ownership or common control.

This change is a detection signal, not a standalone proof of fraud. It must be combined with creator history, holder concentration, mint controls, liquidity/depth, unique buyers, and the Rust rug-risk gate. Missing critical data must continue to block or watch entries rather than being interpreted as safe.
