# Finalized attempt fee reconciliation

## Landed failures are attempts, not fills

A Solana transaction with finalized `meta.err != null` still consumed the network fee. The LIVE runner now reconciles finalized metadata from both independent RPCs before classifying it. When both providers agree on slot, metadata, signature and payer, the journal stores the exact `meta.fee` and the transaction error, then marks the execution `failed`. It does not create a fill or a position.

A successful transaction also records the attempt-level fields alongside swap-side deltas. If swap-delta reconciliation fails after the finalized attempt itself was verified, the execution remains `unknown` for recovery and the verified fee evidence is retained.

Recovery performs the same dual-provider attempt reconciliation and never rebroadcasts.

## All-in completeness remains deliberately false

The current finalized-attempt producer knows exact `meta.fee`, but it does not yet derive all of:
- priority-fee attribution from the exact compute-budget instructions and consumed units;
- Jito tip transfers to a validated tip-account set;
- ATA/WSOL account rent deposits, locked balances, closures and actual refunds.

Those fields remain null and `all_in_cost_complete=false`. Priority fee is an attribution inside `meta.fee`; it must not be added a second time. No configured or zero PAPER tip is treated as an observed transfer.

## Risk gate

Daily cash-adjusted PnL now:
1. refuses new BUYs while any signed attempt remains `unknown`, `broadcast` or `finalized`;
2. refuses to score the day if any landed `reconciled` or `failed` attempt lacks network fee, priority attribution, observed tip, rent deposit/refund or an explicit completeness flag;
3. calculates closed swap-side PnL separately, then subtracts every landed attempt's network fee + observed tip + rent deposit - actual rent refund, including failed attempts;
4. does not add priority fee separately because it is already included in `meta.fee`.

SELL exits remain available under the existing policy; incomplete cost evidence blocks new BUY entries, not exits. This change intentionally leaves the LIVE entry path fail-closed until every cost producer is transaction-bound and complete.

## Scope

Accounting and recovery only. No VPS changes, service restarts, wallet signing, broadcast approval, funds movement, or LIVE activation.
