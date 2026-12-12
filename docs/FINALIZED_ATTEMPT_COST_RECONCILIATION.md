# Finalized attempt fee reconciliation

## Landed attempts and network fees

A finalized Solana transaction with `meta.err != null` still pays `meta.fee`, but its state changes are rolled back atomically. The LIVE runner reconciles finalized metadata from two independent RPCs before classifying it. Landed failures are recorded as failed attempts with the exact fee and transaction error; they do not create fills or positions.

A successful transaction also records attempt-level evidence alongside swap-side deltas. If swap-delta reconciliation fails after the finalized attempt itself was verified, the execution remains unknown for recovery and the verified fee evidence is retained. Recovery never rebroadcasts.

## Priority fee

Priority-fee attribution is derived from the exact finalized message's Compute Budget instructions: SetComputeUnitPrice, the explicit SetComputeUnitLimit (or Solana's default per-instruction limit), and the finalized consumed-unit bound. The calculated fee must not exceed `meta.fee`. Priority fee is an attribution inside `meta.fee`; it must not be added a second time. If message evidence is incomplete or malformed, priority attribution remains null.

## Jito tips

The finalized-attempt reconciler sums only SystemProgram `Transfer` instructions whose destination is in the validated eight-account Jito tip allowlist and whose source is the expected wallet. It examines top-level and inner instructions and resolves address-table-loaded keys from finalized metadata. A missing/null `meta.innerInstructions` collection means unknown, never zero. A transfer to a tip account from another source is rejected as ambiguous; `TransferWithSeed` to a tip account is explicitly unsupported and fails closed. Dual-RPC reconciliation compares the complete finalized message as well as metadata.

For finalized failed transactions, the tip is zero because instruction state changes are rolled back. For successful transactions, only observed committed transfer instructions count; configured tip policy or tip-floor quotes are not treated as actual spend.

## Remaining cost blockers

ATA/WSOL account rent deposits, locked balances, closures and actual refunds are not yet produced by the finalized attempt path. Those fields remain null and `all_in_cost_complete=false`. Dynamic quote-time Jito tip estimates, historical ledger backfill and realized strategy expectancy rebuild also remain outstanding.

## Daily risk gate

Daily cash-adjusted PnL:
1. refuses new BUYs while any signed attempt remains `unknown`, `broadcast` or `finalized`;
2. refuses to score the day if any landed reconciled/failed attempt lacks network fee, priority attribution, observed tip, rent deposit/refund or an explicit completeness flag;
3. calculates closed swap-side PnL separately, then subtracts every landed attempt's network fee + observed tip + rent deposit - actual rent refund, including failed attempts;
4. does not add priority fee separately because it is already included in `meta.fee`.

SELL exits remain available under the existing policy; incomplete cost evidence blocks new BUY entries, not exits. This change intentionally leaves the LIVE entry path fail-closed.

## Scope

Read-only finalized transaction reconciliation and accounting. No VPS changes, service restarts, wallet signing, broadcast approval, funds movement, or LIVE activation.
