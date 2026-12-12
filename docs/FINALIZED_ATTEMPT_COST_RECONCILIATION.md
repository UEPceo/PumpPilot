# Finalized attempt fee reconciliation

## Landed failures are attempts, not fills

A Solana transaction with finalized `meta.err != null` still consumed the network fee. The LIVE runner now reconciles finalized metadata from both independent RPCs before classifying it. When both providers agree on slot, metadata, signature and payer, the journal stores the exact `meta.fee` and the transaction error, then marks the execution `failed`. It does not create a fill or a position.

A successful transaction also records the attempt-level fields alongside swap-side deltas. If swap-delta reconciliation fails after the finalized attempt itself was verified, the execution remains `unknown` for recovery and the verified fee evidence is retained.

Recovery performs the same dual-provider attempt reconciliation and never rebroadcasts.

## All-in completeness remains deliberately false

The finalized-attempt producer now derives priority-fee attribution from the exact finalized message's Compute Budget instructions: SetComputeUnitPrice, the explicit SetComputeUnitLimit (or Solana's default per-instruction limit), and the finalized consumed-unit bound. The calculated fee must not exceed `meta.fee`. If the message omits sufficient instruction evidence or is malformed, priority attribution remains null and the entry gate stays closed.

It does not yet derive all of:
- ATA/WSOL account rent deposits, locked balances, closures and actual refunds;
- ATA/WSOL account rent deposits, locked balances, closures and actual refunds.

Jito tips are now read from finalized SystemProgram transfer instructions to the eight documented Jito tip accounts, across top-level and inner instructions and including address-table-loaded accounts. The transfer source must be the expected payer; dual-provider reconciliation also requires identical finalized messages. A missing `innerInstructions` collection remains unknown, never zero. ATA/WSOL rent deposits, locked balances, closures and actual refunds remain null, so `all_in_cost_complete=false`. Priority fee is an attribution inside `meta.fee`; it must not be added a second time.

## Risk gate

Daily cash-adjusted PnL now:
1. refuses new BUYs while any signed attempt remains `unknown`, `broadcast` or `finalized`;
2. refuses to score the day if any landed `reconciled` or `failed` attempt lacks network fee, priority attribution, observed tip, rent deposit/refund or an explicit completeness flag;
3. calculates closed swap-side PnL separately, then subtracts every landed attempt's network fee + observed tip + rent deposit - actual rent refund, including failed attempts;
4. does not add priority fee separately because it is already included in `meta.fee`.

SELL exits remain available under the existing policy; incomplete cost evidence blocks new BUY entries, not exits. This change intentionally leaves the LIVE entry path fail-closed until every cost producer is transaction-bound and complete.

## Scope

Accounting and recovery only. No VPS changes, service restarts, wallet signing, broadcast approval, funds movement, or LIVE activation.


## Jito tip evidence

The finalized-attempt reconciler sums only SystemProgram `Transfer` instructions whose destination is in the Jito tip-account allowlist and whose source is the expected wallet. Both outer and inner instructions are required to assert a zero tip; `meta.innerInstructions=null` or absent means unknown. Address-table-loaded keys are resolved using finalized `meta.loadedAddresses`. A transfer to a tip account from another source is ambiguous and rejected. The dual-RPC path compares the complete message as well as finalized metadata. The observed amount is cash cost; it is not inferred from configured tip policy or a tip-floor quote. Rent is still outstanding, so this producer does not mark the overall attempt cost complete.


## ATA and token-account rent evidence

The finalized attempt path now records wallet-funded SystemProgram CreateAccount deposits for SPL Token and Token-2022 accounts, including ATA creates verified against the Associated Token Account Program instruction. It records rent refunds only from observed SPL Token/Token-2022 CloseAccount instructions that return the account to the expected wallet. For WSOL accounts, the native token amount is excluded from the rent refund; only the rent reserve is counted. Loaded addresses are resolved against finalized balance arrays. Missing inner instructions, unsupported CreateAccountWithSeed, unmatched new token accounts, or untracked closures leave rent evidence unknown. `rent_still_locked_lamports` is reported separately from realized cashflow. This remains a conservative token-account scope: unsupported program-owned account creation/closure patterns fail closed rather than being assumed zero.
