# Finalized attempt fee reconciliation

## Landed attempts and network fees

A finalized Solana transaction with `meta.err != null` still pays `meta.fee`, but its state changes are rolled back atomically. The LIVE runner reconciles finalized metadata from two independent RPCs before classifying it. Landed failures are recorded as failed attempts with the exact fee and transaction error; they do not create fills or positions. Failed attempts have zero Jito tip and zero rent deposit/refund because their state changes did not commit.

Successful transactions retain attempt-level evidence alongside swap-side deltas. If swap-delta reconciliation fails after the finalized attempt itself was verified, the execution remains unknown for recovery and the verified fee evidence is retained. Recovery never rebroadcasts.

## Priority fee

Priority-fee attribution is derived from the exact finalized message's Compute Budget instructions: SetComputeUnitPrice, the explicit SetComputeUnitLimit (or Solana's default per-instruction limit), and the finalized consumed-unit bound. The calculated fee must not exceed `meta.fee`. Priority fee is an attribution inside `meta.fee`; it must not be added a second time. If message evidence is incomplete or malformed, priority attribution remains null.

## Jito tips

The finalized-attempt reconciler sums only SystemProgram `Transfer` instructions whose destination is in the validated eight-account Jito tip allowlist and whose source is the expected wallet. It examines top-level and inner instructions and resolves address-table-loaded keys from finalized metadata. A missing/null `meta.innerInstructions` collection means unknown, never zero. A transfer to a tip account from another source is rejected as ambiguous; `TransferWithSeed` to a tip account is explicitly unsupported and fails closed. Dual-RPC reconciliation compares the complete finalized message as well as metadata.

For finalized failed transactions, the tip is zero because instruction state changes are rolled back. For successful transactions, only observed committed transfer instructions count; configured tip policy or tip-floor quotes are not treated as actual spend.

## ATA and token-account rent

The finalized attempt path records wallet-funded SystemProgram CreateAccount deposits for SPL Token and Token-2022 accounts, including ATA creates verified against the Associated Token Account Program instruction. It records rent refunds only from observed SPL Token/Token-2022 CloseAccount instructions that return the account to the expected wallet. For WSOL accounts, the native token principal is excluded from the rent refund; only the rent reserve is counted. Loaded addresses are resolved against finalized balance arrays.

Missing inner instructions, unsupported CreateAccountWithSeed, non-token program-owned account creation, unmatched new token accounts, untracked closures, or a token account created and closed in the same attempt leave rent evidence unknown. `rent_still_locked_lamports` is reported separately from realized cashflow and is calculated per account, so an unrelated ATA refund cannot offset a newly locked ATA deposit. This is deliberately conservative: unsupported account-creation/closure patterns fail closed rather than being assumed zero. Finalized failed transactions have zero rent cashflow because their state changes are rolled back.

## Daily risk gate

Daily cash-adjusted PnL:
1. refuses new BUYs while any signed attempt remains `unknown`, `broadcast` or `finalized`;
2. refuses to score the day if any landed reconciled/failed attempt lacks network fee, priority attribution, observed tip, rent deposit/refund or an explicit completeness flag;
3. calculates closed swap-side PnL separately, then subtracts every landed attempt's network fee + observed tip + rent deposit - actual rent refund, including failed attempts;
4. does not add priority fee separately because it is already included in `meta.fee`.

SELL exits remain available under the existing policy; incomplete cost evidence blocks new BUY entries, not exits. Overall cost completeness remains false until every producer supplies transaction-bound evidence. Historical strategy metrics have not yet been rebuilt from this ledger.

## Scope

Read-only finalized transaction reconciliation and accounting. No VPS changes, service restarts, wallet signing, broadcast approval, funds movement, or LIVE activation.

## Durable attempt identity and closed LIVE outcomes

Each LIVE execution_id is the stable attempt_id for its one signed transaction. Before signing, the journal stores the exact last_valid_block_height and validates that the unsigned transaction's recent blockhash matches the plan. The binding is write-once; legacy signed rows without it cannot be classified as not-landed.

A finalized landed attempt is reconciled from two independent Mainnet RPCs and persisted in paper_attempt_costs. SELL attempts use the parent BUY execution as trade_id while retaining their own execution UUID as attempt_id. This makes the BUY and every subsequent SELL attempt part of one round-trip cost set. Persistence is idempotent only when the stored manifest, signature, status and digest exactly match the retry.

A signature absent from both RPC histories is still UNKNOWN until both providers report finalized block heights strictly beyond the stored last_valid_block_height and both history-enabled signature lookups remain null. Only then can the read-only confirmed_not_landed proof be persisted as a zero-chain-cost attempt. Any provider disagreement, observed signature, missing expiry, or incomplete response leaves the attempt unresolved. Recovery never rebroadcasts.

After a reconciled SELL, the LIVE closeout sealer checks that there is exactly one reconciled close, every signed attempt in the round trip is terminal and cost-complete, and the persisted attempt-id set exactly matches the journal. It then writes an immutable trade_cost_manifests row and a separate live_closed_trade_outcomes row. These LIVE outcomes are not PAPER fills and are not automatically fed into PAPER learners.

Refundable ATA rent still locked is exposed separately as a cash requirement. It is not deducted from realized economic PnL. The current sealer rejects non-zero rent loss because an irreversible rent-loss proof contract is not yet implemented; missing evidence is never converted into zero.
