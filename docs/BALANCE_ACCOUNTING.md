# Wallet balance delta ledger

## Purpose
This module records owner-level balance changes observed in confirmed transaction metadata. It is an accounting evidence layer, not a PnL calculator and not an order-sizing signal.

## Supported inputs
- SPL token balances from `meta.preTokenBalances` and `meta.postTokenBalances`.
- Exact raw integer amounts and decimals; floating-point `uiAmount` is never used.
- Wallet ownership is accepted only when the RPC balance row explicitly identifies the owner.
- Recognized quote mints are wrapped SOL and USDC. Additional quote assets require explicit review and tests.
- Native SOL lamport delta, transaction fee and whether the actor was the fee payer are stored separately.

## Conservative semantics
The token and quote values are **owner net transaction deltas**, not guaranteed amounts attributable to an individual Pump instruction. A transaction can contain several transfers or instructions. The ledger therefore records the attribution method and never promotes these deltas directly to a realized trade or PnL.

Native SOL balance changes include rent, transfers and other lamport movements. They are never relabelled as a quote amount. `meta.fee` is the total transaction fee; priority-fee decomposition and MEV cost are not inferred.

If the owner is missing, token balances are malformed, multiple quote assets have non-zero deltas, or the sign conflicts with the decoded buy/sell relation, the record is retained with a non-complete status. Unknown cases fail closed for downstream accounting.

## Stored statuses
- `complete`: token and one recognized quote net delta are present with expected directions.
- `token_delta_missing`: no explicit owner/mint token balance pair.
- `direction_mismatch`: token delta sign conflicts with buy/sell instruction.
- `quote_delta_ambiguous`: multiple recognized quote mints changed.
- `quote_delta_missing`: no recognized quote token delta.
- `quote_direction_mismatch`: quote net delta sign conflicts with buy/sell.
- `invalid_balances`: malformed raw amount, decimals or lamport values.
- `meta_missing`: transaction metadata absent.

## Release boundary
The ledger does not yet calculate closed-wallet PnL, FIFO lots, cost basis, slippage, priority fees, MEV or fill probability. It must be cross-checked against independently decoded mainnet transactions before use in strategy scoring. A positive/negative balance delta is not by itself proof of a profitable/unprofitable trade.
