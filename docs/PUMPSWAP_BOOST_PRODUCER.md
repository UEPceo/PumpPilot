# PumpSwap boost producer (2026-12-18)

Operator decision 2026-12-18, phase 2 of 2: quote/execution-readiness
for graduated PumpSwap boost pools from dual-RPC quorum pool state.
Phase 1 (#604) proved the venue vault identity for holder
concentration; this phase makes the same pools quotable. Thresholds
are unchanged, the component stays `partial`, `execution_ready` stays
`false`, and nothing here builds, simulates, signs or broadcasts a
transaction. No LIVE.

## Reserve semantics (proven, not invented)

Sources: Pump public docs on effective quote reserves and the
virtual-quote-reserves fee adjustment (pinned IDL commit
`e244b35ba70864c029411e81ed1bbd4dee4d2926`), cross-checked against
production pool state (graduated pools carry ~17.58 SOL of boost
sigma; 67.41 SOL real + 17.58 SOL virtual = 84.99 SOL effective at
migration).

- Pricing (buy and sell) uses **effective quote reserves**:
  `quote_vault.amount + Pool.virtual_quote_reserves`, where
  `virtual_quote_reserves` is a signed `i128`. The base side is the
  raw base vault amount.
- v2 trades keep protocol/creator fees in the quote vault, booked in
  `Pool.protocol_fees` / `Pool.creator_fees` (fee buckets), and
  subtract the same amount from `virtual_quote_reserves`. Waiting
  fees are never liquidity: **real (spendable) quote reserves** are
  `quote_vault.amount - protocol_fees - creator_fees`.
- A pool is **boosted** when the boost sigma
  `virtual_quote_reserves + protocol_fees + creator_fees` is non-zero.
  Effective reserves = real reserves + boost sigma. The sigma shapes
  the price but is not in the vault, so a sell whose gross outflow
  exceeds post-buy real reserves cannot be paid.
- Fail-closed, with concrete reasons, when semantics are unproven:
  negative boost sigma (`pumpswap_boost_sigma_negative_unproven`),
  fee buckets exceeding the vault
  (`pumpswap_fee_buckets_exceed_quote_vault`), sell gross above real
  reserves (`pumpswap_sell_exceeds_real_quote_reserves`), and
  special fee modes mayhem/cashback
  (`pumpswap_special_fee_mode_not_supported`, unchanged).

## Producer

`collector/pumpswap_quotes.py` reads pool, both vaults, mint, global
config and fee config from both RPC providers and requires
byte-identical state (slot gap ≤ 32), exactly as before; boost pools
are no longer rejected. The round trip is the exact 0.03 SOL size
with the complete fee schedule: venue protocol/creator/LP tiers from
the dual-RPC fee evidence (buyback is a slice of the protocol fee,
not an extra fee), Token-2022 transfer fees, signature fee, dual-RPC
priority-fee quorum, explicit Jito policy-zero (`not_routed_in_paper`)
and ATA rent cash. The persisted payload now carries the quorum
reserve state (base/quote vaults, signed virtual reserves, fee
buckets, effective/real reserves, boost sigma), gross buy/sell
impacts and the chosen transfer-fee parameters, so the envelope can
recompute the quote exactly instead of trusting amounts.

Refresh/freshness mirror the bonding-curve venue (#596): hot mints
are quoted first by the curve/PumpSwap loop (graduated mints route to
the PumpSwap producer inside `observe_curve_mint`), hot refresh
90 s / due override 75 s inside the 120 s component-age bound, and
the decision-boundary endpoint returns a fresh (≤ 3 s) PumpSwap quote
for graduated mints under the same 90 s per-mint throttle. No extra
RPC budget is spent: same dual-RPC reads as the previous rejection
path, no Alchemy/OrbitFlare holder quota touched.

## Envelope

`collector/execution_venue.py` gains the `pumpswap` venue with the
same thresholds as Jupiter/curve: age ≤ 120 s, exact size, impacts
≤ 3/5 pp, round-trip cost ceiling, provider quorum fields, sell
depth ≥ 2 recomputed from the same persisted reserves at
1x/2x/3x/5x under the 2 pp impact cap (real-reserve payout check
included, so boost sigma never inflates depth). A payload that does
not recompute exactly from its reserves, is stale, priority-
incomplete or claims `execution_ready` yields a missing component.
Precedence: fresh Jupiter route > bonding curve > PumpSwap.
The hot router counts a fresh valid PumpSwap quote as quotable and
boost pools are no longer known-non-quotable; special-fee and
non-SOL venues remain so.

## Remaining gate for `evidence_validated > 0`

This removes the execution-readiness blocker for graduated boost
mints. Evidence still requires the whole envelope simultaneously
fresh on one hot mint: complete launch behaviour (created-slot dual
coverage), token control with holder concentration inside thresholds
(top1/top5/top10 after proven vault exclusion), 35 contiguous
candles, and the ≤ 3 s decision-boundary sell quote. The gross edge
remains `None` without a closed cohort (issue #500); calibration
entries are the path to the first cohort.
