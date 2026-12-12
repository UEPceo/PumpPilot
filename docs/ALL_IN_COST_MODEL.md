# All-in transaction attempt cost accounting

## Purpose

PumpPilot must score trades on net outcomes after every landed attempt, not
just successful BUY/SELL simulations. A landed failed transaction still pays
the network fee; priority fees are already part of Solana transaction
`meta.fee` and must not be added a second time. A Jito tip is counted only
when an on-chain transfer is observed. A confirmed-not-landed attempt is
zero-cost only with dual-provider proof; an unknown outcome is never zero.

## Accounting contract

`collector/all_in_cost_model.py` validates and aggregates attempt evidence.
Every landed attempt must include a canonical SHA-256 digest of the complete evidence object (excluding only the digest field); the validator recomputes it and rejects tampering. Every landed attempt must include:

- finalized status (success or failure), slot, timestamp and evidence digest;
- dual-RPC agreement;
- total `meta.fee`, separately derived priority fee, observed Jito transfer;
- rent deposits and actual rent refunds;
- an explicit transaction error for a landed failure.

Base fee is `meta.fee - priority_fee`. Total network cost remains
`meta.fee`; do not sum base fee + meta.fee. All-in attempt cash cost is:

`meta.fee + observed_jito_tip + rent_deposit - actual_rent_refund` (cash outflow).

Rent still locked is reported separately. Until rent is actually refunded, it
remains a cash requirement and is conservatively included in the cash-cost
series. This avoids assuming that an ATA will later be closed or rent recovered.

A confirmed-not-landed attempt must carry a dual-RPC not-landed proof and
zero chain-cost fields. An unknown outcome, missing fee, ambiguous signature
status or missing provenance fails closed. Duplicate attempt IDs are rejected.

Gross trade PnL passed to `apply_all_in_attempt_costs` must be derived from
swap-side quote/token deltas and exclude network fees, tips and rent cash
movements. The helper subtracts every attempt cash movement associated with that trade,
including landed failures. Its result is a conservative cash-adjusted result,
not yet an economic expectancy metric: rent that remains locked in an open ATA
is cash unavailable but is still an on-chain asset. The final expectancy
pipeline must reconcile ATA closure/refund or the remaining rent-exempt account
balance and report both cash requirement and realized rent loss separately.
Do not feed wallet lamport deltas as gross PnL or fees will be double-counted.

## What this does not yet claim

This module is an accounting primitive, not a transaction builder or RPC
collector. It does not yet ingest finalized signatures from the live/paper
ledger, derive priority fee from compute-budget instructions, verify Jito tip
transfers, identify every created ATA/WSOL account, or rebuild historical
strategy metrics. Those integrations are required before any cost-complete
quote or strategy promotion.

Dynamic priority-fee estimates must use recent account-scoped samples and
the transaction's actual compute-unit limit. Jito tip estimates must be
market-derived and strategy/latency-specific; a fixed tip is not evidence.
Quote-time estimates remain forecasts. Realized expectancy must use actual
landed transaction metadata and refunds.

## Acceptance

- Failed landed attempts contribute their actual transaction fee.
- Unknown outcomes cannot be treated as zero cost.
- Priority fee is not double-counted inside `meta.fee`.
- Jito tips require observed transfer amounts from finalized instructions; a missing inner-instruction collection is unknown.
- Rent deposits and refunds remain separately auditable.
- All historical metrics are rebuilt from the complete attempt ledger before
  any edge is considered all-in.

## Provenance limitation

The canonical SHA-256 digest detects changes to a serialized evidence object after the digest is computed; it is not a provider signature and does not authenticate the source. Likewise, `provider_count=2` and `provider_agreement=true` are normalized assertions, not independent RPC verification performed by this module. The production caller must derive them only from the actual dual-provider finalized reconciliation path, retain both provider observations, and reject disagreement. The pure accounting helper does not fetch RPC data or establish provider identity by itself. A future durable attempt ledger must preserve the raw per-provider evidence and its provenance separately from the normalized cost row.
