# All-in transaction attempt cost accounting

## Purpose

PumpPilot must score trades on net outcomes after every landed attempt, not just successful BUY/SELL simulations. A landed failed transaction still pays the network fee. Priority fees are already part of Solana transaction `meta.fee` and must not be added a second time. Jito tips and rent deposits/refunds count only when finalized transaction evidence proves them. Unknown outcomes are never zero.

## Accounting contract

`collector/all_in_cost_model.py` validates and aggregates attempt evidence. Every landed attempt must include finalized status, slot, timestamp, evidence digest, dual-RPC agreement, total `meta.fee`, separately derived priority attribution, observed Jito tip, rent deposits and actual rent refunds. Failed landed attempts must include their transaction error.

Base fee is `meta.fee - priority_fee`. Total network cost remains `meta.fee`; do not sum base fee + meta.fee. All-in attempt cash cost is:

`meta.fee + observed_jito_tip + rent_deposit - actual_rent_refund`

Rent still locked is reported separately. It is cash unavailable but remains an on-chain asset; report cash requirement and realized rent loss separately. The validated PAPER round-trip PnL excludes refundable rent deposits and records BUY/SELL rent locked separately; only a proven account-close shortfall can become realized rent loss. Gross trade PnL passed to `apply_all_in_attempt_costs` must come from swap-side quote/token deltas and exclude fees, tips and rent cash movements. Do not feed wallet lamport deltas as gross PnL or costs will be double-counted.

A confirmed-not-landed attempt is zero-cost only with dual-provider proof and explicit zero-cost fields. A finalized landed failure pays its exact `meta.fee`, but has zero Jito tip and rent state changes because Solana rolls back all transaction state atomically; the accounting validator rejects any failed-attempt tip or rent amount. Unknown outcomes, missing fees, ambiguous signature status or missing provenance fail closed. Duplicate attempt IDs are rejected.

## Finalized evidence producers

The LIVE finalized-attempt producer now:
- derives priority-fee attribution from finalized Compute Budget instructions;
- observes Jito tips from top-level and inner SystemProgram transfers to the validated Jito tip-account set, including loaded addresses;
- records wallet-funded SPL Token/Token-2022 account creation deposits and observed CloseAccount rent refunds;
- excludes WSOL token principal from rent refunds and reports remaining locked rent separately;
- treats missing inner instructions, unsupported account-creation patterns, ambiguous sources, untracked closures and create-then-close token accounts within one attempt as unknown; locked rent is calculated per account so unrelated refunds cannot offset new deposits;
- treats landed failed transactions as paying `meta.fee` but having zero tip/rent state changes due to Solana transaction atomic rollback.

Landed attempts must carry explicit dual-RPC reconciliation, `attempt_cost_evidence_complete=true`, finalized `meta.fee` provenance, Compute Budget priority-fee attribution, complete Jito instruction evidence and complete ATA/rent instruction evidence. A completeness boolean without these source fields is rejected. SHA-256 detects changes to normalized evidence but is not a provider signature. The production caller must derive dual-provider claims only from actual independent finalized RPC reconciliation and retain raw per-provider evidence/provenance. SHA-256 detects changes to normalized evidence but is not a provider signature. The production caller must derive dual-provider claims only from actual independent finalized RPC reconciliation and retain raw per-provider evidence/provenance.

## Remaining work before strategy promotion

Quote-time cost forecasts still need realistic account-scoped priority-fee samples, actual transaction CU limits, dynamic Jito tip-floor estimates and explicit failure/landing probabilities. A quote forecast is not realized spend. Historical strategy metrics and expectancy have not yet been rebuilt from the complete attempt ledger. Unsupported rent patterns remain fail-closed.

## Acceptance

- Failed landed attempts contribute their actual transaction fee.
- Unknown outcomes cannot be treated as zero cost.
- Priority fee is not double-counted inside `meta.fee`.
- Jito tips require observed finalized transfer amounts.
- Rent deposits and actual refunds remain separately auditable.
- Historical metrics are rebuilt from complete attempt evidence before any edge is considered all-in.
