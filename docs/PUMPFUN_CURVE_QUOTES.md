# Pump.fun curve quote ingestion

## Source and trust model

PumpPilot does not call undocumented pump.fun website endpoints. The official Pump.fun developer API documents profile, graph, content, leaderboard and public-wallet-position data, not a supported market quote route. The collector reads the official Pump bonding-curve program account through two separately configured Solana HTTPS RPC providers.

- Program: `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P`.
- PDA seeds: `bonding-curve`, then the mint public key.
- Commitment: `confirmed`.
- Both providers must return the same account state and be within two context slots.
- Account owner and Anchor discriminator are validated before decoding.
- Legacy 81-byte accounts are interpreted as SOL-quoted; the documented appended quote-mint extension is read when present. Non-SOL quotes fail closed.
- Completed curves fail closed because they have migrated to PumpSwap, whose pool layout and quote path are not implemented here.

## What is stored

The collector polls recent Pump launches, derives the bonding-curve PDA, and stores reserve snapshots plus a configured SOL-size gross buy/sell estimate. The current default size is 0.1 SOL and can be changed with `PUMPFUN_CURVE_QUOTE_SIZE_SOL`. Poll interval and batch size are configurable with `PUMPFUN_CURVE_QUOTE_POLL_SECONDS` and `PUMPFUN_CURVE_QUOTE_BATCH`; the default batch is two mints because each fee-aware quote fans out to multiple reads on both RPC providers.

The quote is a constant-product reserve estimate with integer rounding. It is not a signed transaction, transaction simulation or executable fill. Fee-tier decoding is intentionally not approximated: dynamic protocol/creator fees, Token-2022 transfer fees, account initialization/rent, priority fees and tips are not included. Thus the schema hard-codes `fee_schedule_complete=false` and `execution_ready=false`.

## Connection to the brain and executor

The authenticated internal market-context endpoint exposes the latest curve quote. The candidate queue includes the same quote evidence. The Rust PAPER supervisor persists the nested quote with its WATCH observation for StrategyInput construction and audit.

A strict execution evidence validator now exists at `collector/execution_readiness.py`. It checks fresh BUY and SELL legs, fee schedule and account digests, dual-RPC slot provenance, blockhash expiry, canonical ATA derivation, exact token/quote deltas, priority/network/rent/tip reconciliation, Token-2022 transfer-fee calculations and exact BUY→SELL token-lot/state continuity. It is a validator, not a quote producer or transaction simulator.

The Rust PAPER entry boundary now calls a shared `paper_fill_evidence_ready` gate before opening a ledger position. Indicative quotes, quote-model profitability estimates, BUY-only simulation and incomplete execution evidence cannot create fills. The current collector quote adapter remains `execution_ready=false`, so new entries remain blocked until a venue-matched producer supplies both fully evidenced legs.

The local-validator Pump/PumpSwap fixture can execute a sequential BUY→SELL using a disposable local payer and a journal, but acceptance on cloned live program/pool state and restart recovery still need to pass. Jupiter has unsigned-order preflight and dual-RPC ALT attestation; a generic stateful localnet route clone and exact BUY→SELL lifecycle are still missing.

Remaining work, in order:
1. Complete fee-aware transaction/evidence producers for Pump bonding curve, PumpSwap and Jupiter, including ATA/rent, Token-2022 and exact-size route state.
2. Execute both legs on one stateful local fork; SELL must consume the exact net amount acquired by BUY. For Jupiter, clone and attest all route accounts, programs and ALTs.
3. Reconcile simulations, finalized localnet metadata and durable journal entries, then map the validated evidence into canonical StrategyInput.
4. Run the full PAPER lifecycle and failure-recovery acceptance. Do not allow the PAPER supervisor to create entries without `execution_ready=true`.
5. Build the complete chronological OOS cohort, including failed/non-sellable launches, and evaluate net expectancy, PF, drawdown and confidence bounds before any strategy promotion.

No quote or localnet result is a proof of Mainnet profitability. LIVE signing and broadcast remain disabled.
