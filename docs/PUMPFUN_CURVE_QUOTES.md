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

## ATA rent reserve evidence

The fee-aware net quote carries a dynamic ATA rent reserve instead of a fixed 165-byte rent constant (recovered PR #690, integrated into the batch-26 economic contract in `collector/economic_contract.py`).

- The mint owner and bytes come from the same dual-RPC, byte-identical mint account batch used by the quote; no extra mint read.
- Legacy SPL mints use the fixed 165-byte token-account layout (exact by protocol construction).
- Token-2022 mints are sized from their TLV extensions (`collector/pump_ata_rent.py`): the ATA program's automatic ImmutableOwner extension plus the account extensions the mint requires (TransferFeeConfig → TransferFeeAmount, NonTransferable → NonTransferableAccount, TransferHook → TransferHookAccount). Unsupported or malformed extensions fail closed to the labelled conservative reserve (4,000,000 lamports, `rent_exact=false`), never to a guessed size.
- Both independent RPC providers must return the same positive value for `getMinimumBalanceForRentExemption(account_data_len)`. Because that value is a pure function of the account size and the network rent sysvar, dual-RPC answers are cached per data length (`PUMP_ATA_RENT_CACHE_TTL_SECONDS`, default 3600 s); every refresh re-queries both providers and re-checks agreement, and a failed refresh never serves a stale value.
- The quote producer has no trader wallet, so it cannot prove whether that wallet's ATA already exists. The value is therefore an upper-bound reserve assuming a missing ATA (`ata_existence="unknown_assume_missing"`), not an observed deposit. Actual deposit and recoverable rent remain null until a wallet-scoped transaction/ledger observation proves them.
- The same ATA is reused by the sell leg, so the incremental sell-leg reserve is zero.
- Semantics: rent is recoverable reserved capital. It is included in `cash_required_total_lamports` (quote + execution fees + reserve) so sizing can require the cash, and it is **never** deducted from `all_in_net_pnl_lamports` or the round-trip cost fraction. Venue components expose it as `rent_and_ata_reserve_lamports` and leave the legacy `rent_and_ata_cost_lamports` field null for the curve and PumpSwap venues. Compatibility note: the per-leg `rent_fee_lamports` field of the PAPER quote contract still carries the reserve value, where it acts as a conservative stressed-screening drag — a screening penalty, not an assertion that rent is spent or lost.
- PumpSwap keeps its own rent accounting fields and payload; it shares only the measurement primitive (its snapshot sizes the base mint's ATA from the coherent batch and fetches the same cached dual-RPC evidence). Neither route reuses the other's rent calculation.
- A payload claiming the measured basis (`dual_rpc_measured_exact_account_size`) must carry provenance that re-derives in `collector/execution_venue.py` (dual-RPC markers, distinct hosts, account length ↔ extension set, reserve and cash totals recompute); tampered or dropped provenance fails closed.

Provider disagreement, RPC failure, or an unsupported Token-2022 extension leaves the reserve on the labelled conservative path. None of this changes `execution_ready=false`, PAPER fill behaviour, or LIVE authorization.

## Connection to the brain and executor

The authenticated internal market-context endpoint exposes the latest curve quote. The candidate queue includes the same quote evidence. The Rust paper supervisor consumes the queue and persists the nested quote with its WATCH observation, preserving it for later StrategyInput construction and audit.

The current connection is deliberately evidence-only. It does not authorize entries, create paper fills, or sign/broadcast transactions. The existing candidate adapter still marks `strategy_input_ready=false` and `entry_authorized=false`. The next required work is:

1. Decode the current Pump fee configuration and fee tiers from verified on-chain layouts.
2. Add exact PumpSwap pool state and size-specific buy/sell quotes after graduation.
3. Include Token-2022 transfer fee extensions, rent/ATA and network/priority costs.
4. Simulate transactions and validate exact token/quote deltas.
5. Build the canonical Rust StrategyInput from complete, fresh, provenance-bearing evidence.
6. Connect only fully costed quotes to the paper executor; require a fresh exit quote and reconciled paper ledger before any entry.
7. Validate chronologically on real data before considering a separately approved LIVE signer.

No quote in this stage is considered an executable price or proof of profitability.
