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

The quote is a constant-product reserve estimate with integer rounding. Its net-evidence payload includes decoded Pump fee tiers, Token-2022 transfer fees, the base network-fee assumption, account-scoped dual-RPC priority-fee estimates, explicit PAPER no-Jito policy and (when available) a dual-RPC ATA rent reserve. It is not a signed transaction, transaction simulation or executable fill: the schema keeps `execution_ready=false` unconditionally.

## ATA rent reserve evidence

The fee-aware Pump curve quote derives a conservative ATA rent reserve instead of assigning a fixed 165-byte rent constant.

- The mint owner and bytes come from the same dual-RPC, byte-identical mint account batch used by the quote.
- Legacy SPL mints use the fixed 165-byte token-account layout.
- Token-2022 mints include the ATA program's automatic ImmutableOwner extension and the account extensions required by the supported mint extension set (currently TransferFeeConfig, NonTransferable and TransferHook). Unsupported or malformed extensions fail closed.
- Both independent RPC providers must return the same positive value for `getMinimumBalanceForRentExemption(account_data_len)`.
- The quote producer has no trader wallet, so it cannot prove whether that wallet's ATA already exists. The value is therefore an upper-bound reserve assuming a missing ATA, not an observed deposit. Actual deposit and recoverable rent remain null until a wallet-scoped transaction/ledger observation proves them.
- The same ATA is reused by the sell leg, so the incremental sell-leg reserve is zero. The buy reserve is not deducted from `all_in_net_pnl_lamports` or the curve's measured round-trip cost; it is included in `cash_required_total_lamports`.
- Compatibility caveat: the current PAPER quote contract also maps this reserve into the legacy `rent_fee_lamports` field. `paper_quote_contract` therefore includes it in its conservative *stressed-return fee drag* and can reject candidates more aggressively than a model that treats rent solely as reserved capital. This is a conservative screening penalty, not an assertion that rent is spent or economically lost. Separating capital reserve from stressed economic fees requires a deliberate PAPER contract change and dedicated regression review; it is not part of this patch.

Provider disagreement, RPC failure, or an unsupported Token-2022 extension leaves rent reserve unknown and `cash_requirements_complete=false`. This does not change `execution_ready=false`, PAPER fill behavior, or LIVE authorization. Exact payer ATA existence, transaction construction, simulation and post-execution lamport deltas remain separate requirements.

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
