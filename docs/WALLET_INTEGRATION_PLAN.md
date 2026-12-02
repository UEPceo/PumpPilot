# PumpPilot wallet and real-execution integration plan

## Current boundary

PumpPilot is paper-only. The current Android app has device pairing for the collector, not wallet pairing. No live order builder, transaction signer, submission path or live-position ledger exists. The new schema only records a public wallet identity and a disabled live-execution policy; it does not activate trading.

Pump.fun's official Developer API is read-only. It can provide public indexed data, but cannot create, sign, transfer or trade. It must not be used as a wallet connection or transaction API. Official docs: https://docs.pump.fun/terms/ and https://docs.pump.fun/authentication/.

## Android wallet connection

For an existing self-custody wallet on Android, use standard wallet protocols rather than looking for a proprietary trading API:
- Backpack and Solflare are currently listed as Solana Mobile Wallet Adapter-compatible wallets. MWA lets PumpPilot request authorization and submit transaction bytes for wallet-side signing.
- Phantom supports Android app integration through its mobile deeplink flow. It is an alternative adapter, not a generic server API.
- MWA and deeplink signing normally require the wallet app and user approval. They are suitable for user-confirmed trades, but they do not provide unattended 24/7 signing while the phone is asleep.

For autonomous operation, separate the user's everyday wallet from a dedicated, low-balance bot wallet. The signer should be a pluggable managed signer (for example Turnkey or Privy) with policy-enforced program allowlists, max SOL per trade/day, rate limits, and emergency revocation. Solana Keychain documents a common signer interface across managed wallet/KMS backends. Do not send a seed phrase or raw private key to PumpPilot's general API, database, logs, ChatGPT, or a trading-data provider. This requires an explicit custody/provider decision before implementation.

Official references:
- https://wallets.solanamobile.com/
- https://docs.phantom.com/solana/integrating-phantom
- https://solana.com/developers/docs/core/transactions/signing-in-production
- https://solana.com/developers/docs/tools/keychain/choosing-a-backend

## Android wallet connection

Preferred integration: Solana Mobile Wallet Adapter (MWA) via the official Solana Mobile Android client library. The current Android dependency candidate is `com.solanamobile:mobile-wallet-adapter-clientlib:2.2.0` (or its KTX artifact if the official integration sample uses it); pin the selected artifact and verify its transitive dependencies before enabling it in the Android build. MWA establishes an encrypted local wallet session and supports authorization and transaction signing. The app requests authorization, obtains the public address and stores only the wallet authorization token using Android Keystore. The wallet retains custody of all private keys and requires its own transaction approval flow.

Official protocol and integration references:
- https://solana-mobile.github.io/mobile-wallet-adapter/
- https://solana-mobile.github.io/mobile-wallet-adapter/spec/spec.html
- https://github.com/solana-mobile/mobile-wallet-adapter

The app must verify the wallet's returned cluster and public key, and link that public key to a PumpPilot account only after a domain/app identity check and a fresh signed challenge. The 027 migration pre-creates a `live_execution_controls` row for every paper account with `mode='disabled'` and zero limits; no existing account can accidentally become armed. A public address alone is not proof of control. The backend stores public key, provider, cluster, verification signature and timestamps only. It never receives the MWA auth token or any private key material.

## Official pump.fun Developer API (read-only)

The collector now supports the official https://api.pump.fun/v1/portfolio-summary?user=<wallet>&period=1d read endpoint. It polls only verified mainnet wallet links, on the server, at a configurable interval (default 60 seconds). The API key is stored only as PUMPFUN_API_KEY in the collector's secret environment. Responses and upstream error classifications are stored in pumpfun_read_observations and surfaced in the expandable brain telemetry.

The official API is not the live token-market feed: its documented scope families are profiles, social graph, content/callouts, leaderboards, and wallet positions/portfolio. Its default rate limit is 2 requests/second and the service can return a region-restriction error. It does not expose a buy/sell execution API. PumpPilot must continue to use dual-provider Solana RPC/WebSocket and reconciled on-chain events for live price, liquidity, trades, curve state, holders and execution readiness. Pump.fun portfolio snapshots are supplementary account context, not a substitute for on-chain truth.

Apply migration 029_pumpfun_readonly_observations.sql after 028_autonomous_candidate_queue.sql.

## Turnkey bot wallet: prepared integration (signing still disabled)

The selected architecture is now **a separate Turnkey-managed Solana wallet for the bot**, while the user's personal wallet remains an independent control/ownership wallet. The two addresses must never be treated as interchangeable:
- Personal wallet: stored only as a public identity in the existing personal-wallet link flow; it does not hold the bot's signing key.
- Bot wallet: a dedicated Turnkey wallet in a dedicated sub-organization, funded only with the bounded operating float. The collector/API server receives only Turnkey API credentials and non-secret wallet identifiers; it never receives the wallet seed phrase or raw Solana private key.
- The API keypair used to stamp Turnkey requests is itself sensitive and is server-only. Never put it in Android BuildConfig, app assets, logs, Git, screenshots, chat, or database rows.

### Implemented preparation

- Added `collector/turnkey_signer.py`, using Solana Foundation's `solana-keychain[turnkey]` implementation.
- The adapter currently performs **availability preflight only**: it checks Turnkey authentication and that the configured Turnkey private-key resource corresponds to the configured Solana public key. It never calls `sign_transaction`.
- Added authenticated `GET /v1/wallet/turnkey/status` (scope `wallet:read`) and included the redacted status in strategy telemetry and the brain's context.
- Added server-only configuration variables to the API container and an Android status indicator. No signing endpoint, transaction broadcast endpoint, live order builder, or live ledger was added.
- The status response always reports `signing_enabled=false` and `live_execution_enabled=false`. Missing credentials, dependency errors, timeouts, mismatched key metadata, or provider errors remain fail-closed.
- The configured Turnkey key material is cached only in process memory as SDK configuration and is not persisted to PostgreSQL. Status results are cached for 30 seconds.

### Turnkey account setup required

1. Create a Turnkey organization and a **dedicated bot sub-organization**. Do not reuse the personal wallet or a wallet used for savings.
2. In that sub-organization, create a Solana wallet on Mainnet and record its Solana public address and the wallet account's private-key resource ID.
3. Create a dedicated Turnkey API key for the backend integration. For the current connectivity preflight it needs the documented `whoami` and `get_private_key` read operations; a future signing phase will additionally require the transaction-signing activity. Use the minimum API permissions necessary; do not use a root user/API key that can bypass the policy engine for routine signing.
4. Configure the API keypair, organization ID, private-key ID and expected Solana public key in the server secret manager using the `TURNKEY_*` variables in `.env.collector.example`. `TURNKEY_PAPER_ACCOUNT_ID` must exactly match the PumpPilot account UUID returned by strategy telemetry; the preflight rejects a mismatch. `TURNKEY_API_PRIVATE_KEY` is the hex-encoded P-256 API signing key, not the Solana wallet private key.
5. Apply Turnkey policies before any signing is considered. Start with deny-by-default. Allow only the reviewed Pump/PumpSwap program IDs and exact approved instruction families. Restrict quote asset, maximum SOL spend per transaction, maximum aggregate daily spend, wallet identity and any fee recipient constraints. Keep policy changes under operator approval; never give the bot permission to modify its own policy or API credentials.
6. Fund the bot wallet only after the public key has been independently verified. Start with a small test amount and maintain a separate SOL fee reserve.
7. Check the authenticated wallet status endpoint. The status must be `connected`, the returned public key must match the independently verified bot wallet, and the personal wallet address must be different.

### Mandatory release gates before enabling any signature

- Pin and audit the current Pump and PumpSwap IDLs/program IDs and migration routing; reject unknown programs and unknown instructions.
- Build a transaction from a verified quote, decode every instruction and account meta, simulate the exact bytes, and compare the signed transaction byte-for-byte except for expected signature fields.
- Enforce limits in both PumpPilot and Turnkey policies. PumpPilot limits alone are not a security boundary.
- Add a dedicated live-order state machine and live fill/fee ledger with idempotent submission, blockhash expiry, retry/reconciliation and duplicate prevention.
- Verify signatures and transaction status independently through both Solana providers; reconcile actual token and SOL balance changes before considering an order filled.
- Add circuit breakers for stale data, RPC disagreement, strategy degradation, slippage, liquidity loss, daily loss, repeated failures and emergency revocation.
- Complete devnet/sandbox tests, adversarial transaction tests, static checks and a documented operator runbook.

**Current state: PREPARED / NOT ARMED.** No wallet has been created or funded by this code change. No transaction has been signed or broadcast. There is deliberately no method or endpoint exposed to execute a live trade. The user must complete Turnkey account setup and provide server-side credentials before connectivity can be verified; even then the integration remains read-only until the separate release gates and explicit activation are completed.

## Pump.fun transaction construction

Trading transactions must be constructed from pinned, reviewed Pump program IDLs/SDK versions and the correct current Pump/PumpSwap program routes. The transaction builder must:
1. Resolve token migration state and select the correct bonding-curve or PumpSwap path.
2. Fetch a fresh blockhash and current account state.
3. Build a size-specific buy quote and a separate size-specific sell quote.
4. Calculate protocol, pool, priority, network and token fees, slippage and price impact.
5. Simulate the exact unsigned transaction and decode all instructions before wallet presentation.
6. Verify mint, token account, quote asset, maximum SOL spend, minimum token output, fee recipients, program IDs, account metas and expiry.
7. Request wallet signing; verify the returned signature and transaction status at confirmed/finalized commitment.
8. Reconcile actual fills and fees from chain data before updating the live ledger.

The wallet must display a human-readable transaction summary. A transaction that differs from the quote or policy after signing is rejected. Do not silently retry a signed transaction with changed parameters.

## Live execution release gates

Live execution remains disabled until all are independently verified:
- Mainnet wallet authorization and signed challenge.
- Correct program/IDL pin and route selection across bonding curve and PumpSwap migration.
- Dual-provider slot/transaction agreement and bounded freshness.
- Executable buy and sell quotes for the exact size.
- Simulation and instruction allowlist pass.
- Explicit user limits: max trade, daily loss, concurrent positions, slippage and priority fee.
- Durable nonce/idempotency and signature reconciliation.
- Kill switch, daily-loss latch and wallet revocation path.
- At least 30 days of paper/shadow telemetry with positive out-of-sample net expectancy after all costs.
- Manual user arming; no automatic transition from paper to live.

## Automation constraint

MWA is an interactive wallet-signing protocol, not a remote custody service. A mobile wallet may require approval for every transaction. Background autonomous trading must not be implemented by exporting a seed phrase, storing a raw private key in the collector, or hiding signing from the user. If unattended execution is later required, it needs a separate, explicitly authorized signer architecture and a dedicated security review. It is not part of this phase.

## Data and state model

Migration 027 adds `paper_wallet_links` and `live_execution_controls`. The latter defaults to `disabled`, zero trade limits and explicit confirmation. No application code can arm it yet. The paper ledger remains the only execution ledger until a separate live ledger is designed and audited.


## Execution provider choice

PumpPortal's Local Transaction API can return an unsigned serialized transaction; PumpPilot would still validate it, obtain a wallet signature and submit it through its own RPC. Its published Local API fee is 0.5% per trade, before network/pool fees. Its Lightning API submits on behalf of the wallet and publishes a 1% fee; it is not the preferred initial route because it introduces a third-party execution trust boundary. These are execution-building/submission services, not wallet custody integrations. If evaluated, only the Local Transaction API should be used in the first integration, with exact instruction decoding and simulation before signing.

References:
- https://pumpportal.fun/local-trading-api/trading-api/
- https://pumpportal.fun/fees/

No real transaction has been enabled by this change. Live execution remains disabled pending the release gates above, a selected signer model, verified Android app identity and explicit operator approval.
