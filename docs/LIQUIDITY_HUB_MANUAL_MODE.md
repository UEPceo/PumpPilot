# PumpPilot Liquidity Hub — Manual Mode

> **Implementation handoff for Muse**
>
> **Prepared by ChatGPT (OpenAI), 2026-12-27**, following the product/architecture discussion with the project owner. This specification and handoff document were authored by ChatGPT so Muse can find the task and implement it. It is not a claim that the feature has already been implemented.
>
> **Status:** product specification plus isolated read-only Python starter modules and tests. The end-to-end feature is not implemented: no collector/API/DB/Android integration, deployment, wallet integration, or on-chain transaction has been performed by this PR.

## 1. Product decision

Add a new **Liquidity** (or **Earn**) tab to the native Android PumpPilot app. Its purpose is to discover, compare, and monitor on-chain liquidity pools so the user can decide whether to provide liquidity manually.

**This is a user-operated discovery and portfolio-monitoring feature, not an autonomous investment system.**

The bot must never allocate funds to pools on its own. In particular:
- No autonomous deposits, withdrawals, rebalancing, compounding, reinvestment, or strategy execution.
- No background transaction signing or broadcasting.
- No automatic use of trading capital or realized profits.
- No scheduled or threshold-triggered liquidity actions.
- Showing, ranking, or recommending a pool must never authorize a transaction.
- Every future deposit or withdrawal must require a distinct, explicit user action and a final transaction-level confirmation showing the exact pool, assets, amounts, fees, and destination/programs.
- If transaction execution is not yet safely supported, the UI must remain informational and link to a verified official protocol interface; do not simulate a completed deposit.

The existing VPS-first model remains unchanged: the VPS hosts data collection, analysis, API and reconciliation; Android is the control/visualization client, not the trading host.

## 2. Initial scope

### In scope
1. Discover supported Solana liquidity pools using documented, attributable data sources.
2. Normalize pool and token metadata.
3. Display current and historical pool metrics with observation timestamps and source/provenance.
4. Calculate transparent, conservative estimates of fee yield and risk.
5. Rank pools using net, risk-aware metrics rather than headline APR alone.
6. Let the user inspect a pool and, where supported, open its verified official interface.
7. Monitor user-owned liquidity positions and their on-chain state when reliable wallet/position data is available.
8. Keep an auditable history of user-authorized actions and observed position changes.

### Explicitly out of scope for the first iteration
- Autonomous capital allocation or investment.
- Automatic deposits, withdrawals, range changes, compounding, or rebalancing.
- Custodial wallet creation or private-key/seed storage in Android, the API, or the collector.
- Treating token incentives/emissions as recurring trading-fee income.
- Claims of guaranteed, fixed, or risk-free APR/APY.
- Enabling LIVE trading or changing any existing trading/risk gates.

## 3. Android information architecture

Add a dedicated tab with these sections:

### Opportunities
A searchable/filterable list of pools, initially focused on established, liquid SOL/stablecoin and other well-supported pairs. Each row/card should show:
- Protocol and pool type (e.g. CPMM, CLMM, DLMM).
- Token pair and verified mint addresses.
- TVL and 24-hour volume, with timestamps.
- Fee tier / observed fee configuration where available.
- Historical fee yield and current estimated APR, clearly distinguished.
- Data freshness and confidence/completeness.
- Risk flags and a concise explanation.

### Pool analysis
A detail view containing:
- TVL, volume, fees and volume/TVL history.
- Fee APR versus incentive APR, separately.
- Estimated net yield after protocol, network, entry/exit and other known costs.
- Impermanent-loss / divergence-loss scenarios for relevant price moves and holding periods.
- Volatility, liquidity depth, concentration/range exposure and exit-liquidity indicators.
- Token, mint, freeze authority, Token-2022 extension and contract/program risk checks where applicable.
- Data sources, last update, missing fields and model assumptions.
- A clear warning when data is stale, incomplete, or not comparable.

### My positions
Show only positions attributable to a wallet explicitly connected/selected by the user or otherwise explicitly imported. Display deposited assets, current underlying amounts/value, accrued/claimable fees where verifiable, valuation timestamp, position range/status for concentrated liquidity, and unrealized PnL with assumptions. Do not label unclaimed or estimated fees as realized income.

### Activity
Show observed deposits, withdrawals, claims and position changes, with transaction signatures and finalized on-chain verification where available. Distinguish user-authorized transactions from externally observed wallet activity.

## 4. Quantitative methodology

Do not rank by advertised APR alone. At minimum, calculate and display separately:
- **Observed fee yield:** based on actual fees distributable to LPs (after protocol/creator splits) over a stated historical window, normalized against a clearly defined liquidity denominator. A provider's headline "fees" field must not be assumed to equal LP income.
- **Incentive yield:** token emissions/rewards, separated from trading fees and marked as variable/non-recurring. An absent incentive field is unknown, not zero; adapters may emit zero only after verifying that no active incentive applies.
- **Estimated gross APR/APY:** with explicit annualization method and observation window. The starter core's fee APR is a simple linear annualization of one 24-hour observation against snapshot TVL; it is a sensitivity indicator, not a forecast and not a compounded APY. A single day's volume/fees must never be described as sustainable yield.
- **Estimated net return:** subtract known entry/exit network fees (including priority fees/tips where applicable), swap costs, protocol costs, and non-recoverable account/position costs. Distinguish refundable rent principal from irrecoverable rent/fees: refundable rent is capital temporarily locked, not automatically a permanent expense. Unknown costs must remain unknown; never silently set them to zero.
- **IL / divergence scenarios:** show scenario assumptions, not a single falsely precise forecast. For CLMM/DLMM, account for out-of-range and inventory-composition risk; a static 50/50 CPMM IL formula is not sufficient for concentrated liquidity.
- **Exit liquidity and slippage:** estimate whether the position can be unwound under realistic trade sizes.
- **Risk flags:** token/mint authority and extension risks, pool/program/protocol risk, liquidity/volume instability, concentration, volatility, oracle/dependency risks where relevant.

Every metric must carry its time window, source, timestamp, and confidence/completeness status. Do not compare APRs across incompatible pool types or denominators without normalization. Avoid survivorship bias in historical research and do not infer future yield from a short-lived volume spike.

## 5. Initial protocol coverage

Research and prioritize documented Solana protocols such as Raydium, Meteora and Orca. PumpSwap may be evaluated as a separate, higher-risk venue, but must not receive preferential ranking merely because it is native to PumpPilot's trading universe.

Protocol support is not assumed just because a public endpoint exists. For each adapter, Muse must verify:
- Official documentation and program IDs.
- Pool identity and mint addresses from authoritative on-chain state.
- Supported pool types and fee mechanics.
- Position/account representation and withdrawal semantics.
- Rate limits, data freshness and source reliability.
- Whether the data source is read-only and whether its terms permit the intended use.

Do not invent API endpoints or trust token/pool labels without validating mint and program identity.

## 6. Architecture boundaries

Keep this module isolated from the trading strategy and execution path.

Suggested logical components (names are illustrative; follow existing repository conventions):
- `liquidity-collector`: read-only pool discovery and snapshots.
- `pool-normalizer`: protocol-specific state mapped to a common schema.
- `pool-analyzer`: yield, IL, liquidity and risk calculations.
- `liquidity-api`: authenticated read endpoints for Android.
- `position-indexer`: read-only wallet/position observation, only after explicit wallet selection.
- Android Liquidity UI: opportunities, analysis, positions and activity.

Prefer existing Rust/Python service boundaries and shared types over introducing a second runtime or unnecessary infrastructure. Do not add a new database or provider dependency without demonstrating why existing storage/collector infrastructure cannot support it.

Any future transaction path must be a separate, opt-in trust boundary. It must not be reachable from discovery, ranking, background jobs, push notifications, or strategy code. No signing/broadcast implementation is authorized by this specification.

## 7. Manual transaction safety contract (future phase only)

If a later, separately reviewed change adds in-app deposits/withdrawals:
1. User selects the exact pool and action.
2. App obtains a fresh transaction quote/preview from the trusted VPS/API.
3. Preview identifies exact program IDs, pool/mint addresses, token amounts, slippage bounds, network fees, rent/account creation costs and any protocol fees; unknown values are explicitly marked.
4. User reviews and confirms that exact transaction.
5. Wallet signs only the user-approved transaction using a secure, explicitly selected wallet integration. Never export private keys to the VPS.
6. Broadcast result is not treated as success until finalized on-chain state is reconciled.
7. Persist signature, slot, actual token deltas, fees/rent and resulting position state.
8. Provide clear failure/partial-execution handling and never automatically retry a value-moving transaction.

A quote, UI selection, app launch, notification tap, or prior approval must not count as transaction authorization.

## 8. Delivery phases

**Phase A — Read-only discovery:** protocol adapters, normalized pool snapshots, freshness/provenance and Android Opportunities list.

**Phase B — Quantitative analysis:** fee-yield methodology, net-cost model, IL scenarios, risk flags and pool detail view. Add tests against known protocol state and deterministic fixtures.

**Phase C — Position visibility:** explicitly selected wallet, read-only position indexing, valuation and activity reconciliation. No signing or broadcast.

**Phase D — Optional manual execution:** only under a separate PR and explicit owner approval, after wallet/security review, transaction simulation, exact-transaction confirmation, finalized reconciliation and dedicated tests. This phase is not authorized by the current PR.

## 9. Acceptance criteria

- [ ] New Android Liquidity/Earn tab, consistent with the existing native app architecture.
- [ ] Read-only discovery for each protocol adapter; verified pool and mint identities.
- [ ] Opportunity cards expose timestamps, provenance, freshness and missing-data state.
- [ ] Fee APR and incentive APR are separated; no headline APR presented as guaranteed income.
- [ ] Net-yield calculations disclose included and excluded costs.
- [ ] IL/divergence analysis distinguishes CPMM from CLMM/DLMM mechanics.
- [ ] Risk flags and stale/incomplete data prevent misleading “best pool” rankings.
- [ ] No changes to trading capital, trading strategy, PAPER/LIVE gates or execution readiness.
- [ ] No automatic or background transaction construction, signing, broadcasting, deposit, withdrawal, reinvestment or rebalancing.
- [ ] Tests cover normalization, calculations, stale/missing data, malformed/untrusted pool metadata and protocol-specific edge cases.
- [ ] Android build, backend tests, lint and required CI checks pass.
- [ ] Documentation explains data sources, limitations, and the manual-only operating model.

## 10. Handoff note for Muse

**This task was specified and the handoff document was created by ChatGPT (OpenAI) in PR `feat/liquidity-hub-manual-mode`. Muse should use this document as the implementation brief, inspect the current repository before coding, adapt names and integration points to existing architecture, and implement in small reviewable increments.**

Do not treat this PR or its starter modules as end-to-end feature completion. Before implementation, check for overlapping work or newer repository changes. Keep this PR separate from unrelated trading, BNB, notification, or VPS work. Do not merge or deploy without the normal CI/review process and owner approval.


## 11. Implementation modules added by ChatGPT

**Authorship:** The following starter modules were implemented by ChatGPT (OpenAI) in this PR on 2026-12-27. They are reusable domain/source components, not a claim that the complete Android feature or production integration is finished.

- `collector/liquidity_hub_core.py`: immutable normalized pool model, Decimal-only financial calculations, fee APR from a strictly matched 24-hour fee observation, explicit cost completeness, net APR using a declared capital and holding period, CPMM-only impermanent-loss formula, data freshness/identity gates, explicit `risk_checks_complete` gating, risk flags and transparent opportunity ordering. It intentionally does not generate a composite “AI score”.
- `collector/liquidity_hub_sources.py`: bounded, read-only GET clients for Raydium API v3, Meteora DLMM Data API, Meteora DAMM v2 Data API and Orca public Solana API. Pagination is caller-driven, response bodies/timeouts are bounded, and HTTP 429/server errors are surfaced without aggressive retries.
- `collector/tests/test_liquidity_hub_core.py` and `collector/tests/test_liquidity_hub_sources.py`: deterministic tests for model validation, annualization, missing costs, incentives separation, stale/future data, CPMM IL, source envelopes, endpoint hosts and pagination.

### Provider contracts used

- Raydium: `https://api-v3.raydium.io/pools/info/list-v2` (cursor-based `nextPageId`).
- Meteora DLMM: `https://dlmm.datapi.meteora.ag/pools` (page / page_size).
- Meteora DAMM v2: `https://damm-v2.datapi.meteora.ag/pools` (separate product API).
- Orca: `https://api.orca.so/v2/solana/pools` (cursor-based pagination).

The Raydium client deliberately uses API v3, not the legacy `api.raydium.io` pool endpoints. Meteora clients are conservatively throttled below the documented 30 RPS ceiling. All these APIs are indexed data sources, not proof of on-chain pool identity.

Official references:
- Raydium API v3 and migration notice: https://docs.raydium.io/reference/changelog/2026-12-21-legacy-api-v1-sunset-and-v2-ui-shutdown
- Raydium list-v2 endpoint: https://docs.raydium.io/api-reference/api-v3-endpoints/pools/list-pools-with-advanced-filters-v2
- Meteora DLMM Data API: https://github.com/MeteoraAg/docs/blob/main/developer-guides/dlmm/api-reference/overview.mdx
- Meteora DAMM v2 Data API: https://docs.meteora.ag/developer-guides/damm-v2/api-reference/overview
- Orca public API: https://docs.orca.so/api-reference/overview

### Required integration work for Muse

1. Inspect the current collector API/auth and migration conventions; add authenticated read-only Liquidity Hub endpoints without exposing provider URLs as arbitrary proxy targets.
2. Implement protocol-specific normalizers from each provider's current response schema into `PoolObservation`. Treat absent/ambiguous fields as unknown; never infer fees, APR, mints, program IDs or TVL from token symbols.
3. Add a dual-provider/on-chain verifier for pool account owner/program ID and both mint addresses. Set `identity_verified=True` only after the existing trusted RPC quorum verifies the exact account identity. An indexed API response alone must leave it false.
4. Persist bounded, timestamped snapshots and provenance using existing PostgreSQL conventions; avoid unbounded history and add retention/indexes only when justified.
5. Supply cost estimates only when supported by measured/quoted values. Missing network fees, rent, swap costs or holding-period assumptions must remain unknown and keep net APR unrankable.
6. Wire the authenticated read API to the native Android tab. Do not add a signer, transaction builder, broadcaster, or autonomous wallet permission.
7. Run the collector test suite, Android build and all required CI checks; fix any integration regressions before asking for review.

The core only ranks a pool when its snapshot and source are verified, the pool identity has been independently verified, the token/protocol risk checks are explicitly complete, 24-hour fee evidence is present, all round-trip cost fields are known, and capital plus holding-period assumptions are supplied. It does not infer a numeric risk score.

### Quantitative safeguards added in the hardening pass

- Incomplete risk checks can no longer produce a LOW-risk classification. Small positive clock skew is marked partial; material future timestamps are invalid and excluded from ranking.
- Missing incentive data is not treated as 0%. A normalizer must verify no active incentive exists before supplying an explicit zero.
- Provider HTTP redirects are pinned to the original HTTPS provider origin; redirects to a different host are rejected.
- The fee APR is a linear annualization of one 24-hour snapshot, not an expected return. The downstream API/UI must label the method and observation window and must not present it as a guaranteed or compounded APY.
- Cost adapters must define whether network costs include priority fees/Jito tips and must not count refundable rent principal as a permanent loss.

### Known deliberate limitations

- The source clients return raw provider records; they do not claim that provider JSON is a canonical on-chain state.
- The initial core calculates IL only for constant-product CPMM pools. CLMM and DLMM position IL requires range/bin-specific inventory and fee-growth modelling and must not reuse the CPMM formula.
- No numeric risk score is emitted until a calibrated, validated risk model exists. Risk categories are conservative rule-based gates.
- Net APR is rankable only when the 24-hour fee window, round-trip costs, capital basis and intended holding period are all explicitly supplied. It is an estimate, not a forecast.
- No live API request or network transaction is performed by these modules during import or test.
