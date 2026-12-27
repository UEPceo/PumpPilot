# PumpPilot Liquidity Hub — Manual Mode

> **Implementation handoff for Muse**
>
> **Prepared by ChatGPT (OpenAI), 2026-12-27**, following the product/architecture discussion with the project owner. This specification and handoff document were authored by ChatGPT so Muse can find the task and implement it. It is not a claim that the feature has already been implemented.
>
> **Status:** specification / implementation task. No production code, deployment, wallet integration, or on-chain transaction has been performed by this PR.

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
- **Observed fee yield:** based on actual pool fees over a stated historical window, normalized against a clearly defined liquidity denominator.
- **Incentive yield:** token emissions/rewards, separated from trading fees and marked as variable/non-recurring.
- **Estimated gross APR/APY:** with explicit annualization method and observation window.
- **Estimated net return:** subtract known entry/exit network fees, account/position rent where applicable, protocol costs, swap/rebalancing costs and other measurable costs. Unknown costs must remain unknown; never silently set them to zero.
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

Do not treat this specification PR as feature completion. Before implementation, check for overlapping work or newer repository changes. Keep this PR separate from unrelated trading, BNB, notification, or VPS work. Do not merge or deploy without the normal CI/review process and owner approval.
