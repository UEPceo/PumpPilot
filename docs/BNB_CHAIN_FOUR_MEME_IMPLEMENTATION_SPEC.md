# PumpPilot — BNB Chain / Four.meme implementation specification

**Status:** implementation specification; not an implementation or execution authorization.  
**Reference date:** 2026-12-26  
**Repository baseline:** `main` at `4bc2eee087d27589375b69286517f2fa5ea58053`  
**Quantitative integration baseline:** PR #752, merge commit `9017663add3da33c62c2d99e4dc4c5a2142912ce`  
**Coordination task:** `msg_2128973a-06cc-44c1-9a9d-8cfdefd48214_1`

This document is the single engineering reference for the initial BNB Chain work. It deliberately distinguishes verified repository facts, operator constraints, and facts that must still be verified against BNB mainnet. No unverified contract address, ABI, fee, provider capability, or execution behavior may be promoted to a trusted constant.

## 1. Operator decisions — fixed constraints

- Target network: BNB Smart Chain mainnet, EVM `chain_id = 56`.
- RPC primary: NodeReal Free.
- RPC secondary: Ankr Freemium.
- Recurring provider budget: EUR 0.
- QuickNode and Bitquery are prohibited, including trials and temporary evaluation plans.
- Do not silently add any paid provider, trial, fallback, indexer, archive service, or private relay.
- First launchpad: Four.meme V1 and V2.
- First post-graduation venue: PancakeSwap, only after the actual migration route and pool type are identified and verified.
- Flap.sh and other launchpads/DEXs are explicitly out of initial scope.
- No VPS deployment or production runtime changes in this phase.
- No wallet generation/funding, signing, transaction construction for broadcast, transaction submission, approvals, or on-chain writes.
- No sender, worker, PAPER entry submission, or LIVE activation.
- `execution_ready = false` remains unconditional.

Provider plan names are not evidence of endpoint capabilities. HTTPS, WebSocket, historical range, archive access, request quotas, rate limits, and method support must be probed and documented separately for each configured account/endpoint. Do not assume NodeReal Free includes WebSocket or that Ankr Freemium includes WebSocket/archive access.

## 2. Current repository boundary

The current repository is Solana/Pump.fun-centric. Its README describes the Python collector as dual-Solana-RPC read-only ingestion, with the Rust engine/runtime and Android control surface separated. No Four.meme or BNB EVM adapter was found in the repository search at the reference baseline.

PR #752 has been merged. It connects the five quantitative competitiveness workstreams into the existing Rust candidate-preselection/PAPER sizing path. Its semantics must not be overstated:
- Exit reliability is based on terminal PAPER exit-intent outcomes, not on-chain fill probability.
- Submit/landed execution metrics remain unavailable without a sender.
- OOS allocation remains gated by walk-forward graduation and authenticated pre-OOS calibration.
- Candidate preselection does not submit PAPER entries.
- The merge does not implement BNB Chain.

BNB must be introduced as an independent chain adapter and evidence domain. Do not retrofit EVM assumptions into Solana-specific types or reinterpret SOL-specific cost, slot, signature, rent, ATA, Jito, or token-program semantics as EVM equivalents.

## 3. Target architecture and trust boundaries

Implement BNB as a separate vertical slice with explicit chain identity and no implicit cross-chain state sharing:

1. **EVM chain adapter (Rust core):** chain identity, EVM quantities, block/header model, logs, receipts, contract-call abstraction, canonicality/reorg handling, and typed errors.
2. **BNB collector (Python initially, unless an independently reviewed Rust migration is justified):** NodeReal + Ankr read-only ingestion, quota controls, bounded backfill, deduplication, gap detection, provider provenance, and persistence.
3. **Four.meme contract registry:** versioned, chain-scoped, block-effective addresses and verified ABI/code hashes. No unverified hard-coded address.
4. **BNB CurveMirror:** deterministic state reconstruction and size-specific quote calculations for Four.meme V1/V2, checked against authoritative contract reads at the same block.
5. **BNB token/wallet intelligence:** EVM-specific token permissions, ownership, funding graph, coordination and safety evidence.
6. **BNB cost model:** gas, approvals where relevant to the hypothetical route, protocol/creator fees, token taxes, slippage, price impact, failed transaction costs and MEV uncertainty.
7. **Independent BNB ledger and PAPER research runtime:** BNB-native balances and raw token units, EVM transaction identity, nonce domain, receipts, cost records, and round-trip reconciliation. Research simulation only; no signing or broadcasting.
8. **Shared quantitative interfaces:** NetEdge, Execution Intelligence, Wallet Intelligence, Quant Validation and Capital Allocation may consume normalized, provenance-bearing evidence through typed interfaces. Calibration, datasets, costs, ledgers and risk limits remain chain/venue-specific.
9. **Research Bridge:** Muse may read approved evidence and submit proposals, but has no write or execution authority.

Android remains a control/observability client. It must not become the BNB collector or trading host.

## 4. BNB chain identity and numeric invariants

- Require `eth_chainId == 56` from each provider before accepting observations.
- Record the configured network identity and verify it against independently obtained chain metadata; fail closed on mismatch.
- Preserve block number, block hash, parent hash, block timestamp, provider receive timestamp, and local monotonic receive duration as distinct fields.
- EVM quantities are unsigned integers in raw units. Never use binary floating point for token amounts, gas, fee arithmetic, reserves, or quote calculations.
- Token decimals are metadata, not a reason to store human-readable floating-point amounts.
- Store native BNB values in wei and token values in raw token units. Convert to display decimals only at presentation boundaries.
- Keep provider wall clocks separate from block time. Never compare a Solana slot or timestamp directly with an EVM block number.
- A log identity must include at least chain ID, transaction hash, log index and block hash. A transaction hash alone is insufficient for event identity across reorganizations.
- Persist the provider and retrieval method for every observation. Dual-provider agreement is an attestation, not two independent economic events.

## 5. RPC collector contract

### 5.1 Provider roles

- NodeReal Free is the configured primary.
- Ankr Freemium is the configured secondary and independent corroboration source.
- No other provider may be used without a new explicit operator decision.

### 5.2 Capability discovery

At startup and periodically, record per-provider support and observed limits for:
- `eth_chainId`, `eth_blockNumber`, `eth_getBlockByNumber`;
- `eth_getLogs` with bounded block ranges;
- `eth_getTransactionReceipt` and `eth_getTransactionByHash`;
- `eth_call` at latest and historical block tags where supported;
- `eth_getCode`;
- `eth_estimateGas` and gas-price/fee methods for research only;
- WebSocket subscriptions only if the specific free plan explicitly supports them.

Do not infer archive access from a successful latest-state call. Historical state calls must be capability-tested at a known old block. If unavailable, expose the limitation and use bounded backfill within the actual plan limits; never silently claim complete history.

### 5.3 Reliability and correctness

- Enforce per-provider concurrency, token-bucket rate limiting, request timeouts, retry budgets and circuit breakers.
- Respect provider quota/error responses. Backoff must not amplify an outage.
- Poll bounded block ranges; checkpoint only after durable persistence.
- Compare overlapping ranges between providers and retain both attestations.
- Detect missing ranges, duplicate logs, inconsistent block hashes and parent-hash discontinuities.
- Handle reorganizations by marking orphaned observations non-canonical and replaying the affected bounded range. Never delete the original observation.
- Distinguish `unknown`, `unavailable`, `provider_disagreement`, `stale`, `canonical` and `orphaned`; do not coerce missing evidence to zero or PASS.
- Expose observed lag, head divergence, request latency, error rate, quota pressure, gap count, reorg count and backfill progress.
- Use no unbounded backfill, unbounded queues, or unbounded in-memory deduplication state.

### 5.4 Temporal integrity

Every event/quote must carry:
- chain ID;
- block number/hash and log index where applicable;
- block timestamp;
- provider observation timestamp;
- local receive timestamp and monotonic elapsed time;
- provider identity and request path;
- canonicality/finality state;
- decoder/ABI version and source-code or ABI digest.

Never compare provider latency using block timestamps alone. Never mix milliseconds, nanoseconds, seconds, block numbers or Solana slots.

## 6. Four.meme V1/V2 contract discovery and verification

The initial venue is Four.meme V1 and V2. The following names and BSC addresses are corroborated by the Four.meme community's published classic integration/trade documentation, but must still be checked against deployed bytecode, proxy status and block-bound on-chain state before being trusted by runtime code:
- `TokenManager` V1: `0xEC4549caDcE5DA21Df6E6422d448034B5233bFbC`;
- `TokenManager2` V2: `0x5c952063c7fc8610FFDB798152D69F0B9550762b`;
- `TokenManagerHelper3`: `0xF251F83e40a78868FcfA3FA4599Dad6494E46034`.

Four.meme's published integration guide maps tokens created before 2024-09-05 to V1 and tokens created on/after that date to V2; new token creation uses V2. Both versions are required for full classic-token coverage. The date is a routing hint only: use Helper3's returned `version` and `tokenManager`, then verify them against chain state.

Before any of these are used:
1. Retrieve the deployed contract bytecode from BNB mainnet and verify it is non-empty at the intended block.
2. Obtain the ABI and source from an authoritative official source or verified explorer publication; record retrieval URL, retrieval time, source revision, compiler metadata where available, and content digest.
3. Verify address, chain ID, runtime bytecode hash, proxy status, implementation address and upgrade/admin controls.
4. Verify the contract is the intended Four.meme deployment and identify the exact V1/V2 relationship. Do not identify a version by token age, UI label or guessed selector.
5. Decode known historical transactions and compare decoded arguments/results with receipts and state changes.
6. Confirm all function selectors and event topics against the verified ABI and observed transactions.
7. Keep a versioned registry with effective block ranges. A changed implementation or proxy target creates a new registry version; it must not silently overwrite prior evidence.

### 6.1 `getTokenInfo(token)`

Treat this as a candidate helper method until its ABI and semantics are verified. Establish:
- exact input/output types and return encoding;
- whether it distinguishes V1/V2 or merely returns token metadata;
- whether it reports curve state, completion/migration state, quote asset, reserves, price or fees;
- whether the returned state is current at the requested block;
- behavior for unknown tokens, malformed addresses and migrated tokens.

A helper response is not authoritative merely because it is convenient. Cross-check it with direct reads of the relevant manager/curve state at the same block.

### 6.2 `tryBuy` / `trySell`

These names are not an execution contract. Verify exact selectors, mutability, caller assumptions, input units, output units, return values, revert conditions and fee semantics from the verified ABI and contract behavior.

For this phase, only read-only calls and offline decoding are permitted. Do not construct, sign or broadcast transactions. If the functions are state-changing, they must never be invoked as transactions during this work.

### 6.3 Curve state and quote semantics

For each version, specify and test:
- token address, quote asset and decimals;
- reserve fields and their raw units;
- curve formula and rounding direction;
- current supply, virtual/real reserves if applicable;
- buy and sell fee schedules and fee recipients;
- per-token or per-creator fee overrides;
- minimum/maximum trade sizes;
- completion conditions and migration state;
- restrictions that affect whether a sell is actually possible.

Use exact integer arithmetic matching EVM semantics. If the quote formula, fee schedule, or rounding cannot be reconstructed, quote status is `unknown` and the token is not quote-ready.

A CurveMirror quote must bind to chain ID, block number/hash, contract registry version, token version, quote size, quote asset, fee-schedule digest and decoder version. Reconcile mirror output against direct contract reads at the same block. Any unexplained mismatch invalidates the snapshot and prevents downstream use.

## 7. Graduation and PancakeSwap continuity

Four.meme graduation is a state transition, not merely a token metadata update.

- Detect the actual completion/migration event from verified event signatures.
- Identify the destination venue, pool/factory/router and pool type from observed transaction logs and verified contract state.
- Verify token and quote-asset ordering, pool address, reserves/liquidity and fee tier where applicable.
- Do not assume all migrations use the same PancakeSwap version or pool model.
- Verify pool identity against the relevant factory and token pair; reject arbitrary pools returned by an untrusted helper.
- Preserve the Four.meme curve history and link it to the destination pool using an explicit migration record with transaction hash, log index, block hash and provenance.
- Maintain continuous token monitoring across migration without treating curve reserves as PancakeSwap liquidity.
- Add PancakeSwap quotes only after exact pool math, fee semantics, token taxes and route selection are implemented and independently tested.

Initial PancakeSwap scope is limited to the route actually used by Four.meme migration. Other PancakeSwap pool types and arbitrary multi-hop routing are out of scope until separately justified.

## 8. BNB token safety and Wallet Intelligence

Solana-specific mint/authority assumptions do not transfer to EVM. The BNB safety adapter must inspect, where applicable:
- verified source and proxy/implementation status;
- owner, admin, role and upgrade authorities;
- mutable buy/sell taxes and fee caps;
- blacklist/whitelist, trading enablement and transfer restrictions;
- max transaction and max wallet limits;
- pause/freeze controls;
- mint/burn permissions and supply changes;
- external calls/hooks and suspicious transfer behavior;
- sellability constraints and observed revert patterns;
- liquidity ownership, LP lock/burn evidence and withdrawal authority;
- creator/funder graph, deployer history and coordinated wallet behavior.

Ownership renouncement alone is not a safety proof. LP lock claims require verifiable contract/locker state and expiry/withdrawal authority. A successful small transfer or buy does not prove a sell will succeed.

Wallet graph keys must include chain ID. Funding relationships, token transfers and contract interactions must preserve source transaction/log provenance. Do not merge identical-looking addresses across networks into one wallet identity without an explicit cross-chain linkage proof. Provider attestations for one canonical event must not inflate event counts or transferred volume.

## 9. BNB all-in cost model

The BNB model is separate from Solana costs. At minimum, represent:

- gas used and effective gas price for a successful receipt;
- failed/reverted transaction gas costs;
- gas estimation uncertainty and a conservative gas-limit policy for research estimates;
- approvals and any separate approval transaction cost where the route requires them;
- Four.meme protocol and creator fees;
- PancakeSwap pool/router fees after migration;
- token transfer taxes and any dynamic or direction-specific fee;
- quote-asset transfer fees where applicable;
- slippage and size-specific price impact;
- adverse selection/MEV uncertainty;
- nonce replacement/cancellation costs where evidenced;
- any other required native-asset reserve or route-specific cost.

For realized on-chain outcomes, use receipt `gasUsed × effectiveGasPrice` and reconcile actual token/native balance deltas. Do not use a fixed nominal gas cost as realized cost. For hypothetical PAPER research, estimated costs must remain explicitly estimated and must not be presented as realized.

Token taxes must be derived from verified contract semantics and/or reconciled balance deltas, not from an untrusted third-party API alone. If a cost component is unknown, all-in net PnL and execution readiness remain unknown/false.

No Jito tip field is applicable to BNB. Do not carry Solana priority-fee or rent assumptions into the BNB ledger.

## 10. Independent ledger and PAPER research model

BNB requires separate:
- account and wallet identity;
- native BNB and per-token balances;
- raw-unit position quantities;
- nonce domain and transaction lifecycle;
- chain/venue-specific fee schedule;
- order/quote/attempt/fill/receipt records;
- realized and estimated cost components;
- open/closed position state;
- reconciliation journal and immutable evidence manifest.

Every transaction/receipt record must bind chain ID, transaction hash, block number/hash, status, gas used, effective gas price and decoded balance deltas. Event identity must include log index. Reorged receipts must be marked non-canonical and reconciled; never leave orphaned fills as realized outcomes.

The first BNB PAPER milestone is a deterministic research replay of a complete hypothetical BUY → observe → SELL → costs → close → reconcile lifecycle from recorded chain data. It must not sign or broadcast a transaction and must not mutate a live wallet or production account.

Do not report a positive result until every cost component is complete, the balance deltas reconcile, and failed/unsellable outcomes are represented. A quote-only result or price increase is not a closed trade.

## 11. Integration with the five quantitative workstreams

Reuse common algorithms only behind explicit chain-neutral interfaces. Keep chain-specific evidence and calibration isolated.

- **NetEdge:** separate BNB exit-reliability cohorts, fee distributions, failure/unsellable probabilities and calibration. A Solana PAPER exit-intent success rate is not a BNB sell probability.
- **Execution Intelligence:** record provider receive, decode, decision and quote latency independently per BNB provider and per chain. Submit/landed latency remains unavailable because this phase has no sender.
- **Wallet Intelligence:** chain-scoped graph identity, EVM event provenance and EVM-specific funding/contract interaction semantics.
- **Quant Validation:** independent BNB datasets, chronological splits, frozen manifests, replay, walk-forward and OOS. Never pool SOL and BNB returns as if they were one native currency or one venue.
- **Capital Allocation:** compare opportunities only after each chain's EV is net of its own complete costs and converted to a common reporting numeraire using timestamped, provenance-bearing FX observations. Keep per-chain capital, exposure, drawdown and risk limits independent. No automatic bridges or cross-chain fund movement.

The merged PR #752 path is a reusable integration point, not evidence that these BNB producers exist. Do not feed BNB records into Solana-specific tables or calibrators.

## 12. Muse Research Bridge permissions

Muse may receive read-only access to an allowlisted research API exposing:
- observed and rejected opportunities with rejection reasons;
- decoded events, quotes, fees and data-quality state;
- provider health, lag, latency, gaps and reorg evidence;
- CurveMirror snapshots and quote reconciliation;
- token-safety findings and wallet graph observations with provenance;
- PAPER research outcomes and reconciliation manifests;
- frozen datasets, replay and OOS reports.

Muse must not receive:
- private keys, seed phrases, signer handles or wallet secrets;
- shell, SSH, VPS, Docker socket or database superuser access;
- write-capable production credentials;
- endpoints to submit transactions, create approvals, move funds, alter runtime configuration, unfreeze entries or arm LIVE.

Research proposals are untrusted input. Human review, code review, tests, CI and explicit integration approval are required before any proposal affects runtime behavior.

## 13. Implementation sequence and acceptance gates

### Phase 0 — inventory and contract research
- Confirm repository baseline and identify existing reusable interfaces.
- Build a source-of-truth contract registry from verified Four.meme V1/V2 deployments.
- Record verified ABI/source/code hashes, proxy status, selectors, events and block-effective versions.
- Resolve Helper3 address and `getTokenInfo` semantics; otherwise leave unresolved.
- **Gate:** no implementation relies on guessed addresses or ABI.

### Phase 1 — BNB RPC and collector, watch-only
- Implement NodeReal primary and Ankr secondary using the free-plan capabilities actually available.
- Add chain identity, bounded polling/backfill, provider quorum, deduplication, gap/reorg handling, quotas and temporal provenance.
- **Gate:** deterministic replay of provider fixtures; fault tests for timeout, disagreement, rate limiting, missing ranges, duplicate logs and reorgs; no writes.

### Phase 2 — Four.meme event and state decoding
- Decode V1/V2 launches, buys, sells, fee changes, completion and migration from verified ABI/event definitions.
- Use direct contract reads and helper reads only where verified.
- **Gate:** historical transaction fixtures reconcile to receipts and block-bound state; unknown versions fail closed.

### Phase 3 — BNB CurveMirror
- Implement exact version-specific state and size-dependent quote math with integer arithmetic.
- Reconcile against direct contract reads at the same block.
- **Gate:** property tests, boundary/rounding tests, differential fixtures and explicit mismatch rejection.

### Phase 4 — safety and Wallet Intelligence
- Add EVM token permission/risk checks and chain-scoped funding graph.
- **Gate:** fixtures for mutable taxes, blacklist, max-wallet/max-tx, proxy upgrades, owner roles, sell restrictions, LP withdrawal authority and coordinated funding.

### Phase 5 — cost model and isolated PAPER research
- Add BNB cost schema, deterministic replay and BUY→SELL closeout/reconciliation from recorded evidence.
- **Gate:** every cost component is either reconciled/estimated with provenance or explicitly unknown; failed and unsellable tokens are included; no transaction submission.

### Phase 6 — PancakeSwap migration route
- Implement only the verified Four.meme migration destination/pool type.
- **Gate:** migration identity, pool reserves, quote math and post-migration token continuity reconcile against chain state.

### Phase 7 — quantitative and Research Bridge integration
- Add BNB-specific NetEdge, execution/data-quality evidence, wallet signals, OOS validation and allocation inputs.
- Add read-only Muse access.
- **Gate:** chain-separated datasets/calibration, pre-OOS cutoff integrity, replay reproducibility and API permission tests.

No phase gate authorizes deployment, signing, broadcasting, PAPER entry submission or LIVE. Those require a separate explicit operator decision and a separate security/execution review.

## 14. Required regression and adversarial tests

At minimum:
- wrong chain ID, wrong contract address, empty bytecode and proxy implementation change;
- ABI selector/topic mismatch, malformed event, unknown version and unsupported token decimals;
- stale provider, provider disagreement, rate-limit response, timeout and quota exhaustion;
- block gap, duplicate log, same transaction/log index with conflicting decoded identity, reorg and orphaned receipt;
- helper/direct-state disagreement and CurveMirror rounding mismatch;
- V1/V2 boundary, curve completion and migration mid-stream;
- fee schedule changes, dynamic taxes, buy/sell asymmetry, maxTx/maxWallet and blacklist;
- failed/reverted buy and sell with actual gas accounting;
- nonce replacement/reorg and receipt status ambiguity;
- missing cost field, missing balance delta and non-reconciling ledger;
- cross-chain address collision and attempted SOL/BNB dataset mixing;
- Research Bridge attempts to call write/execute/configuration endpoints.

All unknown, inconsistent or stale states must fail closed.

## 15. Definition of done for the initial BNB research milestone

The initial milestone is complete only when:
1. NodeReal Free and Ankr Freemium operate within their actual documented limits, with no paid/trial dependency.
2. Four.meme V1/V2 contract identities, ABIs, event semantics and version boundaries are verified and reproducible.
3. Collector history is gap-aware, reorg-aware, bounded and provenance-complete.
4. CurveMirror quotes reconcile against block-bound contract state.
5. Graduation to the verified PancakeSwap route is tracked without losing token history.
6. EVM token safety and wallet graph evidence are chain-scoped and auditable.
7. The BNB cost model includes successful and failed path costs and does not invent unknown values.
8. A full research-only BUY→SELL lifecycle can be replayed and reconciled without signing or broadcasting.
9. BNB quantitative datasets and calibration are isolated from Solana.
10. Muse's access is read-only and tested against prohibited actions.
11. CI and regression/adversarial tests pass.
12. All operational safety constraints remain unchanged: no VPS deployment, no sender, no signing/broadcast, no entry submission, no LIVE, and `execution_ready=false`.

## 16. Explicit non-goals

- Profitability claims or live trading authorization.
- Automatic cross-chain capital allocation or bridges.
- Additional launchpads beyond Four.meme.
- Arbitrary PancakeSwap routing or every pool version.
- Paid RPC, trials, paid indexers or unapproved data vendors.
- Production deployment, wallet operations, signing, broadcasting or configuration changes.


## 17. Source-verified contract and RPC findings (2026-12-26)

This section records published documentation findings. These are source-level corroborations, not a substitute for live bytecode/code-hash verification or a measured provider capability test.

### 17.1 Four.meme classic integration

The Four.meme community repository `four-meme-community/fourmeme-docs` publishes:
- [Classic integration guide](https://github.com/four-meme-community/fourmeme-docs/blob/main/docs/integration-guide.md)
- [Classic trade guide](https://github.com/four-meme-community/fourmeme-docs/blob/main/docs/trade-guide.md)
- [TokenManager2 interface](https://github.com/four-meme-community/fourmeme-docs/blob/main/contracts/interfaces/ITokenManager2.sol)

Published BSC addresses:
- V1 `TokenManager`: `0xEC4549caDcE5DA21Df6E6422d448034B5233bFbC`.
- V2 `TokenManager2`: `0x5c952063c7fc8610FFDB798152D69F0B9550762b`.
- `TokenManagerHelper3`: `0xF251F83e40a78868FcfA3FA4599Dad6494E46034`.

Published version policy:
- V1 supports classic tokens created before 2024-09-05; it is not used for new launches.
- V2 supports tokens created on/after 2024-09-05 and supports both native BNB and BEP20 quote assets.
- Full classic Four.meme support requires both managers.
- Helper3 `getTokenInfo(token)` returns `version` and the canonical `tokenManager`; prefer those values over date-only or locally guessed routing.

The published `getTokenInfo` tuple includes:
`version, tokenManager, quote, lastPrice, tradingFeeRate, minTradingFee, launchTime, offers, maxOffers, funds, maxFunds, liquidityAdded`.
The docs state that `address(0)` as quote means native BNB; a non-zero address means a BEP20 quote. For V1, Helper3's `maxOffers` and `maxFunds` are documented as fixed constants rather than per-token storage, so they must not be interpreted as direct V1 storage observations.

Helper3 estimates:
- `tryBuy(address token, uint256 amount, uint256 funds)` is documented as `view`. It returns manager/quote identity, estimated token amount, curve cost, estimated fee, suggested `msg.value`, quote approval and AMAP funds arguments.
- The guide notes that AntiSniperFeeMode can make estimated buy fee include base plus extra fee even though the buy event's `fee` records only the base fee. It also notes that launch fee may be included in suggested `msg.value` and that certain TaxToken modes affect suggested funding/approval.
- `trySell(address token, uint256 amount)` returns manager, quote, estimated seller funds and protocol fee. The published signature does not declare `view`; treat it as a read-only observation only when invoked through JSON-RPC `eth_call`, and never send it as a transaction.
- The published sell estimate's `funds` is described as curve gross less protocol fee and applicable TaxToken sell tax; it does not include a third-party router fee cut. The returned `fee` is protocol fee only. Do not equate it with all-in proceeds.
- V1 trade methods include `purchaseTokenAMAP`, `purchaseToken` and `saleToken`; V2 includes `buyTokenAMAP`, `buyToken` and `sellToken`. Sell paths require token approval; BEP20 quote buys can require quote-token approval. These are interface facts only; approvals and writes remain prohibited in this phase.

Migration:
- The integration guide identifies `liquidityAdded` and V2 `TradeStop(token)` / `LiquidityAdded(base, offers, quote, funds)` as migration signals.
- In the V2 event, the `offers` argument is documented as token amount added to LP, not remaining curve offers.
- After migration, curve trading stops and routing must use the actual external DEX pool. Do not assume pool type or infer pool identity from token metadata alone.

Critical cost-model consequence:
- V2 `sellToken(..., minFunds, feeRate, feeRecipient)` compares `minFunds` with gross curve quote before protocol fee/router cut; seller proceeds are lower.
- Router `feeRate` is separately deducted and is not included in Helper3 `trySell`'s documented estimate. This must be an explicit cost component if that route is ever modeled.
- Quote-asset conversion helpers `buyWithEth` / `sellForEth` are documented for ERC20-quote pairs only, not native BNB pairs.

These facts refine the interface design but do not validate the current deployed code hash, proxy implementation, live fee configuration, exact TaxToken variant behavior, or every revert condition. Those remain Phase 0/2 verification gates.

### 17.2 NodeReal Free

NodeReal's BSC RPC marketplace page publishes:
- Free tier: 10M compute units/month.
- Rate limit: 300 CUPS.
- The product page advertises Secure HTTP and WebSocket APIs for BSC mainnet/testnet and mentions an archive node product.

Do not infer that every advertised product capability is included in the Free tier. Specifically:
- Treat HTTPS as the baseline transport.
- Probe WebSocket using the actual Free endpoint/account and disable it if unavailable or not included.
- Treat archive access as unavailable until the Free endpoint proves historical state support at a known old block.
- Quota is shared across API packages that consume CUs; maintain a measured CU budget and hard stop before exhaustion.

Source: [NodeReal BSC RPC marketplace](https://nodereal.io/api-marketplace/bsc-rpc).

### 17.3 Ankr Freemium

Ankr's current service-plan documentation publishes:
- Freemium includes 200M API credits/month.
- Freemium runs under Public rate limits.
- Node API uses HTTPS on Freemium; WebSocket is Premium-only.
- The plan matrix lists full/archive data as available for Freemium.
- The current limits table lists approximately 1,800 Node API requests/minute across endpoints, maximum Node API batch size 100, and a temporary BNB Smart Chain `eth_getLogs` maximum block range of 1,000. Advanced API has a separate 50 requests/minute limit; it is not a substitute for unbounded indexing.

Implementation constraints:
- Use Ankr as HTTPS secondary only.
- Bound `eth_getLogs` ranges to 1,000 blocks or lower and adapt downward on provider errors/large responses.
- Keep the 200M credit budget and actual account usage under monitoring; do not treat it as unlimited.
- The plan matrix's archive capability is a published plan feature, but historical-state support must still be verified for the exact BNB endpoint and method before the collector relies on it.
- Recheck provider terms and quotas before deployment; this document is a dated snapshot.

Sources:
- [Ankr service plans](https://www.ankr.com/docs/rpc-service/service-plans/).
- [Ankr pricing plans and limits](https://www.ankr.com/docs/rpc-service/pricing-plans/).

### 17.4 Updated provider topology

The current documented topology is:
- NodeReal Free primary: HTTPS baseline; optional WSS only after Free-account capability confirmation; 10M CU/month and 300 CUPS budget.
- Ankr Freemium secondary: HTTPS only; 200M API credits/month; public-rate-limit behavior; BNB `eth_getLogs` range bounded to at most 1,000 blocks based on current published temporary limit.

Neither provider is treated as an unlimited historical indexer. Collector correctness must survive quota exhaustion, loss of WSS, endpoint degradation and bounded backfill without dropping or silently skipping blocks.
