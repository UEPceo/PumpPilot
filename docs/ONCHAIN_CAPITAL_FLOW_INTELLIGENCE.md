# PumpPilot — On-chain capital-flow intelligence

Date: 2026-12-02
Branch: `strategy-edge-research-plan`
Status: swap-flow ingestion and read APIs implemented; direct SOL/SPL transfer provenance is decoded and persisted with a two-provider quorum; net quote-flow features are wired into the Rust paper position supervisor. The persisted Rust paper-entry path now fetches fresh market/on-chain context and applies a quorum-gated candidate flow filter. A separate autonomous candidate-discovery scheduler and full StrategyInput builder remain outstanding. Paper/research only.

## Objective

Track where quote-denominated capital is entering and leaving tokens, which wallets are active across launches, and how activity rotates across tokens. Preserve evidence and uncertainty. Wallet addresses are pseudonymous identifiers; common beneficial ownership or intent must never be asserted from proximity alone.

## Implemented in this phase

1. `collector/migrations/023_onchain_capital_flows.sql`
   - Append-only capital-flow event ledger.
   - Window aggregate schema for 30s, 60s, 5m, 15m and 1h windows.
   - Direct wallet funding-link schema for future SOL/SPL transfer tracing.
2. `collector/onchain_flows.py`
   - Strict event classifier.
   - Aggregation by quote asset, unique buyers/sellers, net quote flow and wallet concentration (HHI/top-wallet share).
   - Descriptive regimes: positive/accelerating, concentrated positive, distribution, mixed, balanced.
   - Bounded, cycle-safe direct funding path traversal (only accepts direct-transfer evidence and fresh observations).
3. `collector/worker.py`
   - Automatically classifies and persists each decoded buy/sell event as part of the existing 2-of-3 provider ingestion pipeline.
   - Multiple swaps by the same actor in the same token transaction are excluded from quote notional.
   - Missing, ambiguous, unsupported or direction-inconsistent quote evidence is persisted as excluded evidence, not silently discarded.
4. `collector/onchain_transfers.py`
   - Decodes compiled System Program SOL transfers and SPL Token/Token-2022 transfer and transferChecked instructions.
   - Resolves token-account owners only from explicit pre/post token-balance metadata; unknown or mismatched owners are excluded.
   - Preserves raw amount, decimals, mint, program and instruction index.
5. `collector/worker.py`
   - Stores transfer observations independently per provider.
   - Materializes funding links only when both configured providers agree exactly on source, destination, asset, raw amount, decimals and instruction identity.
6. `collector/api.py`
   - HMAC-authenticated `GET /internal/v1/market/{mint}/capital-flows?window_seconds=300`: buy/sell/net quote units, unique buyers/sellers, excluded events, top wallets.
   - HMAC-authenticated `GET /internal/v1/wallet/{wallet}/capital-rotation?window_seconds=3600`: the wallet's observed buy/sell/net quote activity across tokens.
   - Both APIs require matching observations from at least two of the three configured independent providers before including notional. They return raw quote units plus decimals, not fabricated USD or SOL conversions.

## Attribution rules

- Only Pump/PumpSwap buy/sell instructions decoded using the pinned IDL are considered.
- Token and quote amounts originate from pre/post owner token-balance deltas.
- Quote delta is transaction-level wallet net flow, not a per-instruction fill amount. It is eligible only when exactly one decoded swap for that actor and token exists in the transaction, direction checks pass, and the quote asset is supported (WSOL or USDC).
- Native SOL lamport balance deltas are not swap notional: they can include network fees, rent, tips and unrelated transfers.
- Two independent provider observations are required by the read API. A single provider's event is not treated as quorum.
- Multiple same-actor same-token swaps, multiple quote assets, missing balances, direction mismatch and unsupported quote assets are excluded.
- Wallet volume concentration is an activity statistic, not proof of coordinated ownership.
- Net quote flow into a token is not automatically net new capital into the Solana ecosystem: wallet internal transfers and cross-token rotations are different concepts.

## Candidate-entry connection

The persisted PaperBook::open_adaptive_persisted path now fetches /internal/v1/market/{mint}/context at the candidate-entry boundary. It passes 2-of-3 provider freshness, event count, buyer/seller breadth, buyer momentum, creator sale status, same-quote-pair net-flow ratio, top-wallet share and price change to AdaptiveNetEdgeRuntime::evaluate_entry_with_onchain_flow. Missing/stale evidence is downgraded to Watch; a creator sale vetoes entry; negative flow plus seller dominance, or severe buyer deterioration with a falling price, rejects entry; highly concentrated positive flow is limited to 10% research sizing. The complete evidence snapshot is stored with the paper strategy observation and decision.

The collector refreshes the autonomous preselection queue from recent decoded token activity every 10 seconds. The Rust PAPER observer fetches that queue, retrieves the HMAC-authenticated StrategyInput evidence envelope, decodes it through the typed adapter, applies the seven-stage builder and 2-of-3 provider flow gate, and persists the resulting WATCH/decision evidence. This connects discovery to evaluation and audit; it does not authorize entries. The collector currently emits partial token snapshot, graph, launch behaviour, token-control/ownership, execution-readiness and account-risk components. The Rust builder preserves the missing fields and forces WATCH with zero size. The daemon's Jupiter route quotes remain indicative; quote-only BUY/SELL evidence cannot create fills. No autonomous position opening or closing is currently connected.

## Autonomous closed-trade profit score

Migration 025_paper_trade_profit_scores.sql stores one immutable score for every fully closed paper position. The score uses reconciled realized net PnL divided by original entry notional (including entry fees), after realized execution costs:

score = round(50 + 50 × tanh(net_return / 0.05))

The range is 0–100; 50 is break-even. The authenticated internal history endpoint is /internal/v1/paper/accounts/{account_id}/trade-scores and returns every scored closed position with its stored on-chain entry evidence. It is monotonic, size-normalized and versioned as profit-score-v1. The score is computed only after the final close, in the same PostgreSQL transaction as the reconciled fill ledger and edge outcome. The entry-time on-chain evidence is stored alongside it for later cohort analysis. The Rust learner independently recomputes the same score from restored net returns, exposes mean historical profit score in its assessment and adds diagnostic feedback to candidate decisions. Net-return/HAC statistics remain the primary promotion gate; the score is a transformed view of the same profit outcome, not a second independent reward and is never double-counted.

## Transfer provenance and wallet graph

Migration `024_onchain_transfer_evidence.sql` adds provider-scoped transfer observations and records the provider agreement count on materialized funding links. `GET /v1/wallet/funding-paths?wallet=...&direction=incoming|outgoing&max_hops=3&max_age_seconds=3600` returns bounded, cycle-safe paths over only two-provider-confirmed direct transfers. `incoming` (default) walks backward toward observed funders; `outgoing` follows transfers sent by the wallet. Native SOL uses lamports with 9 decimals and is labelled `native:SOL`; SPL and Token-2022 transfers require exact token-account owner metadata. No ATA owner is guessed, and no inferred beneficial ownership or common control is produced.

## Integration into the paper supervisor

The existing HMAC-authenticated `/internal/v1/market/{mint}/context` endpoint now derives its buyer/seller breadth, five-minute event count, buyer momentum and provider coverage from `collector_capital_flow_events`, not from unqualified decoded swap counts. Each event must be quote-reconciled, have at least two matching independent provider observations, and be within the five-minute observation window. The Rust `PaperLedgerClient::market_context` already fetches and validates this context; `paper_runtime_daemon` passes the validated counts into `RegimeObservation`. The adaptive controller therefore uses reconciled buyer/seller breadth for seller-dominance and buyer-momentum distribution detection. Its existing hysteresis freezes new entries and tightens/reduces paper exposure after repeated distribution observations. Creator-sale evidence remains a separate signal. Missing, stale, excluded or non-quorum flow evidence makes the context unknown and freezes new entries; it does not fabricate an exit.

The supervisor now also receives a quote-asset-specific net-flow ratio `(buy_raw - sell_raw) / (buy_raw + sell_raw)` and the largest wallet's share of gross reconciled quote volume. These are computed only within the dominant quote-mint/decimals pair, never by summing raw WSOL and USDC units. A strongly negative net-flow ratio contributes to distribution only when price is also weakening; concentration alone is not treated as bearish or as proof of coordinated ownership. Cross-token wallet rotation remains an authenticated research API and is not yet a candidate-entry ranking feature.

## Current limitations

- Funding paths contain only direct transfers observed with exact two-provider agreement. They do not prove source of wealth, beneficial ownership, wallet control or common intent. The decoder accepts compiled System Program transfer, SPL transfer and transferChecked layouts; unsupported/parsed-only instruction layouts are excluded.
- Cross-token rotation API reports a wallet's reconciled swap activity; it does not yet establish where that wallet's SOL originally came from.
- The API exposes raw quote units and decimals. A normalized SOL/USD value needs a time-aligned, independently sourced quote conversion and must retain its source/age.
- The 2-provider quorum confirms the decoded instruction observation, but the quote amount itself remains owner-level transaction delta. It is not a pool-vault reconciliation or executable quote.
- The dedicated capital-flow, top-wallet and cross-token rotation APIs are not yet consumed by a dedicated Rust candidate-entry worker. The open-position paper supervisor consumes buyer/seller breadth, buyer momentum, quote-flow ratio and top-wallet flow share via market context. The Rust `evaluate_entry_with_onchain_flow` adapter also gates paper candidate decisions: stale or non-quorum evidence downgrades to Watch, reconciled negative flow plus seller dominance rejects entry, and highly concentrated positive flow is limited to research sizing. The dedicated candidate feed/worker is not yet wired to call this adapter.
- No live provider credentials, database or on-chain feed were available in this work session; no live flow data has been observed.
- No local tests or CI were executed. The collector migration must be applied before deploying the updated API; otherwise the context query will fail closed and the supervisor will freeze new entries.

## Next integration work

1. Add an autonomous candidate-discovery scheduler and verified StrategyInput builder; only feed complete authority, holder, creator-risk, execution-cost and executable exit-quote evidence into the now-connected on-chain paper-entry gate.
2. Add prequential prediction logs and outcome reconciliation; only closed, reconciled paper trades may update learners. Persist the profit-score version and compare score calibration against chronological out-of-sample net returns.
3. Extend wallet activity with launch participation, creator-linked transfer histories and repeated timing statistics, while keeping relationship confidence separate from identity claims.
4. Add pool-vault reconciliation and executable-size quotes before using transfer/swap notional for position sizing.
5. Replay historical opportunities chronologically with identical fee/slippage/MEV assumptions and compare against a no-flow baseline before any promotion.

## Safety

No wallet signing, live trading, automatic copying of wallets, or direct trade action from a transfer observation. The system observes public chain activity only. A flow signal can inform paper research but cannot bypass integrity, token risk, quote/depth, strategy edge or portfolio gates.


## Continuous strategy-quality supervision

The collector now runs a 30-second monitor over reconciled, fully closed paper trades. It compares the latest 12 outcomes with up to 30 preceding outcomes using mean net return, profit factor, win rate, drawdown and the persisted profit score. Mature 5m/15m same-pair shadow outcomes are reported separately as early-warning evidence; they are never mixed into realized PnL or learner updates.

- `healthy`: maintain strategy.
- `degraded`: reduce candidate size by 75% in the persisted Rust paper-entry path.
- `critical`: latch `entries_frozen` and reject new entries. Recovery does not silently clear the latch; operator review is required.

Reports are stored in `paper_strategy_health_reports`, surfaced through `/v1/strategy/telemetry`, and fetched by the Rust paper entry path through an authenticated internal endpoint. The monitor only sees closed reconciled fills plus explicitly separate shadow labels.

## Autonomous candidate preselection

The collector refreshes `paper_candidate_queue` every 10 seconds from recent decoded token activity, fresh market snapshots, 2-of-3 provider reconciled flow, 1m candles, launch metadata and the latest launch-risk checkpoint. Candidates retain missing-evidence reasons and a preselection score. The prefilter hard-blocks recent creator distribution, related-wallet selling and excessive top-holder concentration. This is a discovery/preselection feed only. The queue hard-codes `strategy_input_ready=false` and `entry_authorized=false`; it cannot execute or authorize trades.

The complete seven-stage Rust `StrategyInput` builder is still not wired to this queue. Candidates with all preselection fields are marked `awaiting_engine_input`, not approved. The queue is exposed only to the authenticated internal API and the assistant context.
