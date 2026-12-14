# Adaptive indicator intelligence

## Purpose

This layer interprets chart indicators as a joint feature vector and learns which combinations have produced positive realized net returns in each strategy/regime segment. It does not treat an indicator as a standalone buy/sell trigger, and it does not convert heuristic scores into probabilities.

## Chart features collected

The current Rust analyzer requires at least 35 valid OHLCV candles and records 16 bounded features:
1. EMA 5/13 spread.
2. EMA 13/34 spread.
3. EMA 5 slope.
4. RSI 14 position.
5. MACD 12/26 line.
6. MACD histogram relative to signal.
7. ATR 7 percentage.
8. ATR 7 / ATR 21 volatility expansion.
9. Relative-volume pressure.
10. Bollinger-band position.
11. Bollinger-band width.
12. Price deviation from 20-candle VWAP.
13. Three-candle return.
14. Eight-candle return.
15. Current candle body pressure.
16. Upper/lower wick imbalance.

Every feature is normalized and bounded to [-1,1]. Invalid OHLCV, zero-volume VWAP windows, short history and non-finite values produce no analysis; they are not silently replaced with neutral values. The analyzer also reports indicator alignment, bullish/bearish vote counts, conflict ratio, trend strength and a market-regime classification.

These indicators describe the supplied candle series. They do not prove that the current collector is receiving genuine OHLCV candles. DEX Screener price/liquidity snapshots are not OHLCV and must never be expanded into fabricated candle highs/lows/opens.

## Adaptive model

AdaptiveIndicatorLearner maintains bounded per-SetupKey online linear models. It learns feature weights from reconciled, fully closed paper positions using realized net return after fees and slippage. Updates are chronological, position-ID deduplicated, bounded and regularized; weights and labels are range-checked. A residual-error estimate supplies a conservative screening lower bound.

- Fewer than 100 closed observations: research-only.
- Positive prediction but uncertain lower bound: research-only.
- Non-positive predicted net return after costs: block that setup/regime.
- Positive lower bound after at least 100 outcomes: may pass the indicator-model gate, but never promotes a base research-only decision to validated.

The model cannot increase risk, loosen portfolio limits or authorize live execution. It is an adaptive research filter, not a calibrated probability model. The residual normal bound is a screening heuristic and needs walk-forward calibration.

## Durable evidence and feedback

Every call through PaperBook::open_adaptive_persisted now:
- evaluates the candidate through the strategy and indicator gates;
- serializes the indicator vector and regime into immutable evidence;
- writes a HMAC-authenticated strategy-observation record for Enter, Watch and Reject decisions before taking any paper-entry action;
- only then persists an authorized paper entry.

paper_strategy_observations retains the evaluated candidate denominator and evidence for rejected/watched as well as accepted candidates. Replays are idempotent and conflicting reuse of an observation ID is rejected. Sensitive evidence keys and oversized payloads are rejected.

On a fully closed paper position, the feature vector is copied into paper_edge_outcomes. The authenticated edge-history API returns these vectors; Rust strictly validates and restores them on startup. A failed or incomplete history restore prevents the learner from being considered ready.

## Open-position response

evaluate_position_indicators combines the existing adaptive controller with chart indicators. Bearish alignment freezes new entries and requests an exit review; it may request a 25% paper exposure reduction only when the learned net-edge estimate is non-positive after at least 100 samples. Mixed/conflicting signals or volatility expansion tighten risk. Missing/invalid indicator history freezes entries and requests review. None of these actions submits a sell.

## Remaining integration blockers

- The persistent paper supervisor currently receives DEX Screener price/liquidity context, not a timestamped OHLCV series. A genuine candle source/aggregator must be implemented and validated before the new chart-indicator position method can run continuously.
- The current paper_runtime_daemon monitors existing positions; it is not yet a full candidate scanner invoking open_adaptive_persisted for every launch. The observation audit is wired at the adaptive persisted entry boundary, not yet to every decoded launch.
- Rejected and watched observations are now stored, but a separate shadow-outcome labeler is still needed to join them to subsequent market paths and learn what would have happened without an entry. They must not be mislabeled as realized trades.
- Current model training uses executed closed paper positions only. Shadow labels must remain a separate source and research-only until independently validated.
- The collector's DEX snapshots are indicative price/liquidity data, not executable depth, full OHLCV or size-specific sell quotes. No real data feed, paper scanner or live order path is claimed active by this change.

## Validation requirements

Test malformed and stale candles, indicator disagreement, volatility shocks, missing features, duplicate/out-of-order learning labels, model cold start, positive/negative regimes, persistence restart and observation idempotency. Validate walk-forward with chronologically separated market data, realistic fees/slippage, dead launches, missing feeds, no-trade baseline and at least 500 out-of-sample observations before considering any setup validated.


## Counterfactual shadow outcomes

Migration 020 adds a separate `paper_strategy_shadow_outcomes` table. The market observer periodically labels audited candidate observations at 5-minute, 15-minute and 60-minute horizons using the same DEX Screener pair selected from the first price/liquidity snapshot after the decision. It records entry/exit sampled prices, max/min sampled prices, sample count, largest observation gap, return and favorable/adverse excursions, plus the original indicator vector and decision action.

A label is emitted only when:
- a same-mint base-token pair has a positive price and liquidity snapshot within 120 seconds after the decision;
- the horizon endpoint appears no later than 120 seconds after its target;
- at least three same-pair samples exist and no sampled gap exceeds 120 seconds.

This is sampled counterfactual price-path evidence only. It excludes execution fees, slippage, MEV, sellability and order-book depth, and therefore is not net PnL. It is not fed into the realized closed-trade learner. It is intended to expose false rejects, false watches and missed opportunities separately from executed trade outcomes. Sparse or absent samples remain unlabeled rather than being imputed.


## Phase 2 — real OHLCV collection

The collector now runs a dedicated GeckoTerminal OHLCV poller alongside the existing DEX Screener observer. It resolves a token to the latest observed base-token pool, prioritizes mints with open paper positions, then recent paper entries and other evaluated decisions. It stores one-minute USD candles with provider identity, raw source row, fetch timestamp and unique (pool,timeframe,open-time) key. The public GeckoTerminal API is documented as beta, cached for approximately one minute and limited to roughly 10 requests/minute; the worker enforces a global minimum 6-second spacing (at most 10 requests/minute in steady state). Gate-critical pairs (open positions, recent paper entries, candidates awaiting evidence) are polled no more than once per 60 seconds by default; lower-priority pairs (other decisions, decoded events) refresh at most once per 10 minutes so they cannot starve the gate-critical set. A 429 response skips one extra shared-budget slot.

The GeckoTerminal parser also emits bounded ingestion-quality counters for
each poll: raw/accepted/rejected rows, malformed shapes, invalid or
minute-misaligned timestamps, future timestamps, invalid OHLCV values,
duplicate timestamps and conflicting duplicates. A poll with rejected rows is
persisted as `partial` (with a compact error summary) rather than `ok`; exact
duplicate rows are deduplicated, while conflicting rows for the same minute
are discarded rather than choosing an arbitrary price path. Future and
non-minute-aligned timestamps are rejected. These diagnostics do not relax
the API's independent closed-candle, 35-candle, freshness, contiguity and
single-provider completeness checks.

The private HMAC-protected route `GET /internal/v1/market/{mint}/ohlcv` returns up to 300 closed candles in chronological order. It marks the set fresh only when at least 35 closed candles exist, the latest close is no more than 120 seconds old, and all one-minute intervals are contiguous. Missing intervals, stale data and insufficient history are explicit non-fresh states; the Rust indicator analyzer must not consume them. OHLCV data remains chart history, not an executable quote, depth estimate or sellability guarantee.

Configuration:
- `GECKO_MIN_REQUEST_INTERVAL_SECONDS` defaults to 6 and cannot be set below 6.
- `OHLCV_PAIR_REFRESH_SECONDS` defaults to 60 and cannot be set below 60.
- `OHLCV_COLD_PAIR_REFRESH_SECONDS` defaults to 600 and cannot be set below `OHLCV_PAIR_REFRESH_SECONDS`.
- `MARKET_OBSERVER` already runs this task when the existing market-observer / paper-runtime service is deployed; no extra worker container is required.

Provider documentation: GeckoTerminal API V2 `/networks/{network}/pools/{pool_address}/ohlcv/{timeframe}`, with minute aggregation, USD currency and base-token orientation. The API remains beta and public-tier limits may change. The collector does not infer a pair from a token price alone and does not fabricate OHLCV from DEX Screener snapshots.

The persistent Rust supervisor now fetches authenticated OHLCV history for each open position, validates it again, runs the multi-indicator analyzer and passes alignment, conflict and volatility into the adaptive position controller. Missing or stale candles freeze new entries but do not fabricate an exit. Strong, low-conflict bearish alignment counts toward the existing two-observation hysteresis before a 25% paper reduction directive; conflicting votes or elevated volatility tighten risk. Bullish signals do not increase position size. The current integration covers open positions; complete launch-candidate screening still requires wiring the same candle analysis into the candidate evaluator.
