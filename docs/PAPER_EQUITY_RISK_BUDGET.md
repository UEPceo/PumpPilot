# PAPER account equity and risk-budget boundary

## Purpose

The PAPER candidate-intent path must consult the durable account ledger before it can enqueue a localnet BUY→SELL intent. A strategy approval alone is not capital authorization.

## Current implementation

`paper_runtime_daemon` now reads the authenticated account snapshot for each strategy-approved candidate and requires:

- ledger reconciliation status is `passed`;
- account mode is `research`, not paused, and not entries-frozen;
- positive, finite realized-only equity and a valid risk policy;
- requested quote notional is no larger than the minimum of:
  - estimated available capital after open cost-basis exposure and reserve;
  - single-position cap;
  - per-trade risk cap (equity × risk fraction ÷ stop distance);
  - remaining aggregate-exposure cap.

A missing, invalid, frozen, or unreconciled snapshot blocks both PumpSwap and Pump curve localnet intents. The budget evidence is attached to the candidate observation and its deterministic fingerprint.

## Important accounting limitation

The current recovery snapshot explicitly reports `mark_to_market_available=false` and `risk_snapshot_completeness=partial`. Therefore the budget is intentionally based on realized-only equity and open positions at remaining cost basis. Unrealized gains are not credited. This is a conservative deployable-capital ceiling, **not** a complete total-equity or Mainnet wallet-balance calculation.

The collector currently produces Pump/PumpSwap route quotes at configured notionals (normally 0.1 SOL), while the daemon binds an intent to the exact quoted notional. This change rejects a quote that exceeds the account budget; it does not pretend to resize a quote. True adaptive notional sizing requires request-bound quote production at the selected amount for Pump bonding curve, PumpSwap, and Jupiter, followed by exact-size route and cost revalidation.

## Learning and allocation constraints

The closed-trade learner continues to consume reconciled PAPER outcomes and refreshes incrementally. The multi-strategy portfolio allocator must not be forced into the entry path until a genuine temporally separated OOS evidence feed exists. Its 300-trade family gate cannot be satisfied by the bounded edge learner window or by synthetic/shadow labels. Missing OOS evidence must remain zero allocation, not be filled with fabricated samples.

Counterfactual labels for rejected candidates must remain a separate training/evaluation stream. They are not realized fills and must never be fed into realized-PnL learner buckets.

## On-chain supervision boundary

The collector's dual-provider decoded events, market context, wallet graph, holder/creator observations and quote freshness are inputs to candidate evaluation and position supervision. Localnet-confirmed round trips are PAPER evidence only. They do not prove Mainnet execution readiness or a Mainnet wallet's total equity.

LIVE signing, broadcast, and execution remain disabled.
