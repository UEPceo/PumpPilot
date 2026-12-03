# StrategyInput construction — typed evidence stage 1

The collector already exposes a versioned, HMAC-authenticated evidence envelope per mint. The Rust decoder now begins turning the available envelope into typed strategy components instead of discarding all partial launch and token-risk observations.

## Components mapped in this stage

- `token_snapshot`: retains only fields whose units and source semantics match the Rust type. USD liquidity and USD volume are not converted to SOL.
- `onchain_graph`: maps direct graph counts, provider-confirmed evidence and freshness.
- `launch_behaviour`: maps launch age, checkpoint unique buyers, top-10 concentration and sell-depth ratio when present. Unknown feed integrity is a blocking gap; unobserved behaviour fields remain absent.
- `token_control_and_ownership_risk`: maps observed mint/freeze authorities and checkpoint holder concentration / exit-quote observations. Unknown Token-2022 extensions, creator distribution, ownership clusters and liquidity history remain absent.
- `ohlcv_history`: maps only complete, closed, contiguous one-minute candles with consistent provider provenance.

## Still deliberately absent

`execution_readiness` is not constructed as complete from Jupiter's quote-only response. Exact all-in fees, transfer fees, transaction simulation and landing are not established. `account_risk_snapshot` is not constructed from a paper ledger balance alone because mark-to-market, stop distance and complete risk policy are not proven. The Rust adapter therefore reports these as missing components.

## Invariants

- No unknown value is converted into `false`, zero, or a guessed percentage.
- Missing feed-integrity evidence is blocking.
- Displayed USD liquidity and gross Pump curve estimates are never promoted to executable depth.
- Partial components may be persisted and inspected, but the Rust builder remains WATCH-only until all seven typed components and field-level checks pass.
- This stage does not create PAPER fills, sign, broadcast, or enable LIVE.