# Runtime execution routing and all-in cost gate

## Scope

This change adapts the supplied Runtime Migration package to PumpPilot's existing Rust core and collector. It adds a deterministic multi-venue quote selector, a round-trip cost model, and a read-only Jupiter Swap API v2 quote observer. The collector persists quote evidence and exposes it in the authenticated StrategyInput envelope. The Rust StrategyInput builder uses the shared net-edge function for its existing fail-closed execution gate.

## Data flow

```text
Solana dual-RPC / Pump observations
          |
          +--> Jupiter v2 /order quote observer (no taker, no transaction)
          |       |
          |       +--> PostgreSQL collector_jupiter_route_quotes
          |                    |
          |                    +--> authenticated StrategyInput evidence
          |
          +--> existing on-chain graph, OHLCV, controls and behaviour evidence
                               |
                               v
                  Rust StrategyInputBuild::evaluate()
                               |
                  all-in cost + net-edge gate
                               |
                      PAPER / WATCH only
```

The current collector fetches aggregated Jupiter routes. The Rust selector can rank size-matched quote candidates from Jupiter, Raydium, Orca, Meteora, PumpSwap and Pump.fun when corresponding provider adapters are supplied. Direct DEX quote acquisition is not implemented by this change; no direct venue is represented as available until its adapter exists.

## Cost calculation

CostBreakdown includes both swap legs, entry and exit price impact, Token-2022 transfer fees when known, signature fees, priority fees, rent/ATA and optional tips. Absolute lamport costs are normalized by the quoted notional. Research stress multiplies measured costs (default policy 1.5x) rather than expected returns. Missing/invalid values, zero notional, stale quotes or a non-positive net edge fail closed.

The collector's Jupiter /order observations remain quote-only. They are not transaction simulations or fills. Jupiter's quoted output already reflects the route it selected; callers must not add its embedded route impact/fees a second time when constructing a cost breakdown. Network fee, transfer fee and landing completeness remain explicit fields.

## Important limits

- Jupiter quote observations are evidence, not execution permission.
- The collector's background quote refresh is not a substitute for a fresh, size-specific quote at the exact decision point. The Rust StrategyInput gate still requires the sell quote to be no older than 3 seconds and requires two-provider agreement, complete costs, exit depth and all other evidence.
- This change does not add transaction construction, signing, simulation, broadcast, fill reconciliation or mainnet execution. PAPER remains the only permitted mode.
- The supplied specification describes a VPS runtime. The current repository README is VPS-first with Android as the control surface; this PR does not deploy or provision a VPS. The Rust core remains a library that can also be built for Android/JNI.
- The Devnet wallet-cycle workflow is a separate smoke test. Its ephemeral runner key is discarded at job end. SOL sent to that address is only usable during that run and must not be treated as a persistent bot fee wallet. A persistent disposable Devnet signer must be created and stored in a supported signer (e.g. managed Turnkey wallet) or protected device keystore before recurring Devnet fee tests.

## Validation

Rust unit tests cover cost normalization, stress, stale quote rejection, positive net edge and route ranking. Python unit tests cover Jupiter quote parsing and rejection of malformed or unexpected transaction responses. Full CI is required before merge. No real funds are used by these tests.
