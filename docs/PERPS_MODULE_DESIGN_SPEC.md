# PumpPilot — Perpetuals (perps) module design specification

**Status:** P0 specification approved; **P1 (read-only data foundation) in
production and collecting** and the **shadow strategy runtime (phase 2)
implemented** under the operator decisions of 2026-12-28 (see the status
addenda below). Still not an execution authorization for any phase beyond
shadow simulation.
**Reference date:** 2026-12-27; status addenda 2026-12-28
**Repository baseline:** `main` at `4d4ccac` (merge of PR #766, batch 55);
P1 implementation based on `main` at `5542c45` (merge of PR #796)
**Decision source:** operator decision of 2026-12-27 to open a perps *design* track in
parallel, explicitly without touching the spot line.

## Status addendum (2026-12-28) — P1 un-parked and in implementation

- Operator decision of 2026-12-28 21:40 CET ("vamos a implementar los
  perps", while the spot data is being evaluated) lifts the parking of
  this track and authorizes **phase P1 only**: the read-only
  Hyperliquid data foundation of §6.2/§7. No other phase is
  authorized by that decision; P4's testnet precondition (a prior
  mainnet deposit) still requires its own explicit decision, and P5
  is untouched.
- The offline P1/P2 research of 2026-12-27 is now part of the record:
  time-series momentum on BTC/ETH/SOL/HYPE shows **no demonstrable
  net OOS edge** after fees and funding (0 of 288 buckets graduated;
  walk-forward main stream ΣR −3.37, PF 0.92). Per the §7 gate,
  momentum does **not** advance to any PAPER operation. The P1
  collection exists so the families that need forward-sampled data
  (F4 OI-confirmed momentum, F5 premium/basis reversion on collected
  data, F6 post-liquidation reversion) can be evaluated on our own
  evidence instead of invented history.
- Operator clarification of 2026-12-28 22:15 CET: the P4 testnet
  deposit is **not** blocked as a path — "si hace falta hacer
  depósito lo haremos en el momento que sea necesario". Procedure
  when a phase genuinely reaches that point: stop there and bring
  the operator the amount, the destination and the purpose; the
  deposit itself (funds) executes only with his yes at that moment.
  Nothing about P1 changes: no phase before P4 needs it.
- P1 implementation shape (this addendum's PR): migration 168
  (`perps_collection_mode`, `perps_asset_snapshots`,
  `perps_funding_history`, `perps_l2_snapshots`,
  `perps_collection_health`), `collector/perps_collector.py`
  (public Info API only; ~3 weight/min against the 1,200/min public
  budget), a worker loop behind `COLLECTOR_PERPS_ENABLED` (default
  off) plus the mode row (seeded disabled), and derived-retention
  entries for the new tables. The mode row is enabled only by the
  deployment step, as a separate verified action.

## Status addendum (2026-12-28, phase 2) — shadow strategy runtime

- Operator scope expansion of 2026-12-28 22:16 CET ("implanta la
  estrategia para perps, sus vías de actuación y todo lo necesario
  para que el bot trabaje en ser rentable en perps"), and his
  2026-12-28 23:25 CET authorization to merge P1 and activate the
  collection. P1 is in production: migration 168 applied, the
  collector live on real Hyperliquid data (BTC/ETH/SOL/HYPE).
- Phase 2 is the §5/§7 actuation path run **in shadow over the
  P1-collected data only** (migration 169): `perps_strategy.py`
  (point-in-time features + pre-registered rules), `perps_position.py`
  (isolated-margin risk mirror ported from the offline simulator),
  `perps_shadow.py` (runtime) and `perps_learner.py` (cohort +
  promotion gates). No orders, no keys, no venue calls: fills are
  simulated against collected snapshots with venue costs — taker
  0.045%/leg with the fee state pinned per position, the hourly
  funding actually collected, book-derived slippage (half-spread +
  depth-walk impact, 5 bps floor) — and every closed position seals
  a net outcome in the §5.4 shape. `shadow_authorizes` is pinned
  FALSE by CHECK; nothing reads these tables on an authorization
  path; `execution_ready` stays false.
- Strategies, all falsifiable, all evaluated per family, never for
  "perps" as a whole: **F5 premium_reversion** (premium z ≥ ±2 over
  the trailing 7 d → fade the crowded side; exit at |z| ≤ 0.5, 3%
  price stop, 24 h time stop), **F3 funding_contrarian** (funding
  percentile ≥ 97.5 or ≤ 2.5 over the trailing 90 d → fade; exit
  when the percentile returns to [25, 75] or at 48 h; declared weak
  prior, cheap to falsify), **F1 momentum_control** (the exact
  offline-refuted TSMOM rule, kept only as the harness baseline: if
  the control "wins" in shadow, suspect the harness, never promote
  on its verdict). **F4 (OI-confirmed momentum) stays design-only**
  until the collection holds ≥ 30 days of OI history.
- Risk doctrine (§5.3), enforced by the runtime and the mode row:
  isolated margin only, one open position per (asset, strategy),
  leverage default 1x with the research ceiling 3x enforced by
  CHECK, entry gate on distance-to-liquidation ≥ 4× realized 24 h
  volatility, the mirror's 1.5×-mmr buffer exit, liquidation as its
  own sealed outcome class, a position carried through > 20 min of
  unobserved data seals as `data_gap` at its entry price (net =
  −entry fee − funding due; no invented exit). Domain caps in
  `perps_shadow_mode` (seeded disabled): paper equity $10,000,
  margin $250/position, max 4 open positions, max aggregate
  notional $3,000, and the domain kill switch — realized shadow
  loss reaching $250 makes the loop disable its own mode row.
- **Promotion framework (pre-registered).** Buckets are
  `strategy | asset | vol_regime | leverage`. A bucket graduates
  from shadow to operational PAPER only with: n ≥ 30 sealed
  outcomes spanning ≥ 2 distinct 30-day windows with ≥ 10 outcomes
  each; Newey-West (HAC) one-sided 95% lower confidence bound of
  the mean net R > 0 (net of fees, funding and slippage by
  construction of the sealed outcome); profit factor on net R
  ≥ 1.35; max drawdown of the cumulative net-R curve ≤ 15 R; and
  **zero liquidations** — any liquidation bars promotion until a
  human-reviewed post-mortem is attached (§5.4). A bucket that
  fails stays in shadow and keeps collecting; a family whose
  buckets keep failing across two full window pairs is a falsified
  hypothesis and is retired by a pre-registered note, never by
  quietly widening the gates. LIVE additionally requires phase P4
  (testnet) validated and the operator's explicit yes for that
  phase; the P4 deposit follows the 22:15 CET procedure above.
- Implementation note: the phase-2 PostgreSQL integration tests
  caught three real defects before merge — JSONB values read
  without normalization (the worker pool registers no JSON codec),
  a foreign key from sealed outcomes to the transient position row
  that made sealing impossible, and a kill-switch UPDATE whose
  placeholders did not match its arguments. All three are fixed in
  the phase-2 PR; the tests that caught them ship with it.

## Status addendum (2026-12-29) — competitive system design

- P1 merged (PR #797, merge `109d300`), deployed and **activated**:
  the collector is live on real Hyperliquid data. Phase 2 merged
  (PR #798, merge `c81cbb2`), deployed and **activated in shadow**:
  cycles running on collected data, `shadow_authorizes=false`.
- The competitive design of the system — how it competes on
  Hyperliquid, its cadence/latency budget, exact cost stack,
  capacity, per-phase action paths and gates, what is missing for
  P4/P5, and the structural-risk mitigations — is written in
  `docs/PERPS_COMPETITIVE_SYSTEM_DESIGN.md`, which also ships
  `collector/perps_cohort_report.py` (the promotion-gate report
  over sealed outcomes).

## Status addendum (2026-12-29) — aggressive shadow variant

- Operator order of 2026-12-29 01:09 CET: "tambien quiero que el
  bot sea agresivo en perps, pero sin sacrificar rentabilidad".
  Implemented under the same discipline as the spot relaxation
  rule (2026-12-26): aggressiveness exists ONLY as a separately
  bucketed shadow arm compared against the strict route, and no
  variant is promoted without the evidence of the framework
  pre-registered in the phase-2 addendum.
- **Variant axis (migration 171).** `perps_shadow_positions` and
  `perps_shadow_outcomes` gain `variant` (`strict` | `aggressive`,
  default `strict` — everything sealed before this migration is
  the baseline). Learner buckets become
  `strategy | variant | asset | vol_regime | leverage`; each arm
  accrues its own cohort and neither arm's outcomes count toward
  the other's. `perps_shadow_mode` gains `aggressive_enabled`
  (seeded FALSE; activation is a separate verified step) and
  `aggressive_leverage` (default 2, inside the existing 1–3 CHECK
  ceiling).
- **What the aggressive arm changes — F5 and F3 only.** Entry
  bands widen: F5 premium z ≥ **1.5** (strict 2.0); F3 funding
  percentile ≥ **95** / ≤ **5** (strict 97.5 / 2.5). Leverage tier
  **2x** at the same $250 margin per position. **F1
  momentum_control has no aggressive arm**: it is the exact
  offline-refuted rule kept as the harness control, and a more
  sensitive momentum rule would be a new hypothesis, not a
  variant — and would destroy the baseline it exists to provide.
- **What it deliberately does not change.** Exit bands (F5
  |z| ≤ 0.5, F3 percentile back to [25, 75]), the 3% price stop,
  the time stops, and the §5.3 distance-to-liquidation gate
  (≥ 4× realized 24 h vol) are identical in both arms — at 2x the
  gate binds harder, not softer. All domain caps stay shared and
  unchanged: max 4 open positions, aggregate notional ≤ $3,000,
  and the $250 realized-loss kill switch sums BOTH arms (the
  aggressive arm has no ruin budget of its own). One open position
  per (venue, asset, strategy, variant): the arms may coexist in
  one market as two arms of one experiment, with the baseline
  evaluated first each cycle. `shadow_authorizes` stays pinned
  FALSE; the variant authorizes nothing and replaces nothing.
- **Cadence.** A full collection cycle costs ~14 weight against
  Hyperliquid's public 1,200 weight/min/IP limit (~3 weight/min
  at 300 s), so collection and shadow evaluation move from 300 s
  to **120 s** — the minimum both existing configs already allow,
  no limit change — doubling feature resolution and evaluating
  stops and gates on fresher marks for BOTH arms equally. The
  realized-volatility step is now derived from the snapshots' real
  spacing instead of an assumed 300 s, so the §5.3 gate measures
  true volatility at any cadence.
- **Promotion.** Identical gates for every bucket, aggressive
  included (n ≥ 30 across ≥ 2 windows, NW LCB95 of mean net R
  > 0, PF ≥ 1.35, max DD ≤ 15 R, zero liquidations). If the
  aggressive arm underperforms, it is discarded on that data; if
  it outperforms AND passes the gates, promotion is still an
  evidence-in-hand decision, never a flag flip.

## Status addendum (2026-12-29) — competitive program: universe expansion

- Operator order of 2026-12-29 09:58 CET: keep improving the
  perps bot (it is progressing faster than spot — it has opened
  its first shadow positions) and make it ultra-competitive in a
  hard market. First lever by expected value: more liquid assets
  means more funding/premium extremes per day competing for the
  same four shadow slots, so the cohort accumulates faster
  without touching any cap, gate or risk rule.
- **Admission criteria (pre-registered, measured against the
  venue 2026-12-29 ~08:05 UTC):** trailing day notional volume
  ≥ $10M, venue max leverage ≥ 10, top-of-book spread ≤ 10 bps.
  Measured admissions (day volume / maxLev / spread): ZEC
  ($180.5M / 10 / 0.12 bps), PUMP ($54.5M / 10 / 2.90), DOGE
  ($19.8M / 10 / 0.21), NEAR ($19.6M / 10 / 0.45), XRP ($18.7M /
  20 / 0.13), ONDO ($12.4M / 10 / 2.02), UNI ($10.4M / 10 /
  0.43). XMR ($11.3M) is excluded by the leverage criterion
  (maxLev 5). Resulting universe: 11 assets — the four majors
  plus these seven. Depth at ±25 bps was ≥ $12k on both sides
  for every admitted asset, two orders of magnitude above the
  shadow's $250–$500 notionals.
- **One universe, one source.** The shadow runtime carried a
  hardcoded four-asset list that merely happened to agree with
  the collection mode row. The runtime now resolves its universe
  from the collection mode row every cycle (the collector's own
  source), so expanding or shrinking the universe is a single
  audited data change — the activation step of this addendum —
  and the two loops can never silently diverge again. New assets
  backfill their hourly funding automatically (the collector's
  gap filler pages from the 35-day cap), so F3's 14-day minimum
  funding history is satisfied from the first cycle; F5 needs
  ~200 collected snapshots (~7 h at 120 s) before its first
  possible signal on a new asset, which the feature layer
  reports as a named reject until then.
- **What does not change.** Every domain cap stays shared across
  the whole universe (max 4 open positions, aggregate notional
  ≤ $3,000, the $250 realized-loss kill switch), the §5.3
  liquidation-distance gate and the promotion gates are
  untouched, and buckets stay per-asset: a new asset starts its
  own cohort from zero and earns its own verdict.

## Status addendum (2026-12-29) — competitive program: slippage walk-2

- In a market this hard, a shadow whose fills are priced by a
  crude model teaches the learner the wrong costs. The impact
  model is refined from walk-1 (consumed fraction of the ±25 bps
  depth × 25, capped at 25 bps) to **walk-2**: the marginal
  level's price walking both collected depth bands — the
  ±10 bps band, then the 10–25 bps band — and, beyond the
  collected ±25 bps depth, continuing at the second band's
  marginal slope instead of capping. Walk-1 overstated small
  orders (they never leave the first band) and understated any
  order larger than the collected book. The side convention is
  unchanged (a long prices against bid depth, a short against
  ask depth — the depth that would absorb the exit), the 5 bps
  floor in `slippage_bps` is unchanged, and a book row missing
  the 10 bps band prices exactly as walk-1 did.
- Every position opened under walk-2 pins
  `slippage_model=walk2_marginal` in its fee state, so each
  sealed outcome is auditable against the model that priced it.
  Positions opened before this change (the four funding-
  contrarian positions of 2026-12-29 03:18 UTC) keep their
  walk-1 entry pricing; their exits price with the live model,
  the one documented mixed case, identifiable by entry time.

## Status addendum (2026-12-29) — competitive program: WebSocket probe, decided NOT to build

- The competitive design left a WebSocket collector (streaming
  trades/book/funding instead of the 120 s REST poll) designed
  but deliberately unbuilt, pending evidence it would matter.
  A bounded probe was run 2026-12-29 (public `trades`, `l2Book`
  and `activeAssetCtx` streams for the four majors; ~26 usable
  minutes in two windows, 56 intervals of 120 s) under a
  decision rule fixed before the run: build only if the p99
  intra-interval mid excursion exceeded 25 bps, or premium
  extremes inside intervals beat the boundary samples by
  > 10 bps in > 5% of intervals.
- **Measured:** mid excursion p50 6.2 / p95 9.7 / max 10.9 bps;
  trade-price excursion p95 15.1 / max 17.1 bps; premium excess
  over boundary samples p95 4.9 / max 5.7 bps, with **0 of 56
  intervals** above the 10 bps miss line. Against the designed
  300 bps price stop, the largest intra-interval excursion is
  ~4–6% of the stop distance, and the slippage model's floor
  already prices moves of this size.
- **Decision: the WebSocket collector is NOT built.** Polling
  at 120 s is sufficient for this harness's signals and fills
  in the measured regime, and a stream loop's reconnect/backfill
  surface is not bought with evidence. Caveats, recorded so the
  decision is not over-read: the window was a calm Monday
  morning tape with no liquidation cascades, so the probe must
  be re-run in a volatile window before the domain approaches
  any operational phase; and F6 (post-liquidation reversion)
  would need the trade/liquidation stream to exist at all --
  it stays design-only, neither enabled nor refuted by this
  probe.

This document is the single engineering reference for a possible perpetual-futures
module. It deliberately distinguishes facts verified against official venue sources
(consulted 2026-12-27, listed in §10) from items that must be re-verified before any
implementation phase. No unverified program address, fee, leverage cap, or execution
behavior may be promoted to a trusted constant.

## 1. Operator decisions — fixed constraints

- The spot line (Pump curve / PumpSwap, Solana) is the critical path and is **not**
  modified by this track: no changes to the current engine, collector, PAPER runtime,
  gates, thresholds, or quotas.
- Perps are a **separate product**: perpetual futures on listed majors, not on newly
  launched memecoins. No perp market exists for curve-stage Pump tokens, and none of
  the spot memecoin evidence (launch flow, wallet graph, curve dynamics) transfers.
- PAPER/research first, fail-closed, free-tier resources only — same doctrine as spot.
- No wallet generation/funding, signing, order submission, or LIVE activation in this
  phase or in any phase without the operator's explicit yes for that phase.
- `execution_ready = false` remains unconditional for the perps domain.
- Leverage is a risk parameter to be earned with evidence, never a default: see §5
  and the never-list in §8.

## 2. Why Hyperliquid is in scope at all: the Pump.fun perps fact

Verified against Pump.fun's own fee documentation and terms (state as of the
2026-12-07 fee-page update) and Hyperliquid's official documentation:

- Since October 2026 the Pump.fun app offers perpetual futures. Pump.fun does **not**
  run that market: orders route into **Hyperliquid** through Hyperliquid **builder
  codes**; Hyperliquid (HyperCore) performs matching, margining, funding and
  liquidations, and positions/balances live on Hyperliquid.
- Coverage is Hyperliquid's market list as surfaced in the app: 300+ markets
  (crypto majors, HIP-3 deployer markets such as stocks and the S&P 500). It does
  **not** include perps on newly launched curve memecoins — our spot domain.
- Reported adoption: cumulative perps volume through the app passed ~$2B by
  2026-12-01 (press reports of Pump.fun statements) and ~$4.24B cumulative with
  >$717M in the week to 2026-12-20 (operator-supplied figures, to be re-verified
  against Hyperliquid builder-fill statistics before any reliance).
- Pump.fun fee state (their fees page, updated 2026-12-07; it changed three times
  between October and December 2026, which is itself a design input — see §5.6):
  - **No builder fee on fills "currently"**. The user still approves by signature a
    maximum builder fee of **0.10%** (the Hyperliquid protocol cap for perps), which
    Pump.fun may activate later.
  - **Perps Fee: 0.05% of the position's notional value** (0.045% with a referral
    code), charged on transfers between the user's wallet and their Hyperliquid
    account through the Pump Bridge — not per fill. Because it is sized on notional,
    it equals 0.05%–5% of the amount actually moved, depending on leverage. Relay
    fallback transfers cost 0.15% of the amount moved instead.
  - Hyperliquid's own trading fees, hourly funding and the one-time account
    activation fee are charged by Hyperliquid, separately.
- The Pump.fun app is a consumer front-end, **not a programmatic interface PumpPilot
  can consume**. The programmatic route to the same venue is Hyperliquid's own API
  (§3.1). Any future PumpPilot perps integration therefore targets Hyperliquid
  directly; the Pump.fun integration matters as (a) proof of venue adoption by our
  own ecosystem and (b) the fee/builder-code model if PumpPilot ever fronts orders
  for third parties — which is out of scope here: PumpPilot trades its own account.

## 3. Venue candidates — verified comparison

### 3.1 Hyperliquid (primary candidate)

Source: Hyperliquid official documentation (hyperliquid.gitbook.io), consulted
2026-12-27.

- **Model:** own L1 (HyperCore) with on-chain central limit order book; USDC-margined
  perps; cross margin by default, isolated (and strict-isolated) margin supported.
- **Markets:** validator-operated perps (BTC, ETH, SOL, HYPE, …) plus HIP-3
  builder-deployed perps (stocks, indices, commodities). Maximum leverage is
  per-asset; values published via the API meta (e.g. BTC 40x, ETH 25x, SOL 20x,
  HYPE 10x as of November 2026). Minimum order value $10.
- **Programmatic access (the decisive advantage):**
  - REST **Info** endpoint (read-only market/account state) and **Exchange** endpoint
    (signed actions), plus WebSocket streams; mainnet `api.hyperliquid.xyz`,
    testnet `api.hyperliquid-testnet.xyz` with an identical API shape.
  - Official Python SDK (`hyperliquid-python-sdk`); signing is EIP-712 with the
    account key or an **agent/API wallet that can trade but cannot withdraw** — the
    correct key shape for any future automated phase.
  - Rate limits are public and generous for research: 1,200 REST weight/minute/IP;
    per-address action limits scale with cumulative traded volume (10,000-request
    starting buffer). Reading market data for research costs nothing beyond that
    budget.
- **Testnet / paper:** a full public testnet mirrors the mainnet API. The faucet
  gives 1,000 mock USDC **but only to an address that has previously deposited on
  mainnet** (official faucet page). Consequence: testnet order-lifecycle work is not
  unconditionally free of mainnet footprint — it needs one real mainnet deposit by
  the operator's own decision (see phase P4 gate in §7). Our own offline PAPER
  ledger (§5.4) has no such precondition and comes first.
- **Fees (official fee schedule, base tier 0):** perps taker **0.045%**, maker
  **0.015%**, sliding down with 14-day weighted volume; maker rebates at high maker
  share. Funding is peer-to-peer (no protocol cut). One-time account activation fee
  of 1 USDC-equivalent per new HyperCore account. Withdrawal of USDC costs 1 USDC.
  Builder fee, if any builder is used, is capped at 0.1% on perps and requires the
  user's signed `ApproveBuilderFee` for that builder; for own-account trading via
  the raw API no builder fee applies.
- **Margin/liquidation core facts** (official Margining and Liquidations pages):
  initial margin required = `position_size × mark_price / leverage`; maintenance
  margin = **half** the initial margin at max leverage (1.25%–16.7% of notional
  depending on the asset's max leverage, refined by margin tiers). Liquidations are
  computed on the **mark price** (external CEX prices combined with book state),
  first attempted as market orders into the book (partial liquidation of 20% for
  positions >100k USDC, 30 s cooldown), then backstop-liquidated through the
  liquidator vault below 2/3 of maintenance margin — in backstop liquidation the
  maintenance margin is **not** returned. Exact liquidation-price formula is
  published and must be implemented verbatim in our risk mirror (§5.2).
- **Funding (official Funding page):** paid **hourly** at 1/8 of the computed 8-hour
  rate; formula `F = avg premium index + clamp(interest − premium, −0.05%, +0.05%)`
  with a fixed interest component of 0.01%/8h and a hard cap of **0.5%/hour**;
  payment = `position_size × oracle_price × F` (oracle, not mark).

### 3.2 Jupiter Perps (Solana-native; watchlist, not primary)

Source: Jupiter official developer documentation (developers.jup.ag/docs/perps),
consulted 2026-12-27, plus Jupiter's published fee/liquidation documentation as
reported in December 2026 reviews of those docs.

- **Model:** trader-vs-pool against the JLP pool at oracle prices (Chaos Labs Edge
  primary; Chainlink and Pyth as verification/fallback), request→keeper fulfillment
  (two transactions per trade). Program `PERPHjGBqRHArX4DySjwM6UJHiR3sWAatqfdBS2qQJu`.
- **Markets:** only **SOL, wETH, wBTC** on the JLP markets — nine possible position
  accounts per wallet (3 long, 6 short across USDC/USDT collateral). Beta order-book
  markets (GUM engine; JUP, HYPE, ZEC, stocks, and since 2026-12-09 also SOL/ETH/BTC)
  exist but are newer, separately specified, and out of initial scope.
- **Programmatic access (the decisive weakness):** the official Perps **API is
  explicitly "work in progress"** — there is no supported REST API; integration means
  parsing the program's Anchor IDL and building instructions ourselves, with
  community SDKs only. **No devnet/testnet deployment is documented**; there is no
  official paper-trading environment. Any lab work would have to be a local fork
  simulation we build and validate ourselves.
- **Economics:** 0.06% open + 0.06% close on position size, plus a price-impact fee
  (base + impact capped, 0.50% historically, raised to 1.00% in late November 2026 —
  re-verify), plus an **hourly borrow fee** on the full position size from a
  utilization curve (JLP markets charge borrow, not peer funding). Leverage up to
  250x per current docs. Minimum collateral $10.
- **Liquidation model (materially harsher):** when the oracle price reaches the
  liquidation price, **all remaining collateral is taken as the liquidation fee** on
  JLP markets — nothing is returned. Accrued borrow fees continuously move the
  liquidation price toward the market. This model is hostile to per-position risk
  capping and outcome attribution, and is a structural reason Jupiter is not the
  primary candidate (see §5.3).

### 3.3 Drift / Velocity (evaluated and DISQUALIFIED)

Source: Drift/Velocity official documentation (docs.drift.trade, now the Velocity
docs at docs.velocity.exchange) and Velocity's official wind-down announcement and
FAQ (velocity.exchange, 2026-12-14), consulted 2026-12-27.

- On 2026-04-01 Drift Protocol suffered an admin-key takeover exploit (~$295M of
  user funds lost, per Drift's own recovery updates). The original program
  (`dRiftyHA39MWEi3m9aunc5MzRF1JYuBsbn6VPcn33UH`) has been paused since that day.
- The team relaunched the fork as **Velocity** (new program
  `vELoC1audYbSYVRXn1vPaV8Axoa9oU6BYmNGZZBDZ1P`, USDT-settled, perps-only, cross
  margin; taker fee 4 bps base tier per its docs) in late September 2026.
- **Velocity is winding down**: reduce-only since 2026-12-16 14:00 UTC, the app goes
  offline 2026-12-31, remaining positions are force-closed and balances returned
  2027-01-01→07, with no plan to relaunch or hand over. A venue that will not exist
  cannot be an integration target, regardless of how good its (genuinely good)
  documentation and devnet history were.
- Design consequence, promoted to a permanent rule in §5.5: **venue liveness and
  venue incident history are hard gates**, monitored continuously, for any perps
  venue — this candidate is the worked example of why.

### 3.4 Comparison summary

| Dimension | Hyperliquid | Jupiter Perps | Drift/Velocity |
|---|---|---|---|
| Status 2026-12-27 | Live, dominant Solana-adjacent perps flow (venue behind Pump.fun perps) | Live | **Winding down; offline 2026-12-31** |
| Programmatic API | Official REST/WS + SDK | WIP; Anchor IDL only | Was good (SDK/devnet); moot |
| Testnet/paper | Public testnet (faucet needs prior mainnet deposit) | None documented | Moot |
| Underlyings | 300+ incl. HIP-3 stocks/indices | SOL/wETH/wBTC (+Beta) | Moot |
| Holding cost | Hourly peer funding | Hourly borrow fee | Moot |
| Liquidation residue | Book-first; residue kept unless backstop | **All remaining collateral taken (JLP)** | Moot |
| Verdict | **Primary candidate** | Watchlist | **Disqualified** |


## 4. Signal: what could possibly have edge here (honest evaluation)

Our existing data assets are memecoin-launch data. **None of it is a perps signal.**
The perps module starts from zero evidence, exactly as spot did, and must earn its
own cohort. Candidate strategy families, in order of defensibility:

1. **Time-series momentum / trend on majors (BTC, ETH, SOL, HYPE).** The only family
   with a long, replicated empirical record across asset classes. Testable entirely
   offline on free data (§4.1) before any runtime exists. Weaknesses: crowded,
   regime-dependent, and Hyperliquid majors are efficient relative to memecoin
   curves — expected edge, if any, is small and must survive taker fees + funding.
2. **Funding-aware positioning.** Hyperliquid funding is public, hourly, and
   formula-driven. Two sub-ideas: (a) *funding as a cost gate* — never hold a
   position whose projected funding over the intended horizon erases the expected
   move (this is risk plumbing, not a signal, and is mandatory in §5 regardless);
   (b) *funding extremes as a contrarian/positioning proxy* — extreme positive
   funding marks crowded longs. Evidence for (b) as a standalone edge is weak and
   it is **not** a launch candidate; it may only ever modulate family 1.
   A true funding *harvest* (delta-neutral cash-and-carry) needs a hedge leg on a
   second venue or spot; it doubles the integration surface and is out of scope
   for the first design iteration.
3. **Mark/oracle dislocation mean-reversion.** The premium that drives funding is
   observable in real time; dislocations on Hyperliquid are competed away by
   professional market makers with colocated infrastructure we do not have.
   Recorded as evaluated-and-deprioritized, not as a plan.

Explicitly rejected: porting spot signals (launch detection, organic-demand gates,
wallet graph, creator history) to perps; discretionary "AI prediction" without a
backtestable rule; any strategy whose backtest cannot include fees, funding, and
liquidation mechanics from §5.

### 4.1 Data the research phase needs, and its cost

| Data | Source | Cost |
|---|---|---|
| Perp meta, mids, L2 book, trades, candles (OHLCV) | Hyperliquid Info API / WebSocket | Free within 1,200 weight/min/IP |
| Funding history and predicted fundings | Hyperliquid Info API | Free, same budget |
| Historical trades/candles archive | Hyperliquid public historical-data (S3) exports | Free |
| Oracle/mark reference | Derived from venue state via Info API | Free |
| SOL spot context (already ours) | Existing Solana collector | Already paid for by the spot line; reuse is read-only |

No new paid provider, trial, or indexer is required for the research phase. If a
future phase appears to need one, that is a separate operator decision, exactly as
in the BSC spec.

## 5. Risk model: venue mechanics translated into our fail-closed doctrine

### 5.1 Concepts that have no spot analogue and must be modeled explicitly

- **Margin:** initial margin gates opening; maintenance margin (Hyperliquid: half
  the initial margin at max leverage, tier-adjusted) gates survival. A position is
  a claim on a margin account, not a token balance.
- **Liquidation is a terminal outcome class, not an error.** It can be partial
  (book) or total-with-residue-loss (backstop on Hyperliquid; total on Jupiter
  JLP). It is executed by the venue, at mark/oracle prices we do not control, and
  can be triggered by funding accrual alone moving the liquidation price.
- **Funding/borrow is a continuous holding cost** that accrues hourly and can flip
  sign; over multi-day horizons it routinely exceeds the trading fees.
- **Oracle risk:** margin, funding and liquidation all key off venue oracle/mark
  constructions. Stale or divergent oracle ⇒ venue-side protective halts are
  possible (both venues document divergence guards); our mirror must treat oracle
  staleness as a hard evidence failure, as in spot.
- **Cross margin couples positions.** On Hyperliquid's default cross mode, one
  position's loss consumes every other position's cushion, which breaks
  per-position outcome attribution. **The perps module uses isolated margin only**
  in all research phases (§8).

### 5.2 Mandatory risk mirror

Before any order-capable phase, the module must maintain a local, deterministic
mirror of the venue's margin math — for Hyperliquid: initial/maintenance
requirements by asset and margin tier, the published liquidation-price formula,
funding accrual per position — recomputed from venue state on every evaluation
cycle. Any disagreement between the mirror and the venue's reported state
(margin ratio, liquidation price, funding snapshot) beyond a documented tolerance
is a fail-closed evidence failure: no new risk, and the discrepancy is logged as a
first-class observation. This mirrors the spot doctrine that made the localnet
evidence valuable: the ledger never trusts a number it cannot recompute.

### 5.3 Hard gates for any PAPER position (design targets, to be calibrated only with data)

- Leverage cap for research: **start at 1x; absolute research ceiling 3x** until a
  graduated cohort exists (§7). Venue maxima (40x etc.) are never defaults.
- Isolated margin only; one open position per market; a global perps notional cap
  denominated in the PAPER account, independent of spot caps.
- **Distance-to-liquidation gate:** a position may only open if its liquidation
  price is at least a configured multiple of the market's recent realized
  volatility away from entry, and must be re-checked every cycle; breaching a
  tighter inner buffer forces a designed exit in the PAPER ledger (in live phases
  this becomes a mandatory reduce/close rule, never a hope).
- **Funding gate:** projected funding cost over the maximum intended holding
  horizon, at the current rate and at a stressed multiple of it, must be inside
  the strategy's expected-edge budget; otherwise the entry is rejected with a
  named reason, as with spot's named reject reasons.
- **Cost completeness:** no entry unless the full cost stack is computable in
  advance — taker/maker fee at our actual tier, expected price impact/slippage
  against the live book, funding projection, and (if a routed front-end were ever
  used) builder/bridge fees. Unknown fee state ⇒ reject, exactly like spot's
  incomplete-cost rejects.
- Kill-switch parity: the perps domain has its own kill switch and its own
  calibration caps (max positions, max aggregate notional, max realized PAPER
  loss), none of which share state with the spot calibration.

### 5.4 The perps outcome: sealed-ledger equivalent of spot outcome v2

A perps position may only be recorded as closed in the PAPER ledger when the
venue state (or, in offline phases, the simulator's venue-faithful state) confirms
zero remaining size **and** final funding settlement. The sealed outcome must
contain, at minimum:

- market, side, leverage, margin mode (isolated), entry and exit fill prices and
  sizes (including partial fills and partial liquidations as separate legs);
- realized PnL gross, trading fees by leg, **cumulative funding paid/received**,
  and any liquidation legs with their type (book/backstop) and residue returned;
- the full margin timeline: minimum margin ratio reached, minimum
  distance-to-liquidation reached, and whether the §5.3 inner buffer was breached;
- oracle/mark provenance for entry, exit and any liquidation (venue, timestamp,
  value), and the strategy/bucket identity exactly as in spot, so the existing
  walk-forward/OOS machinery can consume perps outcomes without reinterpretation.

A position closed by liquidation is sealed with `outcome_class = liquidated` and
counts in the cohort as what it is. **Any bucket containing a PAPER liquidation is
barred from graduation until a human-reviewed post-mortem is attached** — a
liquidation in research is information, and hiding it inside average PnL would be
the perps equivalent of inventing fills.

### 5.5 Venue-liveness gate (the Velocity rule)

Venue state is evidence, monitored continuously in every phase: program/API
availability, withdrawal functioning as reported by the venue, incident or
wind-down announcements, and fee/terms changes (Pump.fun changed its perps fee
structure three times in eight weeks; Hyperliquid fee tiers and Jupiter's price
impact cap also moved within this quarter). A venue incident, wind-down notice,
or unexplained terms change flips the domain to fail-closed (no new risk) until
reviewed. Counterparty/venue risk in perps is not theoretical in this ecosystem:
~$295M was lost in the Drift exploit of 2026-04-01 and its successor shut down
within the same year.

### 5.6 Fee-state pinning

Every evaluation must pin the fee state it used (venue fee tier, funding rate,
builder/bridge fee if applicable, doc/spec version and date) into the outcome's
evidence, as spot pins provider provenance. Fees in this domain change by
announcement, not by versioned release; an outcome whose costs cannot be
recomputed from its pinned fee state is not a valid cohort member.

## 6. Target architecture and trust boundaries

Same pattern as the BSC spec (§3 of that document): a separate vertical slice,
explicit venue identity, no implicit state sharing with the Solana spot domain.

1. **Perps venue adapter (new, isolated):** venue identity (Hyperliquid first),
   market/account model, order and position lifecycle, typed errors. It speaks to
   the venue API; it knows nothing about Pump/Solana types.
2. **Perps market-data collector:** Info/WebSocket ingestion of meta, mids, book,
   trades, candles and funding into a perps-namespaced store, with its own rate
   budget (Hyperliquid's 1,200 weight/min/IP) managed independently of the Solana
   RPC budgets. Read-only in all research phases.
3. **Risk mirror (§5.2):** deterministic recomputation of margin, liquidation
   price and funding accrual per position, with disagreement ⇒ fail-closed.
4. **Perps PAPER ledger and research runtime:** own account namespace, own
   calibration caps and kill switch, sealed outcomes per §5.4. Simulation only;
   no signing keys exist in this component in research phases.
5. **Strategy research surface:** offline replay over collected data (§4) with
   venue-faithful fee/funding/liquidation mechanics; promotion of any rule follows
   the same walk-forward/OOS graduation gates as spot (≥30 closed outcomes per
   bucket over the standard windows, LCB/PF criteria as in the spot quant layer).
   The quant interfaces (NetEdge, allocation) may consume perps outcomes only
   through the same sealed-outcome contract — never through shared live state.
6. **Key management (future phases only):** if an order-capable phase is ever
   approved, trading uses a venue **agent/API wallet that cannot withdraw**
   (Hyperliquid supports this natively), held under the same secret-handling rules
   as the spot LIVE secrets; the master key never resides on the VPS. Designing
   this now costs nothing and prevents the most dangerous shortcut later.

Android remains a control/observability client for this domain too.

## 7. Implementation phases and evidence gates

- **P0 — This specification.** Draft PR, no code, no runtime change.
  `execution_ready = false`.
- **P1 — Read-only data foundation.** Perps collector (§6.2) for Hyperliquid
  mainnet data into the perps store; data-quality gates (continuity, funding
  completeness, oracle/mark coherence). No ledger, no orders, no keys.
  Gate to P2: ≥30 days of continuous, gap-audited data for the launch markets.
- **P2 — Offline strategy research.** Replay/backtest of §4 family 1 (and only
  family 1) with full §5 mechanics. Gate to P3: a written, pre-registered rule
  set and an OOS result that survives fee + funding + liquidation realism —
  or the track stops here and says so.
- **P3 — PAPER ledger on live data (shadow).** The §5.4 ledger runs against live
  venue state with simulated fills; no testnet, no keys, no orders anywhere.
  Gate to P4: ≥30 sealed PAPER outcomes per bucket with zero unexplained
  mirror disagreements.
- **P4 — Testnet order lifecycle (Hyperliquid testnet).** Real order placement
  against testnet only, with an agent wallet, validating the full lifecycle
  (open/increase/reduce/close, TP/SL, liquidation behavior at testnet's easier
  thresholds). **Precondition requiring an explicit operator decision:** the
  testnet faucet requires a prior mainnet deposit from the same address. That
  deposit is a real mainnet action with real (if small) funds; it is NOT
  authorized by this spec and must be decided on its own, or P4 is skipped and
  lifecycle validation stays in the local simulator.
- **P5 — LIVE.** Not designed in this document beyond this line: any live arming
  requires its own specification, its own calibration design, and the operator's
  explicit yes, under the same rules as spot LIVE. Nothing in P1–P4 pre-authorizes
  or technically enables P5 by accident: order-capable code paths for mainnet do
  not exist before P5's own review.

## 8. What will never be done (perps domain)

- No leverage above the research ceiling without a graduated cohort and a new
  operator decision; never the venue maximum as a default.
- No cross margin in research phases (breaks outcome attribution, §5.1).
- No perps on memecoins or on any market whose oracle/mark construction the risk
  mirror cannot reproduce.
- No use of the Pump.fun app/bridge as a programmatic route, and no builder-fee
  arrangement that charges third parties, without a separate product decision.
- No averaging of liquidations into PnL; no cohort that hides a liquidation.
- No paid data provider, trial, or indexer without a separate operator decision.
- No mainnet deposit, funding, signing, or order — including for testnet faucet
  access — without the operator's explicit yes for that specific action.

## 9. Honest verdict: fit and relative priority

- **Fit:** Hyperliquid is a credible primary candidate — it is the venue that
  actually executes Pump.fun's perps, it has a complete official programmatic
  API with an agent-wallet model that fits our key-handling doctrine, a public
  testnet, and research data that is free within documented rate limits. Jupiter
  Perps is not ready to be a primary integration (WIP API, no documented testnet,
  three underlyings, confiscatory liquidation economics on JLP markets). Drift is
  gone: its successor Velocity is in wind-down and offline on 2026-12-31 — any
  plan written from memory of "Drift has a devnet and an SDK" would have built on
  a dead venue, which is why §5.5 exists.
- **Expected value, honestly:** the plausible first strategy (momentum on majors)
  trades in one of the most competitive arenas in crypto, against professional
  flow, paying taker fees and hourly funding. The prior should be that edge is
  small or absent until P2/P3 evidence says otherwise. The module's value in the
  near term is optionality and a second, uncorrelated evidence domain — not a
  promised revenue line.
- **Priority:** strictly below the spot line. The spot first-operation milestone
  and its cohort remain the critical path; this track consumes no spot resources,
  no spot quotas, and no spot fronts. Recommended cadence: P1 can be built when a
  docs/collector slot is free; P2 follows from its data; everything beyond P3
  waits for spot's first closed cohort to exist, so the project is never running
  two unproven evidence programs at full speed at once.

## 10. Sources (official venue sources first; consulted 2026-12-27)

Hyperliquid official documentation (hyperliquid.gitbook.io/hyperliquid-docs):
Fees; Margining; Liquidations; Funding; Builder codes; Testnet faucet;
Rate limits and user limits; API (Info/Exchange endpoints); Nonces and API wallets.

Pump.fun official documentation/terms as reported from the primary pages:
Fees page (updated 2026-12-07: Perps Fee 0.05% of notional on Pump Bridge
transfers, no builder fee on fills currently, 0.10% signed maximum) and Terms
§30B (perps are Hyperliquid contracts; Pump.fun is not counterparty/margin
holder). Launch coverage: Bankless (2026-10-16) and Pump.fun's announcement
(2026-10-28) for the builder-code routing and 300+ market coverage.

Jupiter official developer documentation (developers.jup.ag/docs/perps):
Perpetuals overview ("Perps API is still a work in progress"), Position account,
PositionRequest account, Pool account. Fee and liquidation parameters as
published in Jupiter's perps fee/liquidation documentation (0.06% open/close,
hourly borrow fee, price-impact fee, liquidation takes all remaining collateral
on JLP markets; up to 250x leverage).

Drift/Velocity official sources: Velocity documentation (docs.drift.trade /
docs.velocity.exchange — Introduction, Collateral and margin requirements,
Liquidation, Trading fees) and Velocity's official wind-down announcement and
FAQ (velocity.exchange, 2026-12-14: reduce-only 2026-12-16, app offline
2026-12-31, force-close and refunds 2027-01-01→07). Drift incident and recovery
scale: Drift's own recovery updates (drift.trade, April–May 2026).

Items explicitly marked for re-verification before any implementation phase:
current Hyperliquid per-asset max leverage and margin tiers (read live from the
API meta, never hard-code); Jupiter's current price-impact cap; Pump.fun's
current perps fee page (it changed three times in eight weeks); the cumulative
Pump.fun perps volume figures (recompute from Hyperliquid builder-fill
statistics); Velocity's program state after 2026-12-31.
