# PumpPilot — Perps competitive system design

**Status:** design of record for the perps system's competitive
shape, written 2026-12-29 after P1 (collection) went live and the
phase-2 shadow runtime was activated. Companion to
`docs/PERPS_MODULE_DESIGN_SPEC.md`, which remains the engineering
and safety reference (venue facts, risk model §5, never-list §8).
This document answers a different question: **how does this system
compete, where can it win, where can it never win, and what evidence
moves it from one phase to the next.** Nothing here authorizes any
phase beyond shadow simulation; `execution_ready = false` stands.

## 1. The system end to end (as built)

```
Hyperliquid public Info API (no keys, read-only)
  │  metaAndAssetCtxs · fundingHistory · l2Book        ~3 weight/min
  ▼                                                      of 1,200/min
P1 COLLECTOR  (perps_collector.py, 300 s cycle)
  perps_asset_snapshots · perps_funding_history
  perps_l2_snapshots (aggregates only) · perps_collection_health
  quality gates per cycle; 3 failed cycles trip the mode row (§5.5)
  │
  ▼
FEATURES  (perps_strategy.build_features, point-in-time only)
  premium z-score (7 d) · funding percentile (90 d) · realized
  vol 24 h + vol regime · book spread/imbalance (±10/±25 bps)
  │
  ▼
STRATEGIES  (pre-registered rules, named rejects)
  F5 premium_reversion · F3 funding_contrarian · F1 momentum_control
  F4 OI-confirmed momentum — design-only until ≥30 d of OI history
  │
  ▼
RISK MIRROR  (perps_position.py, Decimal port of the offline sim)
  mmr = 1/(2·maxLev) · liquidation price with accrued funding ·
  1.5×mmr buffer exit · liquidation as its own outcome class
  │
  ▼
SIMULATED EXECUTION  (perps_shadow.py, 300 s cycle)
  fills on collected snapshots · taker 0.045%/leg, fee state pinned
  hourly funding settled from the collected history · slippage =
  half-spread + depth-walk impact (5 bps floor) · entry gate:
  distance-to-liquidation ≥ 4× realized 24 h vol · data_gap seal
  after >20 min unobserved · domain kill switch ($250 realized)
  │
  ▼
SEALED OUTCOMES  (perps_shadow_outcomes, §5.4 shape, immutable)
  │
  ▼
LEARNING / PROMOTION  (perps_learner.py + perps_cohort_report.py)
  buckets strategy|asset|vol_regime|leverage · gates: n≥30 across
  ≥2 windows, NW LCB95 net R > 0, PF ≥ 1.35, DD ≤ 15R, 0 liquidations
```

Every arrow is one-directional and every stage is fail-closed: a
stalled collector freezes the shadow on the last collected mark and
seals `data_gap` rather than inventing prices; a failed quality
gate degrades the health row; three failed cycles disable the
collection mode row itself.

## 2. How this competes on Hyperliquid — honestly

### 2.1 Where we cannot compete, and do not try

Latency. The system polls the public REST API on a 300 s cycle
from a general-purpose VPS. Professional market makers on
Hyperliquid run colocated infrastructure against the WebSocket
feed and the book in real time. Any strategy whose edge lives
below the one-minute horizon — book scalping, queue games,
liquidation sniping, cross-venue arbitrage — is structurally out
of reach, and this design claims none of it. The spec already
recorded mark/oracle dislocation scalping as
evaluated-and-deprioritized for exactly this reason (§4.3 of the
design spec).

### 2.2 Where the cadence is not the binding constraint

The two live hypotheses were chosen so that a 300 s cadence is
slow relative to the signal's lifetime, not fast:

- **F5 premium reversion.** The premium (mark vs oracle/index
  dislocation) is the quantity that drives funding. An extreme
  premium (|z| ≥ 2 over the trailing 7 d) is a crowded-positioning
  print: the crowded side is paying funding to stay. Dislocations
  on majors persist for minutes to hours, not milliseconds,
  because closing them requires balance sheet, not just speed.
  Fading the extreme harvests two legs: the premium's reversion
  toward zero and the funding sign (the fade side receives what
  the crowded side pays). Exit at |z| ≤ 0.5, 3% price stop, 24 h
  time stop.
- **F3 funding contrarian.** Funding percentile ≥ 97.5 or ≤ 2.5
  over the trailing 90 d is the same crowding story read through
  the settlement series instead of the premium. Declared weak
  prior, cheap to falsify; exits when the percentile re-enters
  [25, 75] or at 48 h.

### 2.3 The exact cost stack (venue facts, design spec §3.1)

| Component | Value |
|---|---|
| Taker fee (base tier 0) | 0.045% per leg → 9 bps round trip |
| Maker fee (base tier 0) | 0.015% per leg (future phases only) |
| Funding | hourly, `F = avg premium + clamp(interest − premium, −0.05%, +0.05%)`, interest 0.01%/8h, hard cap 0.5%/h, peer-to-peer |
| Slippage (modeled) | half-spread + depth-walk impact vs collected ±25 bps depth, 5 bps floor |
| Account activation | 1 USDC one-time (order-capable phases only) |
| Withdrawal | 1 USDC (order-capable phases only) |
| Builder fee | none — raw API, own account |

Breakeven arithmetic for F5 at research size: an entry must expect
premium reversion + funding carry > ~9 bps fees + ~5–10 bps
modeled slippage. A z ≥ 2 premium print on BTC/ETH is typically a
dislocation of several tens of bps — the trade clears its cost
stack on paper *if* the reversion is real; that "if" is precisely
what the shadow cohort exists to measure, with the costs already
inside every sealed outcome.

### 2.4 Capacity

At research size (margin $250/position, leverage ≤ 3, ≤ 4 open,
≤ $3,000 aggregate notional) our footprint against the ±25 bps
depth of BTC/ETH is negligible: capacity is not the constraint.
It becomes one only when the modeled impact of our own order
exceeds the expected reversion — the collected L2 aggregates
(depth and imbalance at ±10/±25 bps, per asset, every cycle) are
exactly the series that will quantify that ceiling before any
size increase is proposed. HYPE's book is materially thinner than
BTC/ETH's; the per-asset bucketing of the promotion gates means a
HYPE bucket must earn its own graduation at its own capacity.

### 2.5 The actual moat

The venue serves **no free history** of open interest, order book
or premium. Every competitor who wants F4/F5/F6-class evidence
must sample it forward, starting whenever they start. Our
collector has been sampling since 2026-12-28 with quality gates
and gap auditing; that series compounds daily and cannot be
bought or backfilled. The system's near-term competitive asset is
not a strategy — it is this dataset plus the discipline that
refuses to promote anything it cannot prove.

## 3. Cadence and latency budget

| Layer | Now (built) | Designed upgrade |
|---|---|---|
| Collection | REST polling, 300 s, ~3 weight/min | WebSocket subscriptions (allMids, l2Book) → 5–15 s feature cadence; REST stays as the gap-audited backfill path |
| Feature windows | premium 7 d, funding 90 d, vol 24 h | unchanged (windows are strategy parameters, not latency) |
| Decision cycle | 300 s (shadow) | follows collection cadence |
| Funding settlement | hourly (venue) | unchanged |
| Order placement | none (shadow) | P4: Exchange endpoint, agent wallet, EIP-712 |

The WebSocket upgrade is **designed, not built**: it narrows the
gap between the market's state and our features from ≤ 300 s to
seconds, which matters for F5 entry timing (entering nearer the
extremum) — but it changes no strategy's horizon class, so it is
scheduled only when shadow evidence shows entry timing is the
binding loss term. Building it before that evidence exists would
be speed for its own sake.

## 4. Action paths and evidence gates, phase by phase

- **P1 — collection (DONE, live 2026-12-28).** Gate out: ≥ 30
  days of continuous, gap-audited data per market.
- **Shadow strategy runtime (DONE, live 2026-12-28).** The §5/§7
  actuation path simulated on collected data. Gate out =
  **operational PAPER**, per bucket, decided by
  `perps_learner` + `perps_cohort_report` on sealed outcomes:
  n ≥ 30 across ≥ 2 distinct 30-day windows (≥ 10 each),
  Newey-West LCB95 of mean net R > 0, PF ≥ 1.35, max DD ≤ 15 R,
  zero liquidations (any liquidation bars the bucket pending a
  human-reviewed post-mortem). A family failing across two full
  window pairs is retired by pre-registered note; gates never
  widen quietly.
- **P4 — testnet order lifecycle (GATED, §5 below).**
- **P5 — LIVE (GATED, §6 below).** Not designed beyond its gate
  in this document, by the same rule as the design spec.

F1 `momentum_control` runs in shadow permanently as the harness
canary: the offline research refuted it (0/288 buckets), so if
its shadow cohort ever looks good, the correct conclusion is that
the harness is wrong, not that momentum works.

## 5. What is missing for P4 (testnet) — named gates

1. **The deposit decision (operator gate).** The testnet faucet
  requires a prior mainnet deposit from the same address. When P4
  is genuinely next, the operator gets the amount, the
  destination and the purpose, and the deposit executes only with
  his yes at that moment (his standing instruction of 2026-12-28
  22:15 CET). Nothing before P4 needs it.
2. **Exchange endpoint client (to build).** EIP-712 signing with
  an agent/API wallet that can trade but cannot withdraw; the
  master key never resides on the VPS (design spec §6.6). Order
  lifecycle state machine: place/cancel, partial fills,
  increase/reduce/close, TP/SL attachments — none of this code
  exists yet, deliberately.
3. **Lifecycle validation battery (to run on testnet).** Open →
  increase → reduce → close round trips per launch market;
  TP/SL triggering; behavior at testnet's easier liquidation
  thresholds; nonce/rate-limit handling under the per-address
  action budget; reconciliation of every testnet fill against
  the local risk mirror (any unexplained disagreement is a
  fail-closed finding, not a footnote).
4. **Mirror-vs-venue evidence.** ≥ 30 sealed operational-PAPER
  outcomes per bucket with zero unexplained mirror disagreements
  is the design spec's P3 → P4 gate; the shadow cohort is how
  those outcomes accrue.

## 6. What is missing for LIVE (P5) — named gates

A separate specification and calibration design of its own, plus:
graduated buckets under §4's gates; the P4 battery passed;
maker-execution evaluation (post-only orders cut the round trip
from ~9 bps taker to ~3 bps maker — the single largest cost lever
available, and the reason LIVE economics differ from shadow
economics); the WebSocket collection upgrade if entry-timing
evidence justifies it; kill-switch drills against the live
venue state; and the operator's explicit yes for that phase.
No code path in P1–P4 technically enables P5 by accident:
order-capable mainnet code does not exist before P5's review.

## 7. Structural risks and their mitigations

| Risk | Mitigation implemented (shadow, today) | Mitigation designed (later phases) |
|---|---|---|
| Liquidation | Isolated margin only; risk mirror recomputes liquidation price with accrued funding every cycle; 1.5×mmr buffer exit before the venue's line; entry gate distance-to-liquidation ≥ 4× realized 24 h vol; liquidation sealed as its own outcome class and vetoes bucket promotion | Live reduce-only rules at the buffer line; partial-liquidation handling (20% book liquidations > $100k) in the lifecycle state machine |
| Adverse funding | Funding settled hourly from the *collected* history inside every outcome (never assumed); strategy time stops cap exposure (24 h F5 / 48 h F3); F3 exits on percentile re-entry | §5.3 projected-funding entry gate as a hard reject (current + stressed multiple vs the strategy's edge budget) enforced in operational PAPER |
| Data gaps | Per-cycle health verdicts; positions seal `data_gap` at entry price after > 20 min unobserved (net = −entry fee − funding due, no invented exit); 3 failed cycles trip the collection mode row | WebSocket redundancy with REST backfill reconciliation |
| Venue failure / wind-down | Venue-liveness gate (§5.5, the Velocity rule) in the collector: quality/liveness failures fail the domain closed | Continuous incident/terms monitoring automation; pre-registered exit runbook per venue event class |
| Oracle/mark divergence | Mark/oracle coherence checked every collection cycle (deviation persisted in health rows); strategies read mark *and* oracle, never one blindly | Divergence threshold as a hard entry reject in operational phases |
| Fee-state change | Fee state pinned into every position and outcome (§5.6): an outcome whose costs cannot be recomputed from its pin is not a cohort member | Periodic fee-schedule re-verification against the venue's published schedule before any size change |
| False edge / model risk | Pre-registered gates; control strategy as harness canary; falsification-and-retirement rule; promotion per bucket, never per domain | Walk-forward/OOS re-validation on the operational-PAPER cohort before any LIVE sizing |

## 8. Pieces this design called for that were built with it

- **`collector/perps_cohort_report.py`** — the learning leg's
  read-only surface: per-bucket gate status over sealed outcomes,
  so the distance to promotion is always one command away and
  printed, not remembered. Built and tested with this document.
- Everything else the design names (WebSocket collection, maker
  execution, Exchange client) is gated behind §5/§6 evidence or
  the operator's deposit decision, and is deliberately not built.
