# Flow detection in shadow — design and pre-registered evaluation

Operator order, 2027-01-02 13:15 CET: "dar un paso más allá en el
seguimiento onchain para crear un mecanismo de detección de flujos
onchain que nos permitan detectar movimientos aprovechables".

This document is the design AND the pre-registration. It is written
before the producer emits its first signal; the evaluation rules in
§5 may not be edited after signals exist except by a new versioned
detector (see §5.5).

## 1. Purpose and the one real use

Spot evidence capacity is the binding constraint of the whole bot:
slot coverage completes ~1 mint/day, launch completes ~39/day
(measured 2027-01-01/02), so *which* mints receive dual evidence
first is a direct lever against the simultaneity blockade. The
existing anticipation signal, `hot_demand_rising`, rides on the
hot-loop counters (`organic_buyers_30s`, `unique_buyers_5m`) whose
source — dual-provider reconciled router flow — is structurally ~0
(6.2 % exact A/B attestation; the windows table produced no rows in
24 h). The anticipation layer therefore exists but is effectively
inert: its inputs never arrive.

This system rebuilds anticipation on data that actually flows: the
decoded event stream. Its signals are **shadow only**: they never
authorize entries, never write candidate queues, decisions, intents
or positions, and carry `shadow_authorizes=false` pinned by a
database CHECK, exactly like the educational prior and M3. The
first and only real use a detector can earn (§5.4) is *evidence
prioritization*: a ranked list of mints that coverage/launch claims
may read later. Wiring that feed into any claim is a separate,
future change, not part of this system.

## 2. Inventory — what already flows (measured 2027-01-02, production)

| Source | Rate (measured) | Carries | Used for |
|---|---|---|---|
| `collector_decoded_events` | ~5,900/day (~230/h); creates ~2,900/day, buys ~2,100, sells ~980; median decode lag 6 s | mint, actor_wallet, relation, instruction, slot, account_map (accounts only, **no amounts**) | D1, D2, D4, D6 windows |
| `collector_pump_trade_events` | ~557/day (priced rows ~465/day) | sol_amount, token_amount, virtual/real reserves, creator | D3 amounts; price labels |
| `collector_capital_flow_events` | ~2,866/day, ~731 with exact/reconciled quote | actor, mint, direction, quote_amount_raw, attribution_status | D3 amounts (attributed subset only) |
| `collector_market_snapshots` | ~46k/h over ~1,600 mints; 127 mints <2 h old covered in the last hour | price_usd, buys/sells m5, volumes | price labels (primary) |
| `pumpfun_curve_quotes` | ~211/h | virtual/real reserves, curve_complete, creator | D5; price labels |
| `collector_curve_market_observations` | ~29/h | price_sol, volumes | price labels (last resort) |
| `collector_wallet_funding_links` | ~2.24M rows, indexed by source/destination wallet | source, destination, amount, slot | D6 coordination proxy |
| `token_launches` | one row per decoded create | creator, created_at, completeness | mint age; D4 creator |
| `collector_holder_sample_observations` | 260/day over 130 mints | holder samples (Alchemy witness, budgeted) | **not used** (§4) |
| `wallet_graph_edges` | ~390k edges | entity-level relations | **not used in v1** (§4) |
| `collector_capital_flow_windows` | 0 rows in 24 h | dual-reconciled windows | unusable (starved source) |
| `demand_shadow_snapshots` | ~291/h | organic/unique counters (~0), buys_m5 | baseline definition (§5.3) |

What is missing, honestly: per-event SOL amounts for the full
decoded stream (account_map carries accounts, not amounts; amounts
exist only for the attributed/trade-event subsets), and any second
independent transaction source (evaluated and declined by the
operator on 2027-01-02). No detector below may assume either.

## 3. Detectors (v1)

All windows are anchored to `received_at` (detection time; median
decode lag 6 s). A per-(mint, detector) cooldown suppresses repeat
signals inside a burst; signals within 60 min for the same
(mint, detector) form one **episode** for evaluation. Thresholds
below are pre-registered design constants, chosen from the measured
flow rates (a median mint sees 1–3 swaps/day, so every threshold is
a strong deviation), not tuned on outcomes.

### D1 `net_flow_burst` — net buyer-flow acceleration
Window 10 min over decoded swaps of one mint: buys ≥ 6,
unique_buyers ≥ 4, sells ≤ buys/3, and buys ≥ 2× the buys of the
previous 10 min (acceleration, not level). Magnitude = (buys −
sells) + unique_buyers. Cooldown 30 min. The floors were
calibrated on flow volume at design time, never on outcomes: a
24 h clock-bucket simulation over the decoded stream measured
2 windows/day at buys ≥ 8 / unique ≥ 5 (over a year to reach the
100-episode judgment sample) vs 7/day at buys ≥ 6 / unique ≥ 4;
rolling windows catch boundary-straddling bursts the buckets
split, so the live rate lands somewhat above the bucket count.
Hypothesis: the first minutes of genuine demand ignition on the
curve, early enough that evidence prepared now is ready at the
gate crossing — the `hot_demand_rising` idea, rebuilt on counts
that exist.

### D2 `fresh_wallet_inflow` — newly-funded wallet inflow
Window 10 min: ≥ 5 distinct buyers whose first-ever decoded event
(any relation) is < 60 min old at buy time, and fresh buyers are
≥ 50 % of the window's buyers. Magnitude = fresh buyer count.
Cooldown 30 min.
Hypothesis: fresh-funded wallets entering together are the
footprint of coordinated promotion/insider preparation; they
precede, not follow, the visible move.

### D3 `whale_first_entry` — first large entry
A buy ≥ 10 SOL (from `collector_pump_trade_events.sol_amount`, or
`collector_capital_flow_events.quote_amount_raw` when
attribution_status ∈ {single_swap_quote_reconciled,
single_swap_instruction_quote_exact}) by a wallet with no earlier
decoded buy of that mint. Magnitude = SOL amount. Cooldown: once
per (mint, wallet) by construction.
Hypothesis: a first large check is the highest-information single
event a young mint produces. Expected rate is low (the priced
universe is ~500–700 events/day): accepted by design.

### D4 `creator_flow` — creator wallet moves
Creator from `token_launches`. Two kinds:
- `creator_add` (direction=positive): creator buys the mint again
  ≥ 10 min after creation, ≥ 2 post-create buys in total.
- `creator_exit` (direction=risk): creator's first decoded sell of
  the mint, whenever it happens.
Magnitude = minutes since creation. Cooldown 60 min per kind.
Hypothesis: a creator adding after launch is skin-in-the-game
evidence; a creator exit is the single clearest de-prioritization
fact a mint can produce. Both are prioritization inputs, in
opposite directions.

### D5 `graduation_approach` — curve → PumpSwap migration approach
From `pumpfun_curve_quotes`: latest quote of a mint has
curve_complete=false, real_quote_reserves ≥ 55 SOL (≈ 65 % of the
graduation zone), and real_quote_reserves rose ≥ 10 SOL vs the
quote ~30 min earlier. Magnitude = real_quote_reserves (SOL).
Cooldown 6 h per mint.
Hypothesis: graduation is the one future event of a curve mint
that is mechanically predictable; evidence completed *before*
graduation is exactly what M3's terrain lacks at arrival
(graduated evidence completeness measured ~16 %).

### D6 `cluster_co_entry` — funding-linked coordinated entry
Pre-filter: ≥ 4 distinct buyers in a 10-min window. Among them,
≥ 3 belong to one funding-linked component: an edge in
`collector_wallet_funding_links` (either direction) between two
buyers, or two buyers sharing one common funder in that table.
Magnitude = connected buyer count. Cooldown 30 min.
Hypothesis: buyers who share funding are one actor wearing
several wallets; their simultaneous entry is coordination, and
coordination precedes manufactured moves — exploitable in both
directions (follow the preparation, distrust the top).

## 4. Designed out of v1, with reasons

- **Holder-concentration detectors.** Holder samples run at
  260/day over 130 mints under the Alchemy witness budget
  (~1M CU/month shared cap). That is a tiebreak witness, not a
  mass source; building a flow detector on it would either starve
  (too sparse to fire) or break the budget rule. Deferred until a
  free holder source with real coverage exists.
- **Graph-entity cluster detection** (`wallet_graph_edges`,
  ~390k entity edges). The wallet→entity resolution layer's
  freshness and semantics are not audited; D6's funding-link proxy
  captures the strongest coordination signal (common funder) with
  plain wallet keys and indexed lookups. Deferred to v2 pending a
  graph freshness audit.
- **Snapshot-poll acceleration** (buys_m5/volume in
  `collector_market_snapshots`). Which mints get polled is itself a
  prior selection by the candidate machinery, so signals would
  inherit poller bias and could not be compared against the birth
  universe. The decoded stream is the unbiased universe. Deferred
  as a possible comparison arm, never as v1.
- **Dual-flow windows** (`collector_capital_flow_windows`).
  Structurally empty (0 rows/24 h); any detector on it is inert by
  construction — the exact failure mode this system exists to
  replace.

## 5. Pre-registered evaluation

### 5.1 Forward labeling (same producer, later passes)
For each signal at t0 on mint m, price at t is the first available
of: (1) `collector_market_snapshots.price_usd` nearest within
±3 min of t0, and for horizons the first snapshot in
[t+h−1 min, t+h+4 min]; (2) `pumpfun_curve_quotes` implied price
(virtual_quote/virtual_token) nearest in the same windows;
(3) `collector_pump_trade_events` reserve price (virtual_sol /
virtual_token); (4) `collector_curve_market_observations.price_sol`.
Labels: `ret_5m`, `ret_15m`, `ret_60m`, `mfe_60m`, `mae_60m`
(over every price point in (t0, t0+60 min] from the same source
series as p0 where possible), `label_source`, `label_status`
(complete / partial / no_price_t0). A signal with no p0 within
tolerance is never silently dropped: it stays counted with
`label_status='no_price_t0'`, and label coverage is a reported
metric per detector.

### 5.2 Primary metrics (per detector, per episode)
- `hit_60` := mfe_60m ≥ +50 % (a move large enough to be
  exploitable after the measured ~19 bps friction hurdle and
  curve slippage; chosen before any signal exists).
- precision := P(hit_60) over labeled episodes.
- median and mean `ret_15m` and `ret_60m`.
- label coverage := labeled signals / emitted signals.

### 5.3 Baselines
- **Population**: the same statistics over every mint with a
  decoded create in the evaluation period, labeled at create+10
  min with the same price machinery. A detector that cannot beat
  the birth prior is measuring the universe, not a flow.
- **`hot_demand_rising`**: episodes flagged rising by the existing
  function over `demand_shadow_snapshots`. Expected count ≈ 0
  because its input counters are structurally 0; the evaluation
  reports the count as measured, which is itself the finding.

### 5.4 Judgment and the one promotion
A detector is judged when it reaches **≥ 100 episodes or 14 days**
since its first signal, whichever comes first. With < 20 episodes
in 14 days the verdict is "too rare to judge", never "good".
A detector earns the prioritization feed if, at judgment:
episodes ≥ 100 (or ≥ 50 after 14 days with the effect below),
precision ≥ 2× population precision, median ret_15m > 0, and
label coverage ≥ 60 %. The feed is a ranked mint list; consuming
it inside any claim is a separate future change with its own
registration. **No verdict of this system ever authorizes an
entry.**

### 5.5 Retirement and versioning
A detector with ≥ 100 episodes and precision ≤ population
precision is retired and documented, not re-tuned in place. Any
threshold change creates a new `detector_version` with its own
pre-registration note appended to this document; old signals keep
their version forever.

## 6. Producer mechanics

`collector/flow_signals.py`, standalone (`python -m
collector.flow_signals --once | --loop`), in the style of
`backfill.py` / `build_bucket_prior.py`. It reads only PostgreSQL
rows (zero provider calls, zero quota), evaluates detectors on a
2-minute grid over trailing windows, persists to
`collector_flow_signals` (migration 178) with a dedupe key on
(detector, detector_version, mint, window_end), keeps its
watermark in `collector_flow_signal_state`, and labels matured
signals in the same pass. Switch
`COLLECTOR_FLOW_SIGNALS_ENABLED` defaults **off**; the host
systemd timer (precedent: `pumppilot-discovery-watch`) sets it
when invoking `--once` every 2 minutes inside the collector
container. Nothing in the decision runtime reads these tables.
