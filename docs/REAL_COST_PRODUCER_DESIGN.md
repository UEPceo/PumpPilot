# Real costs — measured baseline and authenticated producer design (2026-12-29)

Roadmap objective 3, cost half. Two parts: (1) what can already be
**measured** from data the system already stores, measured on
2026-12-29; (2) the **design** of the authenticated producer + stateful
BUY→SELL simulation that turns quote-implied costs into landed,
sealed cost evidence. The producer design is downstream of the
consolidated evidence contract — `collector/mainnet_execution_evidence.py`
(#414+#490 consolidation, block A) on top of the manifest-v1 validator
in `collector/execution_readiness.py`. This document defines no
parallel validator and duplicates no contract code.

Semantics fixed in advance and respected throughout: **rent is a
recoverable reserve, never a cost** (recovered via #787;
`collector/pump_ata_rent.py`). It enters cash requirements for
sizing; it never enters net PnL or any cost fraction.

## 1. Measured baseline: quote-implied round-trip costs

Method: the all-in net figures the stored quotes already carry,
aggregated by `collector/measured_costs.py` (pure aggregation,
unit-tested; reproducible from `pumpfun_curve_quotes.net_quote_payload`
and `pumpfun_pumpswap_quotes.quote_payload`). Eligibility is strict:
curve rows need a verified post-buy state-continuity proof and
complete execution costs; PumpSwap rows need `costs_complete`.
Figures are **quote-implied, not landed** (see §2).

Full stored set, 2026-12-29 (SQL cross-check) and a fresh-sample
reproduction through the module agree:

| Venue | Eligible quotes | All-in round-trip cost | Shape |
|---|---|---|---|
| Pump bonding curve (0.03 SOL) | 6,175 continuity-verified (of 21,131 with net payload) | **252 bps** at p05/p25/p50/p75/p95 (range 252–262) | Deterministic: fixed protocol+creator fee schedule; chain delta ≈3 bps (2×5,000 lamports network); 1 of 6,175 quotes carried a non-zero priority-fee sample (14,012 lamports → 262 bps) |
| PumpSwap (0.03 SOL) | 11,517 cost-complete | p05 43 bps · **median ≈190 bps** · p95 462 bps (cost-positive orientation) | Wide dispersion: pool depth / price impact and Token-2022 transfer fees move the real figure quote by quote |
| Jupiter routes | 32,957 rows, 0 simulated, transfer-fee complete on 813 (2.5 %) | **Unknown** — no all-in net figure is producible | Not zero: unmeasured |

Against the flat **206 bps** haircut used by shadow analysis
(`shadow_walk_forward.py`, `build_bucket_prior.py`):

- Curve: the haircut **understates cost by ~46 bps on every quote**
  (252 measured vs 206 assumed; 100 % of eligible quotes are worse
  than the assumption).
- PumpSwap: the haircut is roughly right at the median (~190) and
  badly wrong in both tails (5 % of quotes cost ≥462 bps; 5 % cost
  ≤43 bps). A flat figure is the wrong shape for this venue; the
  per-quote all-in figure already exists in every stored payload
  and is the honest input.
- Jupiter: any analysis that silently prices Jupiter routes at the
  flat haircut is inventing a number; the venue is unmeasured until
  a producer exists.

**Recommendation (analysis-side, no sealed artefact changes):**
future shadow-analysis versions should price the curve at the
measured 252 bps and PumpSwap at its per-quote all-in figure, and
must label Jupiter-route costs unknown. Sealed artefacts (prior
v1, M3 outcome netting) keep their declared 2.06 % assumption for
comparability; the correction applies to new versions, never
retroactively.

## 2. What quote-implied still is not

`paper_attempt_costs` held **0 rows** on 2026-12-29. Nothing in §1
measures: failed-attempt cost (the declared prior q = 0.10 in
`all_in_cost_model.py` remains **declared, not measured**), realized
slippage against the quote, price movement between quote and
landing, or per-account priority-fee behaviour under congestion.
Those require landed (or fork-landed) attempts reconciled against
finalized metadata — the producer below.

## 3. Producer design (against the consolidated contract)

### 3.1 Shape

One producer service, three venue builders, one stateful simulator,
one sealing path. Everything runs in PAPER/shadow or on a cloned
state fork; nothing signs, nothing broadcasts, `execution_ready`
remains false until the consolidated contract's gate says otherwise
for a specific evidence bundle.

```
candidate/route ─► venue builder ─► exact unsigned BUY tx ─┐
                                                            ├─► stateful session (fork)
candidate/route ─► venue builder ─► exact unsigned SELL tx ─┘   BUY then SELL, same session
                                                                        │
dual RPC observers ─► pre/post account snapshots (both legs)            │
                                                                        ▼
                              manifest v1 material + simulator attestation (Ed25519)
                                                                        │
                              MainnetExecutionEvidence (block A contract)
                                                                        │
                              assess_execution_readiness (validator)
                                                                        │
              PAPER/localnet closure ─► attempt_cost_from_reconcile ─► seal_trade_cost_manifest
                                                                        ▼
                                                              paper_attempt_costs
```

### 3.2 Venue transaction builders (the missing piece #414 named)

Per venue, a builder that emits the **exact unsigned transaction
bytes** for BUY and SELL at a stated size against a stated pool
state: curve (Pump program, incl. Token-2022 fee config), PumpSwap
(pool reserves + fee tiers), Jupiter (route from the aggregator
quote, stateful clone required because routes span programs).
Builders consume the same fee-schedule evidence the quote producers
already validate; a builder that cannot bind its route to a complete
fee schedule fails closed and produces nothing.

### 3.3 Stateful simulation session

`simulateTransaction` per leg is **not** stateful: the SELL leg
cannot see the BUY's post-state. The design therefore uses a
cloned-state validator session (the pattern the localnet PAPER
roundtrip already operates: isolated validator, imported state,
BUY→SELL in one session), with the fork snapshot taken from a
finalized mainnet slot and every imported account listed in the
manifest. The session emits the ordered two-transition trace
(balances pre/post per leg) that manifest v1 reconstructs. The
simulator's identity and build are bound by the detached **Ed25519
attestation** of the #490 design, verified against the
operator-configured trusted pubkey
(`PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY`); absent or invalid
trust configuration fails closed, exactly as #490 specifies.

### 3.4 Producer authentication (the hard requirement of the gate)

Reconstruction proves internal consistency, not origin
(`execution_readiness.py`, module docstring). The producer is
authenticated in two layers, either of which alone fails closed:

1. **Typed in-process hand-off.** Evidence reaches the readiness
   gate only as typed producer objects constructed inside the
   producer process (the pattern `stateful_evidence_dry.py` already
   names: no plain dicts from the wire can become evidence).
2. **HMAC envelope at rest.** Any manifest persisted or crossing a
   process boundary is stored with an HMAC-SHA256 over its canonical
   serialisation under a dedicated producer secret (Secure Vault /
   deployment env, never in the repo), and re-verified at read.
   The simulator's Ed25519 attestation (§3.3) is a third, independent
   binding for the simulation leg specifically.

Key custody and rotation are operator decisions at implementation
time; the design requires only that no secret ever transits chat,
git, or logs.

### 3.5 Sealing into `paper_attempt_costs`

On PAPER/localnet closure of a simulated round trip, the existing
accounting path does the sealing — no new accounting code:
`attempt_cost_from_reconcile` builds attempts from reconciled
evidence and `seal_trade_cost_manifest` (both in
`collector/all_in_cost_model.py`) writes the manifest, enforcing the
exact expected attempt set, unique signatures, dual-RPC
reconciliation, finalized `meta.fee`, Compute Budget priority
attribution, complete Jito evidence and complete rent evidence
(rent as cash requirement, never as PnL — the seal already rejects
`rent_loss_lamports != 0` without an explicit loss-proof contract).

### 3.6 Replacing the declared prior q = 0.10

Only sealed manifests may replace the declared prior. Promotion
rule, fixed in advance: after **≥30 sealed manifests** with landed
and landed-failure attempts reconciled, publish the measured
landed-failure rate with its Wilson interval and version the prior
(`declared_failure_prior_v1` stays as the historical declared
value; the measured rate becomes a new, separately named input).
Below 30 manifests, q stays declared and every ex-ante figure that
uses it keeps the "declared, not measured" label.

### 3.7 Sequencing and gates

1. **P-A (contract, block A):** `MainnetExecutionEvidence`
   consolidation lands; this design binds to its final field names.
2. **P-B:** curve builder + fork session + attestation, dry mode
   only (the `stateful_evidence_dry` entry point gains a real
   producer behind the same fail-closed shell; its verdict may
   become internally-ready but the dry shell keeps
   `execution_ready=False` until P-D).
3. **P-C:** PumpSwap builder; Jupiter last (stateful route clone is
   the hardest and its cost evidence is the thinnest).
4. **P-D:** first sealed manifests from PAPER/localnet closures
   (target: the ≥30 of §3.6), measured failure rate published,
   ex-ante cost table re-issued per venue from landed data next to
   the quote-implied table of §1.
5. Any step that would connect a producer verdict to a live
   decision path is a separate operator decision; nothing in this
   design arms LIVE, signs, or broadcasts.

## 4. What this design deliberately does not do

- No new validator, no fork of the readiness gate, no weakening of
  its freshness/quorum thresholds (component age ≤120 s, sell quote
  ≤3 s, depth ratio ≥2, impact caps 3/5 pp stand).
- No rent-as-cost accounting anywhere; rent stays a measured,
  recoverable reserve (dual-RPC exact since #787).
- No historical rewrite: sealed shadow artefacts keep their
  declared assumptions; measured values version forward.

## 5. Issue #823 follow-up: landed curve evidence (2027-01-01)

### 5.1 Curve buy fee basis — corrected to the landed basis

Measured on a real landed buy (FEEMOTH, mint
`Cv6bw86tS62ii3BzWkvDa6aawofoMXwkAgrYKHAEX3cA`, tx
`3bijtXSEGCMghtJG3V4yuThNS6JVmoM5M4To2oR4a6fZPbGVzRqLXxsfamym6VRN5asaj6K5yF3MuZMNiYXud918`,
finalized slot 488229977, dual-RPC agreement): with a 500,000,000
max-cost limit at 95+30 bps, the curve received **493,827,159**
lamports and the ceil components charged on that net were
4,691,359 + 1,481,482, totalling exactly the limit. The program
charges the components on the NET entering the curve; the limit is
a total-cost cap. The producer previously charged the components
on the limit and carved them out of it (net 493,750,000), a
measured understatement of 77,159 lamports. `_curve_buy_net_and_fees`
now solves the maximal net whose net + fees(net) fits the limit,
and both the fork session and `_curve_amounts` use it; the buy
leg's `fee_base_lamports` is the net and the owner debit is the
landed total cost. The FEEMOTH figures are a regression vector in
`test_real_cost_producer.py`. The sell side keeps the deduction
model (components on the gross quote out), and a landed sell
vector now confirms it (§5.2). Known divergence, deliberately not
aligned here: `quote_curve_net_round_trip` (production quote math)
still carves the components out of its input, so producer and
quote figures differ by this basis delta until a separate decision
aligns the quote producer.

### 5.2 Token-2022 curve path: native-SOL settlement redesign

The remaining #823 scope. Measured on-chain (3 Token-2022 mints)
and confirmed by the §5.1 vector: a Token-2022 curve owns ONLY its
base vault; there is no WSOL quote token account, because the quote
leg settles in native SOL directly against the bonding-curve
account itself — in the vector, inner instruction 5 of the buy is
a System transfer of 493,827,159 lamports from the buyer into the
curve account, whose lamport balance moves 860,050 → 494,687,209
while 17,376,518,166,910 base units leave its base ATA; the event's
quote mint is 32 zero bytes. The fork currently requires a curve
quote ATA and fails closed with
`producer_curve_vault_accounts_missing` for this population.

Redesign (not yet implemented): when the curve's quote is native
(zero quote mint, Token-2022 population), the session models the
quote leg as lamports on the curve account — pre/post lamport
balance as the real quote reserve carrier, adjusted by the solved
net on buy and by the gross out on sell — and the account map
carries no quote ATA for the curve. Regression vectors, all
verified on chain:

- Budget buy (§5.1): the FEEMOTH transaction — account indices,
  the System transfer into the curve, both balance deltas.
- Exact-amount buy (Talon test mint
  `2KKekghomQm7J6i8GxawKJVdySrftxdsKvV4QnCjqxV6`, tx
  `3Fq6FhYB3erCZQZG24SwWGABJTqwRRScrA3gsPzLgXcGs8pXuTgfCh5WxFC8SNj7aHK219WhZ4emB7YHvmDPzEDm`,
  finalized slot 487585541, instruction 3): `buy` for a fixed
  43,294,697,150 base units with max_sol_cost 1,250,171. The
  curve received 1,210,525 (the CPMM net for that fixed amount);
  components on the net were 11,500 (95 bps, split 5,750 + 5,750
  across two fee accounts) and 3,632 (30 bps); total swap debit
  1,225,657, leaving 24,514 of the limit unused (ATA rent 767,350
  and the 18,329 network fee are separate buyer deltas and close
  the account). Lesson: max_sol_cost is a cap, not a spend — with
  a fixed amount the net is set by the curve, and any
  reconstruction of a fixed-amount execution must keep the limit
  and the actual debit as separate figures. The producer's own
  sessions are budget-shaped (amount derived from the limit) and
  already keep them separate: the limit lives in the built
  transaction, the debit in the leg's quote deltas and fee base.
  `_curve_buy_net_and_fees` reproduces both readings of this
  vector: on the limit it returns the maximal purchasable net
  (1,234,736); on the landed debit it returns the landed net
  (1,210,525) with its exact components.
- Sell (same Talon mint, tx
  `5AXwAv3ft2u8KNrSm6EcpuhxHr4NUHDRHjEPkKBY1apWtLRUceNS6tmoqKadKHpKB3DwhEpBqfT9oeX5QXCEGUKW`,
  finalized slot 487587302, instruction 2): the curve account
  fell 49,663,528 → 48,449,172 lamports; the delta, 1,214,356,
  is the gross quote out and equals the event's quote_amount
  (zero quote mint). There is NO System transfer anywhere in
  the transaction: the program debits its own curve account
  directly, so the sell settlement must be read from the curve's
  balance delta (or the event), never from a System CPI — the
  buy/sell pair is asymmetric here. Fees follow the deduction
  model on the gross: 95 bps = 11,537 (split 5,769 + 5,768) and
  creator 30 bps = 3,644, both also carried in the event; the
  seller received 1,199,175 before the 14,048 network fee. This
  confirms the producer's sell-side model as-is.

Explicitly NOT yet established, and not to be assumed when
implementing:

- Other quote types: classic SPL curves DO own a WSOL quote vault
  (measured control mint), so the vault path stays for them;
  non-SOL quote mints remain unsupported and fail closed.
- The separate 329,600-lamport transfer to the creator vault
  observed in the FEEMOTH vector, apart from the creator fee
  component; it belongs to the creator-flow accounting and is
  not part of the fee split above.

### 5.3 Collector conservation gap — evaluated, not implemented

The decoder computes outer/inner instruction indices, but the
normalized tables persist only the flattened `event_index`, and
they do not persist the curve account's lamport pre/post pair.
Both are rederivable from the hydrated raw transaction the
collector already retains, and no current consumer needs them
persisted: the producer observes its balances from dual-RPC
snapshots, not from decoded-event tables, and the one analysis
that needed the pair (the §5.1 verification) rederived it from
the raw payload. Persisting them would cost a migration, decoder
changes and backfill semantics for an access convenience only.
Decision: document, do not implement; revisit when a concrete
consumer (e.g. landed-cost reconciliation at scale) appears.

### 5.4 The curve schedule's lp component — verified zero, fixture corrected

Follow-up observation from §5.1/§5.2: in all three landed curve
vectors the full accounting closes at 125 bps (95 protocol + 30
creator) with NO lp residue, while the producer's derivation
test fixture modelled the curve FeeConfig with lp_fee_bps=20.
Verified 2027-01-01 against the live accounts (finalized):

- The curve FeeConfig account
  (8Wf5TiAheLUqBrKXeYg2JtAFFMWtKdG2BSFgqUcPVwTt, owned by the
  Pump Fees program, seeded by the Pump program) declares lp=0
  in its flat fees, its exotic flat fees, its single fee tier
  (threshold 0: 95 + 30) and its single stable tier. The 20 bps
  lp lives in the OTHER FeeConfig
  (5PHirr8joyTMp9JMm6nW7hNDVyEYdkzDqazxPD7RaTjx, seeded by the
  PumpSwap program: lp=20 in 24 of its 25 tiers, and the
  PumpSwap GlobalConfig carries lp_fee_basis_points=20) — the
  AMM venue, where the lp fee is real and stays in the pool.
  The two accounts are venue-scoped; the curve account map
  reads only the curve one.
- Running `derive_curve_fee_schedule` over the live accounts
  for a classic SPL mint (9Y3C...taoA) yields lp_fee_bps=0,
  total 125 bps. The §5.1 production CLI validation figures
  corroborate arithmetically: at the 30,000,000 default quote
  the lp=0 swap fees are 370,371 and the recorded
  sell_all_in_fees were 375,371 (= 370,371 + the 5,000 base
  network fee; buy_all_in_fees 2,414,651 add the 2,039,280 ATA
  rent). Under lp=20 the swap fees alone would be 428,784 —
  above the recorded all-in figure, which is impossible.
  Production derivation never carried the 20; only the test
  fixture did.

So the curve program charges no lp fee on buys or sells, for
classic SPL and Token-2022 curves alike: one program and one
venue-scoped FeeConfig serve both, and the token program
changes only the transfer-fee extension, separately modelled.
Correction, scoped to the curve path's test evidence:
`fee_config_data()` now mirrors the live account (lp=0) and
the derivation test asserts lp_fee_bps=0, while a synthetic
lp-bearing variant remains as a pass-through test — the
derivation stays evidence-driven and carries whatever the
account declares, never a hardcoded zero. Re-verification
trigger: if the curve FeeConfig ever declares lp > 0, the
landed accounting must be re-checked against fresh vectors
before the pass-through is trusted for that component.
PumpSwap is untouched: its lp fee is measured and real.
