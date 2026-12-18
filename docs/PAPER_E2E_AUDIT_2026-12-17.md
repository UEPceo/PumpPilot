# PAPER end-to-end audit — 2026-12-17

Full candidate → entry audit ordered by the operator ("resolve it all
together instead of fixing one layer at a time"). Funnel at audit start:
`received=20, evidence_validated=0, strategy_evaluated=0`, blockers
`stale_component-onchain_graph` 13–14, `stale_component-token_snapshot`
6–7, `trades_opened=0`, `ready=true`, calibration PAPER active.

## Incoherences found and fixed in this change

| # | Layer | Producer vs consumer | Fix |
|---|-------|----------------------|-----|
| 1 | Discovery | `awaiting_engine_input` required checkpoint `complete` + checkpoint sell quote; checkpoints are partial/censored with NULL risk fields by construction, so the state was unreachable and every hot-tier refresh keyed on it never fired | Router no longer requires evidence no producer generates; risk values still block when present |
| 2 | Graph provenance | `observed_at` = newest event time; quiet mint stale after 120 s forever | Provenance = live feed observation when feeds healthy; event recency stays in `latest_event_age_ms` |
| 3 | Launch behaviour | `observed_at` = min(checkpoint, heartbeat); checkpoints only at 1m/5m/15m | Same provenance rule; checkpoint keeps its `captured_at` |
| 4 | Graph coverage | 100% required over all history; one historical single-provider evidence made it unreachable forever | Coverage over last 30 minutes |
| 5 | Token snapshot | Queue candidates ranked behind shadow observations and all decoded mints; 30 s refresh vs `source_lag_ms<=2000` strategy gate (~7% pass by luck) | Hot tier first by score; hot refresh due every 2 s (one DexScreener batch request) |
| 6 | Authority/holder | Random md5 order, batch 1/min vs 120 s freshness | `awaiting_engine_input` by score first; batch 2/min fits ~8/min background RPC share |
| 7 | Route quote | Newest launches first, candidates unprioritised | Hot tier first by score |
| 8 | PumpSwap/curve costs | Network fees passed `None` → `costs_complete=false` always, no quote ever eligible | Protocol base fee 5,000 lamports/signature per leg; Jito explicit zero (PAPER does not route bundles) |
| 9 | Sizing research | Account `risk_fraction=0.005` rejected by sizing cap 0.001; risk cap 0.067 SOL < fixed 0.1 SOL quote minimum; max capped by edge-shrunk estimate | Cap risk like strategy; quote size 0.03 SOL everywhere (calibration 30 trades ≈ 1 SOL); research max not capped by shrunk estimate; sell-depth probes the real notional |
| 10 | Sizing venue coupling | Sizing required PumpSwap cost, converting decision to Reject and killing Pump curve fallback | Measured execution cost from evidence is accepted for sizing |
| 11 | Fresh quote | Keyless pair age >2.1 s by construction vs 1.5 s rugpull gate; fresh quote refreshed rugpull only, execution kept judging stored poller quote vs 3 s | Age measured from sell-leg response; same quote refreshes rugpull and execution |
| 12 | Supersession | Daemon re-observed mint with active intent; new Watch superseded it before worker executed | Queue excludes mints with queued/claimed intent |
| 13 | Import | Re-evaluation without calibration/learner edge always failed stage 5; evidence lacked `adaptive_edge`; executed size compared to edge-shrunk estimate | Thread calibration + learner edge; add `adaptive_edge`; sizing enforced at intent creation, ledger stays budget authority |
| 14 | Worker | Waited up to 180 s for daemon import, blocking serial queue | `--execute-only`: journaling is completion boundary, import async |
| 15 | Ready gate | `ready` did not gate calibration entry evaluation despite docs | Pass `ready && calibration_mode_enabled` |
| 16 | Funnel | `entry_authorized=false` hardcoded; EntryAuthorized stage never recorded | Record stage on intent queued; timing log carries real count/bool |

## Remaining real limits of the free tier (quantified, not fixed here)

- **Jupiter keyless**: pacing 2.1 s; sell-depth ladder 5 requests ≈
  1 mint/11 s, cache useful window ~5 s. Only a small hot set can hold
  depth ≥2 in the same cycle as everything else.
- **RPC background share**: decode:background 4:1 over ~40 slots/min/
  provider ⇒ ~8 background calls/min/provider for authority/holder
  (3 calls/mint), curve/PumpSwap quotes, slot coverage and fees combined.
  Authority/holder freshness (120 s) supports roughly 4 mints at once.
- **Evidence completeness proofs**: funding-cluster `false` requires
  top-20 accounts to sum to full supply plus known creator funding;
  wash/bundle/snipers require perfect dual-provider coverage of the
  first blocks/5 minutes; prior-launch/rug-rate null out on any
  incomplete history. A bounded-residual proof for related supply is
  possible, but related *sold* cannot be bounded by residual holdings
  (churn), so these were not weakened. Expect these to dominate
  blockers once freshness blockers clear.
- **Demand/price gates** are strategy, not incoherence: organic buyers
  30 s ≥8, unique buyers 5 m ≥20, ratio 1.10–3.0, breakout/pullback
  with volume ratio 1.2–5.0. Discovery score does not predict them;
  top-20 displacement is possible.
- **Localnet round trip** is BUY→SELL immediate; the learner outcome is
  instant round-trip cost, not holding alpha. Holding positions via the
  exit engine is a design decision, not a bug fix.
- **Jupiter pacing is per-process**: api and collector each pace at
  2.1 s, so aggregate keyless rate can double and draw 429s. A shared
  gateway is the structural fix.

## Verification expected on the VPS after deploy

- `awaiting_engine_input > 0` sustained; hot-tier refreshes fire.
- `candidate_funnel`: `evidence_validated > 0`, `strategy_evaluated > 0`;
  blockers move from stale graph/snapshot to strategy/evidence gates.
- `candidate_intake_timing.entry_authorized` reflects intents queued.
- When a candidate passes: intent queued → claimed → journaled →
  imported; `trades_opened > 0`, calibration counters move once,
  learner receives the closed outcome.

## Follow-up after #585 deploy (same day)

Funnel moved to `missing_component-execution_readiness=20`,
`incomplete_launch_behaviour_fields=20`, `ohlcv_history=19`,
`token_control_and_ownership_risk=19`, `awaiting_engine_input=0`.
Root causes were universe misalignment and measurement-impossibility
proofs, not strategy gates:

- Discovery's six-condition conjunction was practically unreachable
  (complete launch never backfilled, 35 candles, 8 dual flows), so the
  hot tier never fired. The router now promotes the top-8 scored
  `awaiting_evidence` candidates to `awaiting_engine_input`; it still
  cannot authorize an entry.
- Route-quote producer only quoted `token_launches` mints while the
  daemon evaluates queue mints; universes aligned, failures back off
  5 minutes instead of head-of-line blocking.
- Slot coverage was newest-launch-led with a 30-minute lookback, so a
  candidate old enough for 35 candles had already left the window;
  now queue-led with a 240-minute default lookback.
- OHLCV: closed candles are immutable; freshness is now newest
  `opened_at` ≤240 s plus fetch age ≤900 s, trimmed to the newest
  contiguous suffix instead of rejecting on one historical gap.
- Authority defaults in `.env.example` (batch 1/180 s) made a fresh
  dual quorum mathematically impossible for more than one mint;
  aligned to compose (2/60 s).
- Completeness proofs that no real candidate could pass became
  conservative bounds (value overstates risk, thresholds unchanged):
  related supply ≤ observed + unaccounted residual; related sold ≤
  total sold in window; prior launches count complete+partial;
  rug rate counts unknown priors as rugged; historical creator/wash
  proofs no longer require current feed health (slot coverage is the
  historical proof). Wash false still requires perfect coverage.
- Downstream: two daemons raced for the same mint and only the
  research pair can complete, yet deploys never recreated it (stale
  image). Intent creation is now gated
  (`PAPER_LOCALNET_INTENT_CREATION_ENABLED`, default false, true only
  in the research override), deploys recreate the research pair when
  its account is configured, and PumpSwap quote age aligns to the
  API's 120 s.

## Reachability layer (2026-12-17 22:32–22:38 UTC diagnosis)

Verified on the VPS: `hot=2`, `evidence_validated=0`. The blockers were
reachability incoherences, not thresholds; nothing below lowers a
threshold or weakens fail-closed, and LIVE is untouched.

| # | Layer | Incoherence | Fix |
|---|-------|-------------|-----|
| 1 | Slot coverage | Dual-verified mint/slot pairs lived only in memory; raw pair rows (`pending`, `decode_attempts=0`) were never claimed: live queue 1000/1000, fair-share 1 row/~70 s, claim `TimeoutError`, ordering `EXISTS(cov.slot=r.slot)` competed with unrelated rows sharing the slot, 900 s pending max-age expired launch-window rows. Launch/token-control window fields were `None` solely because created_slot+1/+2 coverage never completed (control mint with slot 0 covered populated them) | Migration 110 persists `collector_mint_slot_pairs`; terminal proof reads pairs from DB (restart-safe); `reprocess_pending` claims in two phases — phase 1 pair-exact (signature+program+slot) coverage rows of awaiting candidates, bounded 12/cycle, exempt from the live-queue yield and the 900 s max-age, ordered half-decoded → provider → received_at, same scheduler/semaphore/attempts<20 gates; phase 2 general claim without the slot-only EXISTS |
| 2 | Hot router | `eligible_complete ∩ quotable = ∅`: router promoted graduated PumpSwap boost mints (`pumpswap_boost_pool_not_supported`, Jupiter no route, 0 quote rows) for the full 8-minute lease while the curve producer quoted young partial launches the router excludes | Router tiers quotable (fresh envelope-valid curve/route quote, same predicates as the envelope) > unknown > known-non-quotable (poll-proven boost/special-fee/non-SOL), known-non-quotable loses lease stickiness; created-slot coverage-complete tier before score; per-tier counts in `hot_eligibility`. Launch repair prioritises partial launches with a fresh valid curve quote (creates the intersection); curve/Jupiter producers give eligible-complete awaiting mints intermediate priority |
| 3 | Jupiter | No route-quote row since 2026-12-09 and the upstream `errorCode` was discarded; failure backoff was in-memory only | Sanitized (character-allowlist) `errorCode` on the exception, in logs and persisted; migration 110 `collector_jupiter_quote_poll_state` stores outcome/error_code/durable backoff used by candidate selection |
| 4 | Holders | Top1/5/10 came from the first provider's sample, not the agreement maximum; `apply_strategy_evidence` overwrote snapshot top10 with `None`; `hot_evidence_gaps` had no holder/coverage attribution; holder sampling blocked on full authority quorum even with dual-agreed supply | Top1/5/10 = maximum across both providers (related/residual keeps the smaller-accounted sample, i.e. larger bound); snapshot top10 never overwritten with `None`; gaps log carries `holder_gap_reason`, holder age, top-20 accounted %, related observed vs bound %, and per-offset coverage `gap_reason`; holders proceed when both providers agree on owner+supply |

### Real value gates that remain (not incoherences)

These block by measured value and are **not** changed here:

- **Related-wallet residual bound** 35–99% and **top10** 49–62% > 45%
  with fresh dual holders: related/top10 are produced and block on
  value. Excluding the bonding-curve/pool vault from holder
  concentration (only with dual-RPC-proven vault identity) and/or
  changing the residual-bound semantics is a **pending operator
  decision**; neither was touched.
- **Boost venue**: graduated boost/special-fee pools have no quotable
  producer (PumpSwap producer rejects them, Jupiter does not route);
  they are now deprioritised, not made quotable.
- **`first_block_external_buyers < 2`** and the other strategy/evidence
  value gates remain exactly as calibrated.

### Verification expected after deploy

- `slot_coverage_cycle rechecked_db>0` after a collector restart;
  `pending retry batch coverage_claimed>0` under a saturated queue;
  created_slot+1/+2 coverage completes and window fields populate.
- `hot_eligibility quotable>0` with hot members drawn from the
  quotable tier; known-non-quotable mints no longer hold the lease.
- `jupiter_route_quote_unavailable ... error_code=<code>` names the
  upstream cause; poll-state rows persist across restarts.
- `hot_evidence_gaps` attributes holder/coverage/related blockers by
  name and value.

## Maturity layer (2026-12-18)

Root cause verified after the reachability layer: router and launch
repair optimised `quotable ∩ launch-complete` without asking whether
maturity was reachable. Evidence needs 35 one-minute candles
(≥35 minutes old) but the hot lease is 8 minutes, so freshly repaired
young mints (`candles=0`) burned the whole lease plus the
holder-sample quota while mature candidates waited outside. The
curve producer also had no hot override on `next_attempt_at`: a mint
quoted while non-hot was scheduled +180 s, and promotion left a 60 s
hole past the 120 s envelope freshness bound. No threshold was
lowered (35 candles, 120/240 s freshness unchanged), no vault
semantics, no PumpSwap boost support, LIVE untouched.

- Shared predicate `maturity_reachable_sql` in
  `collector/candidate_discovery.py`: `candles_1m_count>=35` OR
  `created_at<=now-35m` OR matures inside the lease with a 2-minute
  buffer (`created_at+35m<=now+6m` AND `candles>=29`). Partials
  without `created_at` qualify only through candles.
- Hot router tiers: 0 quotable∧mature, 1 unknown∧mature,
  2 quotable∧young, 3 unknown∧young, 4 known-non-quotable; within a
  tier lease > coverage > age≥5m > score. Lease stickiness requires
  maturity, so a young member never blocks a mature arrival.
  `hot_eligibility` now also counts `mature_complete`,
  `quotable_mature`, `quotable_young`.
- Launch repair priority: (candles≥35 ∧ curve-quotable) >
  (candles≥35) > (curve-quotable ∧ candles≥29) > score, so a young
  quotable partial no longer jumps ahead of a mature partial.
- Curve producer: hot mints are due again 75 s after the last
  attempt regardless of a pre-promotion `next_attempt_at` (fresh
  quote lands inside the 120 s bound), hot retry starts at 15 s,
  and awaiting tiers rank mature complete > mature partial > young
  complete > young partial.
- Slot coverage and token-risk awaiting selection rank
  maturity-reachable before young within their existing priority
  (hot still first), so getBlock/authority budget is not spent on
  mints that cannot validate inside the lease.

Verification expected after deploy: `hot_eligibility
quotable_mature>0` with hot members drawn from tier 0/1 while
`quotable_young` mints stay out; launch repair completes mature
partials first; hot curve quotes refresh before 120 s of age.

## Vault exclusion, dual-RPC proven only (2026-12-18, phase 1 of 2)

Operator decision: exclude the bonding-curve / PumpSwap pool vault
from holder concentration ONLY with dual-RPC proven identity.
Production before: `evidence_validated=0`, hot top10 73.39% with the
vault counted (vault ~51%, second holder ~18%), top20 accounted
76.62%, related bound 23.38%; the hot mints are graduated boost
pools, whose pool state is read with byte-identical dual-RPC quorum
and then rejected for quoting, so no pool row existed to prove the
vault from.

- Migration 111 `collector_venue_vault_observations`: one identity
  row per (mint, venue) with authority, observed base vault (pools),
  both provider slots and source. Producers: quorum curve state in
  `persist_quote`; quorum pool state in `persist_pumpswap_quote` and
  on the boost/mayhem quote-rejection path
  (`PumpSwapVaultIdentityError` carries the identity already read;
  the pool stays non-quotable with the same outcome). No extra RPC
  calls, so Alchemy holders (3M CU cap) and OrbitFlare (400k internal
  cap) spend is unchanged.
- Proof (`collector/vault_identity.py`): identity fresh (<=120 s),
  both provider slots within 32, authority equals the canonical PDA
  derivation (bonding-curve PDA / PumpSwap pool index 0 under the
  pool-authority PDA), vault account equals the ATA derivation for
  (authority, mint, holder owner program) and matches the observed
  base vault when stored, and that exact account owned by the
  authority is present in BOTH agreed holder samples. Anything else
  counts the vault exactly as before, fail-closed with a named
  reason.
- Semantics: top1/5/10 and the related-wallet owner set exclude the
  proven vault (dual-provider maximum unchanged; non-vault top10
  stays exact from a 20-account sample). The vault amount stays in
  accounted supply, so top20 accounted and the related residual
  bound do not re-add it as unseen supply. Provenance
  (`holder_vault_exclusion`: venue, authority, vault account,
  identity slots, vault %, top10 with vault counted; or
  `not_proven_counted_as_holder` + reason) is recorded on
  token_snapshot and token_control data and in `hot_evidence_gaps`
  with top1/5/10. Thresholds intact (top1<20, top5<45, top10<=45
  snapshot / <60 rugpull, related bound, top20 accounted>75);
  LIVE untouched.

Verification expected after deploy: `vault_exclusion=pumpswap_pool:
vault_pct=...:top10_incl=...` on hot gaps with top1/top10 dropping
by the vault share, related bound unchanged in structure, funnel
blockers shifting to the next gate.
