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
