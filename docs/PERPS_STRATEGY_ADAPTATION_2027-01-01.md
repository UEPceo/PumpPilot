# Perps strategy adaptation to the completed calibration (2027-01-01)

Operator orders (main chat, 2027-01-01): stop the perps shadow
("la calibración de 100 está completa") and adapt the strategy
to the calibration results. This document is the
pre-registration of the adapted strategy, written BEFORE any
new run. The shadow stays STOPPED (`entries_enabled=false`)
until the operator decides otherwise; nothing here reactivates
it, and the promotion gates of the design spec are unchanged.

## Evidence: the completed calibration (102 sealed outcomes)

Net **−114.02 USD**, 10 wins, 0 liquidations, 0 buffer
breaches; vol regime `mid` in 102/102 outcomes.

| family | arm | n | net USD | wins | gross USD | fees USD |
|---|---|---|---|---|---|---|
| momentum_control (F1) | strict | 62 | −59.93 | 1 | −46.01 | 13.96 |
| premium_reversion (F5) | strict | 20 | −10.04 | 4 | — | — |
| premium_reversion (F5) | aggressive | 9 | −8.43 | 0 | — | — |
| premium_reversion (F5) | total | 29 | −18.47 | 4 | −9.92 | 8.55 |
| funding_contrarian (F3) | strict | 7 | −17.60 | 3 | — | — |
| funding_contrarian (F3) | aggressive | 4 | −18.02 | 2 | — | — |
| funding_contrarian (F3) | total | 11 | −35.62 | 5 | −31.89 | 3.39 |

Exit-cause decomposition: F1 — 61 `signal_reversed` (−63.35,
0 wins) and 1 `time_stop` (+3.42). F5 — 21 `signal_normalized`
(−14.25), 8 `signal_reversed` (−4.22). F3 — 6
`signal_normalized` (**+23.40**, 5 wins) against 5
`price_stop` (**−59.01**, 0 wins, mean −11.80 per stop). F3 by
asset: ETH n=5 +5.64; BTC n=6 −41.25 (n too small to exclude an
asset by decree; the learner buckets by asset already).

Premium distribution over the last 7 collected days
(~2.3–2.6k snapshots per asset): median |premium| 2.6–4.9 bps;
share of snapshots with |premium| ≥ 12 bps — BTC 0.04%, ETH
0.08%, SOL 0.00%, HYPE 1.33%, ZEC 0.70%, PUMP 1.36%, NEAR
1.80%, ONDO 12.00%. A round trip costs ~9 bps of fees plus
slippage.

## Classification

- **Implementation defect — F1.** The design says the control
  is "re-evaluated daily"; the runtime evaluated it every
  120 s. The result was churn (62 outcomes, 58% of the
  calibration, in a never-promotable control) and a gross of
  −46.01 USD: at minute horizons the 7-day sign is noise.
- **No measured edge — F5 as it ran.** It loses gross (−9.92)
  as well as net; on majors its premise is falsified by the
  collected distribution (cost-covering dislocations
  essentially do not occur there in this window).
- **Small-sample noise — F3.** +22.29 USD at n=5 became
  −35.62 USD at n=11. No extra capacity for F3 is justified;
  what the full sample does support is its bimodality
  (normalization path positive, stop path destructive).

## The adapted strategy (pre-registered)

- **F1 momentum_control — corrected to its design.** The
  control feature is quantized to the UTC day (snapshots
  before the current UTC midnight only): entries and exits
  re-evaluate once daily, statelessly. At most **one** open
  control position in the domain (`control_slot_cap`).
  Falsifiable: control churn must fall to ≤1 entry/day and
  stop displacing designed families. Still never promotable.
- **F5 premium_reversion — strict/aggressive RETIRED.** The
  family survives only as the **`confirmed`** arm (own bucket,
  1x): entry requires |z| ≥ 2 sustained over the last three
  collected points AND |premium| ≥ 12 bps, only on ONDO, NEAR,
  PUMP, HYPE, ZEC; signal exits only after a 30 min minimum
  hold; 3% stop and 24 h time stop unchanged. Falsifiable: on
  those assets, ≥12 bps dislocations revert enough to pay
  ~9 bps of costs; if its cohort fails the common gates, it
  is retired like the others.
- **F3 funding_contrarian — redesigned as A/B, no favour.**
  Strict stays as the baseline. New **`guarded`** arm (own
  bucket, 1x only): identical entry bands to strict, adverse
  invalidation at **1.5%** instead of the 3% stop.
  Falsifiable, from the decomposition: the stop path loses
  −11.80 USD on average because price runs the full 3%
  against the position; cutting at 1.5% must roughly halve
  that mean loss without amputating the normalization path
  (+23.40 over 6). Entry pins record funding intensity
  (bps/hour, tail distance) for later ranking. The aggressive
  arm remains as its own measured bucket.
- **Learner (point D).** Regime bands recalibrated and
  declared: low <1.5%, mid <3.5%, high ≥3.5% (the old bands
  put 102/102 in `mid`); future outcomes only. The cohort
  report adds, per bucket: a shrinkage posterior mean of R
  (prior N(0, τ=0.02), closed form ΣR/(n + s²/τ²), with
  effective n), fee totals and the exit-cause mix. Promotion
  gates are NOT touched and never read the posterior.
- **Exit lab (point E).** A second trailing grid in raw bps
  (activation {25, 50}, trail {15, 30}) beside the stop-unit
  grid (which acted 0 times on the calibration), evaluated
  paired over the full sample.
- **Durable stop.** `entries_enabled` on the mode row
  (migration 174): carry/sealing always runs while the domain
  is enabled; entries require `entries_enabled`. Deployed
  with `entries_enabled=false` and the interim stop caps
  restored to 4 / 3000 USD.

## Proposed second calibration (operator decision, NOT launched)

Same domain caps as the spec (4 slots, 250 USD margin per
position, 250 USD realized-loss kill switch), 100-operation
cap, identical promotion gates, the adapted strategy above.
Its value: an uncontaminated sample — F1 can no longer eat
the cohort, F5 fires only where dislocations exist, and F3
guarded is measured against its own baseline.
