# Shadow-outcome walk-forward (calibration step 1)

Research-only analysis of `paper_strategy_shadow_outcomes`: real strategy
decisions joined to the real subsequent same-pair price path. It estimates
gross edge per bucket with expanding-window training and out-of-sample (OOS)
evaluation. It is step 1 of the calibration plan agreed 2026-12-09; it does
not start steps 2 (localnet acceptance) or 3 (supervised PAPER cohort).

## What the shadow data can support

Each `paper_strategy_shadow_outcomes` row records, per
`(account_id, observation_id, horizon_seconds)` with horizons 5m / 15m / 60m:

- the decision that was taken (`decision_action`, `decision_score`),
- the entry price (first same-pair snapshot within 120 s of the decision),
  the exit price (first snapshot at/after the horizon target, +120 s grace),
  and the max/min sampled prices on that path,
- `shadow_return_fraction`, max favourable/adverse excursion, `sample_count`,
  `max_gap_seconds` (path rejected unless >= 3 samples and no gap > 120 s),
- the 16-value indicator vector (`indicator_features`, version 1) and the
  label source (DEX Screener snapshots or GeckoTerminal 1m OHLCV).

Joined to `paper_strategy_observations.evidence->'adaptive_edge'`, a row also
carries the learner's `regime`/`setup` bucket when the observation has one.
That join is what the tool uses for bucketing; when regime/setup is absent it
falls back to `decision_action` plus a 20-point decision-score band.

From this, a walk-forward gross- and net-edge estimate per
`(horizon, bucket)` **is computable**
without inventing data: chronological folds, training-only bucket selection,
OOS mean gross return with a Newey-West/Bartlett HAC 95% lower bound (the
same statistic as the Rust Edge Optimizer, via
`collector/portfolio_allocation.py:_lcb95`), win rate, profit factor,
excursions, and a Reject/Watch counterfactual split (missed opportunity).

## What it cannot support

- **No fills.** Nothing here is a realized trade, net PnL, fill rate, or
  executable size. Fees, slippage, MEV, sellability, and order-book depth
  are not in the data. Costs enter only as a flat haircut (default 0.0206,
  the repo's measured round-trip cost fraction, optionally stressed at 1.5x),
  which is not a per-trade realized cost.
- **No calibrated edge.** The report always carries
  `calibration_status: "uncalibrated_no_closed_cohort"` and
  `expected_gross_edge_fraction: null`. A positive OOS gross edge is evidence
  the decision rule pointed at favourable price paths; it does not open
  stage 5. Only a closed PAPER cohort (step 3) can set a calibrated edge.
- **Selection bias is structural.** Shadow rows cover evaluated candidates;
  the learner still sees only entered, closed positions. Shadow evidence
  must never be fed into the realized closed-trade learner.

## Learner vs fallback buckets

Only rows whose observation carries `regime`/`setup` evidence are buckets
the Rust `NetEdgeLearner` tracks (`SetupKey { regime, setup }`). Rows
without that evidence fall back to `decision_action` plus a 20-point
decision-score band (e.g. `action=EnterPaper/score_band=80-99`). The two
kinds are never mixed in the report:

- Every normalized row carries `bucket_source`: `"learner"` or `"fallback"`.
- The report top level carries `rows_by_bucket_source` (counts per source)
  and `learner_coverage` (learner rows, total rows, learner fraction, and
  an explicit warning when the learner fraction is 0).
- Each fold carries `rows_by_bucket_source` (training/test counts),
  `selected_buckets_by_source` (the flat `selected_buckets` list split by
  source), `learner_buckets_by_horizon` (learner training metrics per
  horizon), and `learner_coverage` (training/test coverage with warning
  when 0).
- The pooled OOS section carries `by_horizon_and_source` and
  `rows_by_bucket_source` next to the per-horizon `by_horizon`.

Read the `"learner"` section as the only part that speaks to the learner's
buckets. A positive `"fallback"` result says the decision rule pointed at
favourable price paths for rows the learner never bucketed; it says
nothing about any `regime/setup` the learner tracks, and it must never be
quoted as learner evidence. **When `learner_coverage.learner_fraction`
is 0, the learner section is empty by construction** -- the report says so
in the warning; the only valid reading is the fallback one.

## Method

- Folds mirror `collector/strategy_research.py`: expanding window,
  timestamp-quantile boundaries `(0.50, 0.65), (0.65, 0.80), (0.80, 1.00)`,
  selection on the training window only, test window strictly after it.
- A bucket is the pair `(horizon_seconds, bucket)`: metrics and selection
  are computed per horizon, so 5m / 15m / 60m rows of the same bucket are
  never averaged together. A bucket can be selected at 60m and rejected
  at 5m; the fold reports `selected_buckets_by_horizon` and
  `training_metrics_by_horizon` for that, and the flat `selected_buckets`
  list is only the union across horizons.
- A bucket is selected only with >= 30 training samples (the learner's
  `MIN_SAMPLES`), a positive mean **net** return after the flat cost
  haircut, and a positive HAC 95% lower bound on **net** return in
  training -- the research mirror of the learner's `AllowValidated` rule
  (`NetEdgeLearner::assess`, mean net > 0 and LCB95 HAC net > 0 on
  realized net returns). Selecting on gross edge would admit buckets the
  learner itself would reject once costs are applied. A constant training
  series yields no lower bound and fails closed. Invalid rows are
  rejected, never clipped or imputed; duplicates by
  `(account_id, observation_id, horizon_seconds)` are dropped.
- Report status is `reported` only with >= 500 pooled OOS observations
  (the validation floor in `docs/ADAPTIVE_INDICATOR_INTELLIGENCE.md`);
  otherwise `insufficient_data`. The runner exits 0 on `reported`, 3 on
  `insufficient_data`. Neither result authorizes live trading.

## Running it

Offline, against an export (no database access):

```bash
python -m collector.shadow_walk_forward \
  --input-json ./artifacts/shadow-export.json \
  --output-dir ./artifacts/shadow-walk-forward
```

Against Postgres (read-only, single bounded SELECT). Run only when the VPS
database is idle -- never while the expiry/maintenance sequence runs:

```bash
DATABASE_URL='postgres://...' python -m collector.shadow_walk_forward \
  --output-dir ./artifacts/shadow-walk-forward
```

The exact query the Postgres mode runs (`collector/shadow_walk_forward.py:
FETCH_SHADOW_ROWS_SQL`):

```sql
SELECT s.account_id, s.observation_id, s.mint,
       s.horizon_seconds, s.observed_at_ms, s.decision_action, s.decision_score,
       s.shadow_return_fraction, s.max_favorable_excursion_fraction,
       s.max_adverse_excursion_fraction, s.sample_count, s.max_gap_seconds,
       s.label_source,
       CASE WHEN o.evidence->'adaptive_edge'->>'regime' ~ '^[0-9]+$'
            THEN (o.evidence->'adaptive_edge'->>'regime')::int END AS regime,
       CASE WHEN o.evidence->'adaptive_edge'->>'setup' ~ '^[0-9]+$'
            THEN (o.evidence->'adaptive_edge'->>'setup')::int END AS setup,
       o.stages_passed
FROM paper_strategy_shadow_outcomes s
JOIN paper_strategy_observations o
  ON o.account_id = s.account_id AND o.observation_id = s.observation_id
WHERE ($1::uuid IS NULL OR s.account_id = $1)
  AND ($2::bigint IS NULL OR s.observed_at_ms >= $2)
  AND ($3::bigint IS NULL OR s.observed_at_ms < $3)
ORDER BY s.observed_at_ms ASC, s.observation_id ASC, s.horizon_seconds ASC
LIMIT $4
```

To export rows for offline analysis without loading the live database during
maintenance, run the same SELECT with `\copy` to a file once the VPS
sequence has finished, then use `--input-json` (convert with
`python -c "import json,sys; ..."` or any JSON-array/NDJSON export).

## CLI flags

| Flag | Default | Meaning |
|---|---|---|
| `--input-json <path>` | — (Postgres mode) | Offline export: a JSON array or NDJSON file of shadow rows. No database access. |
| `--account-id <uuid>` | all accounts | Postgres mode only: restrict the SELECT to one `account_id`. |
| `--since <ISO-8601>` | no lower bound | Postgres mode only: UTC ISO-8601 timestamp with timezone offset; rows with `observed_at_ms` at/after it. |
| `--until <ISO-8601>` | no upper bound | Postgres mode only: UTC ISO-8601 timestamp with timezone offset; rows with `observed_at_ms` before it. |
| `--output-dir <dir>` | `./artifacts/shadow-walk-forward` | Directory for `shadow-walk-forward.json` (created if missing). The full report is also printed to stdout. |
| `--max-rows <n>` | `1000000` | Postgres mode only: hard cap on rows fetched; the run fails if the cap is hit, so narrow the time range instead of raising it blindly. Must be >= 1. |
| `--min-bucket-samples <n>` | `30` | Minimum training rows for a bucket to be selected (the learner's `MIN_SAMPLES`). Must be >= 1. Lowering it does not validate a bucket; it only changes which buckets are reported. |
| `--round-trip-cost-fraction <f>` | `0.0206` | Flat round-trip cost haircut subtracted from gross returns to give net returns. The repo's measured round-trip cost fraction; not a per-trade realized cost. Must be >= 0. |
| `--cost-stress-multiplier <f>` | `1.5` | Multiplier applied to the cost haircut for the stressed net-return figures. Must be >= 0. |

Exit code is 0 when the report status is `reported` (>= 500 pooled OOS
observations), 3 when it is `insufficient_data`. Neither result authorizes
live trading, and no flag writes to the production gates, sets a calibrated
edge, or changes a threshold.

## Interpreting the report

`artifacts/shadow-walk-forward/shadow-walk-forward.json` contains, per fold:
selected buckets (flat union and `selected_buckets_by_horizon`), training
metrics by horizon, OOS metrics for selected buckets only (pooled and per
horizon), all-bucket OOS metrics for reference, and the entered vs
not-entered counterfactual means. The pooled OOS section is the headline:
per-bucket mean gross return, HAC LCB, mean net return after the flat cost
haircut (unstressed and 1.5x stressed), win rate, and profit factor, each
with `n`, broken down by horizon (`by_horizon`) and by horizon and bucket
source (`by_horizon_and_source`). Every per-bucket section is split by
horizon first: read a bucket's figures at one horizon at a time, and read
the `"learner"` side for learner buckets -- see "Learner vs fallback
buckets" above. Check `learner_coverage` first: if the learner fraction
is 0, there is no learner evidence in the report at all.

Read it as: "buckets whose training edge survived into later, untouched
time, before costs" -- then check whether the net-after-haircut figures stay
positive. If no bucket is selected in any fold, or pooled OOS is below 500,
the honest result is "no validated setup yet", not a reason to loosen the
gate.

## What comes next

- Step 2: localnet acceptance (separate work; not this tool).
- Step 3: a 2-month PAPER calibration cohort in the research account,
  minimum notional, supervised, >= 30 closes per bucket over 2x30-day
  periods. Only that cohort can set `expected_gross_edge_fraction`.
