# Jito finalized landing evidence contract

## Scope and safety boundary

This is a research-only evidence path. It does not sign, submit, retry, rebroadcast,
change the Jito sender, alter the LIVE strategy route, create PAPER fills, update
learners, or change `execution_ready` / LIVE gates. The Jito sender remains
disabled by default and is not connected to the LIVE executor by this work.

A successful `sendBundle` response proves only Block Engine acceptance. It is
not proof of landing. A missing `getBundleStatuses` result is not proof of
non-inclusion.

## Finalized landing evidence

`collector/jito_landing_evidence.py` provides the read-only evidence path:

1. Decode each signed bundle transaction locally and derive its first signature.
   Reject unsigned transactions, duplicate signatures, malformed payloads and
   bundle sizes outside the Jito limit.
2. Query `getBundleStatuses` on the configured Jito Block Engine endpoint.
   Require exact bundle ID, exact ordered signature list, a positive landed slot,
   `confirmation_status=finalized` and `err=null`.
3. Fetch every transaction at `commitment=finalized` from two independent
   Mainnet RPC hosts. Require provider agreement on slot and metadata, exact
   signature/payer binding, and every transaction's slot equal to the Jito bundle slot.
4. Reuse the existing finalized-attempt reconciler for `meta.fee`,
   Compute Budget priority attribution, observed SystemProgram Jito transfers,
   ATA/rent deposits and refunds. Any incomplete cost evidence rejects the bundle.
5. Produce a digest-bound diagnostic record with chain slot, per-signature attempt
   evidence and a separate host `reconciled_at_ms` timestamp.

The control-route counterpart reconciles one direct transaction with the same
two-RPC finalized attempt reconciler. A finalized direct transaction with
`meta.err != null` still counts as landed (and its network fee remains in the
sealed outcome); it is not silently discarded as a non-landing. Both arms
therefore use the same fee/rent accounting contract.

## Proving a non-landed outcome

A not-found Jito bundle status is insufficient. When a bundle ID exists,
`prove_bundle_not_landed` also requires the Block Engine to return an explicit
null status for that ID. `prove_bundle_not_landed`
(and the single-transaction control wrapper) require:

- the signed transaction's exact recent blockhash to match its persisted
  `last_valid_block_height` binding;
- both Mainnet RPCs to report finalized block heights strictly beyond the
  maximum expiry in the matched transaction set;
- history-enabled `getSignatureStatuses` lookups from both providers
  to return a correctly sized array containing only nulls.

Any observed signature, provider disagreement, missing history response,
unexpired blockhash or RPC failure remains UNKNOWN. No timeout or missing
Jito status is converted into `landed=false`.

## Matched experiment design

A treatment and control are two distinct opportunities, not two executions of
the same opportunity. The independent research scheduler supplies a randomized assignment pair.
`persist_preexecution_assignment_pair` validates and durably records that
pair before dispatch; it does not select routes or dispatch transactions.
The BUY execution's existing `request_evidence` must also bind
`jito_experiment_assignment_id`, `opportunity_id`, `mint`,
`market_context_sha256` and `route`. The closeout persistence path checks
those fields against the immutable assignment before accepting the trade.
Missing or mismatched bindings are rejected; the current executor preserves
optional request-evidence fields but no scheduler populates these fields yet.

The pre-execution assignment rows must share:

- `matched_pair_id` and exact mint;
- the same `market_context_sha256` over the normalized matching context;
- region, urgency and market regime;
- assignment timestamps within 1,000 ms.

They must have different opportunity IDs, different trade IDs and different
routes. Each assignment is immutable and records `randomized_pre_execution`.
The assignment digest is a tamper-evident checksum, not a provider signature
or proof that randomization actually occurred.

`build_calibration_pair_observation` joins both arms only after each
trade has a closed, immutable `live_closed_trade_outcomes` record and
complete attempt-cost manifest. `persist_calibration_arm_observation`
requires the assignment to have been persisted before execution and checks
the sealed trade row again inside a transaction. The database trigger independently
requires the stored net PnL and manifest digest to match the immutable closed outcome.
Insert retries are idempotent only for identical evidence; assignment and
observation rows reject UPDATE/DELETE. `calibrate_persisted_jito_observations`
loads only complete two-arm pairs from those immutable rows and passes their
sealed all-in net PnL to the research calibrator. One-sided or unresolved pairs
are counted as incomplete and never imputed.

## PnL and clock semantics

The calibration input basis is `all_in_sealed_net_lamports`. The closed
trade manifest already accounts for network fees, priority fees (inside
`meta.fee`), observed Jito tips, rent cashflows and every landed
failed attempt. The calibrator therefore compares treatment net PnL minus
control net PnL and does **not** subtract the Jito tip again. Tip amounts remain
reported as diagnostics.

These clocks are separate and must never be substituted for one another:

- `observed_at_ms`: pre-execution assignment/opportunity observation
  timestamp, used for matched-pair ordering and skew checks.
- `landed_slot`: chain-derived inclusion/order evidence.
- `blockTime`: chain-reported Unix time, when present; not a host clock.
- `reconciled_at_ms`: local UTC epoch-millisecond time when
  dual-provider reconciliation completed.

Monotonic clocks are appropriate for local durations only; they must not be
written into epoch timestamp fields.

## Statistical gate

Strata are keyed by treatment route, control route, region, urgency and regime.
Landing uplift is treatment-minus-control binary outcome; incremental economic
edge uses sealed all-in net PnL. Both confidence gates use event-time-ordered
HAC estimates, with zero-variance sequences ineligible. One-sided Bonferroni
correction applies across all reported strata. The minimum paired sample,
treatment landing Wilson lower bound and positive lower confidence bounds
remain mandatory.

HAC still assumes a sufficiently stable series; non-stationary regime changes,
serial dependence and selection bias require separate diagnostics. A confidence
bound is not a causal guarantee.

## Remaining integration blocker

The read-only finalized evidence producer, arm/pair adapter, append-only
schema, persistence validator, randomized assignment scheduler and opt-in
opportunity producer all exist (see the sections below). What deliberately
does not exist is the executor adapter: nothing binds an assignment to a
real execution, populates the BUY `request_evidence` experiment binding, or
routes a live opportunity into the experiment. That adapter is a separate,
independently reviewed integration and is out of scope for this evidence
path. Until it exists and a real closed treatment/control sample has been
persisted, the calibration report must remain `insufficient_data` /
research-only. No Jito route or tip policy may be promoted from these
diagnostics.

## Sufficiency criterion and current sample

A future policy decision cannot even be posed until one stratum (treatment
route × control route × region × urgency × regime) accumulates at least
`MIN_PAIRED_OBSERVATIONS = 100` complete pairs — both arms closed with
sealed all-in outcomes and finalized landing evidence — and that stratum
passes every gate in `collector/jito_route_landing_calibration.py`:

- treatment landing Wilson lower bound ≥ 0.80 at the Bonferroni family-wise
  z across all reported strata (at n = 100 that requires an observed
  treatment landing rate of at least 87/100 with one stratum, 89/100 with
  four);
- HAC lower bound of the paired landing delta > 0 (zero-variance sequences
  are ineligible, never certain);
- HAC lower bound of the paired sealed net-PnL delta > 0.

These gates are conservative by construction. Computed with the
calibrator's own HAC estimator, at the minimum n = 100 with 30 % discordant
pairs a true landing uplift of +10 or +15 percentage points still yields a
negative lower bound; roughly +20 points is needed to pass. Smaller true
effects require proportionally more pairs (the detectable threshold shrinks
as 1/√n, so ~400 pairs for a +10-point effect at the same discordance).
The net-PnL gate additionally depends on the variance of paired net deltas,
which cannot be sized until a pilot sample exists. Any sufficiency claim
must be recomputed from the persisted sample, not from these illustrations.

Current sample, stated plainly: **0 complete pairs**. The producer is
disabled by default and has never been enabled in production, no
assignment has an observation, and observations can only be created from
sealed LIVE closed trades, of which there are none. There is no shortcut
inside this scope: accumulating pairs requires the executor adapter above
plus real closed trades on both routes.


## Isolated randomized assignment scheduler

`collector/jito_experiment_scheduler.py` can scan a batch of already-observed
opportunities, group by mint, market-context digest, region, urgency and
regime, and form deterministic non-overlapping candidate pairs whose UTC
epoch-ms observation times are within one second. Unmatched candidates are
reported, never synthesized. The single-pair API also accepts two records and
applies the same validation. It uses the OS-backed `secrets.randbelow(2)`
draw to randomize which opportunity receives the Jito treatment route; the
other receives the direct-RPC control route.

Both assignment rows carry the same algorithm identifier, random draw and
ordered candidate A/B opportunity IDs. Those fields are included in each
assignment SHA-256 digest and persisted in migration 167. The persistence and
closeout verifiers recheck that draw 0 maps candidate A to treatment (draw 1
maps candidate B to treatment), and that the control arm maps to the other
candidate. This makes the randomization mapping independently auditable. The batch API persists all matched pairs in one database transaction. The
scheduler only persists assignments and returns `dispatch_performed=false`; it does not call an executor, sender,
signer, RPC submission method or PAPER runtime.

This is an assignment primitive, not a production scheduler loop: candidate
pair discovery, safety eligibility, execution dispatch and finalized outcome
collection remain separate integrations. No actual experiment or route
performance claim exists until those components supply real closed outcomes.


## Collector opportunity producer

The Collector now has an opt-in, research-only producer in
`collector/jito_experiment_collector.py`, registered as a supervised
background task by `collector/worker.py`. It is disabled by default:
`COLLECTOR_JITO_EXPERIMENT_SCHEDULER_ENABLED=false`. Enabling it requires
migration 167 and an explicit `JITO_EXPERIMENT_REGION`; the polling interval
is bounded to 5–300 seconds.

The producer reads only recent (30-second) decoded BUY events that have
direction-consistent positive token balance deltas, source agreement from both
configured Collector providers, an active PAPER candidate-queue row, and a
positive-liquidity contemporaneous market snapshot no older than 30 seconds.
Opportunity identity is derived from the observed transaction signature,
event index and program ID. The market-context digest binds the exact snapshot
ID, pair, price, liquidity, five-minute volume and transaction counts.

The producer does not infer a market regime or latency urgency: those labels
remain explicitly `unclassified` and `normal` until validated classifiers
exist. Region is an explicit operator-supplied configuration, not inferred
from the local probe's RTT. Candidate matching remains deterministic and
non-overlapping within the existing one-second skew limit. Existing assignment
IDs are excluded at query time; database uniqueness and transactional
persistence remain the final concurrency guard.

The worker never invokes the sender, executor, signer, route selector, PAPER
runtime or LIVE strategy. It only creates immutable randomized assignment
rows. This closes the candidate-producer-to-assignment-persistence connection,
not the execution/outcome loop. Assignments will remain without landing
observations until a separately reviewed executor adapter and finalized
outcome collector bind each assignment to a sealed closed trade. No route
performance or profitability conclusion is possible from assignments alone.

The experiment opportunity timestamp is the Collector's `received_at` boundary (UTC epoch milliseconds), not RPC `blockTime`; monotonic clocks remain reserved for local duration measurement. Candidate pairs must also come from distinct actor wallets. Same-wallet adjacent buys are left unmatched rather than treated as independent opportunities.
