# Collector RPC capacity and scaling

## Current safety model

The collector persists WebSocket notifications first, then hydrates each candidate independently through both configured A/B HTTP providers. A transaction is not considered dual-provider evidence when only one side returns it. Provider C (Alchemy) remains an optional dispute tiebreaker and is not a quorum member.

The shared request limiter is per provider and global across processes: after the in-process priority scheduler grants a slot, api and collector atomically claim the provider's `rpc_provider_pacing` row in PostgreSQL (migration 144), so both processes together stay inside one ceiling and share 429 cooldowns. A database error fails closed (no RPC is sent) rather than falling back to per-process pacing; only processes with no pool configured (tests, one-shot CLIs) use the local limiter alone. `rpc_capacity` diagnostics expose `global_reservations`, `global_wait_seconds_total` and `global_pacing_failures` per provider.

The shared request limiter is per provider. The deployed default is `COLLECTOR_RPC_MIN_INTERVAL_SECONDS=1.5`, which allows at most 40 request slots per minute per provider before background traffic, cooldowns, network latency, or provider-side limits. Because each candidate signature needs one `getTransaction` response from A and one from B, the theoretical paired ceiling is 40 signatures/minute when both providers use the same interval. Actual capacity is lower because background RPC methods share each provider's slot budget.

The VPS diagnostic previously showed approximately 15,051 pending signatures in 15 minutes (about 1,003/minute). That is roughly 25 times the theoretical paired ceiling at the current default. Increasing decode workers alone cannot fix this: workers would mostly wait on the same per-provider gates.

## Per-provider pacing

The collector accepts optional overrides:

- `COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A`
- `COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B`

Each value maps to the provider ID configured in `SOLANA_PROVIDER_A_ID` or `SOLANA_PROVIDER_B_ID`. If omitted, the existing `COLLECTOR_RPC_MIN_INTERVAL_SECONDS` value is used. Values must be between 0.05 and 60 seconds; invalid settings fail startup. Do not lower an interval without verifying that provider's method-specific quota and observing sustained 429/error rates.

The defaults remain unchanged. The feature exposes independent tuning; it does not automatically increase request rates.

## Bounded evidence grants and slot-aligned quorum (2026-12-18)

Hot-set evidence (dual authority, curve/PumpSwap quotes, launch-slot
coverage for hot/maturity-reachable mints) uses an `evidence` grant
class inside the same per-provider ceiling: it jumps the decode queue
so both providers sample inside the unchanged quorum slot window, but
under contention at most one evidence grant lands per two other
grants, background keeps its ratio turn, and evidence callers are
fair among themselves. When a dual pair still disperses past the
unchanged slot bar while the states agree, the lagging side is
re-read once with `minContextSlot=<leading slot>` (one extra grant on
one provider, same ceiling) and re-judged by the same agreement bar;
a state disagreement is never retried into agreement.

Related producer rules, all inside existing budgets:

- Jupiter route quotes tier hot, then maturity-reachable complete,
  maturity-reachable partial, complete young, then other awaiting;
  the hot cycle period is 15 s anchored at cycle start (transient
  failure included, 429 excepted), matching the hot durable backoff.
- The terminal coverage-pair claim is ordered hot, maturity-reachable,
  mint, slot; hot/mature bought-sold pair completion ranks first
  inside the existing pending-retry decode share. No batch, yield or
  attempt bound changed.
- Slot coverage selects RPC rows (no persisted pair set) and DB
  recheck rows (persisted pairs) in separate bounded queries.
  `block_unavailable`, `provider_block_disagreement` and
  `block_shape_incomplete` back off 5 min hot / 30 min otherwise;
  pair rows that exhausted decode retries are named
  `watched_notifications_retry_exhausted:<n>`, recheck at most every
  30 min, and count as known-irrecoverable for the hot lease.
- Fallback quota charges are atomic (advisory-locked check-and-charge
  per provider/month). A provider kind without a known cost/cap never
  falls back uncharged; the census fallback witness is charged to its
  own named cap before the call.
- Activity ranking uses the max `buys_m5` over liquid pairs
  (liquidity >= 50 USD) in the latest snapshot window, and a proven-dead
  lease eviction requires a fresh `unique_buyers_5m` stamp
  (`unique_buyers_as_of`, migration 115). Market-snapshot claiming is
  oldest-polled-first within each priority so no awaiting tier member
  starves out of the batch. Known-nonquotable is read from both the
  curve and PumpSwap poll states, and both quote producers cross-record
  the real venue's poll state so one attempt is never spent twice.

## Runtime diagnostics

The collector emits periodic `rpc_capacity` log lines with:

- total slots granted per provider;
- decode versus background slot grants, plus bounded per-caller grants
  (`caller_slot_grants`, e.g. `decode_get_transaction`, `slot_coverage`,
  `curve_quotes`, `mint_authorities`);
- average time spent waiting for a slot;
- configured minimum interval;
- current decode waiters, remaining 429 cooldown, and the count of HTTP 429
  responses recorded in the window (`rate_limit_429_events`).

The same loop emits `decode_queue_pressure` lines when the in-memory decode
queue deferred persisted notifications (`deferred_queue_full`) or evicted a
stale head (`stale_head_evictions`) during the window. Both are
observational counters; deferred/evicted rows remain durable in Postgres and
are recovered by the pending-retry loop.

Read them with:

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml logs --since=15m collector 2>&1 | grep 'rpc_capacity'
```

Interpretation:

- High decode slot wait with almost no background slots means the provider's request budget is dominated by transaction hydration.
- High background slot grants during a growing pending backlog indicate that non-decode RPC work is consuming material capacity.
- A non-zero cooldown means a provider returned 429 and the limiter is holding subsequent calls.
- Different A/B slot counts or wait times can justify different intervals, but only within each provider's documented method and account limits.

## Decode throughput levers and the 429 trade-off (ULL PR 7)

Every lever is configurable and range-validated fail-closed at startup
(invalid values stop the collector instead of being silently clamped).
**No deployed default changed in this PR**; the only default that moved is
in code, where the pacing/cooldown fallbacks (previously 1.0 s / 30 s when
running outside Compose) now match the deployed Compose values
(1.5 s / 60 s), so a bare process can never silently request 1.5x faster
against free providers.

| Lever | Default | Valid range | RPC cost of raising it |
|---|---|---|---|
| `COLLECTOR_RPC_MIN_INTERVAL_SECONDS` (+ `_A`/`_B`/`_C`) | 1.5 s | 0.05-60 s | Direct: slots/min/provider = 60 / interval |
| `COLLECTOR_RPC_429_COOLDOWN_SECONDS` | 60 s | 1-3600 s | None; longer = slower recovery, gentler retry |
| `COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS` | 5 s | 0-60 s | None; age bound after which background becomes due |
| `COLLECTOR_RPC_DECODE_BACKGROUND_RATIO` | 4 | 1-16 | None; decode grants per background grant under contention, total rate unchanged |
| `COLLECTOR_MAX_HTTP_CONCURRENCY` | 2 | 1-32 | None while pacing binds; multiplies in-flight work waiting on the gates |
| `COLLECTOR_MAX_PENDING_DECODE` | 200 | 1-10000 | None; deeper queue = older signatures decoded later |
| `COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS` | 120 s | 30-900 s | None; sets when a full queue may evict its oldest item for newer work |
| `COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST` | 4 | 1-16 | None; freshest-first grants per oldest grant, ordering only |

### Rate arithmetic (from config values, not measurements)

- Paired ceiling: each signature needs one slot from A and one from B, so
  the ceiling is `min(60/interval_A, 60/interval_B)` signatures/minute
  before background traffic. At the 1.5 s default that is 40/minute.
- The previously observed intake (~1,003 pending signatures/minute, above)
  would need an interval of about 60/1003 ≈ 0.06 s per provider just to
  break even, before background calls. That is why the UltraFast guide's
  0.05 s / concurrency 12 / queue 800 / freshness 30 s figures assume a
  premium RPC: 0.05 s allows 1,200 slots/minute/provider, 30x the current
  default rate against endpoints whose free tiers are shared and
  rate-limited per IP.
- Concurrency does not raise the rate while pacing binds: extra decode
  workers mostly wait for the same per-provider gates. It only helps when
  request latency, not pacing, is the binding constraint, which has not
  been measured on the VPS; raising it blindly adds in-flight DB/RPC
  pressure without adding slots.
- Queue depth costs no RPC calls, but at the 40/minute paired ceiling a
  full 200-item queue already represents ~5 minutes of drain time with no
  new arrivals, beyond the 120 s freshness window; 800 would represent
  ~20 minutes of increasingly stale work. Overflow is not lost (rows stay
  durable and the retry loop recovers them), so the default stays 200/120
  and freshness eviction favours newer candidates. Raising the queue is a
  signal-staleness trade, not a throughput gain.

### What a 429 costs

A 429 starts the cooldown (60 s default; `Retry-After` can extend it to
300 s) during which that provider grants no slots. Decode hydration does
not sleep or retry inline after a 429: it records the shared cooldown and
returns the signature to the durable pending-retry path, freeing the decode
worker instead of retaining it (and its concurrency slot) for the cooldown.
Slot-coverage `getBlock` calls now pass through the same background limiter
and record 429/`-32005` cooldowns instead of bypassing pacing. Pump fee
evidence likewise defers on 429 instead of retrying inline, and curve
quotes skip dual-RPC priority-fee samples when fee evidence is unavailable
(the net quote would discard them), saving one background slot per provider
for that observation. Jupiter pacing reserves request-start times instead
of sleeping a full interval before every pair/ladder and between legs;
configured request spacing is preserved, idle latency is not. A provider
view that is merely missing on decode attempts 1-2 likewise stays pending
for ordinary A/B retry; Alchemy tiebreaking for a missing view starts only
on attempt 3, while actual slot/failure/payload disagreement can still be
tiebroken immediately. At 1.5 s pacing one
60 s cooldown forfeits up to 40 slots on that provider, and because
hydration needs both providers, the paired ceiling drops with it. Lowering
the interval against a shared free endpoint therefore has a cliff: past
the provider's real limit, extra attempts convert into cooldowns and net
throughput can fall below the conservative pacing, while also risking
longer provider-side throttling. Provider C (Alchemy) is separate: it
stays tiebreaker/witness-only inside its measured CU budget
(`getTransaction` = 40 CU, hard monthly cap in
`SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET`); its pacing override `_C` defaults
to the shared interval and must not be used to turn C into a third
hydration path.

Alchemy global pacing gate (2026-12-18, after the first free-tier
throughput rate-limit email at ~62k/3M monthly CU — a CU/second
limit, not the monthly cap; no upgrade): every Alchemy caller
(holders, census, tiebreak `getTransaction`, witness `getSlot`,
slot-coverage `getBlock`) shares one canonical limiter state
regardless of id/host spelling, at most one request per 5 s and at
most 50 declared CU/s (<=8 CU/s sustained at the dearest 40 CU
method, far below the 300 CU/s free ceiling; env pacing may only
slow it further). A 429 doubles the shared cooldown exponentially
(60 s base, 900 s cap, Retry-After as floor) and opens a per-method
circuit (300 s doubling to 3600 s) so a rejected method such as
census `getProgramAccounts` is not retried every hot cycle.

Provider D / OrbitFlare floor and endpoint identity (2026-12-23,
batch 3): holder provider D keeps a >=5 s pacing floor in code
(`PROVIDER_D_MIN_INTERVAL_SECONDS`), like Alchemy's — Compose already
defaulted `_D` to 5 s, but an env override or a process outside
Compose could pace D faster; env may now only slow D further.
Configured-endpoint identity is normalized without a trailing slash
(`https://host` == `https://host/`), so a spelling difference can no
longer fall back to a hostname-keyed second limiter state and double
a provider's budget. The persistent Alchemy CU meter
(`collector/tiebreaker_cu_usage.py`) accepts every method charged to
the shared budget, including census `getProgramAccounts` (20 CU) and
slot-coverage fallback `getBlock` (40 CU): the DB constraint already
allowed both (migrations 113/116) but the Python allowlist lagged,
so those charges failed to record and the post-restart hydration
floor undercounted them. No quota, cap or threshold changed.

Non-RPC market feeds follow the same rule: DexScreener 429s back off
exponentially (60 s base doubling to 900 s, Retry-After as floor,
streak reset on success) instead of retrying at the next 2 s hot-lane
period, and the GeckoTerminal OHLCV envs the code reads
(`OHLCV_PAIR_REFRESH_SECONDS`, `OHLCV_COLD_PAIR_REFRESH_SECONDS`,
`GECKO_MIN_REQUEST_INTERVAL_SECONDS` with its 12 s code floor,
`OHLCV_COLD_ROTATION_MAX_PAIRS`) are plumbed through Compose and
`.env.example` with defaults identical to the code.

### Free vs premium settings

| Setting | Free providers (current) | Premium RPC (guide) |
|---|---|---|
| Min interval | 1.5 s (40 slots/min/provider) | 0.05 s (1,200 slots/min/provider) |
| Concurrency | 2 | 12 |
| Queue / freshness | 200 / 120 s | 800 / 30 s |
| 429 cooldown | 60 s | Per provider contract |

The premium column is expressible through the same env vars (all values
fit the validated ranges) but is an explicit operator decision tied to a
paid quota, never a default.

### Measure before raising pacing or concurrency

On the VPS, over a representative window (busy and quiet periods), collect
before changing anything:

1. `rpc_capacity` lines: `rate_limit_429_events` per provider (must be
   zero, or fully explained, before lowering any interval),
   `cooldown_remaining_seconds`, decode vs background slot share, and
   average slot wait.
2. `decode_queue_pressure` lines: `deferred_queue_full`,
   `stale_head_evictions`, `dequeued`, `stale_at_dequeue`, and average/max
   dequeue age, to tell queue/freshness pressure apart from RPC-slot
   pressure. The queue is freshest-first with one oldest grant per
   `COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST` fresh grants, so freshness
   gains do not become unbounded starvation or sample bias.
3. The provider's documented method-specific quota for the exact plan/IP,
   not headline RPS.

Only then lower one provider's interval in a small step, re-observe 429s
and queue pressure, and keep the other provider unchanged as a control.
Coordination note: provider-B `getBlock` hydration has since landed
(disabled by default; see "Provider-B getBlock hydration" below). It changes
the calls-per-signature arithmetic for provider B only when enabled;
re-derive the paired ceiling from its measured slots/minute before combining
it with any pacing change.


## Provider alternatives checked on 11 December 2026

These are candidates for a controlled benchmark, not endorsements or automatic failover targets:

| Provider | Published free access | Mainnet transaction streaming | Assessment for this collector |
|---|---|---|---|
| PublicNode | Public HTTP/WS plus a free Allnodes API token | Yellowstone gRPC token available; limits are unpublished | Best zero-cost streaming experiment because PublicNode is already provider A. It can remove A-side per-signature HTTP hydration if its stream carries complete transaction metadata. |
| Helius | 1M credits/month and 10 RPC requests/second | Mainnet LaserStream is not included in the free plan | Potential HTTP/WS benchmark, but the monthly credit pool is likely too small for sustained high-volume dual reads. |
| Alchemy | 30M compute units/month and 300 CU/s (published as about 15 RPS) | Solana gRPC is paid, listed from $75/TB | C is currently reserved for dispute tiebreaking; do not silently promote it into the A/B quorum. |
| Chainstack | Developer plan: 3M request units/month and 5 RPS on Solana mainnet | Mainnet Yellowstone is a paid add-on | Useful as a separate HTTP/WS benchmark, but the free mainnet rate is below the current observed candidate arrival rate. |
| Solana public RPC | Keyless, shared endpoint | No Yellowstone gRPC | Official documentation warns it is not intended for production and publishes changeable per-IP limits. Keep it as a constrained fallback, not the capacity plan. |

Published plan limits and feature availability change. For each candidate, measure the exact `getTransaction` method cost, 429 rate, historical retention, WebSocket stability, and response completeness. Headline RPS alone is not a sufficient selection metric.

Sources:
- [PublicNode Solana endpoints and free Yellowstone token](https://solana.publicnode.com/)
- [Chainstack comparison of free Solana RPC limits](https://chainstack.com/learn/compare/free-solana-rpc/)
- [Alchemy pricing and compute-unit limits](https://www.alchemy.com/pricing)
- [Solana public RPC limits and production warning](https://solana.com/developers/docs/references/clusters)

## Higher-throughput ingestion options

The strongest architectural alternative to one HTTP `getTransaction` call per signature is a filtered transaction stream that delivers the transaction payload directly. Solana Yellowstone Geyser supports transaction streams; PublicNode documents a Solana Yellowstone endpoint and says a free API token is required. This is a candidate for a controlled integration test, not an enabled production source.

Potential staged design:

1. Keep the existing A/B pair as the required independent evidence sources.
2. Test Yellowstone delivery on one provider and compare its signatures, slots, transaction payloads, reconnect gaps, and replay behaviour against that provider's HTTP RPC.
3. Only replace that provider's hydration path after proving equivalent transaction completeness and provenance.
4. Keep the other quorum member independent; never count a stream and HTTP endpoint backed by the same provider as two votes.
5. Keep C as tiebreaker only.

Useful references:
- [Solana RPC provider selection and workload limits](https://solana.com/developers/docs/rpc/providers)
- [Solana Yellowstone transaction indexing](https://solana.com/developers/docs/payments/accept-payments/indexing)
- [PublicNode Solana RPC and Yellowstone gRPC](https://solana.publicnode.com/)

No RPC interval should be raised solely to clear the queue. The acceptance criterion is sustained dual-provider hydration, zero unresolved integrity alerts, and bounded pending growth—not heartbeat freshness alone.


## Pre-hydration Anchor instruction filter

The collector now inspects the invocation stack in persisted `logsSubscribe` logs before scheduling dual-provider `getTransaction` hydration. It skips hydration only when every invocation of the watched Pump/PumpSwap program has exactly one instruction log, each instruction name normalizes to a name in that program's pinned IDL, and none of those names is in the decoder's supported relation map.

The filter is deliberately fail-open. Supported or unknown instruction names, missing instruction logs, malformed or unbalanced invocation stacks, nested-CPI ambiguity, truncated logs, and missing IDL registry data continue to dual-provider hydration. Instruction logs emitted by a nested CPI are attributed to the child frame, not the watched parent program. Raw notifications are persisted before classification, and a prefiltered row is marked `no_matching_instruction` with the current decoder version.

This optimization reduces hydration for account-mention notifications and known unsupported Anchor instructions. It does not weaken A/B quorum for supported candidates, alter retry limits, or infer execution from logs. A future IDL addition remains fail-open until the pinned registry is updated.

## PublicNode Yellowstone gRPC (optional provider-A transport)

The collector now has an opt-in confirmed-transaction stream for provider A
(PublicNode). It can replace A's WebSocket log consumer and supply A's
transaction payload directly, reducing the normal decode path from two
`getTransaction` calls to one independent provider-B HTTP call when the
gRPC payload is already persisted. The existing dual-provider comparison is
unchanged: PublicNode gRPC is still provider A, provider B remains the second
independent view, and Alchemy remains tiebreaker-only.

This is not yet a measured throughput result. PublicNode describes its shared
gRPC endpoint as token-gated and rate-limited/best-effort, but does not publish
a numeric sustained transaction-stream quota on its endpoint page. Validate
stream continuity, payload completeness, queue depth, provider-B 429s and
actual hydrated signatures/minute before changing provider-B pacing.

This removes provider A's per-signature HTTP hydration when the gRPC payload
has already been durably persisted, but it does **not** remove provider B's
independent `getTransaction` requirement. With the current 1.5-second
provider-B interval, the theoretical ceiling remains about 40 signatures/minute
before background traffic and cooldowns. The observed intake (~1,003 pending
signatures/minute) is still far above that ceiling. Do not interpret this PR
as resolving backlog capacity by itself; a second independent high-throughput
transaction source, a validated batching strategy, or a separately measured
provider-B rate increase is still required.

The feature defaults to disabled and does not change any live service until
explicitly enabled in the VPS environment.



## Provider-B block-hydration feasibility probe

Solana `getBlock` can return every full transaction and status metadata for one confirmed slot. If several Pump/PumpSwap candidates share a slot, one provider-B block read may replace multiple per-signature `getTransaction` calls. This is only a hypothesis until measured: full blocks can be large, and the public endpoint also enforces a 100 MB per 30-second data cap.

A bounded, read-only probe is available:

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps collector python -m collector.probe_block_hydration --samples 3
```

The probe reads up to three recent distinct slots/signatures from provider A's raw-notification table, requests each full block from provider B with a three-second delay, and reports:
- whether each block and the sampled candidate signature were returned;
- whether the candidate has the metadata fields needed by the decoder;
- the number of watched-program transactions found in each block;
- response bytes and latency.

It performs SELECT-only database access and read-only `getBlock` calls. It does not persist results, change pacing, restart services, sign, or broadcast. It never prints signatures or transaction payloads. The response is capped at 16 MiB by default (32 MiB maximum); sampling stops after an oversized response or HTTP 429 so the probe does not keep downloading large blocks.

Interpretation:
1. Candidate signature found and complete metadata must be 100% across samples before considering this source for hydration.
2. More than one watched-program transaction per returned block indicates potential call reduction; use the observed unique candidate slots/minute, not the signature rate, to estimate required calls.
3. Compare measured average and peak response bytes against the provider's bandwidth/data limits. For the official public endpoint, Solana currently documents 100 requests/10s per IP, 40 requests/10s per method, and 100 MB per 30s; these shared limits can change and are not a production SLA.
4. Do not enable block hydration or raise provider-B pacing from probe output alone. First test a longer sample window and verify 429s, completeness, slot consistency, and queue stability.

References:
- [Solana getBlock method](https://solana.com/developers/docs/rpc/http/getblock)
- [Solana public RPC endpoints and shared limits](https://solana.com/es/rpc)

## Provider-B getBlock hydration (disabled by default)

Rebuild of draft PR #450 on current main. When
`COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED=true`, provider B's decode view
may come from one bounded `getBlock` per slot instead of one `getTransaction`
per signature. Provider A is untouched, provenance is unchanged, and the
2-of-2 quorum compares the same raw payload shape as before: the extracted
view is exactly `getTransaction`-shaped, with no extra keys.

Safety and quota behaviour:

- **Fail-closed fallback.** Any doubt — RPC/transport error, HTTP 429/5xx,
  RPC -32005 (node behind), oversized response, missing or duplicated
  signature, incomplete metadata, missing loaded addresses for
  address-table transactions — returns to the existing `getTransaction`
  path for that signature. No candidate is lost and no gate is weakened.
- **One attempt, no inline retry.** A failed heavy call does not burn a
  second provider slot while a decode worker waits. HTTP 429 and RPC
  -32005 record the shared provider cooldown (same precedent as
  `slot_coverage`), then fallback; `getTransaction` keeps its own
  defer-to-pending-retry behaviour.
- **Charged as decode work.** The call goes through the existing per-provider
  slot scheduler as `priority="decode"`, `caller="decode_get_block"`,
  because it replaces decode `getTransaction` calls for the slot; queueing
  it as background would stall the decode workers waiting on it behind the
  4:1 decode/background ratio. The audit `getBlock` in `slot_coverage`
  stays background. Pacing, cooldown and the paired ceiling are unchanged:
  this feature spends the same slot budget, it does not raise it.
- **Bounded memory.** At most `COLLECTOR_PROVIDER_B_BLOCK_CACHE_MAX_BLOCKS`
  blocks (default 4) are cached for
  `COLLECTOR_PROVIDER_B_BLOCK_CACHE_TTL_SECONDS` (default 30 s), responses
  are capped at `COLLECTOR_PROVIDER_B_BLOCK_MAX_RESPONSE_MB` (default
  16 MiB), estimated resident memory is capped at 48 MiB, concurrent
  candidates in one slot share a single flight, and a failing slot is
  negative-cached for
  `COLLECTOR_PROVIDER_B_BLOCK_NEGATIVE_CACHE_SECONDS` (default 5 s) so
  every candidate in it does not burn its own heavy attempt before falling
  back. Out-of-range configuration fails startup instead of being clamped.
- **Alchemy is never used for this.** A `getBlock` costs 40 CU; Alchemy
  stays dispute/witness-only inside its measured budget. No endpoint
  rotation or limit evasion is involved.

Expected arithmetic (to be replaced by VPS measurement, not a promise): if
an average of *k* decoded candidates share each fetched slot, provider B
spends roughly `1/k` decode slots per signature instead of 1, so B stops
being the paired bottleneck whenever *k* > 1 and the binding constraint
moves to provider A and the decode queue. The cost is bandwidth: full blocks
are megabytes where `getTransaction` is kilobytes, so
`response_bytes_total` against the provider's data cap (official public
endpoint: 100 MB per 30 s, shared) is the number that decides whether this
stays on.

Measurement: the diagnostics loop emits a `block_hydration` line per window
with `block_fetches`, `slots_covered`, `signatures_served`, `cache_serves`,
`singleflight_joins`, `negative_cache_hits`,
`get_transaction_calls_saved_estimate` (signatures served minus block
fetches), `extraction_rejected`, `http_429_events`, `rpc_behind_events`,
`oversized_responses`, `response_bytes_total`, average/max fetch latency
(excluding slot-queue wait, which `rpc_capacity` reports per caller) and
`fallbacks` by reason. Read it with:

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml logs --since=15m collector 2>&1 | grep 'block_hydration'
```

Staged activation on the VPS, one step at a time, after the
`PAPER_RUNTIME_LATENCY.md` stages: (1) deploy with the flag off and confirm
no `block_hydration` activity and unchanged `rpc_capacity`; (2) run the
feasibility probe above on a longer sample; (3) set
`COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED=true` in `deployment/.env`,
recreate only the collector, and watch `block_hydration` plus provider-B
`rpc_capacity` (429 events, cooldown, decode slot wait) and
`decode_queue_pressure` for at least one busy window. Rollback is setting
the flag back to `false` and recreating the collector; no state migration
is involved. Stop/roll back on 429/cooldown growth, oversized-response
dominance, fallback rate above roughly half of served signatures, response
bytes approaching the provider data cap, Alchemy CU growth (false A/B
disputes), or queue-age regression.

**2026-12-28 hydration audit (pre-activation fix).** The T3–T5 latency
census follow-up measured claim→hydration at p50 9.9 s / p90 22.3 s with
the tail (p99 190 s) driven by `rpc_slot_deadline_expired` queue abandonments
(~27/min across both providers, no grant consumed) cycling rows into the
~100 s pending-retry cadence, while provider B spent one `getTransaction`
slot per signature despite 1.30 claimed signatures per slot (798 multi-
signature slots holding 2,295 of 6,516 signatures in 3 h: ≈8.3 B-side
calls/min avoidable, ≈21 % of B's ceiling). Before activating, the block
path's slot wait was wired to the caller's own decode deadline: it
previously waited unbounded, so under today's saturated queue a worker
could wait past its deadline in the block queue and then queue again for
`getTransaction`. A deadline expiry now consumes no grant, is reported as
fallback `slot_deadline_expired`, and never installs the negative cache
(queue pressure is not a failing slot). Activation values reviewed for
this scatter: `CACHE_TTL_SECONDS=120`, `CACHE_MAX_BLOCKS=8` (the 30 s /
4-block defaults lose most sibling serves to queue scatter; the 48 MiB
estimated-memory cap still bounds residency). Activation follows the
staged protocol above with the same stop/rollback criteria.

## Yellowstone stream capacity telemetry

The optional PublicNode Yellowstone consumer emits a `yellowstone_stream_capacity` line every 60 seconds while transaction updates are arriving. Its bounded in-memory window reports:

- received transaction messages and protobuf payload bytes;
- complete versus incomplete transaction payloads;
- average protobuf bytes per transaction and estimated stream GiB/day;
- transaction messages/minute;
- durable raw rows persisted, rows rejected by the existing pre-hydration classifier, and rows accepted by the in-memory decode queue (including notifications already active for that signature);
- current decode queue depth/capacity.

Example filter:

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml logs --since=30m collector 2>&1 | grep 'yellowstone_stream_capacity'
```

The GiB/day figure is a projection from observed protobuf message sizes, not a provider invoice estimate: TLS/HTTP2 framing, compression, retransmission, and provider-specific billable-byte rules may differ. Use the provider's usage dashboard as the billing source of truth. The telemetry does not alter filtering, retry, quorum, or request pacing.

Provider-B HTTP capacity remains separately visible through `rpc_capacity` slot grants, decode wait, and cooldown. A second independent transaction stream should not be selected or budgeted until the VPS has produced a representative Yellowstone byte-rate sample and provider-B backlog/429 measurements.


## Launch-slot coverage in decision traces

The strategy-input envelope now includes `launch_slot_coverage` for the
launch slot and its next two slots. Each slot is reported independently as
`complete`, `incomplete`, or `missing_row`, with its numeric slot, offset,
coverage scope (`mint` or `global`), provider observations, and gap reason.
Mint-scoped coverage takes precedence over global coverage for the same slot.

`complete` is the existing coverage worker's persisted verdict; it is not
recomputed from event counts or inferred from provider heartbeats. A missing
row remains `missing_row`, not complete and not an assumed provider gap.
When the launch slot itself is unavailable, the summary reports
`unavailable_no_created_slot`; per-slot counts remain null because no
concrete slot numbers can be evaluated.

Rust carries this object unchanged into the candidate's latency trace so the
decision can be inspected alongside signature-level receive-to-decision
measurements. The summary is not a chain-wide slot-continuity proof: it covers
only offsets 0, 1, and 2 around the launch slot. Signature-level monotonic
latency remains null unless boot ID and Linux time namespace match and the
monotonic ordering is valid. UTC timestamps and database wall-clock times are
never subtracted from monotonic values.
