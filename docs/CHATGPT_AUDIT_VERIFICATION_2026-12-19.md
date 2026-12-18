# ChatGPT audit verification — 2026-12-19

External audit supplied by the operator (weaknesses §2–§15, SLO list §13,
graduation gates §6). Verified against `main` `7631bfd` (merge of PR #624)
by code reading. This change is the read-only observability/graduation
block only: zero new RPC, no threshold lowered, no LIVE surface touched,
no duplication of the #624 activity/quote work. Production/VPS state was
not inspected for this verification; nothing below claims deployment.

## Verdicts

| Audit point | Verdict | Evidence / what this change does |
|---|---|---|
| §2 Latency & ingestion P0 | **Partial, still open** | Yellowstone/gRPC fast lane and Collector→Rust hops unchanged by this block (see 2026-12-17 verification 2.6: advisory, off by default). What was missing and is now measured: p50/p95/p99 event→decode→evidence→decision→quote from persisted timestamps (`collector/audit_observability.py`, exposed as `audit_observability.stage_latency` in `GET /v1/strategy/telemetry`). Missing/negative stage samples are excluded and counted by name, never clamped. Submit latency remains unmeasured because nothing submits. |
| §3 Execution & landing P0 | **True, unchanged** | PAPER builds/signs/sends nothing; quote ≠ fill, simulation ≠ landing. No Jito/sender route is activated or claimed here. Landing/fill/partial-fill benchmarks remain future LIVE-gated work; this block adds no execution surface. |
| §4 On-chain evidence & providers P0 | **Partial** | Dual-provider holders (Alchemy + OrbitFlare Free), freshness/quorum and UNKNOWN≠FALSE were addressed in the 17–18 Dec chain (#598–#624) and are not re-litigated here. Provider degradation is visible via existing `feed_health`/`provider_agreement` telemetry; per-provider freshness SLO history is still not persisted as a time series. |
| §5 Funnel & worker coordination P0 | **Partial; audit snapshot stale** | The 20-candidate/0-evidence photo is the 17 Dec report, not current state. PR #624, open at audit time, is merged in the base of this change (`7631bfd`): hot activity focus, decision quote sharing, bundle-ready spend. Funnel coherence (observed vs quotable vs evaluated) is now measurable per venue (below); demonstrating sustained candidate progression is a production observation, not a code claim. |
| §6 Statistical edge & OOS P0 | **Gates now enforced in code; edge still unproven** | `collector/closed_trade_walk_forward.py` now computes max drawdown over the chronological compounded-equity OOS series and a fail-closed graduation verdict: n≥300 reconciled closed OOS trades, net profit factor ≥1.35, drawdown ≤15%, HAC LCB95 >0. `status` is `reported` only when every gate passes; otherwise `insufficient_data` (n<300) or `failed`, with each unmet/uncomputable gate named in `graduation.failures`. Sample size alone no longer reports. There is still no closed-trade cohort meeting these gates, so no edge is claimed. Synthetic/virtual-lab rows remain excluded by the existing reconciliation normalization. |
| §7 Full round-trip cost P0 | **Partial, unchanged** | Dynamic venue fees/cost manifest work landed earlier (see 2026-12-17 verification 2.3); unknown cost is still not silently zero in the eligibility paths that check completeness. This block changes no cost model. Final criterion remains net realized, reconciled PnL — which the graduation gate now consumes. |
| §8 Venue & route coverage | **Measured now; coverage itself unchanged** | `audit_observability.venue_coverage` aggregates persisted quote poll state + quote rows per venue (pump bonding curve, PumpSwap, Jupiter): attempted, quotable, non-quotable with named reasons (e.g. `pumpswap_special_fee_mode_not_supported`, `pump_curve_non_sol_quote_not_supported`, Jupiter error codes), unknown kept separate. Denominator is mints actually attempted/quoted in the window; never-attempted mints are not invented into either bucket, so selection bias in the unattempted universe remains explicitly unmeasured. No new quote requests are issued to build this. |
| §9 ExitEngine & recovery | **Partial, unchanged** | Durable exit intents and restart recovery landed after the 17 Dec audit; adverse-scenario E2E (partial fills, frozen tokens, liquidity loss) is still not demonstrated end to end. Nothing in this block touches exits. |
| §10 PostgreSQL, retention, capacity | **SLO visibility added; tuning unchanged** | `audit_observability.database_slo` reports read-only `pg_stat` signals: `temp_bytes`/`temp_files` (with `stats_reset`, so cumulative counters are not read as rates), top dead-tuple tables with autovacuum timestamps, connections by state vs `max_connections`, database size, and disk usage only for an explicitly configured path (`PUMPPILOT_OBSERVABILITY_DISK_PATH`; otherwise `not_configured`, never guessed). Named warnings only; nothing is vacuumed, deleted or reconfigured. WAL rate, DB p95/p99 query latency and backup health are still not instrumented. |
| §11 Target architecture | **Direction agreed, not built** | Fast data plane / in-memory Rust decision / execution intelligence remain the target; this block only instruments the current architecture so progress toward it is measurable. |
| §12 Prioritised closure plan | **P0.7 gate + §13 metrics partially closed** | Closed here: graduation gate as a single verifiable verdict (P0.7 acceptance criteria), venue coverage (§8), DB SLO snapshot and stage-latency percentiles (§13 ingestion/decision/quote/research/infrastructure rows). Still open: Yellowstone fast lane (P0.1), Collector→Rust latency reduction (P0.2), provider evidence depth (P0.3), sustained funnel progression in production (P0.4), round-trip completeness proof (P0.5), ExitEngine adverse E2E (P0.6), and the OOS sample itself (P0.7 data). |
| §13 SLO & metrics | **Partial** | Now reported: stage-latency percentiles with exclusion counts, quote route coverage per venue with reasons, DB temp/dead-tuple/connection/size/disk snapshot, graduation metrics (PF, drawdown, HAC LCB95, n). Still missing: queue age/drops/duplicates series, quote freshness/depth distributions, execution submit/landing rates (no execution exists), cohort-segmented economics, backup health. |
| §14 Non-negotiable rules | **Held** | `execution_ready=false` untouched, LIVE blocked, no risk filter lowered, UNKNOWN never relabelled, quote never counted as fill, no synthetic outcomes in OOS, no evidence deleted, no deployment claimed. The graduation verdict explicitly states passing is research evidence, not LIVE authorization. |
| §15 Pending verifications | **Mostly still pending** | VPS SHA vs main, applied migrations, effective config, Yellowstone/Jito activity, PAPER E2E with real round trips and ExitEngine restart tests require production inspection and were not done in this change. PR #624 is merged (`7631bfd`) — that item is closed. Current funnel/provider/DB/disk figures become readable from telemetry once this is deployed; until then they are not asserted. |

## Fixed in this change

- Closed-trade walk-forward: compounded-equity max drawdown (chronological
  OOS) in pooled and per-fold metrics; fail-closed graduation verdict
  (PF ≥1.35, DD ≤15%, HAC LCB95 >0, n≥300) gating `status=reported`,
  with named failures and `failed` vs `insufficient_data` distinction.
- `collector/audit_observability.py`: pure, tested aggregation for venue
  coverage with non-quotable reasons, stage-latency percentiles with
  named exclusions, and DB SLO shaping; read-only SQL over existing rows.
- `GET /v1/strategy/telemetry` gains `audit_observability` (bounded 6 h
  window, 5 s timeout, fail-soft to a named `unavailable` — telemetry
  itself never breaks or fabricates zeros).

## Explicitly not done

- No new RPC or quote traffic; no producer, threshold, hot-set or
  activity/quote logic changed (that was #624).
- No LIVE, signing, broadcast or execution-readiness change.
- No VPS deployment or production measurement; figures appear only after
  the operator deploys and reads telemetry.
- Drafts #499/#501/#490/#414/#496 untouched.
