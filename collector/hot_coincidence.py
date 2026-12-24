"""Hot-set coincidence ledger: which component kept a hot mint from
validating, and how long its producer took after the freshness due
time to make it fresh again (2026-12-23 batch 6).

Observability only. This module never changes an envelope, a gate,
a threshold or a producer schedule; it reuses the funnel blockers
the envelope already computes (missing components + Rust
completeness gaps) and names, per hot mint and per decision cycle,
the stale/missing component, its producer, and the due->fresh
latency when it recovers. The freshness budget mirrors the Rust
adapter's MAX_COMPONENT_AGE_MS (120 s) purely to label staleness
the same way the decision sees it.
"""
from __future__ import annotations

COMPONENT_FRESHNESS_BUDGET_MS = 120_000
# Batch 21: OHLCV budget mirrors the Rust adapter (300 s); the
# flat 120 s labelled fresh candle sets stale in the ledger.
COMPONENT_FRESHNESS_BUDGETS_MS = {"ohlcv_history": 300_000}
# The six components of the coincidence objective. Status alone
# cannot measure it: five are born "partial" by construction, so
# completeness is typed fields present + freshness (gross edge
# excluded: None by design until a closed cohort exists).
TYPED_COMPONENTS = (
    "token_snapshot", "onchain_graph", "launch_behaviour",
    "ohlcv_history", "token_control_and_ownership_risk",
    "execution_readiness",
)
_GAP_PREFIX_COMPONENT = {
    "token_snapshot": "token_snapshot",
    "launch_behaviour": "launch_behaviour",
    "token_control": "token_control_and_ownership_risk",
}

# Component -> producer that refreshes it. Naming the producer is
# the point: "stale token_control" alone did not say whether the
# token-risk quota, the quote pollers or decode focus was behind.
COMPONENT_PRODUCERS = {
    "token_snapshot": "market_observer",
    "onchain_graph": "decode_graph",
    "launch_behaviour": "launch_flow_feeds",
    "ohlcv_history": "gecko_ohlcv",
    "token_control_and_ownership_risk": "token_risk",
    "execution_readiness": "quote_producers",
}


def typed_complete_components(components: dict, *,
                              generated_at_ms: int,
                              typed_gaps=()) -> list[str]:
    """Components complete by typed fields + freshness (batch 21).

    A component counts when it carries data, is inside its Rust
    freshness budget, has no missing typed field, and -- for
    OHLCV -- is status available (complete mono-provider history)
    and -- for graph -- coverage is exactly 100% with a latest
    event inside 120 s. Observability only; authorizes nothing.
    """
    gap_components = {
        _GAP_PREFIX_COMPONENT.get(str(gap).split(".", 1)[0])
        for gap in typed_gaps or ()}
    complete = []
    for name in TYPED_COMPONENTS:
        value = (components or {}).get(name)
        if not isinstance(value, dict):
            continue
        if not isinstance(value.get("data"), dict):
            continue
        if name in gap_components:
            continue
        observed = value.get("observed_at_ms")
        if not isinstance(observed, int) or observed <= 0:
            continue
        budget = COMPONENT_FRESHNESS_BUDGETS_MS.get(
            name, COMPONENT_FRESHNESS_BUDGET_MS)
        if not 0 <= generated_at_ms - observed <= budget:
            continue
        if name == "ohlcv_history" and value.get("status") != "available":
            continue
        if name == "onchain_graph":
            data = value["data"]
            if data.get("provider_agreement_coverage_pct") != 100.0:
                continue
            latest_age = data.get("latest_event_age_ms")
            if not isinstance(latest_age, int) or latest_age > 120_000:
                continue
        if name == "execution_readiness":
            # Batch 22: execution has no typed gaps of its own (the
            # depth gap is filed under launch_behaviour.checkpoint),
            # so it counted complete with depth None and a quote up
            # to 120 s old. Require the proven depth tuple; the
            # <=3 s quote gate stays out (a 60-105 s poller could
            # almost never show 6/6, defeating the objective).
            depth = value["data"].get("sell_depth_to_position_ratio")
            if not isinstance(depth, (int, float)) \
                    or isinstance(depth, bool) or depth != depth:
                continue
        complete.append(name)
    return complete


class TypedCompleteLogGate:
    """Rate-limit the hot_typed_complete WARNING (batch 22).

    The api process logs at WARNING, so the batch-21 INFO line
    never appeared in production. Emitting WARNING per envelope
    would be up to ~16 lines/min sustained (4 hot mints, 15 s
    cycle) duplicating hot_evidence_gaps. Emit on transition to
    count>=5, on component-set change or rise to 6/6, and as a
    300 s reminder, with a hard 60 s per-mint cooldown so 4<->5
    flapping cannot emit per cycle. Bounded state, oldest mint
    evicted. Observability only.
    """

    def __init__(self, *, max_mints: int = 64,
                 cooldown_ms: int = 60_000,
                 reminder_ms: int = 300_000):
        self._max_mints = max_mints
        self._cooldown_ms = cooldown_ms
        self._reminder_ms = reminder_ms
        # mint -> {components, last_emit_ms, suppressed}
        self._state: dict[str, dict] = {}

    def observe(self, mint: str, complete_components, *,
                generated_at_ms: int) -> tuple[bool, int]:
        components = tuple(sorted(complete_components or ()))
        state = self._state.get(mint)
        if state is None:
            state = {"components": None, "emitted": None,
                     "last_emit_ms": None, "suppressed": 0}
            self._state[mint] = state
            if len(self._state) > self._max_mints:
                for other in list(self._state):
                    if other != mint:
                        del self._state[other]
                        break
        if len(components) < 5:
            state["components"] = components
            return False, state["suppressed"]
        last = state["last_emit_ms"]
        changed = state["emitted"] != components
        due = (
            last is None
            or (changed
                and generated_at_ms - last >= self._cooldown_ms)
            or generated_at_ms - last >= self._reminder_ms)
        state["components"] = components
        if not due:
            state["suppressed"] += 1
            return False, state["suppressed"]
        suppressed = state["suppressed"]
        state["suppressed"] = 0
        state["emitted"] = components
        state["last_emit_ms"] = generated_at_ms
        return True, suppressed


def component_ledger(components: dict, *, generated_at_ms: int) -> dict:
    """Per-component stale/missing verdict at decision time.

    ``due_at_ms`` is when the component's evidence crossed the
    freshness budget; ``overdue_ms`` is how long past due it still
    is (the producer's due->fresh latency so far, completed by the
    tracker when the component recovers). Missing components have
    no due time: absence is named, never backdated.
    """
    ledger = {}
    for name, value in (components or {}).items():
        if not isinstance(value, dict):
            continue
        status = value.get("status", "missing")
        observed = value.get("observed_at_ms")
        age_ms = (max(0, generated_at_ms - observed)
                  if isinstance(observed, int) and observed > 0 else None)
        budget_ms = COMPONENT_FRESHNESS_BUDGETS_MS.get(
            name, COMPONENT_FRESHNESS_BUDGET_MS)
        stale = age_ms is not None and age_ms > budget_ms
        ledger[name] = {
            "status": status,
            "producer": COMPONENT_PRODUCERS.get(name, "unknown"),
            "age_ms": age_ms,
            "stale": stale,
            "missing": status != "available" and age_ms is None,
            "due_at_ms": (observed + budget_ms if stale else None),
            "overdue_ms": (age_ms - budget_ms if stale else 0),
            "missing_reason": value.get("missing_reason"),
        }
    return ledger


class HotCoincidenceTracker:
    """Remember stale/missing since-times to measure due->fresh.

    Bounded: at most ``max_mints`` mints tracked, oldest evicted.
    A component that was stale (due time known) or missing and is
    now fresh/available yields one recovery record with
    ``due_to_fresh_ms`` (from due time, or from first seen missing
    when there was no due time, labelled by ``basis``).
    """

    def __init__(self, *, max_mints: int = 64):
        self._max_mints = max_mints
        # mint -> {component: {"since_ms": int, "due_at_ms": int|None}}
        self._pending: dict[str, dict[str, dict]] = {}

    def observe(self, mint: str, ledger: dict, *,
                generated_at_ms: int) -> list[dict]:
        pending = self._pending.setdefault(mint, {})
        if len(self._pending) > self._max_mints:
            # Evict the oldest-inserted other mint; the ledger is
            # telemetry, losing a since-time only loses one sample.
            for other in list(self._pending):
                if other != mint:
                    del self._pending[other]
                    break
        recoveries = []
        for name, entry in ledger.items():
            blocked = entry["stale"] or entry["missing"] \
                or entry["status"] == "missing"
            if blocked:
                state = pending.setdefault(name, {
                    "since_ms": generated_at_ms,
                    "due_at_ms": entry["due_at_ms"],
                })
                if state["due_at_ms"] is None and entry["due_at_ms"]:
                    state["due_at_ms"] = entry["due_at_ms"]
            elif name in pending:
                state = pending.pop(name)
                basis_at = state["due_at_ms"] or state["since_ms"]
                recoveries.append({
                    "component": name,
                    "producer": entry["producer"],
                    "due_to_fresh_ms": max(0, generated_at_ms - basis_at),
                    "basis": ("due_at" if state["due_at_ms"]
                              else "first_missing"),
                })
        if not pending:
            self._pending.pop(mint, None)
        return recoveries


def format_hot_coincidence(mint: str, ledger: dict, *,
                           blockers: list[str],
                           recoveries: list[dict]) -> str:
    """One log line: stale/missing by producer + recoveries + blockers."""
    stale = ",".join(
        f"{name}:{entry['producer']}:overdue_ms={entry['overdue_ms']}"
        for name, entry in sorted(ledger.items()) if entry["stale"]
    ) or "-"
    missing = ",".join(
        f"{name}:{entry['producer']}"
        + (f":{entry['missing_reason']}" if entry["missing_reason"] else "")
        for name, entry in sorted(ledger.items())
        if entry["missing"] or entry["status"] == "missing"
    ) or "-"
    recovered = ",".join(
        f"{r['component']}:{r['producer']}"
        f":due_to_fresh_ms={r['due_to_fresh_ms']}:{r['basis']}"
        for r in recoveries
    ) or "-"
    return (
        f"hot_coincidence mint={mint[:8]} stale={stale} "
        f"missing={missing} recovered={recovered} "
        f"blockers={','.join(blockers) or '-'}"
    )
