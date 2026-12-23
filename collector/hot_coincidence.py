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
        stale = age_ms is not None and age_ms > COMPONENT_FRESHNESS_BUDGET_MS
        ledger[name] = {
            "status": status,
            "producer": COMPONENT_PRODUCERS.get(name, "unknown"),
            "age_ms": age_ms,
            "stale": stale,
            "missing": status != "available" and age_ms is None,
            "due_at_ms": (observed + COMPONENT_FRESHNESS_BUDGET_MS
                          if stale else None),
            "overdue_ms": (age_ms - COMPONENT_FRESHNESS_BUDGET_MS
                           if stale else 0),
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
