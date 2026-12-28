"""Canonical three-state verdicts for replay and research diagnostics.

Every diagnostic verdict emitted by the collector's replay/research
tooling is PASS, FAIL or UNKNOWN. UNKNOWN is a first-class outcome, not
a failure: it means the available evidence cannot demonstrate the
proposition either way, and it always carries an explicit reason naming
the missing piece. A binary verdict that folds "not demonstrable" into
"fail" (or, worse, into "pass") fabricates knowledge and is not allowed
in these reports.

This module is the single source of truth for that semantics (the Rust
mirror is ``engine::strategy::diagnose_entry_gates``). Verdicts here
are diagnostic only: they never authorize entries, never feed the
strategy evaluator and never change the PAPER route.
"""
from __future__ import annotations

PASS = "PASS"
FAIL = "FAIL"
UNKNOWN = "UNKNOWN"

_STATES = frozenset({PASS, FAIL, UNKNOWN})


def verdict(state: str, reason: str) -> dict[str, str]:
    """Build one verdict. Every state needs a reason; an UNKNOWN reason
    must name the evidence that could not be demonstrated."""
    if state not in _STATES:
        raise ValueError(f"invalid_tristate_verdict_state:{state}")
    if not reason:
        raise ValueError("tristate_verdict_reason_required")
    return {"state": state, "reason": reason}


def from_optional_bool(value: bool | None, *, pass_reason: str,
                       fail_reason: str, unknown_reason: str) -> dict[str, str]:
    """Classify an optional observation. ``None`` is UNKNOWN, never FAIL:
    missing evidence is not an adverse observation."""
    if value is None:
        return verdict(UNKNOWN, unknown_reason)
    return verdict(PASS if value else FAIL,
                   pass_reason if value else fail_reason)


def profitability_verdict(*, unknown_reasons: list[str], passed: bool,
                          pass_reason: str, fail_reason: str) -> dict[str, str]:
    """Three-state profitability gate for replay/research reports.

    Any ``unknown_reasons`` entry means the run could not demonstrate
    the outcome either way (incomplete sample, unresolved data, missing
    statistic), so the verdict is UNKNOWN with the missing pieces named,
    regardless of the simulated figures. Only a fully demonstrable run
    can be PASS or FAIL.
    """
    if unknown_reasons:
        return verdict(UNKNOWN, ";".join(unknown_reasons))
    return verdict(PASS if passed else FAIL,
                   pass_reason if passed else fail_reason)
