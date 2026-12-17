"""Unified execution assessment (audit layer 5).

One state enum and per-component origin across venues. An unknown
mandatory component means InsufficientEvidence and no entry; a
policy-zero (e.g. explicit Jito policy) is distinct from unknown and
from an observed zero.
"""
from __future__ import annotations

from enum import Enum


class AssessmentState(str, Enum):
    OBSERVED = "observed"
    PARTIALLY_VERIFIED = "partially_verified"
    EXECUTABLE = "executable"
    REJECTED = "rejected"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"


class ComponentOrigin(str, Enum):
    OBSERVED = "observed"
    ESTIMATED = "estimated"
    POLICY_ZERO = "policy_zero"
    UNKNOWN = "unknown"


MANDATORY_COMPONENTS = (
    "route_quote", "network_fees", "transfer_fee", "sell_depth",
    "provider_quorum", "slot_continuity",
)


def assess_execution(components: dict, *, rejected: bool = False) -> dict:
    """components: name -> origin string. Missing name = unknown."""
    origins = {}
    for name in MANDATORY_COMPONENTS:
        raw = components.get(name, ComponentOrigin.UNKNOWN.value)
        try:
            origins[name] = ComponentOrigin(raw).value
        except ValueError:
            origins[name] = ComponentOrigin.UNKNOWN.value
    if rejected:
        state = AssessmentState.REJECTED
    elif any(o == ComponentOrigin.UNKNOWN.value for o in origins.values()):
        state = AssessmentState.INSUFFICIENT_EVIDENCE
    elif all(o in (ComponentOrigin.OBSERVED.value, ComponentOrigin.POLICY_ZERO.value)
             for o in origins.values()):
        state = AssessmentState.EXECUTABLE
    elif any(o == ComponentOrigin.OBSERVED.value for o in origins.values()):
        state = AssessmentState.PARTIALLY_VERIFIED
    else:
        state = AssessmentState.OBSERVED
    return {
        "state": state.value,
        "entry_allowed": state is AssessmentState.EXECUTABLE,
        "components": origins,
        "unknown_components": [
            n for n, o in origins.items() if o == ComponentOrigin.UNKNOWN.value
        ],
    }
