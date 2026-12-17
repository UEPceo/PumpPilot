"""Unified execution assessment (audit layer 5).

One state enum and per-component origin across venues. An unknown
mandatory component means InsufficientEvidence and no entry; a
policy-zero (explicit Jito policy) is distinct from unknown and from
an observed zero, and is only accepted for allowlisted components
with a declared policy identity. Consumers must recompute the state
from component origins; ``entry_allowed`` is never trusted alone.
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
    "provider_quorum", "slot_continuity", "jito_tip", "rent",
)
# Policy-zero is a declared policy decision, not evidence: only these
# components may be satisfied by one, and only with a policy identity.
POLICY_ZERO_ALLOWLIST = {
    "jito_tip": {"not_routed_in_paper"},
    "transfer_fee": {"classic_spl_zero_transfer_fee"},
}
SCHEMA_VERSION = 1


def _normalize(name: str, raw) -> dict:
    if isinstance(raw, dict):
        origin_raw, policy_id = raw.get("origin"), raw.get("policy_id")
    else:
        origin_raw, policy_id = raw, None
    try:
        origin = ComponentOrigin(origin_raw)
    except (ValueError, TypeError):
        origin = ComponentOrigin.UNKNOWN
    if origin is ComponentOrigin.POLICY_ZERO:
        allowed = POLICY_ZERO_ALLOWLIST.get(name, set())
        if policy_id not in allowed:
            origin, policy_id = ComponentOrigin.UNKNOWN, None
    else:
        policy_id = None
    entry = {"origin": origin.value}
    if policy_id is not None:
        entry["policy_id"] = policy_id
    return entry


def assess_execution(components: dict, *, rejected: bool = False) -> dict:
    """components: name -> origin string or {origin, policy_id}."""
    if not isinstance(components, dict):
        components = {}
    origins = {name: _normalize(name, components.get(name))
               for name in MANDATORY_COMPONENTS}
    unknown = [n for n, e in origins.items()
               if e["origin"] == ComponentOrigin.UNKNOWN.value]
    if rejected:
        state = AssessmentState.REJECTED
    elif unknown:
        state = AssessmentState.INSUFFICIENT_EVIDENCE
    elif all(e["origin"] in (ComponentOrigin.OBSERVED.value,
                             ComponentOrigin.POLICY_ZERO.value)
             for e in origins.values()):
        state = AssessmentState.EXECUTABLE
    else:
        # Estimated components are known but not observed: partially
        # verified, never executable and never labelled observed.
        state = AssessmentState.PARTIALLY_VERIFIED
    return {
        "schema_version": SCHEMA_VERSION,
        "state": state.value,
        "entry_allowed": state is AssessmentState.EXECUTABLE,
        "components": origins,
        "unknown_components": unknown,
    }
