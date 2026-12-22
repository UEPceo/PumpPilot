"""Isolated randomized scheduler for read-only Jito landing experiments.

This module only creates and persists treatment/control assignments. It does
not reserve live execution, call a sender, sign, broadcast, or mutate PAPER.
"""
from __future__ import annotations

import hashlib
import json
import secrets
import uuid
from typing import Any

from .jito_landing_evidence import (
    JitoLandingEvidenceError,
    persist_preexecution_assignment_pair,
)

RANDOMIZATION_ALGORITHM = "python_secrets_randbelow_v1"
ASSIGNMENT_METHOD = "randomized_pre_execution"
TREATMENT_ROUTE = "jito_bundle"
CONTROL_ROUTE = "direct_rpc"


def _required_text(record: dict[str, Any], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value.strip():
        raise JitoLandingEvidenceError("jito_scheduler_opportunity_invalid")
    return value


def build_randomized_assignment_pair(
    opportunity_a: dict[str, Any],
    opportunity_b: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Randomly assign one of two pre-matched opportunities to each route.

    Pair candidates must be distinct but share mint, context digest, region,
    urgency and regime. Their observation timestamps may differ by <=1 second.
    The random draw is generated internally by the OS-backed secrets module and
    is embedded in both immutable assignment digests.
    """
    if not isinstance(opportunity_a, dict) or not isinstance(opportunity_b, dict):
        raise JitoLandingEvidenceError("jito_scheduler_opportunity_invalid")

    shared = ("mint", "market_context_sha256", "region", "urgency", "regime")
    values_a = {key: _required_text(opportunity_a, key) for key in shared}
    values_b = {key: _required_text(opportunity_b, key) for key in shared}
    if values_a != values_b:
        raise JitoLandingEvidenceError("jito_scheduler_candidates_not_matched")

    id_a = _required_text(opportunity_a, "opportunity_id")
    id_b = _required_text(opportunity_b, "opportunity_id")
    if id_a == id_b:
        raise JitoLandingEvidenceError("jito_scheduler_duplicate_opportunity")
    actor_a, actor_b = opportunity_a.get("actor_wallet"), opportunity_b.get("actor_wallet")
    if (isinstance(actor_a, str) and actor_a
            and isinstance(actor_b, str) and actor_b and actor_a == actor_b):
        raise JitoLandingEvidenceError("jito_scheduler_same_actor_pair")

    time_a, time_b = opportunity_a.get("observed_at_ms"), opportunity_b.get("observed_at_ms")
    if (type(time_a) is not int or time_a <= 0
            or type(time_b) is not int or time_b <= 0
            or abs(time_a - time_b) > 1_000):
        raise JitoLandingEvidenceError("jito_scheduler_pair_timestamp_invalid")

    digest = values_a["market_context_sha256"]
    if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
        raise JitoLandingEvidenceError("jito_scheduler_market_context_digest_invalid")
    try:
        from solders.pubkey import Pubkey
        Pubkey.from_string(values_a["mint"])
    except Exception:
        raise JitoLandingEvidenceError("jito_scheduler_mint_invalid") from None

    draw = secrets.randbelow(2)
    treatment_candidate, control_candidate = (
        (opportunity_a, opportunity_b) if draw == 0 else (opportunity_b, opportunity_a)
    )
    pair_id = str(uuid.uuid4())

    def make(candidate: dict[str, Any], arm: str, route: str) -> dict[str, Any]:
        assignment = {
            "schema_version": 1,
            "assignment_id": str(uuid.uuid4()),
            "matched_pair_id": pair_id,
            "opportunity_id": candidate["opportunity_id"],
            **values_a,
            "arm": arm,
            "route": route,
            "assignment_method": ASSIGNMENT_METHOD,
            "randomization_algorithm": RANDOMIZATION_ALGORITHM,
            "randomization_draw": draw,
            "randomization_candidate_a_id": id_a,
            "randomization_candidate_b_id": id_b,
            "observed_at_ms": candidate["observed_at_ms"],
        }
        assignment["assignment_sha256"] = hashlib.sha256(json.dumps(
            assignment, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest()
        return assignment

    treatment = make(treatment_candidate, "treatment", TREATMENT_ROUTE)
    control = make(control_candidate, "control", CONTROL_ROUTE)
    return treatment, control


async def persist_randomized_opportunity_pair(
    conn,
    opportunity_a: dict[str, Any],
    opportunity_b: dict[str, Any],
) -> dict[str, Any]:
    """Create and atomically persist a pair before its caller can dispatch it."""
    treatment, control = build_randomized_assignment_pair(opportunity_a, opportunity_b)
    persisted = await persist_preexecution_assignment_pair(conn, treatment, control)
    return {
        **persisted,
        "randomization_algorithm": RANDOMIZATION_ALGORITHM,
        "randomization_draw": treatment["randomization_draw"],
        "treatment_opportunity_id": treatment["opportunity_id"],
        "control_opportunity_id": control["opportunity_id"],
        "policy_action": "none_research_diagnostics_only",
        "dispatch_performed": False,
    }


def match_opportunity_candidates(
    opportunities: list[dict[str, Any]],
) -> tuple[list[tuple[dict[str, Any], dict[str, Any]]], int]:
    """Greedily form non-overlapping, timestamp-adjacent matched candidates.

    Matching is deterministic and occurs before random treatment assignment:
    mint, market-context digest, region, urgency and regime must match. Within
    each stratum candidates are ordered by (observed_at_ms, opportunity_id);
    adjacent candidates within one second form a pair and neither is reused.
    """
    if not isinstance(opportunities, list):
        raise JitoLandingEvidenceError("jito_scheduler_candidate_batch_invalid")
    from collections import defaultdict

    grouped: dict[tuple[str, ...], list[dict[str, Any]]] = defaultdict(list)
    seen_ids: set[str] = set()
    for candidate in opportunities:
        if not isinstance(candidate, dict):
            raise JitoLandingEvidenceError("jito_scheduler_opportunity_invalid")
        key = tuple(_required_text(candidate, field) for field in (
            "mint", "market_context_sha256", "region", "urgency", "regime",
        ))
        opportunity_id = _required_text(candidate, "opportunity_id")
        if opportunity_id in seen_ids:
            raise JitoLandingEvidenceError("jito_scheduler_duplicate_opportunity")
        seen_ids.add(opportunity_id)
        timestamp = candidate.get("observed_at_ms")
        if type(timestamp) is not int or timestamp <= 0:
            raise JitoLandingEvidenceError("jito_scheduler_pair_timestamp_invalid")
        digest = key[1]
        if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
            raise JitoLandingEvidenceError("jito_scheduler_market_context_digest_invalid")
        try:
            from solders.pubkey import Pubkey
            Pubkey.from_string(key[0])
        except Exception:
            raise JitoLandingEvidenceError("jito_scheduler_mint_invalid") from None
        grouped[key].append(candidate)

    pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    unmatched = 0
    for key in sorted(grouped):
        candidates = sorted(
            grouped[key], key=lambda item: (item["observed_at_ms"], item["opportunity_id"]),
        )
        index = 0
        while index < len(candidates):
            if index + 1 < len(candidates):
                first, second = candidates[index], candidates[index + 1]
                distinct_actors = not (first.get("actor_wallet") and second.get("actor_wallet")
                                       and first.get("actor_wallet") == second.get("actor_wallet"))
                if (second["observed_at_ms"] - first["observed_at_ms"] <= 1_000
                        and distinct_actors):
                    pairs.append((first, second))
                    index += 2
                    continue
            unmatched += 1
            index += 1
    return pairs, unmatched


async def persist_randomized_opportunity_batch(
    conn,
    opportunities: list[dict[str, Any]],
) -> dict[str, Any]:
    """Match and persist a research batch; never dispatch any execution."""
    candidates, unmatched = match_opportunity_candidates(opportunities)
    persisted = []
    async with conn.transaction():
        for first, second in candidates:
            persisted.append(await persist_randomized_opportunity_pair(conn, first, second))
    return {
        "matched_pairs_persisted": len(persisted),
        "unmatched_candidates": unmatched,
        "pairs": persisted,
        "policy_action": "none_research_diagnostics_only",
        "dispatch_performed": False,
    }
