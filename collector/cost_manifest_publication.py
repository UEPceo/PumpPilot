"""Measured landed-failure rate published from sealed cost manifests.

Design ``docs/REAL_COST_PRODUCER_DESIGN.md`` section 3.6: the
declared prior ``q = 0.10`` (``declared_failure_prior_v1``) is a
declared value, not a measurement. It may only be replaced by a rate
measured from sealed manifests, under a promotion rule fixed in
advance:

* at least ``MINIMUM_SEALED_MANIFESTS`` (30) sealed trade cost
  manifests (schema v2, digest-verified, unique trades, unique
  attempt evidence),
* with landed attempts reconciled in them (successes and failures;
  not-landed attempts never enter the rate),
* the published rate carries its Wilson score interval and the
  sorted digests of the manifests it was computed from, so the prior
  is auditable back to the exact sealed set.

Below the threshold the publication reports the counts and no prior:
q stays declared and every ex-ante figure keeps the "declared, not
measured" label. This module only measures and publishes; sealing
itself stays with ``all_in_cost_model`` and the closure paths that
feed it. Nothing here fabricates a manifest.
"""
from __future__ import annotations

import math
from typing import Any, Iterable

from .all_in_cost_model import (
    MEASURED_FAILURE_PRIOR_ID, MEASURED_FAILURE_PRIOR_SOURCE,
    MINIMUM_SEALED_MANIFESTS_FOR_MEASURED_PRIOR, canonical_sha256,
)

WILSON_Z = 1.96
PUBLICATION_SCHEMA = "pumppilot.measured_failure_rate.v1"


class CostPublicationError(ValueError):
    """A sealed manifest or publication input failed validation."""


def _count(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise CostPublicationError(f"sealed_manifest_{name}_invalid")
    return value


def _validate_sealed_manifest(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise CostPublicationError("sealed_manifest_not_a_mapping")
    if raw.get("schema_version") != 2:
        raise CostPublicationError("sealed_manifest_schema_unsupported")
    trade_id = raw.get("trade_id")
    if not isinstance(trade_id, str) or not trade_id.strip():
        raise CostPublicationError("sealed_manifest_trade_id_invalid")
    digest = raw.get("manifest_digest")
    if not isinstance(digest, str) or not digest:
        raise CostPublicationError("sealed_manifest_digest_missing")
    body = {key: value for key, value in raw.items() if key != "manifest_digest"}
    if canonical_sha256(body) != digest:
        raise CostPublicationError("sealed_manifest_digest_mismatch")
    success = _count(raw.get("success_count"), "success_count")
    failed = _count(raw.get("failed_count"), "failed_count")
    not_landed = _count(raw.get("not_landed_count"), "not_landed_count")
    attempts = _count(raw.get("attempt_count"), "attempt_count")
    if attempts != success + failed + not_landed or attempts == 0:
        raise CostPublicationError("sealed_manifest_attempt_counts_inconsistent")
    evidence = raw.get("attempt_evidence_sha256")
    if (not isinstance(evidence, list) or len(evidence) != attempts
            or any(not isinstance(item, str) or not item for item in evidence)):
        raise CostPublicationError("sealed_manifest_attempt_evidence_invalid")
    return raw


def wilson_interval(failures: int, landed: int, *, z: float = WILSON_Z) -> tuple[float, float]:
    """Wilson score interval for the landed-failure proportion."""
    if landed <= 0:
        raise CostPublicationError("wilson_interval_requires_landed_attempts")
    p = failures / landed
    z2 = z * z
    denominator = 1.0 + z2 / landed
    centre = (p + z2 / (2.0 * landed)) / denominator
    margin = (z * math.sqrt(p * (1.0 - p) / landed + z2 / (4.0 * landed * landed))
              / denominator)
    return max(0.0, centre - margin), min(1.0, centre + margin)


def publish_measured_failure_rate(
    sealed_manifests: Iterable[dict[str, Any]],
) -> dict[str, Any]:
    """Aggregate sealed manifests into a measured failure-rate publication.

    Returns the counts always; includes a ``prior`` object (the
    measured prior input for ``ex_ante_failure_cost_lamports``) only
    when the section 3.6 promotion rule is met in full.
    """
    manifests = [_validate_sealed_manifest(raw) for raw in sealed_manifests]
    trade_ids = [manifest["trade_id"] for manifest in manifests]
    if len(set(trade_ids)) != len(trade_ids):
        raise CostPublicationError("sealed_manifest_duplicate_trade")
    evidence_digests = [
        digest for manifest in manifests
        for digest in manifest["attempt_evidence_sha256"]]
    if len(set(evidence_digests)) != len(evidence_digests):
        raise CostPublicationError("sealed_manifest_duplicate_attempt_evidence")
    successes = sum(manifest["success_count"] for manifest in manifests)
    failures = sum(manifest["failed_count"] for manifest in manifests)
    not_landed = sum(manifest["not_landed_count"] for manifest in manifests)
    landed = successes + failures
    publication: dict[str, Any] = {
        "schema": PUBLICATION_SCHEMA,
        "sealed_manifest_count": len(manifests),
        "landed_attempts": landed,
        "landed_successes": successes,
        "landed_failures": failures,
        "not_landed_attempts": not_landed,
        "manifest_digests": sorted(
            manifest["manifest_digest"] for manifest in manifests),
        "minimum_sealed_manifests": MINIMUM_SEALED_MANIFESTS_FOR_MEASURED_PRIOR,
        "prior": None,
        "status": "insufficient_sealed_manifests",
    }
    if len(manifests) >= MINIMUM_SEALED_MANIFESTS_FOR_MEASURED_PRIOR:
        if landed == 0:
            publication["status"] = "no_landed_attempts_reconciled"
        else:
            low, high = wilson_interval(failures, landed)
            q = failures / landed
            publication["status"] = "measured"
            publication["measured_failure_rate"] = q
            publication["wilson_low"] = low
            publication["wilson_high"] = high
            publication["prior"] = {
                "q": q,
                "prior_id": MEASURED_FAILURE_PRIOR_ID,
                "source": MEASURED_FAILURE_PRIOR_SOURCE,
                "sealed_manifest_count": len(manifests),
                "landed_attempts": landed,
                "landed_failures": failures,
                "wilson_low": low,
                "wilson_high": high,
            }
    publication["publication_digest"] = canonical_sha256(
        {key: value for key, value in publication.items()
         if key != "prior"})
    if publication["prior"] is not None:
        publication["prior"]["publication_digest"] = publication["publication_digest"]
    return publication
