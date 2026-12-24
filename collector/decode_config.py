"""Validated decode-throughput configuration (ULL speed programme, PR 7).

The three levers that bound how much candidate work the collector holds and
how many decode workers drain it:

- ``COLLECTOR_MAX_HTTP_CONCURRENCY`` — decode workers / shared HTTP
  semaphore / connector limit. Raising it does **not** raise the RPC request
  rate while per-provider pacing (``collector.rpc_rate_limit``) binds; it
  only multiplies in-flight work waiting on those gates (and DB pressure).
- ``COLLECTOR_MAX_PENDING_DECODE`` — in-memory decode queue bound. Costs no
  RPC calls, but a deeper queue means older signatures get decoded later;
  rows that do not fit stay durable in Postgres and are recovered by the
  pending-retry loop, so the queue is a freshness/memory bound, not a
  durability bound.
- ``COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS`` — age past which a
  full queue may evict its oldest item in favour of newer persisted work.
- ``COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST`` — freshest-first grants per
  oldest-item grant, bounding starvation/sample bias in the decode queue.

Defaults are the long-standing deployed values (2 / 200 / 120 / 4) and respect
free-tier RPC quotas: nothing here multiplies calls against free providers.
Out-of-range or non-integer values fail closed at startup instead of being
silently clamped, so an operator typo cannot quietly change throughput.
See ``docs/COLLECTOR_RPC_CAPACITY.md`` for the quota arithmetic and what to
measure before raising any lever.
"""
from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

# (env var, default, minimum, maximum). Upper bounds are typo guards, not
# recommendations: the UltraFast guide's premium-RPC values (concurrency 12,
# queue 800, freshness 30 s) fit inside them, but reaching them against free
# providers is an explicit operator decision after measuring 429s.
_RANGES = {
    "COLLECTOR_MAX_HTTP_CONCURRENCY": (2, 1, 32),
    "COLLECTOR_MAX_PENDING_DECODE": (200, 1, 10_000),
    "COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS": (120, 30, 900),
    "COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST": (4, 1, 16),
}


@dataclass(frozen=True)
class DecodeThroughputConfig:
    max_http_concurrency: int
    max_pending_decode: int
    decode_queue_freshness_max_age_seconds: int
    decode_queue_fresh_per_oldest: int = 4


def _validated_int(env: Mapping[str, str], name: str) -> int:
    default, minimum, maximum = _RANGES[name]
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw.strip(), 10)
    except ValueError as exc:
        raise ValueError(f"{name.lower()}_invalid") from exc
    if not minimum <= value <= maximum:
        raise ValueError(f"{name.lower()}_out_of_range")
    return value


def validate_collector_commitment(raw: str | None) -> str:
    """Evidence commitment is confirmed-only, fail-closed (batch 26).

    A ``processed`` value in the environment would silently degrade
    logsSubscribe/getTransaction evidence while slot coverage keeps
    asking for confirmed; refuse it at startup instead.
    """
    value = "confirmed" if raw is None or not str(raw).strip() \
        else str(raw).strip().lower()
    if value != "confirmed":
        raise ValueError("collector_commitment_must_be_confirmed")
    return value


def load_decode_throughput_config(
    env: Mapping[str, str] | None = None,
) -> DecodeThroughputConfig:
    """Load and range-validate decode throughput settings, failing closed."""
    source = os.environ if env is None else env
    return DecodeThroughputConfig(
        max_http_concurrency=_validated_int(source, "COLLECTOR_MAX_HTTP_CONCURRENCY"),
        max_pending_decode=_validated_int(source, "COLLECTOR_MAX_PENDING_DECODE"),
        decode_queue_freshness_max_age_seconds=_validated_int(
            source, "COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS"
        ),
        decode_queue_fresh_per_oldest=_validated_int(
            source, "COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST"
        ),
    )
