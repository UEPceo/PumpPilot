"""Acceptance instrumentation for audit v2 (2026-12-19).

Persisted, bounded events so quote reuse/throttle/duplicates, hot
activity latencies and the % of decisions served with quote age
<=1.5 s are measurable across processes (api vs collector) instead
of inobservable. Recording is fail-soft: it never blocks or alters
a quote, a gate or pacing, and it authorizes nothing.
"""
from __future__ import annotations

import json
import math
import random
from collections import Counter, defaultdict

KINDS = frozenset({"quote_attempt", "hot_activity_cycle"})
RETENTION_DAYS = 7
_PRUNE_PROBABILITY = 1 / 64

AGE_BUCKETS_MS = (500, 1_000, 1_500, 3_000, 10_000, 60_000)


def _clean(value, limit=64):
    if not isinstance(value, str):
        return None
    value = value.strip()[:limit]
    return value or None


def _int_or_none(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


async def record_acceptance_event(pool, *, kind, mint=None, venue=None,
                                  source=None, outcome=None, quote_id=None,
                                  age_ms=None, fetch_ms=None, lock_wait_ms=None,
                                  reused=None, duplicate=None, detail=None):
    """Insert one acceptance event; swallow every failure."""
    if kind not in KINDS:
        return False
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_acceptance_events
                   (kind,mint,venue,source,outcome,quote_id,age_ms,fetch_ms,
                    lock_wait_ms,reused,duplicate,detail)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)""",
                kind, _clean(mint, 64), _clean(venue), _clean(source),
                _clean(outcome, 96), _int_or_none(quote_id),
                _int_or_none(age_ms), _int_or_none(fetch_ms),
                _int_or_none(lock_wait_ms),
                reused if isinstance(reused, bool) else None,
                duplicate if isinstance(duplicate, bool) else None,
                json.dumps(detail or {}, default=str)[:4096],
            )
            if random.random() < _PRUNE_PROBABILITY:
                await conn.execute(
                    "DELETE FROM collector_acceptance_events "
                    "WHERE recorded_at < now() - make_interval(days => $1)",
                    RETENTION_DAYS)
        return True
    except Exception:
        return False


def percentile(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return ordered[0]
    rank = fraction * (len(ordered) - 1)
    low, high = math.floor(rank), math.ceil(rank)
    if low == high:
        return ordered[int(rank)]
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def _block(values):
    return {"n": len(values), "p50_ms": percentile(values, 0.50),
            "p95_ms": percentile(values, 0.95),
            "p99_ms": percentile(values, 0.99)}


def summarize_quote_attempts(rows):
    """Rows: dicts from collector_acceptance_events kind=quote_attempt."""
    attempts = Counter()
    outcomes = Counter()
    served_ages, fetch_ms, lock_ms = [], [], []
    reused = throttled = duplicates = served = claim_held = 0
    age_histogram = Counter()
    for row in rows:
        venue = row.get("venue") or "unknown_venue"
        source = row.get("source") or "unknown_source"
        outcome = row.get("outcome") or "unknown_outcome"
        attempts[f"{venue}|{source}"] += 1
        outcomes[outcome] += 1
        if row.get("reused") is True:
            reused += 1
        if outcome == "throttled":
            throttled += 1
        if row.get("duplicate") is True:
            duplicates += 1
        if outcome == "quote_claim_held":
            # Prevented duplicate: the claim loser spent zero RPC.
            # Counted separately so duplicate_poller_endpoint stays
            # honest about both prevented and actual duplicates.
            claim_held += 1
        if outcome in ("served_fresh", "served_reused"):
            served += 1
            age = _int_or_none(row.get("age_ms"))
            if age is not None and age >= 0:
                served_ages.append(age)
                bucket = next((f"<={b}" for b in AGE_BUCKETS_MS if age <= b),
                              f">{AGE_BUCKETS_MS[-1]}")
                age_histogram[bucket] += 1
        for key, sink in (("fetch_ms", fetch_ms), ("lock_wait_ms", lock_ms)):
            value = _int_or_none(row.get(key))
            if value is not None and value >= 0:
                sink.append(value)
    le_1500 = sum(1 for age in served_ages if age <= 1_500)
    return {
        "status": "reported" if rows else "no_quote_attempt_events",
        "attempts_by_venue_source": dict(sorted(attempts.items())),
        "outcomes": dict(sorted(outcomes.items())),
        "served": served,
        "reused_persisted": reused,
        "throttle_conflicts": throttled,
        "duplicate_poller_endpoint": duplicates,
        "quote_claim_held": claim_held,
        "served_age_ms": _block(served_ages),
        "served_age_histogram_ms": dict(sorted(age_histogram.items())),
        "pct_served_age_le_1500ms": (
            round(100.0 * le_1500 / len(served_ages), 2) if served_ages else None),
        "fetch_ms": _block(fetch_ms),
        "lock_wait_ms": _block(lock_ms),
    }


def summarize_hot_cycles(rows):
    """Rows: kind=hot_activity_cycle with detail latencies in ms."""
    fields = ("cycle_ms", "grant_wait_ms", "http_ms", "decode_ms")
    samples = defaultdict(list)
    discovered = decoded = failed = 0
    for row in rows:
        detail = row.get("detail") or {}
        if isinstance(detail, str):
            try:
                detail = json.loads(detail)
            except ValueError:
                detail = {}
        for field in fields:
            value = _int_or_none(detail.get(field))
            if value is not None and value >= 0:
                samples[field].append(value)
        discovered += _int_or_none(detail.get("discovered")) or 0
        decoded += _int_or_none(detail.get("decoded_attempts")) or 0
        failed += _int_or_none(detail.get("failed")) or 0
    return {
        "status": "reported" if rows else "no_hot_cycle_events",
        "cycles": len(rows),
        "discovered": discovered,
        "decoded_attempts": decoded,
        "failed": failed,
        "latencies": {field: _block(samples[field]) for field in fields},
    }
