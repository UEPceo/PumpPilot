"""Shared helpers for the exact two-provider Solana quorum configured at runtime."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Mapping, Sequence

# Feed-row label of the optional tiebreaker provider (Alchemy). Consumers
# that must see exactly the A/B pair exclude rows carrying this label
# instead of counting every enabled row.
TIEBREAKER_ENDPOINT_LABEL = "alchemy-tiebreaker"


def configured_provider_ids(environ: Mapping[str, str] | None = None) -> tuple[str, ...]:
    env = os.environ if environ is None else environ
    provider_a = str(env.get("SOLANA_PROVIDER_A_ID", "")).strip()
    provider_b = str(env.get("SOLANA_PROVIDER_B_ID", "")).strip()
    if not provider_a or not provider_b or provider_a == provider_b:
        return ()
    return (provider_a, provider_b)


def configured_tiebreaker_id(environ: Mapping[str, str] | None = None) -> tuple[str, str] | None:
    """Optional third provider (Alchemy) used only as tiebreaker/witness.

    Returns ``(provider_id, http_url)`` or ``None`` when C is not
    configured. Fail-closed: a missing or empty id, a missing or
    non-HTTPS URL, or an id that collides with the A/B pair all return
    ``None``. C never joins the quorum pair: it has no websocket, no
    heartbeat and no vote in ``provider_pair_healthy()``.
    """
    env = os.environ if environ is None else environ
    provider_c = str(env.get("SOLANA_PROVIDER_C_ID", "")).strip()
    http_url = str(env.get("SOLANA_PROVIDER_C_HTTP", "")).strip()
    if not provider_c or not http_url or not http_url.startswith("https://"):
        return None
    if provider_c in configured_provider_ids(environ):
        return None
    return (provider_c, http_url)


def _feed_row_healthy(row: Mapping, *, now: datetime, max_age_seconds: int) -> bool:
    """One feed row is healthy: connected, not integrity-blocked, fresh heartbeat."""
    heartbeat = row.get("last_heartbeat_at")
    if (
        row.get("connected") is not True
        or row.get("integrity_blocked") is not False
        or not isinstance(heartbeat, datetime)
        or heartbeat.tzinfo is None
    ):
        return False
    age = now - heartbeat
    return timedelta(seconds=-30) <= age <= timedelta(seconds=max_age_seconds)


def healthy_provider_ids(
    feeds: Sequence[Mapping],
    provider_ids: Sequence[str],
    *,
    now: datetime | None = None,
    max_age_seconds: int = 30,
) -> tuple[str, ...]:
    """Configured provider ids with a fresh healthy feed row.

    Unrelated historical feed rows are ignored; a provider with no healthy
    row is absent from the result instead of being counted as zero by a guess.
    """
    current = now or datetime.now(timezone.utc)
    wanted = set(provider_ids)
    healthy = []
    for row in feeds:
        row = dict(row) if not isinstance(row, dict) else row
        provider_id = row.get("provider_id")
        if provider_id in wanted and provider_id not in healthy:
            if _feed_row_healthy(row, now=current, max_age_seconds=max_age_seconds):
                healthy.append(provider_id)
    return tuple(healthy)


def provider_pair_healthy(
    feeds: Sequence[Mapping],
    provider_ids: Sequence[str],
    *,
    now: datetime | None = None,
    max_age_seconds: int = 30,
) -> bool:
    """Require exactly the configured pair; unrelated historical feed rows are ignored."""
    if len(provider_ids) != 2 or provider_ids[0] == provider_ids[1] or len(feeds) != 2:
        return False
    if {row["provider_id"] for row in feeds} != set(provider_ids):
        return False
    return set(healthy_provider_ids(
        feeds, provider_ids, now=now, max_age_seconds=max_age_seconds,
    )) == set(provider_ids)
