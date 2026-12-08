"""Shared helpers for the exact two-provider Solana quorum configured at runtime."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Mapping, Sequence


def configured_provider_ids(environ: Mapping[str, str] | None = None) -> tuple[str, str] | tuple[()]:
    env = os.environ if environ is None else environ
    provider_a = str(env.get("SOLANA_PROVIDER_A_ID", "")).strip()
    provider_b = str(env.get("SOLANA_PROVIDER_B_ID", "")).strip()
    if not provider_a or not provider_b or provider_a == provider_b:
        return ()
    return (provider_a, provider_b)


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
    if {row.get("provider_id") for row in feeds} != set(provider_ids):
        return False
    current = now or datetime.now(timezone.utc)
    max_age = timedelta(seconds=max_age_seconds)
    for row in feeds:
        heartbeat = row.get("last_heartbeat_at")
        if (
            row.get("connected") is not True
            or row.get("integrity_blocked") is not False
            or not isinstance(heartbeat, datetime)
            or heartbeat.tzinfo is None
        ):
            return False
        age = current - heartbeat
        if age < timedelta(seconds=-30) or age > max_age:
            return False
    return True
