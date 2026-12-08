"""Shared 2-of-3 health helpers for the three configured Solana RPC providers."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Mapping, Sequence


def configured_provider_ids(environ: Mapping[str, str] | None = None) -> tuple[str, ...]:
    env = os.environ if environ is None else environ
    ids = tuple(str(env.get(f"SOLANA_PROVIDER_{suffix}_ID", "")).strip()
                for suffix in ("A", "B", "C"))
    if any(not value for value in ids) or len(set(ids)) != 3:
        return ()
    return ids


def provider_quorum_healthy(
    feeds: Sequence[Mapping],
    provider_ids: Sequence[str],
    *,
    now: datetime | None = None,
    max_age_seconds: int = 30,
) -> bool:
    """Require two fresh, connected and integrity-clear feeds among exactly three configured IDs."""
    if len(provider_ids) != 3 or len(set(provider_ids)) != 3:
        return False
    by_id = {row["provider_id"]: row for row in feeds if row["provider_id"] in set(provider_ids)}
    if set(by_id) != set(provider_ids):
        return False
    current = now or datetime.now(timezone.utc)
    max_age = timedelta(seconds=max_age_seconds)
    healthy = 0
    for row in by_id.values():
        heartbeat = row["last_heartbeat_at"]
        if (
            row["connected"] is not True
            or row.get("enabled", True) is not True
            or row["integrity_blocked"] is not False
            or not isinstance(heartbeat, datetime)
            or heartbeat.tzinfo is None
        ):
            continue
        age = current - heartbeat
        if age >= timedelta(seconds=-30) and age <= max_age:
            healthy += 1
    return healthy >= 2


# Backward-compatible import alias; semantics are now explicitly 2-of-3.
provider_pair_healthy = provider_quorum_healthy
