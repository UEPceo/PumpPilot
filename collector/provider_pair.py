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


# A/B slot dispersion bound for pair health (2026-12-19): two fresh
# heartbeats 100 slots apart are not a coherent pair, however recent
# each timestamp is. Same 32-slot agreement bar as the rest of the
# collector; heartbeat age bound unchanged (30 s default).
MAX_PAIR_SLOT_DISPERSION = 32


def pair_slot_dispersion(feeds: Sequence[Mapping],
                         provider_ids: Sequence[str]) -> int | None:
    """|last_slot A - last_slot B|, or None when unprovable."""
    slots = {}
    for row in feeds:
        row = dict(row) if not isinstance(row, dict) else row
        if row.get("provider_id") in set(provider_ids):
            slots[row["provider_id"]] = row.get("last_slot")
    if set(slots) != set(provider_ids) or len(provider_ids) != 2:
        return None
    values = [slots[provider_id] for provider_id in provider_ids]
    if any(not isinstance(v, int) or isinstance(v, bool) or v <= 0
           for v in values):
        return None
    return abs(values[0] - values[1])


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
    # Pair dispersion: when both configured rows are present, slots
    # must be provable and within 32, else neither side counts as a
    # healthy pair member (fail-closed).
    present = {dict(row).get("provider_id") if not isinstance(row, dict)
               else row.get("provider_id") for row in feeds}
    if len(provider_ids) == 2 and set(provider_ids) <= present:
        dispersion = pair_slot_dispersion(feeds, provider_ids)
        if dispersion is None or dispersion > MAX_PAIR_SLOT_DISPERSION:
            return ()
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


def configured_holder_providers(environ: Mapping[str, str] | None = None) -> tuple[tuple[str, str, str], ...]:
    """External holder-sample providers: Alchemy (C) + Helius (D).

    Returns ``((provider_id, http_url, kind), ...)`` for the providers that
    are fully configured, in C-then-D order. ``kind`` is ``"alchemy"`` for
    C and ``"helius"`` for D and selects the budget unit (CU vs credits).
    Fail-closed per provider: missing/empty id, missing or non-HTTPS URL,
    or an id colliding with the A/B pair or the other holder provider all
    drop that provider. Callers must require exactly two entries; a single
    configured provider is a named gap, never a silent fallback.
    """
    env = os.environ if environ is None else environ
    pair_ids = set(configured_provider_ids(environ))
    providers: list[tuple[str, str, str]] = []
    seen: set[str] = set()
    d_kind = str(env.get("SOLANA_PROVIDER_D_KIND", "helius")).strip().lower()
    if d_kind not in ("helius", "ankr", "solanatracker", "orbitflare"):
        d_kind = "helius"
    for suffix, kind in (("C", "alchemy"), ("D", d_kind)):
        provider_id = str(env.get(f"SOLANA_PROVIDER_{suffix}_ID", "")).strip()
        http_url = str(env.get(f"SOLANA_PROVIDER_{suffix}_HTTP", "")).strip()
        if not provider_id or not http_url or not http_url.startswith("https://"):
            continue
        if provider_id in pair_ids or provider_id in seen:
            continue
        seen.add(provider_id)
        providers.append((provider_id, http_url, kind))
    return tuple(providers)


def configured_holder_provider_ids(environ: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """Holder provider ids from ids alone (API service holds no RPC URLs).

    The API only needs to know which persisted holder rows form the dual
    sample; URLs/keys stay on the collector. Returns the C and D ids that
    are set and do not collide with the A/B pair, C first.
    """
    env = os.environ if environ is None else environ
    pair_ids = set(configured_provider_ids(environ))
    ids: list[str] = []
    for suffix in ("C", "D"):
        provider_id = str(env.get(f"SOLANA_PROVIDER_{suffix}_ID", "")).strip()
        if provider_id and provider_id not in pair_ids and provider_id not in ids:
            ids.append(provider_id)
    return tuple(ids)


def holder_provider_gap_reasons(environ: Mapping[str, str] | None = None) -> list[dict]:
    """Named gaps for holder providers that are not fully configured."""
    env = os.environ if environ is None else environ
    configured = {kind for _pid, _url, kind in configured_holder_providers(environ)}
    reasons = []
    d_kind = str(env.get("SOLANA_PROVIDER_D_KIND", "helius")).strip().lower()
    if d_kind not in ("helius", "ankr", "solanatracker", "orbitflare"):
        d_kind = "helius"
    for suffix, kind in (("C", "alchemy"), ("D", d_kind)):
        if kind in configured:
            continue
        provider_id = str(env.get(f"SOLANA_PROVIDER_{suffix}_ID", "")).strip() or kind
        reasons.append({
            "provider_id": provider_id,
            "reason": f"holder_provider_not_configured:{kind}",
        })
    return reasons
