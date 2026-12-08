"""Reconcile one provider integrity latch only after independent finalized-slot quorum."""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import aiohttp
import asyncpg


def validate_reconciliation(
    *,
    target_provider_id: str,
    target_host: str,
    target_slot: int,
    target_last_observed_slot: int | None,
    peer_provider_id: str,
    peer_host: str,
    peer_slot: int,
    high_water_slot: int,
    peer_high_water_slot: int,
    peer_last_observed_slot: int | None,
    peer_integrity_blocked: bool,
    max_slot_gap: int = 32,
) -> int:
    """Return the safe verified high-water slot or fail closed."""
    if not target_provider_id or not peer_provider_id or target_provider_id == peer_provider_id:
        raise ValueError("providers_must_be_independent")
    if not target_host or not peer_host or target_host.lower() == peer_host.lower():
        raise ValueError("rpc_hosts_must_be_independent")
    if peer_integrity_blocked:
        raise ValueError("independent_provider_integrity_blocked")
    if target_slot < high_water_slot or peer_slot < max(high_water_slot, peer_high_water_slot):
        raise ValueError("independent_finalized_slots_below_provider_high_water")
    if abs(target_slot - peer_slot) > max_slot_gap:
        raise ValueError("independent_finalized_slot_gap_exceeded")
    if target_last_observed_slot is None or target_last_observed_slot < high_water_slot:
        raise ValueError("target_provider_has_not_observed_its_high_water_slot")
    if peer_last_observed_slot is None or peer_last_observed_slot < peer_high_water_slot:
        raise ValueError("independent_provider_has_not_observed_its_high_water_slot")
    return high_water_slot


def validate_three_provider_reconciliation(
    *,
    target: dict,
    peers: list[dict],
    max_slot_gap: int = 32,
) -> int:
    """Reconcile a blocked provider only when both other providers corroborate it."""
    if len(peers) != 2:
        raise ValueError("two_independent_reconciliation_peers_required")
    for peer in peers:
        validate_reconciliation(
            target_provider_id=target["provider_id"],
            target_host=target["host"],
            target_slot=target["slot"],
            target_last_observed_slot=target["last_observed_slot"],
            peer_provider_id=peer["provider_id"],
            peer_host=peer["host"],
            peer_slot=peer["slot"],
            high_water_slot=target["high_water_slot"],
            peer_high_water_slot=peer["high_water_slot"],
            peer_last_observed_slot=peer["last_observed_slot"],
            peer_integrity_blocked=peer["integrity_blocked"],
            max_slot_gap=max_slot_gap,
        )
    if abs(peers[0]["slot"] - peers[1]["slot"]) > max_slot_gap:
        raise ValueError("independent_provider_pair_slot_gap_exceeded")
    return target["high_water_slot"]


def validate_unresolved_alert_types(alert_types: list[str]) -> None:
    """Never clear a manual integrity hold through automatic slot reconciliation."""
    if not alert_types:
        raise ValueError("unresolved_provider_integrity_alert_missing")
    if any(alert_type != "provider_slot_regression" for alert_type in alert_types):
        raise ValueError("manual_or_unknown_integrity_hold_requires_separate_review")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider-id", required=True, help="Integrity-blocked provider to reconcile")
    parser.add_argument("--max-slot-gap", type=int, default=32)
    parser.add_argument("--max-heartbeat-age-seconds", type=int, default=120)
    return parser.parse_args()


def endpoint_host(endpoint: str) -> str:
    parsed = urlsplit(endpoint)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        raise ValueError("provider_rpc_must_be_https")
    return parsed.hostname.lower()


async def finalized_slot(session: aiohttp.ClientSession, endpoint: str) -> int:
    async with session.post(
        endpoint,
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSlot",
            "params": [{"commitment": "finalized"}],
        },
    ) as response:
        if response.status != 200:
            raise RuntimeError(f"rpc_http_status_{response.status}")
        payload = await response.json(content_type=None)
    if not isinstance(payload, dict) or payload.get("error"):
        raise RuntimeError("rpc_finalized_slot_invalid")
    result = payload.get("result")
    if isinstance(result, bool) or not isinstance(result, int):
        raise RuntimeError("rpc_finalized_slot_invalid")
    slot = int(result)
    if slot < 0:
        raise RuntimeError("rpc_finalized_slot_negative")
    return slot


async def main() -> None:
    args = parse_args()
    if not 0 <= args.max_slot_gap <= 256 or not 30 <= args.max_heartbeat_age_seconds <= 600:
        raise SystemExit("invalid_quorum_thresholds")
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("DATABASE_URL is required")

    providers = []
    for label in ("A", "B", "C"):
        provider_id = os.getenv(f"SOLANA_PROVIDER_{label}_ID", "").strip()
        endpoint = os.getenv(f"SOLANA_PROVIDER_{label}_HTTP", "").strip()
        if not provider_id or not endpoint:
            raise SystemExit(f"SOLANA_PROVIDER_{label}_ID and HTTP are required")
        try:
            host = endpoint_host(endpoint)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
        providers.append({"provider_id": provider_id, "endpoint": endpoint, "host": host})
    if len({p["provider_id"] for p in providers}) != 3:
        raise SystemExit("three_provider_ids_must_be_distinct")
    if len({p["host"] for p in providers}) != 3:
        raise SystemExit("three_provider_rpc_hosts_must_be_distinct")

    target = next((p for p in providers if p["provider_id"] == args.provider_id), None)
    if target is None:
        raise SystemExit("target_provider_not_in_configured_three_provider_set")
    peers = [p for p in providers if p["provider_id"] != args.provider_id]

    timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        slots = await asyncio.gather(
            *(finalized_slot(session, provider["endpoint"]) for provider in [target, *peers]),
            return_exceptions=True,
        )
    if any(isinstance(slot, Exception) for slot in slots):
        raise SystemExit("one_or_more_finalized_slot_reads_failed")
    target["slot"] = slots[0]
    for peer, slot in zip(peers, slots[1:]):
        peer["slot"] = slot

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, command_timeout=20)
    try:
        provider_ids = [provider["provider_id"] for provider in [target, *peers]]
        async with pool.acquire() as conn:
            feeds = await conn.fetch(
                """SELECT provider_id,enabled,connected,integrity_blocked,last_heartbeat_at
                   FROM collector_feeds WHERE provider_id=ANY($1::text[])""",
                provider_ids,
            )
            feed_by_id = {row["provider_id"]: row for row in feeds}
            if set(feed_by_id) != set(provider_ids):
                raise SystemExit("configured_provider_feed_missing")
            target_feed = feed_by_id[target["provider_id"]]
            if not target_feed["enabled"] or not target_feed["connected"]:
                raise SystemExit("target_provider_not_enabled_and_connected")
            if not target_feed["integrity_blocked"]:
                raise SystemExit("target_provider_is_not_integrity_blocked")

            now = datetime.now(timezone.utc)
            for peer in peers:
                feed = feed_by_id[peer["provider_id"]]
                if not feed["enabled"] or not feed["connected"] or feed["integrity_blocked"]:
                    raise SystemExit(f"independent_provider_not_healthy:{peer['provider_id']}")
            for provider_id, feed in feed_by_id.items():
                heartbeat = feed["last_heartbeat_at"]
                if heartbeat is None or now - heartbeat > timedelta(seconds=args.max_heartbeat_age_seconds):
                    raise SystemExit(f"provider_heartbeat_stale:{provider_id}")

            checkpoints = await conn.fetch(
                """SELECT provider_id,latest_seen_slot,last_observed_slot
                   FROM collector_provider_checkpoints
                   WHERE provider_id=ANY($1::text[])""",
                provider_ids,
            )
            checkpoint_by_id = {row["provider_id"]: row for row in checkpoints}
            if set(checkpoint_by_id) != set(provider_ids):
                raise SystemExit("provider_checkpoint_missing")
            target_checkpoint = checkpoint_by_id[target["provider_id"]]
            target["high_water_slot"] = int(target_checkpoint["latest_seen_slot"])
            target["last_observed_slot"] = (
                int(target_checkpoint["last_observed_slot"])
                if target_checkpoint["last_observed_slot"] is not None else None
            )
            for peer in peers:
                checkpoint = checkpoint_by_id[peer["provider_id"]]
                peer["high_water_slot"] = int(checkpoint["latest_seen_slot"])
                peer["last_observed_slot"] = (
                    int(checkpoint["last_observed_slot"])
                    if checkpoint["last_observed_slot"] is not None else None
                )
                peer["integrity_blocked"] = bool(feed_by_id[peer["provider_id"]]["integrity_blocked"])

            try:
                verified_slot = validate_three_provider_reconciliation(
                    target=target, peers=peers, max_slot_gap=args.max_slot_gap,
                )
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc

            evidence = {
                "kind": "three_rpc_2_of_3_finalized_slot_integrity_reconciliation",
                "target_provider": {
                    "provider_id": target["provider_id"], "rpc_host": target["host"],
                    "finalized_slot": target["slot"], "latest_seen_slot": target["high_water_slot"],
                    "last_observed_slot": target["last_observed_slot"],
                },
                "independent_providers": [{
                    "provider_id": peer["provider_id"], "rpc_host": peer["host"],
                    "finalized_slot": peer["slot"], "latest_seen_slot": peer["high_water_slot"],
                    "last_observed_slot": peer["last_observed_slot"],
                } for peer in peers],
                "verified_slot": verified_slot,
                "peer_slot_gap": abs(peers[0]["slot"] - peers[1]["slot"]),
                "target_peer_slot_gaps": [abs(target["slot"] - peer["slot"]) for peer in peers],
                "commitment": "finalized", "verified_at": now.isoformat(),
            }
            evidence_json = json.dumps(evidence, sort_keys=True, separators=(",", ":"), default=str)
            evidence_hash = hashlib.sha256(evidence_json.encode("utf-8")).hexdigest()
            evidence_reference = f"sha256:{evidence_hash};{evidence_json}"
            if len(evidence_reference) > 1024:
                raise SystemExit("integrity_evidence_reference_too_long")

            async with conn.transaction():
                locked = await conn.fetchrow(
                    """SELECT latest_seen_slot,last_observed_slot
                       FROM collector_provider_checkpoints
                       WHERE provider_id=$1 FOR UPDATE""",
                    target["provider_id"],
                )
                if locked is None or int(locked["latest_seen_slot"]) != target["high_water_slot"]:
                    raise SystemExit("target_high_water_changed_during_verification")
                current_slot = locked["last_observed_slot"]
                if current_slot is None or int(current_slot) < verified_slot:
                    raise SystemExit("target_provider_no_longer_at_verified_slot")
                blocked = await conn.fetchval(
                    "SELECT integrity_blocked FROM collector_feeds WHERE provider_id=$1 FOR UPDATE",
                    target["provider_id"],
                )
                if not blocked:
                    raise SystemExit("target_integrity_latch_already_cleared")
                unresolved_alerts = await conn.fetch(
                    """SELECT alert_type FROM collector_integrity_alerts
                       WHERE provider_id=$1 AND resolved_at IS NULL
                       FOR UPDATE""",
                    target["provider_id"],
                )
                try:
                    validate_unresolved_alert_types([row["alert_type"] for row in unresolved_alerts])
                except ValueError as exc:
                    raise SystemExit(str(exc)) from exc
                await conn.execute(
                    """UPDATE collector_provider_checkpoints SET
                       last_reconciled_slot=$2,updated_at=now() WHERE provider_id=$1""",
                    target["provider_id"], verified_slot,
                )
                await conn.execute(
                    """UPDATE collector_feeds SET integrity_blocked=FALSE,
                       last_error=CASE WHEN connected THEN NULL ELSE last_error END,
                       updated_at=now() WHERE provider_id=$1""",
                    target["provider_id"],
                )
                await conn.execute(
                    """UPDATE collector_integrity_alerts SET resolved_at=now(),
                       evidence_reference=$2
                       WHERE provider_id=$1 AND alert_type='provider_slot_regression'
                         AND resolved_at IS NULL""",
                    target["provider_id"], evidence_reference,
                )
        print(json.dumps({
            "status": "provider_integrity_reconciled",
            "target_provider_id": target["provider_id"],
            "independent_provider_ids": [peer["provider_id"] for peer in peers],
            "target_finalized_slot": target["slot"],
            "independent_finalized_slots": [peer["slot"] for peer in peers],
            "verified_slot": verified_slot,
            "peer_slot_gap": abs(peers[0]["slot"] - peers[1]["slot"]),
            "evidence_sha256": evidence_hash, "signing_enabled": False,
        }, sort_keys=True))
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
