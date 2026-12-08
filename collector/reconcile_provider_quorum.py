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
    if parsed.scheme != "https" or not parsed.hostname:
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
    result = payload.get("result") if isinstance(payload, dict) else None
    if payload.get("error") if isinstance(payload, dict) else True:
        raise RuntimeError("rpc_finalized_slot_invalid")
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
    for label in ("A", "B"):
        provider_id = os.getenv(f"SOLANA_PROVIDER_{label}_ID", "").strip()
        endpoint = os.getenv(f"SOLANA_PROVIDER_{label}_HTTP", "").strip()
        if not provider_id or not endpoint:
            raise SystemExit(f"SOLANA_PROVIDER_{label}_ID and HTTP are required")
        try:
            host = endpoint_host(endpoint)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
        providers.append({"provider_id": provider_id, "endpoint": endpoint, "host": host})
    if providers[0]["provider_id"] == providers[1]["provider_id"]:
        raise SystemExit("provider_ids_must_be_distinct")
    if providers[0]["host"] == providers[1]["host"]:
        raise SystemExit("provider_rpc_hosts_must_be_distinct")

    target = next((p for p in providers if p["provider_id"] == args.provider_id), None)
    if target is None:
        raise SystemExit("target_provider_not_in_configured_independent_pair")
    peer = next(p for p in providers if p["provider_id"] != args.provider_id)

    timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        target_slot, peer_slot = await asyncio.gather(
            finalized_slot(session, target["endpoint"]),
            finalized_slot(session, peer["endpoint"]),
        )

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, command_timeout=20)
    try:
        async with pool.acquire() as conn:
            feeds = await conn.fetch(
                """SELECT provider_id,enabled,connected,integrity_blocked,last_heartbeat_at
                   FROM collector_feeds WHERE provider_id=ANY($1::text[])""",
                [target["provider_id"], peer["provider_id"]],
            )
            feed_by_id = {row["provider_id"]: row for row in feeds}
            if set(feed_by_id) != {target["provider_id"], peer["provider_id"]}:
                raise SystemExit("configured_provider_feed_missing")
            target_feed = feed_by_id[target["provider_id"]]
            peer_feed = feed_by_id[peer["provider_id"]]
            if not target_feed["enabled"] or not target_feed["connected"]:
                raise SystemExit("target_provider_not_enabled_and_connected")
            if not target_feed["integrity_blocked"]:
                raise SystemExit("target_provider_is_not_integrity_blocked")
            if not peer_feed["enabled"] or not peer_feed["connected"] or peer_feed["integrity_blocked"]:
                raise SystemExit("independent_provider_not_healthy")
            now = datetime.now(timezone.utc)
            for provider_id, feed in feed_by_id.items():
                heartbeat = feed["last_heartbeat_at"]
                if heartbeat is None or now - heartbeat > timedelta(seconds=args.max_heartbeat_age_seconds):
                    raise SystemExit(f"provider_heartbeat_stale:{provider_id}")

            checkpoints = await conn.fetch(
                """SELECT provider_id,latest_seen_slot,last_observed_slot
                   FROM collector_provider_checkpoints
                   WHERE provider_id=ANY($1::text[])""",
                [target["provider_id"], peer["provider_id"]],
            )
            checkpoint_by_id = {row["provider_id"]: row for row in checkpoints}
            if set(checkpoint_by_id) != {target["provider_id"], peer["provider_id"]}:
                raise SystemExit("provider_checkpoint_missing")
            target_checkpoint = checkpoint_by_id[target["provider_id"]]
            peer_checkpoint = checkpoint_by_id[peer["provider_id"]]
            high_water = int(target_checkpoint["latest_seen_slot"])
            peer_high_water = int(peer_checkpoint["latest_seen_slot"])
            # Both RPCs must independently be at or beyond the blocked provider's
            # high-water mark. The peer's own high-water is reported but is not used
            # to force the slower provider to chase a moving tip.
            verified_slot = validate_reconciliation(
                target_provider_id=target["provider_id"],
                target_host=target["host"],
                target_slot=target_slot,
                target_last_observed_slot=(
                    int(target_checkpoint["last_observed_slot"])
                    if target_checkpoint["last_observed_slot"] is not None else None
                ),
                peer_provider_id=peer["provider_id"],
                peer_host=peer["host"],
                peer_slot=peer_slot,
                high_water_slot=high_water,
                peer_high_water_slot=peer_high_water,
                peer_last_observed_slot=(
                    int(peer_checkpoint["last_observed_slot"])
                    if peer_checkpoint["last_observed_slot"] is not None else None
                ),
                peer_integrity_blocked=bool(peer_feed["integrity_blocked"]),
                max_slot_gap=args.max_slot_gap,
            )
            evidence = {
                "kind": "dual_rpc_finalized_slot_integrity_reconciliation",
                "target_provider_id": target["provider_id"],
                "target_rpc_host": target["host"],
                "target_finalized_slot": target_slot,
                "target_latest_seen_slot": high_water,
                "target_last_observed_slot": target_checkpoint["last_observed_slot"],
                "independent_provider_id": peer["provider_id"],
                "independent_rpc_host": peer["host"],
                "independent_finalized_slot": peer_slot,
                "independent_latest_seen_slot": peer_high_water,
                "verified_slot": verified_slot,
                "slot_gap": abs(target_slot - peer_slot),
                "commitment": "finalized",
                "verified_at": now.isoformat(),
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
                if locked is None or int(locked["latest_seen_slot"]) != high_water:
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
            "independent_provider_id": peer["provider_id"],
            "target_finalized_slot": target_slot,
            "independent_finalized_slot": peer_slot,
            "verified_slot": verified_slot,
            "slot_gap": abs(target_slot - peer_slot),
            "evidence_sha256": evidence_hash,
            "signing_enabled": False,
        }, sort_keys=True))
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
