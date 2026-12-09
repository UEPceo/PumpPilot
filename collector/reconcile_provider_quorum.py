"""Reconcile one provider integrity latch only after confirmed-slot continuity.

The operator must watch both configured providers for several minutes. Every
sample has to move forward, stay within the slot gap, and sit past the
unresolved regression watermark. A single getSlot, a manual hold, or a peer
that is down or itself blocked cannot clear the latch. Nothing here runs
unattended.

Deadlock escape: if BOTH providers latched on slot regressions (each a few
slots behind its own high-water mark), neither can be reconciled under the
normal rule, because the witness must be unblocked. ``--allow-blocked-peer``
lets the witness be blocked too, but only when the witness's own unresolved
alerts are all ``provider_slot_regression`` — a manual hold still refuses.
The full continuity proof still applies to both providers, and the operator
runs the command once per provider to clear both latches.
"""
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
    peer_may_be_blocked: bool = False,
) -> int:
    """Return the safe verified high-water slot or fail closed."""
    if not target_provider_id or not peer_provider_id or target_provider_id == peer_provider_id:
        raise ValueError("providers_must_be_independent")
    if not target_host or not peer_host or target_host.lower() == peer_host.lower():
        raise ValueError("rpc_hosts_must_be_independent")
    if peer_integrity_blocked and not peer_may_be_blocked:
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
    """Never clear a manual integrity hold through slot reconciliation."""
    if not alert_types:
        raise ValueError("unresolved_provider_integrity_alert_missing")
    if any(alert_type != "provider_slot_regression" for alert_type in alert_types):
        raise ValueError("manual_or_unknown_integrity_hold_requires_separate_review")


def regression_watermark(expected_min_slots: list[int]) -> int:
    """The latch stays until every unresolved regression has been passed."""
    if not expected_min_slots:
        raise ValueError("unresolved_provider_integrity_alert_missing")
    if any(isinstance(slot, bool) or not isinstance(slot, int) or slot < 0 for slot in expected_min_slots):
        raise ValueError("regression_watermark_invalid")
    return max(expected_min_slots)


def continuity_sample_plan(observation_minutes: int) -> tuple[int, int]:
    """Return (sample_count, interval_seconds) covering the full window."""
    if isinstance(observation_minutes, bool) or not isinstance(observation_minutes, int):
        raise ValueError("observation_minutes_invalid")
    if not 2 <= observation_minutes <= 15:
        raise ValueError("observation_minutes_out_of_range")
    return observation_minutes * 2 + 1, 30


def validate_slot_continuity(
    samples: list[tuple[int, int]],
    *,
    max_slot_gap: int,
    minimum_samples: int,
    watermark_slot: int,
) -> tuple[int, int]:
    """Return the last confirmed (target, peer) slots after a monotonic window.

    One sample is never evidence. A backwards step, a gap, a stuck feed, or a
    slot that has not yet passed the regression watermark fails closed.
    """
    if isinstance(minimum_samples, bool) or not isinstance(minimum_samples, int) or minimum_samples < 5:
        raise ValueError("slot_continuity_window_too_short")
    if len(samples) < minimum_samples:
        raise ValueError("slot_continuity_window_incomplete")
    if isinstance(max_slot_gap, bool) or not isinstance(max_slot_gap, int) or max_slot_gap < 0:
        raise ValueError("slot_continuity_gap_invalid")
    if isinstance(watermark_slot, bool) or not isinstance(watermark_slot, int) or watermark_slot < 0:
        raise ValueError("slot_continuity_watermark_invalid")
    previous_target = None
    previous_peer = None
    for target_slot, peer_slot in samples:
        if (
            isinstance(target_slot, bool) or isinstance(peer_slot, bool)
            or not isinstance(target_slot, int) or not isinstance(peer_slot, int)
        ):
            raise ValueError("slot_continuity_slot_invalid")
        if target_slot < watermark_slot or peer_slot < watermark_slot:
            raise ValueError("slot_continuity_below_regression_watermark")
        if abs(target_slot - peer_slot) > max_slot_gap:
            raise ValueError("independent_slot_gap_exceeded")
        if previous_target is not None and target_slot < previous_target:
            raise ValueError("target_slot_regressed_during_observation")
        if previous_peer is not None and peer_slot < previous_peer:
            raise ValueError("peer_slot_regressed_during_observation")
        previous_target = target_slot
        previous_peer = peer_slot
    if samples[-1][0] <= samples[0][0] or samples[-1][1] <= samples[0][1]:
        raise ValueError("slot_continuity_did_not_advance")
    return samples[-1]


async def collect_slot_samples(sample_slot, *, sample_count: int, interval_seconds: int, sleep) -> list[tuple[int, int]]:
    """Sample both providers across the window. A failed read aborts the proof."""
    if sample_count < 5 or interval_seconds < 30:
        raise ValueError("slot_continuity_window_too_short")
    samples = []
    for index in range(sample_count):
        if index:
            await sleep(interval_seconds)
        target_slot, peer_slot = await sample_slot()
        if isinstance(target_slot, bool) or isinstance(peer_slot, bool):
            raise ValueError("slot_continuity_slot_invalid")
        if not isinstance(target_slot, int) or not isinstance(peer_slot, int):
            raise ValueError("slot_continuity_slot_invalid")
        samples.append((target_slot, peer_slot))
    return samples


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider-id", required=True, help="Integrity-blocked provider to reconcile")
    parser.add_argument("--max-slot-gap", type=int, default=32)
    parser.add_argument("--max-heartbeat-age-seconds", type=int, default=120)
    parser.add_argument(
        "--observation-minutes", type=int, default=5,
        help="Minutes of monotonic confirmed slots required before the latch can clear",
    )
    parser.add_argument(
        "--allow-blocked-peer", action="store_true",
        help="Allow the witness provider to be integrity-blocked too, only when "
        "its unresolved alerts are all provider_slot_regression. Run once per "
        "provider to clear both latches; the continuity proof still applies.",
    )
    return parser.parse_args()


def endpoint_host(endpoint: str) -> str:
    parsed = urlsplit(endpoint)
    if parsed.scheme != "https" or not parsed.hostname:
        raise ValueError("provider_rpc_must_be_https")
    return parsed.hostname.lower()


async def confirmed_slot(session: aiohttp.ClientSession, endpoint: str) -> int:
    """Read the same commitment the collector uses for its slot high-water."""
    async with session.post(
        endpoint,
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSlot",
            "params": [{"commitment": "confirmed"}],
        },
    ) as response:
        if response.status in (401, 403):
            raise RuntimeError(f"rpc_http_{response.status}_forbidden")
        if response.status != 200:
            raise RuntimeError(f"rpc_http_status_{response.status}")
        payload = await response.json(content_type=None)
    if not isinstance(payload, dict) or payload.get("error"):
        raise RuntimeError("rpc_confirmed_slot_invalid")
    result = payload.get("result")
    if isinstance(result, bool) or not isinstance(result, int):
        raise RuntimeError("rpc_confirmed_slot_invalid")
    slot = int(result)
    if slot < 0:
        raise RuntimeError("rpc_confirmed_slot_negative")
    return slot


async def _load_and_require_live_pair(
    conn, target_id: str, peer_id: str, max_age_seconds: int,
    allow_blocked_peer: bool = False,
) -> None:
    feeds = await conn.fetch(
        """SELECT provider_id,enabled,connected,integrity_blocked,last_heartbeat_at
           FROM collector_feeds WHERE provider_id=ANY($1::text[])""",
        [target_id, peer_id],
    )
    require_live_pair(
        {row["provider_id"]: row for row in feeds},
        target_id, peer_id, datetime.now(timezone.utc), max_age_seconds,
        allow_blocked_peer=allow_blocked_peer,
    )


async def _require_peer_regression_only(conn, peer_id: str) -> None:
    """When the witness is itself blocked, its latch must be slot-regression-only.

    A manual hold on the witness refuses, exactly as it does for the target.
    Callers only invoke this when the witness is actually blocked.
    """
    peer_alerts = await conn.fetch(
        """SELECT alert_type FROM collector_integrity_alerts
           WHERE provider_id=$1 AND resolved_at IS NULL""",
        peer_id,
    )
    validate_unresolved_alert_types([row["alert_type"] for row in peer_alerts])


def require_live_pair(
    feed_by_id: dict, target_id: str, peer_id: str, now: datetime,
    max_age_seconds: int, allow_blocked_peer: bool = False,
) -> None:
    """Both providers must be enabled, connected and fresh. Only the target may be blocked.

    With allow_blocked_peer the witness may also be blocked (the deadlock
    escape); the witness must still be enabled, connected and fresh, and its
    own unresolved alerts must be slot-regression-only (checked separately).
    """
    if set(feed_by_id) != {target_id, peer_id}:
        raise ValueError("configured_provider_feed_missing")
    target_feed = feed_by_id[target_id]
    peer_feed = feed_by_id[peer_id]
    if not target_feed["enabled"] or not target_feed["connected"]:
        raise ValueError("target_provider_not_enabled_and_connected")
    if not target_feed["integrity_blocked"]:
        raise ValueError("target_provider_is_not_integrity_blocked")
    if (
        not peer_feed["enabled"] or not peer_feed["connected"]
        or (peer_feed["integrity_blocked"] and not allow_blocked_peer)
    ):
        raise ValueError("independent_provider_not_healthy")
    for provider_id, feed in feed_by_id.items():
        heartbeat = feed["last_heartbeat_at"]
        if heartbeat is None or now - heartbeat > timedelta(seconds=max_age_seconds):
            raise ValueError(f"provider_heartbeat_stale:{provider_id}")


async def main() -> None:
    args = parse_args()
    try:
        sample_count, sample_interval = continuity_sample_plan(args.observation_minutes)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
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

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, command_timeout=20)
    try:
        async with pool.acquire() as conn:
            # Refuse before the observation window when the peer cannot be a witness.
            try:
                await _load_and_require_live_pair(
                    conn, target["provider_id"], peer["provider_id"],
                    args.max_heartbeat_age_seconds,
                    allow_blocked_peer=args.allow_blocked_peer,
                )
                if args.allow_blocked_peer:
                    peer_blocked = await conn.fetchval(
                        "SELECT integrity_blocked FROM collector_feeds WHERE provider_id=$1",
                        peer["provider_id"],
                    )
                    if peer_blocked:
                        await _require_peer_regression_only(conn, peer["provider_id"])
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async def sample_slot():
                return await asyncio.gather(
                    confirmed_slot(session, target["endpoint"]),
                    confirmed_slot(session, peer["endpoint"]),
                )

            samples = await collect_slot_samples(
                sample_slot, sample_count=sample_count,
                interval_seconds=sample_interval, sleep=asyncio.sleep,
            )

        async with pool.acquire() as conn:
            try:
                await _load_and_require_live_pair(
                    conn, target["provider_id"], peer["provider_id"],
                    args.max_heartbeat_age_seconds,
                    allow_blocked_peer=args.allow_blocked_peer,
                )
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
            alerts = await conn.fetch(
                """SELECT alert_type,expected_min_slot FROM collector_integrity_alerts
                   WHERE provider_id=$1 AND resolved_at IS NULL""",
                target["provider_id"],
            )
            try:
                validate_unresolved_alert_types([row["alert_type"] for row in alerts])
                watermark = regression_watermark([int(row["expected_min_slot"]) for row in alerts])
                target_slot, peer_slot = validate_slot_continuity(
                    samples, max_slot_gap=args.max_slot_gap,
                    minimum_samples=sample_count, watermark_slot=watermark,
                )
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc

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
            # Compare confirmed samples with the regression watermark, not with
            # the moving notification tip. A live confirmed tip is ahead of any
            # earlier sample and must not make a recovered provider unresolvable.
            peer_blocked = await conn.fetchval(
                "SELECT integrity_blocked FROM collector_feeds WHERE provider_id=$1",
                peer["provider_id"],
            )
            try:
                validate_reconciliation(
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
                    high_water_slot=watermark,
                    peer_high_water_slot=watermark,
                    peer_last_observed_slot=(
                        int(peer_checkpoint["last_observed_slot"])
                        if peer_checkpoint["last_observed_slot"] is not None else None
                    ),
                    peer_integrity_blocked=bool(peer_blocked),
                    peer_may_be_blocked=args.allow_blocked_peer,
                    max_slot_gap=args.max_slot_gap,
                )
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
            verified_slot = target_slot
            now = datetime.now(timezone.utc)
            evidence = {
                "kind": "confirmed_slot_continuity_integrity_reconciliation",
                "target_provider_id": target["provider_id"],
                "target_rpc_host": target["host"],
                "target_confirmed_slot_first": samples[0][0],
                "target_confirmed_slot_last": target_slot,
                "independent_provider_id": peer["provider_id"],
                "independent_rpc_host": peer["host"],
                "independent_confirmed_slot_first": samples[0][1],
                "independent_confirmed_slot_last": peer_slot,
                "sample_count": len(samples),
                "observation_minutes": args.observation_minutes,
                "regression_watermark_slot": watermark,
                "verified_slot": verified_slot,
                "max_slot_gap": max(abs(left - right) for left, right in samples),
                "commitment": "confirmed",
                "allow_blocked_peer": args.allow_blocked_peer,
                "independent_provider_blocked_at_reconciliation": bool(peer_blocked),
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
                if locked is None or locked["last_observed_slot"] is None:
                    raise SystemExit("target_provider_checkpoint_missing_during_commit")
                if int(locked["last_observed_slot"]) < watermark:
                    raise SystemExit("target_provider_regressed_below_watermark_during_commit")
                peer_unusable = await conn.fetchval(
                    """SELECT NOT enabled OR NOT connected
                       FROM collector_feeds WHERE provider_id=$1""",
                    peer["provider_id"],
                ) if args.allow_blocked_peer else await conn.fetchval(
                    """SELECT NOT enabled OR NOT connected OR integrity_blocked
                       FROM collector_feeds WHERE provider_id=$1""",
                    peer["provider_id"],
                )
                if peer_unusable is not False:
                    raise SystemExit("independent_provider_not_healthy")
                if args.allow_blocked_peer:
                    # Re-check the witness latch at commit time: if it is still
                    # blocked, its alerts must still be slot-regression-only.
                    commit_peer_blocked = await conn.fetchval(
                        "SELECT integrity_blocked FROM collector_feeds WHERE provider_id=$1",
                        peer["provider_id"],
                    )
                    if commit_peer_blocked:
                        commit_peer_alerts = await conn.fetch(
                            """SELECT alert_type FROM collector_integrity_alerts
                               WHERE provider_id=$1 AND resolved_at IS NULL FOR UPDATE""",
                            peer["provider_id"],
                        )
                        try:
                            validate_unresolved_alert_types(
                                [row["alert_type"] for row in commit_peer_alerts]
                            )
                        except ValueError as exc:
                            raise SystemExit(str(exc)) from exc
                blocked = await conn.fetchval(
                    "SELECT integrity_blocked FROM collector_feeds WHERE provider_id=$1 FOR UPDATE",
                    target["provider_id"],
                )
                if not blocked:
                    raise SystemExit("target_integrity_latch_already_cleared")
                unresolved_alerts = await conn.fetch(
                    """SELECT alert_type,expected_min_slot FROM collector_integrity_alerts
                       WHERE provider_id=$1 AND resolved_at IS NULL
                       FOR UPDATE""",
                    target["provider_id"],
                )
                try:
                    validate_unresolved_alert_types([row["alert_type"] for row in unresolved_alerts])
                    commit_watermark = regression_watermark(
                        [int(row["expected_min_slot"]) for row in unresolved_alerts]
                    )
                except ValueError as exc:
                    raise SystemExit(str(exc)) from exc
                if commit_watermark != watermark or target_slot < commit_watermark:
                    raise SystemExit("regression_watermark_changed_during_observation")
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
            "target_confirmed_slot_last": target_slot,
            "independent_confirmed_slot_last": peer_slot,
            "observation_minutes": args.observation_minutes,
            "sample_count": len(samples),
            "regression_watermark_slot": watermark,
            "verified_slot": verified_slot,
            "commitment": "confirmed",
            "allow_blocked_peer": args.allow_blocked_peer,
            "evidence_sha256": evidence_hash,
            "signing_enabled": False,
            "auto_unblocked": False,
        }, sort_keys=True))
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
