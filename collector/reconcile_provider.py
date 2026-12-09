"""Operator-confirmed provider reconciliation. Never run without independent backfill evidence."""
from __future__ import annotations

import argparse
import asyncio
import os

import asyncpg


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider-id", required=True)
    parser.add_argument("--verified-slot", required=True, type=int)
    parser.add_argument("--evidence-reference", required=True,
                        help="Immutable ticket, object-store URI or audit reference for independent backfill proof")
    return parser.parse_args()


def require_no_manual_hold(alert_types: list[str]) -> None:
    """Refuse when any unresolved alert is not a slot regression.

    A manual_integrity_hold (or any unknown alert type) must never be
    cleared by this manual path: it needs separate operator review, exactly
    as the quorum tool refuses it. An empty list is allowed here -- a
    blocked provider with no unresolved alerts is still the operator's
    explicit, evidence-backed call -- but any non-regression alert refuses.
    """
    if any(alert_type != "provider_slot_regression" for alert_type in alert_types):
        raise ValueError("manual_or_unknown_integrity_hold_requires_separate_review")


async def main():
    args = parse_args()
    evidence = args.evidence_reference.strip()
    if args.verified_slot < 0 or not evidence or len(evidence) > 1024:
        raise SystemExit("invalid reconciliation evidence or slot")
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    conn = await asyncpg.connect(database_url, command_timeout=20)
    try:
        async with conn.transaction():
            checkpoint = await conn.fetchrow(
                """SELECT latest_seen_slot,last_observed_slot FROM collector_provider_checkpoints
                   WHERE provider_id=$1 FOR UPDATE""", args.provider_id
            )
            if checkpoint is None:
                raise SystemExit("unknown provider checkpoint")
            high_water = int(checkpoint["latest_seen_slot"])
            current_slot = checkpoint["last_observed_slot"]
            if current_slot is None or int(current_slot) < max(high_water, args.verified_slot):
                raise SystemExit(
                    f"provider has not caught up to required verified slot {max(high_water, args.verified_slot)}; observed={current_slot}"
                )
            if args.verified_slot < high_water:
                raise SystemExit(
                    f"verified slot {args.verified_slot} is below required high-water slot {high_water}"
                )
            blocked = await conn.fetchval(
                "SELECT integrity_blocked FROM collector_feeds WHERE provider_id=$1 FOR UPDATE",
                args.provider_id,
            )
            if not blocked:
                raise SystemExit("provider is not integrity-blocked; no change made")
            unresolved_alerts = await conn.fetch(
                """SELECT alert_type FROM collector_integrity_alerts
                   WHERE provider_id=$1 AND resolved_at IS NULL FOR UPDATE""",
                args.provider_id,
            )
            try:
                require_no_manual_hold([row["alert_type"] for row in unresolved_alerts])
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
            await conn.execute(
                """UPDATE collector_provider_checkpoints SET
                   last_reconciled_slot=$2, updated_at=now() WHERE provider_id=$1""",
                args.provider_id, args.verified_slot,
            )
            await conn.execute(
                """UPDATE collector_feeds SET integrity_blocked=FALSE,
                   last_error=CASE WHEN connected THEN NULL ELSE last_error END,
                   updated_at=now() WHERE provider_id=$1""",
                args.provider_id,
            )
            await conn.execute(
                """UPDATE collector_integrity_alerts SET resolved_at=now(),
                   evidence_reference=$2
                   WHERE provider_id=$1 AND alert_type='provider_slot_regression'
                     AND resolved_at IS NULL""",
                args.provider_id, evidence,
            )
        print(f"reconciled provider={args.provider_id} verified_slot={args.verified_slot}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
