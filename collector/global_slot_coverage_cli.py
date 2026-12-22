"""One-shot operator CLI for bounded finalized Pump slot verification.

Read-only by default. --persist writes evidence; --advance-checkpoint is a
separate explicit action and still requires an already trusted anchor.
Nothing is scheduled or enabled by the collector worker.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

import asyncpg

from .database_url_guard import validated_database_url
from .global_slot_coverage_store import (
    persist_finalized_range,
    persist_finalized_anchor,
    persist_terminal_decode_outcomes,
    persist_unresolved_range,
    verify_and_advance_runtime_checkpoint,
    bootstrap_empty_runtime_checkpoint,
    _json_value,
)
from .finalized_slot_scanner import FinalizedRpcProvider, scan_finalized_range, scan_finalized_slot
from .provider_pair import configured_provider_ids
from .pump_trade_events import PUMP_PROGRAM_ID


def _providers_from_environment() -> tuple[FinalizedRpcProvider, FinalizedRpcProvider]:
    ids = configured_provider_ids()
    if len(ids) != 2:
        raise RuntimeError("global_slot_scan_requires_configured_ab_provider_pair")
    result = []
    for suffix, provider_id in zip(("A", "B"), ids):
        http_url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        bearer = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip() or None
        if not http_url:
            raise RuntimeError(f"global_slot_scan_provider_{suffix}_http_missing")
        result.append(FinalizedRpcProvider(provider_id, http_url, bearer))
    return result[0], result[1]


async def _run(args: argparse.Namespace) -> dict:
    if args.advance_checkpoint and not args.persist:
        raise RuntimeError("advance_checkpoint_requires_persist")
    database_url = validated_database_url(os.getenv("DATABASE_URL", ""))
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, command_timeout=20)
    try:
        if args.bootstrap_empty_epoch:
            # Avoid RPC and evidence writes for a runtime that cannot be bootstrapped.
            # The store repeats these checks under a row lock before promotion.
            async with pool.acquire() as conn:
                existing = await conn.fetchrow(
                    """SELECT last_slot,last_transaction_index,last_event_index,
                              checkpoint_version,snapshot_generation,mirror_state_count,
                              safe_prefix_slot,safe_prefix_valid,checkpoint_invalidated,
                              provider_quorum_state,slot_coverage_state
                       FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                    args.runtime_id,
                )
                if existing is not None:
                    journal_count = await conn.fetchval(
                        "SELECT COUNT(*) FROM collector_runtime_trade_event_journal WHERE runtime_id=$1",
                        args.runtime_id,
                    )
                    snapshot_count = await conn.fetchval(
                        "SELECT COUNT(*) FROM collector_runtime_trade_event_mirror_state WHERE runtime_id=$1",
                        args.runtime_id,
                    )
                    pristine = (
                        int(existing["last_slot"]) == 0
                        and int(existing["last_transaction_index"]) == 0
                        and int(existing["last_event_index"]) == 0
                        and int(existing["checkpoint_version"]) == 1
                        and int(existing["snapshot_generation"]) == 0
                        and int(existing["mirror_state_count"]) == 0
                        and int(existing["safe_prefix_slot"]) == 0
                        and not existing["safe_prefix_valid"]
                        and existing["checkpoint_invalidated"]
                        and _json_value(existing["provider_quorum_state"]) == {}
                        and _json_value(existing["slot_coverage_state"]) == {}
                        and int(journal_count or 0) == 0
                        and int(snapshot_count or 0) == 0
                    )
                    if not pristine:
                        return {
                            "status": "runtime_not_pristine_new_epoch_required",
                            "runtime_id": args.runtime_id,
                            "safe_prefix_bootstrapped": False,
                            "journal_event_count": int(journal_count or 0),
                            "snapshot_mint_count": int(snapshot_count or 0),
                            "rpc_scan_performed": False,
                        }
            providers = _providers_from_environment()
            anchor_scan = await scan_finalized_slot(
                args.anchor_slot, providers, {PUMP_PROGRAM_ID},
            )
            result = {
                "runtime_id": args.runtime_id,
                "bootstrap_anchor_slot": args.anchor_slot,
                "scan_status": anchor_scan.get("status"),
                "persist_requested": True,
                "bootstrap_requested": True,
                "safe_prefix_bootstrapped": False,
            }
            if anchor_scan.get("status") != "enumerated":
                result["status"] = "anchor_scan_incomplete"
                result["reason"] = "dual_provider_finalized_anchor_not_proven"
                return result
            persisted_anchor = await persist_finalized_anchor(pool, anchor_scan)
            result["anchor_persistence"] = persisted_anchor
            if not persisted_anchor.get("persisted"):
                result["status"] = "anchor_persistence_failed_closed"
                return result
            terminal = await persist_terminal_decode_outcomes(
                pool, args.anchor_slot, anchor_scan["blockhash"],
                configured_provider_ids(),
            )
            result["anchor_terminal_decode"] = {
                "complete": bool(terminal.get("complete")),
                "status": terminal.get("status"),
                "terminal_transaction_count": terminal.get("terminal_transaction_count", 0),
            }
            if not terminal.get("complete"):
                result["status"] = "anchor_terminal_decode_incomplete"
                result["reason"] = "anchor_trade_events_not_fully_classified_by_ab"
                return result
            bootstrapped = await bootstrap_empty_runtime_checkpoint(
                pool, args.runtime_id, args.anchor_slot, anchor_scan["blockhash"],
            )
            result["checkpoint"] = bootstrapped
            result["safe_prefix_bootstrapped"] = bool(bootstrapped.get("promoted"))
            result["status"] = (
                "empty_epoch_bootstrapped"
                if bootstrapped.get("promoted") else "empty_epoch_bootstrap_rejected"
            )
            return result

        async with pool.acquire() as conn:
            checkpoint = await conn.fetchrow(
                """SELECT safe_prefix_slot,safe_prefix_valid,checkpoint_invalidated
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                args.runtime_id,
            )
            if (checkpoint is None or not checkpoint["safe_prefix_valid"]
                    or checkpoint["checkpoint_invalidated"]):
                raise RuntimeError("trusted_anchor_checkpoint_required")
            anchor_slot = int(checkpoint["safe_prefix_slot"])
            anchor_blockhash = await conn.fetchval(
                """SELECT blockhash FROM collector_global_finalized_slot_evidence
                   WHERE slot=$1 AND status='complete'
                   ORDER BY updated_at DESC LIMIT 1""",
                anchor_slot,
            )
            if not isinstance(anchor_blockhash, str) or not anchor_blockhash:
                raise RuntimeError("trusted_anchor_block_evidence_missing")
        providers = _providers_from_environment()
        scan = await scan_finalized_range(
            anchor_slot + 1,
            args.end_slot,
            anchor_slot,
            anchor_blockhash,
            providers,
            {PUMP_PROGRAM_ID},
            max_slot_span=args.max_slot_span,
            max_produced_blocks=args.max_produced_blocks,
        )
        result = {
            "scan_status": scan.get("status"),
            "runtime_id": args.runtime_id,
            "anchor_slot": anchor_slot,
            "requested_end_slot": args.end_slot,
            "verified_block_count": scan.get("verified_block_count", 0),
            "skipped_range_count": len(scan.get("skipped_ranges", [])),
            "persist_requested": bool(args.persist),
            "checkpoint_advance_requested": bool(args.advance_checkpoint),
        }
        if scan.get("status") != "range_enumerated":
            result["status"] = "scan_incomplete"
            result["safe_prefix_advanced"] = False
            if args.persist:
                gap = await persist_unresolved_range(
                    pool,
                    anchor_slot=anchor_slot,
                    anchor_blockhash=anchor_blockhash,
                    start_slot=anchor_slot + 1,
                    end_slot=args.end_slot,
                    block_provider_ids=[item.provider_id for item in providers],
                    scan_result=scan,
                )
                result["persistence"] = gap
                result["status"] = (
                    "unresolved_evidence_persisted"
                    if gap.get("persisted") else "unresolved_persistence_failed"
                )
            return result
        if not args.persist:
            result["status"] = "read_only_scan_complete"
            result["safe_prefix_advanced"] = False
            result["reason"] = "read_only_scan_no_persistence_requested"
            return result
        persisted = await persist_finalized_range(pool, scan)
        result["persistence"] = persisted
        if not persisted.get("persisted") or persisted.get("status") != "persisted":
            result["status"] = "persistence_failed_closed"
            result["safe_prefix_advanced"] = False
            return result
        terminal_results = []
        for block in scan["verified_blocks"]:
            terminal_results.append(await persist_terminal_decode_outcomes(
                pool, block["slot"], block["blockhash"],
                configured_provider_ids(),
            ))
        result["terminal_decode"] = {
            "blocks": len(terminal_results),
            "complete_blocks": sum(bool(item.get("complete")) for item in terminal_results),
            "statuses": [item.get("status") for item in terminal_results],
        }
        if not args.advance_checkpoint:
            result["status"] = "evidence_persisted_checkpoint_not_advanced"
            result["safe_prefix_advanced"] = False
            result["reason"] = "checkpoint_advance_not_requested"
            return result
        if not all(item.get("complete") for item in terminal_results):
            result["status"] = "terminal_decode_incomplete"
            result["safe_prefix_advanced"] = False
            result["reason"] = "terminal_decode_evidence_incomplete"
            return result
        advanced = await verify_and_advance_runtime_checkpoint(
            pool, args.runtime_id, persisted["scan_id"],
        )
        result["checkpoint"] = advanced
        result["safe_prefix_advanced"] = bool(advanced.get("promoted"))
        result["status"] = "checkpoint_advanced" if advanced.get("promoted") else "checkpoint_verification_failed"
        return result
    finally:
        await pool.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Bounded finalized Pump slot evidence scan")
    parser.add_argument("--runtime-id", required=True)
    parser.add_argument("--end-slot", type=int)
    parser.add_argument("--anchor-slot", type=int)
    parser.add_argument("--bootstrap-empty-epoch", action="store_true",
                        help="explicitly bootstrap a pristine research runtime after a dual-provider finalized anchor; requires --persist")
    parser.add_argument("--max-slot-span", type=int, default=256)
    parser.add_argument("--max-produced-blocks", type=int, default=16)
    parser.add_argument("--persist", action="store_true",
                        help="persist block and terminal-decode evidence")
    parser.add_argument("--advance-checkpoint", action="store_true",
                        help="advance only after full journal/snapshot reconciliation")
    args = parser.parse_args()
    if (not args.runtime_id or len(args.runtime_id) > 96
            or not 1 <= args.max_slot_span <= 256
            or not 1 <= args.max_produced_blocks <= 16):
        parser.error("invalid bounded scan arguments")
    if args.bootstrap_empty_epoch:
        if (not args.persist or args.advance_checkpoint
                or not isinstance(args.anchor_slot, int) or args.anchor_slot <= 0
                or args.end_slot is not None):
            parser.error("--bootstrap-empty-epoch requires --persist and --anchor-slot; omit --end-slot and --advance-checkpoint")
    elif (args.end_slot is None or args.end_slot <= 0 or args.anchor_slot is not None):
        parser.error("normal range scan requires --end-slot and does not accept --anchor-slot")
    try:
        result = asyncio.run(_run(args))
    except Exception as exc:
        print(json.dumps({"status": "failed_closed", "reason": str(exc)}, sort_keys=True))
        return 2
    print(json.dumps(result, sort_keys=True, default=str))
    return 0 if result.get("status") in {
        "read_only_scan_complete",
        "evidence_persisted_checkpoint_not_advanced",
        "checkpoint_advanced",
        "empty_epoch_bootstrapped",
    } else 2


if __name__ == "__main__":
    sys.exit(main())
