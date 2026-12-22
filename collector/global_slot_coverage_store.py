"""Durable global finalized-slot evidence and CurveMirror prefix verification.

This module is deliberately opt-in. It persists only evidence already produced
by the read-only scanner, records terminal decode provenance from the A/B raw
notification table, and advances an existing trusted checkpoint only after
journal + bounded snapshot reconciliation. It never schedules RPC or workers.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable
from uuid import NAMESPACE_URL, uuid5

from .provider_pair import configured_provider_ids
from .pump_trade_events import PUMP_PROGRAM_ID, decode_transaction_trade_events
from .global_slot_coverage import (
    PROVIDER_OPERATOR_BY_ID,
    TERMINAL_DECODE_STATUSES,
    advance_finalized_block_lineage,
    attach_terminal_decode_outcomes,
)

MAX_MIRROR_STATE = 50_000
MAX_PG_BIGINT = 2**63 - 1
MAX_PG_INTEGER = 2**31 - 1


def _json_value(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value
    return value


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _raw_transaction_matches(raw_transaction: Any, signature: str, slot: int) -> bool:
    value = _json_value(raw_transaction)
    if not isinstance(value, dict):
        return False
    result = value.get("result") or value
    if not isinstance(result, dict):
        return False
    transaction = result.get("transaction")
    if not isinstance(transaction, dict):
        return False
    signatures = transaction.get("signatures")
    if not isinstance(signatures, list) or not signatures or signatures[0] != signature:
        return False
    transaction_slot = result.get("slot")
    if transaction_slot is not None and (
        not isinstance(transaction_slot, int) or isinstance(transaction_slot, bool)
        or transaction_slot != slot
    ):
        return False
    return True


def _normalized_trade_event(
    event: dict, signature: str, slot: int, transaction_index: int,
) -> dict:
    def amount(name: str) -> str | None:
        value = event.get(name)
        return None if value is None else str(value)
    return {
        "signature": signature,
        # The stored event set is accepted only after exact A/B equality; this
        # marker lets the verifier distinguish paired evidence from a raw row.
        "provider_count": 2,
        "event_index": int(event["event_index"]),
        "slot": slot,
        "transaction_index": transaction_index,
        "mint": event["mint"],
        "user_wallet": event["user"],
        "fee_recipient": event["fee_recipient"],
        "is_buy": bool(event["is_buy"]),
        "sol_amount": amount("sol_amount"),
        "token_amount": amount("token_amount"),
        "virtual_sol_reserves": amount("virtual_sol_reserves"),
        "virtual_token_reserves": amount("virtual_token_reserves"),
        "real_sol_reserves": amount("real_sol_reserves"),
        "real_token_reserves": amount("real_token_reserves"),
        "fee_basis_points": int(event["fee_basis_points"]),
        "fee": amount("fee"),
        "creator": event["creator"],
        "creator_fee_basis_points": int(event["creator_fee_basis_points"]),
        "creator_fee": amount("creator_fee"),
        "block0_fee": amount("block0_fee"),
        "quote_mint": event.get("quote_mint"),
        "ix_name": event.get("ix_name"),
        "event_timestamp": int(event["timestamp"]),
        "provider_count": 2,
    }


def _valid_trade_event_payload(
    event: Any, signature: str, slot: int, transaction_index: int,
) -> bool:
    if not isinstance(event, dict):
        return False
    required_strings = ("mint", "user_wallet", "fee_recipient", "creator")
    amount_strings = (
        "sol_amount", "token_amount", "virtual_sol_reserves",
        "virtual_token_reserves", "real_sol_reserves", "real_token_reserves",
        "fee", "creator_fee",
    )
    required_ints = (
        "event_index", "slot", "transaction_index", "fee_basis_points",
        "creator_fee_basis_points", "event_timestamp",
    )
    if (event.get("signature") != signature
            or event.get("slot") != slot
            or event.get("transaction_index") != transaction_index
            or event.get("provider_count") != 2
            or not isinstance(event.get("is_buy"), bool)
            or any(not isinstance(event.get(key), str) or not event[key]
                   for key in required_strings)
            or any(not isinstance(event.get(key), str) or not event[key]
                   for key in amount_strings)
            or any(isinstance(event.get(key), bool)
                   or not isinstance(event.get(key), int) or event[key] < 0
                   for key in required_ints)
            or event.get("block0_fee") is not None
               and not isinstance(event.get("block0_fee"), str)
            or event.get("quote_mint") is not None
               and not isinstance(event.get("quote_mint"), str)
            or event.get("ix_name") is not None
               and not isinstance(event.get("ix_name"), str)):
        return False
    return True


def _decode_pair(provider_ids: Iterable[str]) -> tuple[str, str] | None:
    try:
        values = tuple(provider_ids)
    except TypeError:
        return None
    if (len(values) != 2 or len(set(values)) != 2
            or any(item not in PROVIDER_OPERATOR_BY_ID for item in values)
            or PROVIDER_OPERATOR_BY_ID[values[0]] == PROVIDER_OPERATOR_BY_ID[values[1]]):
        return None
    return tuple(sorted(values))


def _validate_range(scan: dict) -> tuple[list[dict], list[dict]] | None:
    if not isinstance(scan, dict) or scan.get("status") != "range_enumerated":
        return None
    start = scan.get("start_slot")
    end = scan.get("end_slot")
    anchor = scan.get("anchor_slot")
    anchor_hash = scan.get("anchor_blockhash")
    produced = scan.get("produced_slots")
    blocks = scan.get("verified_blocks")
    providers = _decode_pair(scan.get("block_witness_provider_ids") or ())
    slot_lists = scan.get("provider_slot_lists")
    range_operators = scan.get("block_operator_ids")
    range_hosts = scan.get("block_endpoint_hosts")
    range_finalized = scan.get("provider_finalized_slots")
    skips = scan.get("skipped_ranges")
    if (not all(isinstance(item, int) and not isinstance(item, bool) for item in
                (start, end, anchor))
            or anchor <= 0 or start != anchor + 1 or end < start
            or not isinstance(anchor_hash, str) or not anchor_hash
            or not isinstance(produced, list) or not produced
            or any(not isinstance(item, int) or isinstance(item, bool) or item <= 0
                   for item in produced)
            or produced != sorted(set(produced))
            or produced[-1] != end
            or not isinstance(blocks, list) or len(blocks) != len(produced)
            or not isinstance(slot_lists, dict) or providers is None
            or set(slot_lists) != set(providers)
            or any(slot_lists[item] != produced for item in providers)
            or range_operators != sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
            or not isinstance(range_hosts, list) or len(range_hosts) != 2
            or any(not isinstance(host, str) or not host for host in range_hosts)
            or range_hosts != sorted(set(range_hosts))
            or not isinstance(range_finalized, dict)
            or set(range_finalized) != set(providers)
            or any(not isinstance(value, int) or isinstance(value, bool) or value < end
                   for value in range_finalized.values())
            or not isinstance(skips, list)):
        return None
    previous_slot, previous_hash = anchor, anchor_hash
    expected_skips = []
    for slot, block in zip(produced, blocks):
        if not isinstance(block, dict) or block.get("slot") != slot:
            return None
        if sorted(block.get("provider_ids") or []) != list(providers):
            return None
        if (block.get("operator_ids") != range_operators
                or block.get("endpoint_hosts") != range_hosts):
            return None
        block_finalized = block.get("provider_finalized_slots")
        if (not isinstance(block_finalized, dict) or set(block_finalized) != set(providers)
                or any(not isinstance(value, int) or isinstance(value, bool) or value < slot
                       for value in block_finalized.values())):
            return None
        lineage = advance_finalized_block_lineage(previous_slot, previous_hash, block)
        if not lineage.get("complete"):
            return None
        if lineage["skipped_slot_count"]:
            expected_skips.append({
                "start_slot": lineage["skipped_slot_start"],
                "end_slot": lineage["skipped_slot_end"],
                "before_slot": previous_slot,
                "after_slot": slot,
                "before_blockhash": previous_hash,
                "after_blockhash": block["blockhash"],
            })
        previous_slot, previous_hash = slot, block["blockhash"]
    if _canonical(expected_skips) != _canonical(skips):
        return None
    return blocks, expected_skips


async def persist_finalized_anchor(pool, evidence: dict) -> dict:
    """Persist one dual-provider finalized block as a candidate empty-epoch anchor.

    This records block identity only. The caller must separately obtain terminal
    A/B decode outcomes before bootstrap_empty_runtime_checkpoint can trust it.
    """
    if not isinstance(evidence, dict) or evidence.get("status") != "enumerated":
        return {"status": "invalid_finalized_anchor_evidence", "persisted": False}
    slot = evidence.get("slot")
    blockhash = evidence.get("blockhash")
    previous_blockhash = evidence.get("previous_blockhash")
    parent_slot = evidence.get("parent_slot")
    signature_count = evidence.get("signature_count")
    signature_digest = evidence.get("signature_digest")
    pump_transactions = evidence.get("pump_transactions")
    providers = _decode_pair(evidence.get("provider_ids") or ())
    operators = evidence.get("operator_ids")
    hosts = evidence.get("endpoint_hosts")
    finalized = evidence.get("provider_finalized_slots")
    if (not isinstance(slot, int) or isinstance(slot, bool) or slot <= 0
            or not isinstance(blockhash, str) or not blockhash or len(blockhash) > 128
            or not isinstance(previous_blockhash, str) or not previous_blockhash
            or len(previous_blockhash) > 128
            or not isinstance(parent_slot, int) or isinstance(parent_slot, bool)
            or parent_slot < 0 or parent_slot >= slot
            or not isinstance(signature_count, int) or isinstance(signature_count, bool)
            or signature_count < 0
            or not isinstance(signature_digest, str) or len(signature_digest) != 64
            or any(ch not in "0123456789abcdef" for ch in signature_digest.lower())
            or not isinstance(pump_transactions, list)
            or isinstance(evidence.get("pump_transaction_count"), bool)
            or not isinstance(evidence.get("pump_transaction_count"), int)
            or evidence.get("pump_transaction_count") != len(pump_transactions)
            or providers is None
            or operators != sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
            or not isinstance(hosts, list) or len(hosts) != 2
            or any(not isinstance(host, str) or not host for host in hosts)
            or hosts != sorted(set(hosts))
            or not isinstance(finalized, dict) or set(finalized) != set(providers)
            or any(not isinstance(value, int) or isinstance(value, bool) or value < slot
                   for value in finalized.values())):
        return {"status": "invalid_finalized_anchor_evidence", "persisted": False}

    previous_index = -1
    signatures = set()
    for item in pump_transactions:
        if not isinstance(item, dict):
            return {"status": "invalid_finalized_anchor_transactions", "persisted": False}
        signature = item.get("signature")
        index = item.get("transaction_index")
        programs = item.get("program_ids")
        if (not isinstance(signature, str) or not signature or signature in signatures
                or not isinstance(index, int) or isinstance(index, bool)
                or index <= previous_index or index >= signature_count
                or programs != [PUMP_PROGRAM_ID]):
            return {"status": "invalid_finalized_anchor_transactions", "persisted": False}
        signatures.add(signature)
        previous_index = index

    stable = {
        "slot": slot,
        "blockhash": blockhash,
        "previous_blockhash": previous_blockhash,
        "parent_slot": parent_slot,
        "signature_count": signature_count,
        "signature_digest": signature_digest,
        "pump_transactions": pump_transactions,
        "block_provider_ids": list(providers),
        "block_operator_ids": operators,
        "block_endpoint_hosts": hosts,
    }
    evidence_digest = _digest(stable)
    conflict_invalidated = 0

    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.fetchval(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                f"global-finalized-anchor:{slot}",
            )
            prior_rows = await conn.fetch(
                """SELECT blockhash,evidence_digest,status
                   FROM collector_global_finalized_slot_evidence
                   WHERE slot=$1 FOR UPDATE""",
                slot,
            )
            conflicting = any(
                row["blockhash"] != blockhash
                or row["evidence_digest"] != evidence_digest
                or row["status"] in {"provider_disagreement", "evidence_conflict", "invalidated"}
                for row in prior_rows
            )
            if conflicting:
                await conn.execute(
                    """UPDATE collector_global_finalized_slot_evidence
                       SET status='evidence_conflict',
                           gap_reason='finalized_anchor_identity_or_payload_conflict',
                           updated_at=now()
                       WHERE slot=$1""",
                    slot,
                )
                result = await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET safe_prefix_valid=FALSE,checkpoint_invalidated=TRUE,
                           invalidation_reason='global_finalized_anchor_conflict',
                           checkpoint_updated_at=now()
                       WHERE safe_prefix_slot >= $1
                         AND (safe_prefix_valid OR NOT checkpoint_invalidated)""",
                    slot,
                )
                try:
                    conflict_invalidated = int(result.rsplit(" ", 1)[-1])
                except (TypeError, ValueError):
                    conflict_invalidated = 0
                await conn.execute(
                    """INSERT INTO collector_global_finalized_slot_evidence
                       (slot,blockhash,previous_blockhash,parent_slot,signature_count,
                        signature_digest,pump_transactions,block_provider_ids,block_operator_ids,
                        block_endpoint_hosts,provider_finalized_slots,evidence_digest,status,gap_reason)
                       VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8::text[],$9::text[],$10::text[],
                              $11::jsonb,$12,'evidence_conflict',
                              'finalized_anchor_identity_or_payload_conflict')
                       ON CONFLICT(slot,blockhash) DO NOTHING""",
                    slot, blockhash, previous_blockhash, parent_slot, signature_count,
                    signature_digest, _canonical(pump_transactions), list(providers),
                    operators, hosts, _canonical(finalized), evidence_digest,
                )
                return {
                    "status": "finalized_anchor_conflict",
                    "persisted": False,
                    "checkpoint_invalidated_count": conflict_invalidated,
                }

            await conn.execute(
                """INSERT INTO collector_global_finalized_slot_evidence
                   (slot,blockhash,previous_blockhash,parent_slot,signature_count,
                    signature_digest,pump_transactions,block_provider_ids,block_operator_ids,
                    block_endpoint_hosts,provider_finalized_slots,evidence_digest,status)
                   VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8::text[],$9::text[],$10::text[],
                          $11::jsonb,$12,'enumerated')
                   ON CONFLICT(slot,blockhash) DO NOTHING""",
                slot, blockhash, previous_blockhash, parent_slot, signature_count,
                signature_digest, _canonical(pump_transactions), list(providers),
                operators, hosts, _canonical(finalized), evidence_digest,
            )
    return {
        "status": "finalized_anchor_persisted",
        "persisted": True,
        "slot": slot,
        "blockhash": blockhash,
        "provider_ids": list(providers),
        "terminal_decode_required": True,
    }


async def persist_unresolved_range(
    pool,
    *,
    anchor_slot: int,
    anchor_blockhash: str,
    start_slot: int,
    end_slot: int,
    block_provider_ids: Iterable[str],
    scan_result: dict,
) -> dict:
    """Persist bounded unresolved diagnostics without treating gaps as empty."""
    providers = _decode_pair(block_provider_ids)
    if (providers is None or not isinstance(scan_result, dict)
            or not isinstance(scan_result.get("status"), str)
            or not isinstance(anchor_slot, int) or isinstance(anchor_slot, bool) or anchor_slot <= 0
            or not isinstance(start_slot, int) or isinstance(start_slot, bool)
            or start_slot != anchor_slot + 1
            or not isinstance(end_slot, int) or isinstance(end_slot, bool)
            or end_slot < start_slot
            or not isinstance(anchor_blockhash, str) or not anchor_blockhash):
        return {"status": "invalid_unresolved_scan", "persisted": False}
    produced = scan_result.get("produced_slots") or []
    if (not isinstance(produced, list)
            or any(not isinstance(item, int) or isinstance(item, bool)
                   or item < start_slot or item > end_slot for item in produced)
            or produced != sorted(set(produced))):
        produced = []
    slot_lists = (
        scan_result.get("provider_slot_lists")
        or scan_result.get("provider_slots")
        or {}
    )
    if not isinstance(slot_lists, dict):
        slot_lists = {}
    skips = scan_result.get("skipped_ranges") or []
    if not isinstance(skips, list):
        skips = []
    diagnostics = scan_result
    range_identity = {
        "anchor_slot": anchor_slot,
        "anchor_blockhash": anchor_blockhash,
        "start_slot": start_slot,
        "end_slot": end_slot,
        "provider_ids": list(providers),
        "status": scan_result["status"],
        "produced_slots": produced,
        "diagnostics": diagnostics,
    }
    range_digest = _digest(range_identity)
    scan_id = uuid5(NAMESPACE_URL, "pumppilot-global-slot-unresolved:" + range_digest)
    nested_block = scan_result.get("block_evidence")
    provider_conflict = (
        scan_result["status"] in {
            "provider_slot_list_disagreement",
            "block_lineage_gap",
        }
        or isinstance(nested_block, dict)
           and nested_block.get("status") == "provider_disagreement"
    )
    invalidated_runtime_count = 0

    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.fetchval(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                f"global-range:{anchor_slot}:{anchor_blockhash}:{start_slot}:{end_slot}",
            )
            prior_ranges = await conn.fetch(
                """SELECT scan_id,produced_slots,status
                   FROM collector_global_finalized_slot_scans
                   WHERE anchor_slot=$1 AND anchor_blockhash=$2
                     AND start_slot=$3 AND end_slot=$4
                   FOR UPDATE""",
                anchor_slot, anchor_blockhash, start_slot, end_slot,
            )
            prior_conflict = any(row["status"] == "conflicted" for row in prior_ranges)
            if provider_conflict or prior_conflict:
                prior_slots = sorted({
                    int(slot)
                    for row in prior_ranges
                    for slot in (row["produced_slots"] or [])
                })
                await conn.execute(
                    """UPDATE collector_global_finalized_slot_scans
                       SET status='conflicted',
                           gap_reason=$5,diagnostics=$6::jsonb,updated_at=now()
                       WHERE anchor_slot=$1 AND anchor_blockhash=$2
                         AND start_slot=$3 AND end_slot=$4""",
                    anchor_slot, anchor_blockhash, start_slot, end_slot,
                    scan_result["status"], _canonical(diagnostics),
                )
                if prior_slots:
                    await conn.execute(
                        """UPDATE collector_global_finalized_slot_evidence
                           SET status='provider_disagreement',
                               gap_reason='revised_finalized_range_conflict',updated_at=now()
                           WHERE slot=ANY($1::bigint[])""",
                        prior_slots,
                    )
                invalid_from_slot = min(prior_slots) if prior_slots else start_slot
                result = await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET safe_prefix_valid=FALSE,checkpoint_invalidated=TRUE,
                           invalidation_reason='global_finalized_range_conflict',
                           checkpoint_updated_at=now()
                       WHERE safe_prefix_slot >= $1
                         AND (safe_prefix_valid OR NOT checkpoint_invalidated)""",
                    invalid_from_slot,
                )
                try:
                    invalidated_runtime_count = int(result.rsplit(" ", 1)[-1])
                except (TypeError, ValueError):
                    invalidated_runtime_count = 0
            await conn.execute(
                """INSERT INTO collector_global_finalized_slot_scans
                   (scan_id,range_digest,anchor_slot,anchor_blockhash,start_slot,end_slot,
                    produced_slots,block_provider_ids,provider_slot_lists,skipped_ranges,
                    status,gap_reason,diagnostics)
                   VALUES($1,$2,$3,$4,$5,$6,$7::bigint[],$8::text[],$9::jsonb,
                          $10::jsonb,'unresolved',$11,$12::jsonb)
                   ON CONFLICT(range_digest) DO NOTHING""",
                scan_id, range_digest, anchor_slot, anchor_blockhash,
                start_slot, end_slot, produced, list(providers),
                _canonical(slot_lists), _canonical(skips), scan_result["status"],
                _canonical(diagnostics),
            )
    return {
        "status": "unresolved_evidence_persisted",
        "persisted": True,
        "scan_id": str(scan_id),
        "range_digest": range_digest,
        "gap_reason": scan_result["status"],
        "provider_conflict": bool(provider_conflict or prior_conflict),
        "invalidated_runtime_count": invalidated_runtime_count,
        "safe_prefix_promoted": False,
    }


async def persist_finalized_range(pool, scan: dict) -> dict:
    """Persist a verified range idempotently; conflicts invalidate checkpoints."""
    validated = _validate_range(scan)
    if validated is None:
        return {"status": "invalid_range_evidence", "persisted": False}
    blocks, skips = validated
    providers = sorted(scan["block_witness_provider_ids"])
    evidence_items = []
    for block in blocks:
        stable = {
            "slot": block["slot"],
            "blockhash": block["blockhash"],
            "previous_blockhash": block["previous_blockhash"],
            "parent_slot": block["parent_slot"],
            "signature_count": block["signature_count"],
            "signature_digest": block["signature_digest"],
            "pump_transactions": block["pump_transactions"],
            "block_provider_ids": providers,
            "block_operator_ids": block["operator_ids"],
            "block_endpoint_hosts": block["endpoint_hosts"],
        }
        evidence_items.append({
            **stable,
            "provider_finalized_slots": block["provider_finalized_slots"],
            "evidence_digest": _digest(stable),
        })
    range_identity = {
        "anchor_slot": scan["anchor_slot"],
        "anchor_blockhash": scan["anchor_blockhash"],
        "start_slot": scan["start_slot"],
        "end_slot": scan["end_slot"],
        "produced_slots": scan["produced_slots"],
        "provider_ids": providers,
        "operator_ids": scan["block_operator_ids"],
        "endpoint_hosts": scan["block_endpoint_hosts"],
        "provider_finalized_slots": scan["provider_finalized_slots"],
        "evidence_digests": [item["evidence_digest"] for item in evidence_items],
        "skipped_ranges": skips,
    }
    range_digest = _digest(range_identity)
    scan_id = uuid5(NAMESPACE_URL, "pumppilot-global-slot:" + range_digest)
    conflict_slots: list[int] = []

    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.fetchval(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                f"global-range:{scan['anchor_slot']}:{scan['anchor_blockhash']}:"
                f"{scan['start_slot']}:{scan['end_slot']}",
            )
            prior_ranges = await conn.fetch(
                """SELECT scan_id,produced_slots,status
                   FROM collector_global_finalized_slot_scans
                   WHERE anchor_slot=$1 AND anchor_blockhash=$2
                     AND start_slot=$3 AND end_slot=$4
                     AND status IN ('enumerated','conflicted')
                   FOR UPDATE""",
                scan["anchor_slot"], scan["anchor_blockhash"],
                scan["start_slot"], scan["end_slot"],
            )
            range_revision = any(
                list(prior["produced_slots"]) != list(scan["produced_slots"])
                or prior["status"] == "conflicted"
                for prior in prior_ranges
            )
            if range_revision:
                conflict_slots.extend(scan["produced_slots"])
                await conn.execute(
                    """UPDATE collector_global_finalized_slot_scans
                       SET status='conflicted',updated_at=now()
                       WHERE anchor_slot=$1 AND anchor_blockhash=$2
                         AND start_slot=$3 AND end_slot=$4""",
                    scan["anchor_slot"], scan["anchor_blockhash"],
                    scan["start_slot"], scan["end_slot"],
                )
            await conn.execute(
                """INSERT INTO collector_global_finalized_slot_scans
                   (scan_id,range_digest,anchor_slot,anchor_blockhash,start_slot,end_slot,
                    produced_slots,block_provider_ids,block_operator_ids,block_endpoint_hosts,
                    provider_finalized_slots,provider_slot_lists,skipped_ranges,status)
                   VALUES($1,$2,$3,$4,$5,$6,$7::bigint[],$8::text[],$9::text[],$10::text[],
                          $11::jsonb,$12::jsonb,$13::jsonb,$14)
                   ON CONFLICT(range_digest) DO NOTHING""",
                scan_id, range_digest, scan["anchor_slot"], scan["anchor_blockhash"],
                scan["start_slot"], scan["end_slot"], scan["produced_slots"], providers,
                scan["block_operator_ids"], scan["block_endpoint_hosts"],
                _canonical(scan["provider_finalized_slots"]),
                _canonical(scan["provider_slot_lists"]), _canonical(skips),
                "conflicted" if range_revision else "enumerated",
            )
            stored_scan_id = await conn.fetchval(
                "SELECT scan_id FROM collector_global_finalized_slot_scans WHERE range_digest=$1",
                range_digest,
            )
            for item in evidence_items:
                await conn.fetchval(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                    f"global-slot:{item['slot']}",
                )
                existing = await conn.fetchrow(
                    """SELECT evidence_digest FROM collector_global_finalized_slot_evidence
                       WHERE slot=$1 AND blockhash=$2 FOR UPDATE""",
                    item["slot"], item["blockhash"],
                )
                other_hash = await conn.fetchval(
                    """SELECT EXISTS(
                         SELECT 1 FROM collector_global_finalized_slot_evidence
                         WHERE slot=$1 AND blockhash<>$2
                       )""",
                    item["slot"], item["blockhash"],
                )
                conflict = range_revision or bool(other_hash) or (
                    existing is not None and existing["evidence_digest"] != item["evidence_digest"]
                )
                status = "provider_disagreement" if conflict else "enumerated"
                reason = "finalized_slot_evidence_conflict" if conflict else None
                if conflict:
                    conflict_slots.append(item["slot"])
                    await conn.execute(
                        """UPDATE collector_global_finalized_slot_evidence
                           SET status='provider_disagreement',
                               gap_reason='finalized_slot_evidence_conflict',updated_at=now()
                           WHERE slot=$1""",
                        item["slot"],
                    )
                await conn.execute(
                    """INSERT INTO collector_global_finalized_slot_evidence
                       (slot,blockhash,previous_blockhash,parent_slot,signature_count,
                        signature_digest,pump_transactions,block_provider_ids,block_operator_ids,
                        block_endpoint_hosts,provider_finalized_slots,evidence_digest,status,gap_reason)
                       VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8::text[],$9::text[],$10::text[],
                              $11::jsonb,$12,$13,$14)
                       ON CONFLICT(slot,blockhash) DO UPDATE SET
                         status=CASE
                           WHEN collector_global_finalized_slot_evidence.evidence_digest
                                <> EXCLUDED.evidence_digest THEN 'evidence_conflict'
                           WHEN collector_global_finalized_slot_evidence.status='complete'
                                THEN 'complete'
                           ELSE EXCLUDED.status END,
                         gap_reason=CASE
                           WHEN collector_global_finalized_slot_evidence.evidence_digest
                                <> EXCLUDED.evidence_digest THEN 'same_blockhash_evidence_changed'
                           ELSE collector_global_finalized_slot_evidence.gap_reason END,
                         updated_at=now()""",
                    item["slot"], item["blockhash"], item["previous_blockhash"],
                    item["parent_slot"], item["signature_count"], item["signature_digest"],
                    _canonical(item["pump_transactions"]), providers,
                    item["block_operator_ids"], item["block_endpoint_hosts"],
                    _canonical(item["provider_finalized_slots"]),
                    item["evidence_digest"], status, reason,
                )
                persisted_digest = await conn.fetchval(
                    """SELECT evidence_digest FROM collector_global_finalized_slot_evidence
                       WHERE slot=$1 AND blockhash=$2""",
                    item["slot"], item["blockhash"],
                )
                if persisted_digest != item["evidence_digest"]:
                    conflict_slots.append(item["slot"])
            for skip in skips:
                await conn.execute(
                    """INSERT INTO collector_global_finalized_slot_skips
                       (scan_id,start_slot,end_slot,before_slot,after_slot,
                        before_blockhash,after_blockhash)
                       VALUES($1,$2,$3,$4,$5,$6,$7)
                       ON CONFLICT(scan_id,start_slot,end_slot) DO NOTHING""",
                    stored_scan_id, skip["start_slot"], skip["end_slot"],
                    skip["before_slot"], skip["after_slot"],
                    skip["before_blockhash"], skip["after_blockhash"],
                )
            if conflict_slots:
                await conn.execute(
                    """UPDATE collector_global_finalized_slot_scans
                       SET status='conflicted',updated_at=now() WHERE scan_id=$1""",
                    stored_scan_id,
                )
                await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET safe_prefix_valid=FALSE,checkpoint_invalidated=TRUE,
                           invalidation_reason='global_finalized_slot_evidence_conflict',
                           checkpoint_updated_at=now()
                       WHERE safe_prefix_slot >= $1
                         AND (safe_prefix_valid OR NOT checkpoint_invalidated)""",
                    min(conflict_slots),
                )
    return {
        "status": "evidence_conflict" if conflict_slots else "persisted",
        "persisted": True,
        "scan_id": str(scan_id),
        "range_digest": range_digest,
        "block_count": len(evidence_items),
        "skipped_range_count": len(skips),
        "conflict_slots": sorted(set(conflict_slots)),
        "safe_prefix_promoted": False,
    }


async def persist_terminal_decode_outcomes(
    pool, slot: int, blockhash: str, decode_provider_ids: Iterable[str],
) -> dict:
    """Persist terminal A/B statuses and the dual decoded TradeEvent set."""
    providers = _decode_pair(decode_provider_ids)
    configured = _decode_pair(configured_provider_ids())
    if (not isinstance(slot, int) or isinstance(slot, bool) or slot <= 0
            or not isinstance(blockhash, str) or not blockhash
            or providers is None or configured is None or providers != configured):
        return {"status": "invalid_decode_request_or_nonconfigured_ab_quorum",
                "complete": False}
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            evidence_row = await conn.fetchrow(
                """SELECT slot,blockhash,pump_transactions,status,decode_provider_ids,
                          terminal_outcomes,provider_event_sets
                   FROM collector_global_finalized_slot_evidence
                   WHERE slot=$1 AND blockhash=$2 FOR UPDATE""",
                slot, blockhash,
            )
            if evidence_row is None:
                return {"status": "slot_evidence_missing", "complete": False}
            if evidence_row["status"] in {
                "provider_disagreement", "evidence_conflict", "invalidated",
            }:
                return {"status": evidence_row["status"], "complete": False}
            transactions = _json_value(evidence_row["pump_transactions"])
            if (not isinstance(transactions, list)
                    or any(not isinstance(item, dict) for item in transactions)):
                return {"status": "stored_pump_transaction_set_invalid", "complete": False}
            signatures = [item.get("signature") for item in transactions]
            if (any(not isinstance(signature, str) or not signature for signature in signatures)
                    or len(signatures) != len(set(signatures))):
                return {"status": "stored_pump_transaction_set_invalid", "complete": False}
            for item in transactions:
                programs = item.get("program_ids")
                if programs != [PUMP_PROGRAM_ID]:
                    return {"status": "stored_pump_program_set_invalid", "complete": False}
                index = item.get("transaction_index")
                if not isinstance(index, int) or isinstance(index, bool) or index < 0:
                    return {"status": "stored_pump_transaction_index_invalid", "complete": False}

            rows = []
            if signatures:
                rows = await conn.fetch(
                    """SELECT provider_id,signature,slot,program_id,decode_status,
                              raw_transaction,transaction_index
                       FROM collector_raw_notifications
                       WHERE signature=ANY($1::text[])
                         AND provider_id=ANY($2::text[])
                         AND program_id=$3""",
                    signatures, list(providers), PUMP_PROGRAM_ID,
                )
            by_key = {
                (row["signature"], row["provider_id"], row["program_id"]): row
                for row in rows
            }
            outcomes: dict[str, dict[str, str]] = {}
            provider_event_sets: dict[str, dict[str, list[dict]]] = {}
            for item in transactions:
                signature = item["signature"]
                transaction_index = item["transaction_index"]
                outcomes[signature] = {}
                provider_event_sets[signature] = {}
                for provider_id in providers:
                    raw_row = by_key.get((signature, provider_id, PUMP_PROGRAM_ID))
                    if (raw_row is None or int(raw_row["slot"]) != slot
                            or (raw_row["transaction_index"] is not None
                                and int(raw_row["transaction_index"]) != transaction_index)):
                        outcomes[signature][provider_id] = "pending"
                        provider_event_sets[signature][provider_id] = []
                        continue
                    status = raw_row["decode_status"]
                    if status not in TERMINAL_DECODE_STATUSES:
                        outcomes[signature][provider_id] = "pending"
                        provider_event_sets[signature][provider_id] = []
                        continue
                    if status == "decoded":
                        raw_transaction = _json_value(raw_row["raw_transaction"])
                        if not _raw_transaction_matches(raw_transaction, signature, slot):
                            outcomes[signature][provider_id] = "pending"
                            provider_event_sets[signature][provider_id] = []
                            continue
                        try:
                            decoded_events = decode_transaction_trade_events(raw_transaction)
                            normalized_events = [
                                _normalized_trade_event(
                                    event, signature, slot, transaction_index,
                                )
                                for event in decoded_events
                            ]
                            normalized_events.sort(key=lambda event: event["event_index"])
                            if any(
                                event["event_index"] < 0
                                or (index and normalized_events[index - 1]["event_index"]
                                    >= event["event_index"])
                                for index, event in enumerate(normalized_events)
                            ):
                                raise ValueError("non_monotonic_trade_event_indexes")
                        except Exception:
                            outcomes[signature][provider_id] = "pending"
                            provider_event_sets[signature][provider_id] = []
                            continue
                        outcomes[signature][provider_id] = "decoded"
                        provider_event_sets[signature][provider_id] = normalized_events
                    else:
                        outcomes[signature][provider_id] = status
                        provider_event_sets[signature][provider_id] = []

            reconciled = {
                "status": "enumerated",
                "complete": False,
                "slot": slot,
                "provider_ids": sorted(providers),
                "pump_transactions": transactions,
            }
            result = attach_terminal_decode_outcomes(
                reconciled, outcomes, decode_provider_ids=providers,
            )
            event_disagreement = any(
                _canonical(provider_event_sets[signature][providers[0]])
                != _canonical(provider_event_sets[signature][providers[1]])
                for signature in signatures
            )
            if event_disagreement:
                result["complete"] = False
                result["status"] = "provider_event_disagreement"
            result["provider_event_sets"] = provider_event_sets

            previous_outcomes = _json_value(evidence_row["terminal_outcomes"])
            previous_event_sets = _json_value(evidence_row["provider_event_sets"])
            previous_providers = tuple(evidence_row["decode_provider_ids"] or ())
            revised_terminal_proof = (
                evidence_row["status"] == "complete"
                and (previous_providers != providers
                     or _canonical(previous_outcomes or {})
                        != _canonical(result.get("terminal_outcomes", {}))
                     or _canonical(previous_event_sets or {})
                        != _canonical(provider_event_sets))
            )
            if revised_terminal_proof:
                await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET safe_prefix_valid=FALSE,checkpoint_invalidated=TRUE,
                           invalidation_reason='late_hydration_or_decode_revision',
                           checkpoint_updated_at=now()
                       WHERE safe_prefix_slot >= $1""",
                    slot,
                )
            next_status = (
                "terminal_decode_gap" if revised_terminal_proof
                else "complete" if result.get("complete")
                else "terminal_decode_gap"
            )
            next_reason = (
                "terminal_outcome_revision_requires_reverification" if revised_terminal_proof
                else None if result.get("complete")
                else "terminal_or_provider_event_reconciliation_gap"
            )
            await conn.execute(
                """UPDATE collector_global_finalized_slot_evidence
                   SET decode_provider_ids=$3::text[],
                       terminal_outcomes=$4::jsonb,
                       provider_event_sets=$5::jsonb,
                       status=$6,
                       gap_reason=$7,
                       updated_at=now()
                   WHERE slot=$1 AND blockhash=$2""",
                slot, blockhash, list(providers),
                _canonical(result.get("terminal_outcomes", {})),
                _canonical(provider_event_sets), next_status, next_reason,
            )
            if revised_terminal_proof:
                return {"status": "terminal_outcome_revision_requires_reverification",
                        "complete": False, "checkpoint_invalidated": True}
            result["status"] = next_status
            result["complete"] = next_status == "complete"
            return result



async def bootstrap_empty_runtime_checkpoint(
    pool, runtime_id: str, anchor_slot: int, anchor_blockhash: str,
) -> dict:
    """Start a new bounded CurveMirror research epoch after a dual-provider finalized anchor.

    This is deliberately not a repair path for legacy data. The runtime must be
    genuinely empty: zero journal rows, zero snapshot rows, zero ingest cursor,
    and no prior snapshot generation. The anchor slot itself is the epoch
    boundary and is excluded; only fully verified events from anchor_slot + 1
    onward belong to this epoch.
    """
    if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
            or not isinstance(anchor_slot, int) or isinstance(anchor_slot, bool)
            or anchor_slot <= 0
            or not isinstance(anchor_blockhash, str) or not anchor_blockhash
            or len(anchor_blockhash) > 128):
        return {"status": "invalid_bootstrap_request", "promoted": False}

    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            anchor = await conn.fetchrow(
                """SELECT blockhash,signature_count,pump_transactions,
                          block_provider_ids,block_operator_ids,block_endpoint_hosts,
                          provider_finalized_slots,decode_provider_ids,terminal_outcomes,
                          provider_event_sets,status
                   FROM collector_global_finalized_slot_evidence
                   WHERE slot=$1 AND blockhash=$2 AND status='complete'
                   ORDER BY updated_at DESC LIMIT 1""",
                anchor_slot, anchor_blockhash,
            )
            if anchor is None:
                return {"status": "finalized_anchor_evidence_missing", "promoted": False}

            block_providers = _decode_pair(anchor["block_provider_ids"] or ())
            block_operators = sorted(
                PROVIDER_OPERATOR_BY_ID[item] for item in block_providers or ()
            )
            block_hosts = list(anchor["block_endpoint_hosts"] or [])
            finalized = _json_value(anchor["provider_finalized_slots"])
            decode_providers = _decode_pair(anchor["decode_provider_ids"] or ())
            anchor_transactions = _json_value(anchor["pump_transactions"])
            anchor_outcomes = _json_value(anchor["terminal_outcomes"])
            anchor_event_sets = _json_value(anchor["provider_event_sets"])
            anchor_signature_count = int(anchor["signature_count"])
            if (decode_providers is None
                    or not isinstance(anchor_transactions, list)
                    or not isinstance(anchor_outcomes, dict)
                    or not isinstance(anchor_event_sets, dict)):
                return {"status": "finalized_anchor_terminal_decode_invalid", "promoted": False}
            seen_signatures = set()
            previous_tx_index = -1
            for transaction in anchor_transactions:
                if not isinstance(transaction, dict):
                    return {"status": "finalized_anchor_transaction_set_invalid", "promoted": False}
                signature = transaction.get("signature")
                tx_index = transaction.get("transaction_index")
                programs = transaction.get("program_ids")
                if (not isinstance(signature, str) or not signature or signature in seen_signatures
                        or not isinstance(tx_index, int) or isinstance(tx_index, bool)
                        or tx_index <= previous_tx_index or tx_index >= anchor_signature_count
                        or programs != [PUMP_PROGRAM_ID]):
                    return {"status": "finalized_anchor_transaction_set_invalid", "promoted": False}
                seen_signatures.add(signature)
                previous_tx_index = tx_index
                provider_statuses = anchor_outcomes.get(signature)
                provider_events = anchor_event_sets.get(signature)
                if (not isinstance(provider_statuses, dict)
                        or set(provider_statuses) != set(decode_providers)
                        or any(status not in TERMINAL_DECODE_STATUSES
                               for status in provider_statuses.values())
                        or len(set(provider_statuses.values())) != 1
                        or not isinstance(provider_events, dict)
                        or set(provider_events) != set(decode_providers)
                        or any(not isinstance(provider_events[item], list)
                               for item in decode_providers)):
                    return {"status": "finalized_anchor_terminal_decode_gap", "promoted": False}
                left_events, right_events = (
                    provider_events[item] for item in sorted(decode_providers)
                )
                if _canonical(left_events) != _canonical(right_events):
                    return {"status": "finalized_anchor_provider_event_disagreement", "promoted": False}
                if provider_statuses[decode_providers[0]] == "decoded":
                    previous_event_index = -1
                    for event in left_events:
                        if (not _valid_trade_event_payload(
                                event, signature, anchor_slot, tx_index)
                                or event["event_index"] <= previous_event_index):
                            return {"status": "finalized_anchor_trade_event_invalid", "promoted": False}
                        previous_event_index = event["event_index"]
                elif left_events:
                    return {"status": "unexpected_anchor_events_for_nontrade", "promoted": False}

            if (block_providers is None
                    or list(anchor["block_operator_ids"] or []) != block_operators
                    or len(block_hosts) != 2
                    or any(not isinstance(host, str) or not host for host in block_hosts)
                    or block_hosts != sorted(set(block_hosts))
                    or not isinstance(finalized, dict)
                    or set(finalized) != set(block_providers)
                    or any(not isinstance(value, int) or isinstance(value, bool)
                           or value < anchor_slot for value in finalized.values())):
                return {"status": "finalized_anchor_provenance_invalid", "promoted": False}

            # Create only a pristine cursor. ON CONFLICT never resets existing state.
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors(runtime_id)
                   VALUES($1) ON CONFLICT(runtime_id) DO NOTHING""",
                runtime_id,
            )
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,
                          checkpoint_version,snapshot_generation,mirror_state_count,
                          safe_prefix_slot,safe_prefix_valid,checkpoint_invalidated,
                          provider_quorum_state,slot_coverage_state
                   FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""",
                runtime_id,
            )
            if cursor is None:
                return {"status": "runtime_checkpoint_missing", "promoted": False}

            journal_count = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_runtime_trade_event_journal
                   WHERE runtime_id=$1""",
                runtime_id,
            )
            snapshot_count = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_runtime_trade_event_mirror_state
                   WHERE runtime_id=$1""",
                runtime_id,
            )
            if (int(cursor["checkpoint_version"]) != 1
                    or int(cursor["last_slot"]) != 0
                    or int(cursor["last_transaction_index"]) != 0
                    or int(cursor["last_event_index"]) != 0
                    or int(cursor["snapshot_generation"]) != 0
                    or int(cursor["mirror_state_count"]) != 0
                    or int(cursor["safe_prefix_slot"]) != 0
                    or bool(cursor["safe_prefix_valid"])
                    or not bool(cursor["checkpoint_invalidated"])
                    or _json_value(cursor["provider_quorum_state"]) != {}
                    or _json_value(cursor["slot_coverage_state"]) != {}
                    or int(journal_count or 0) != 0
                    or int(snapshot_count or 0) != 0):
                return {
                    "status": "runtime_not_pristine_new_epoch_required",
                    "promoted": False,
                    "journal_event_count": int(journal_count or 0),
                    "snapshot_mint_count": int(snapshot_count or 0),
                }

            provider_state = {
                "block_provider_ids": list(block_providers),
                "block_operator_ids": block_operators,
                "block_endpoint_hosts": block_hosts,
                "provider_finalized_slots": finalized,
                "anchor_slot": anchor_slot,
                "anchor_blockhash": anchor_blockhash,
            }
            epoch_state = {
                "epoch_kind": "empty_mirror_after_finalized_anchor",
                "epoch_anchor_slot": anchor_slot,
                "epoch_anchor_blockhash": anchor_blockhash,
                "first_included_slot": anchor_slot + 1,
                "mint_scope": "all_dual_provider_confirmed_pump_trade_events_after_anchor",
                "max_mirror_mints": MAX_MIRROR_STATE,
                "anchor_slot_events_included": False,
            }
            await conn.execute(
                """UPDATE collector_runtime_trade_event_cursors
                   SET safe_prefix_slot=$2,
                       safe_prefix_transaction_index=$3,
                       safe_prefix_event_index=$4,
                       safe_prefix_valid=TRUE,
                       checkpoint_invalidated=FALSE,
                       invalidation_reason='verified_empty_epoch_anchor',
                       provider_quorum_state=$5::jsonb,
                       slot_coverage_state=$6::jsonb,
                       checkpoint_updated_at=now()
                   WHERE runtime_id=$1""",
                runtime_id, anchor_slot, MAX_PG_BIGINT, MAX_PG_INTEGER,
                _canonical(provider_state), _canonical(epoch_state),
            )
            return {
                "status": "empty_epoch_bootstrapped",
                "promoted": True,
                "runtime_id": runtime_id,
                "safe_prefix_slot": anchor_slot,
                "first_included_slot": anchor_slot + 1,
                "journal_event_count": 0,
                "snapshot_mint_count": 0,
                "max_mirror_mints": MAX_MIRROR_STATE,
                "anchor_block_provider_ids": list(block_providers),
            }


async def verify_and_advance_runtime_checkpoint(pool, runtime_id: str, scan_id: str) -> dict:
    """Advance only from a previously trusted anchor after full journal/snapshot proof.

    An invalidated legacy checkpoint cannot bootstrap itself. The range anchor
    must equal the runtime's existing valid safe prefix; this prevents a fresh
    arbitrary anchor from blessing an incomplete historical mirror.
    """
    if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
            or not isinstance(scan_id, str) or len(scan_id) != 36):
        return {"status": "invalid_checkpoint_request", "promoted": False}
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,
                          checkpoint_version,snapshot_generation,mirror_state_count,
                          safe_prefix_slot,safe_prefix_valid,checkpoint_invalidated
                   FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""",
                runtime_id,
            )
            if cursor is None:
                return {"status": "runtime_checkpoint_missing", "promoted": False}
            scan = await conn.fetchrow(
                """SELECT anchor_slot,anchor_blockhash,start_slot,end_slot,
                          produced_slots,block_provider_ids,block_operator_ids,
                          block_endpoint_hosts,provider_finalized_slots,provider_slot_lists,
                          skipped_ranges,status
                   FROM collector_global_finalized_slot_scans WHERE scan_id=$1::uuid""",
                scan_id,
            )
            if scan is None or scan["status"] != "enumerated":
                return {"status": "scan_missing_or_invalidated", "promoted": False}
            if (int(cursor["checkpoint_version"]) != 1
                    or not cursor["safe_prefix_valid"] or cursor["checkpoint_invalidated"]
                    or int(cursor["safe_prefix_slot"]) != int(scan["anchor_slot"])):
                return {"status": "anchor_checkpoint_not_trusted", "promoted": False}
            anchor_evidence = await conn.fetchrow(
                """SELECT blockhash,block_provider_ids,block_operator_ids,
                          block_endpoint_hosts,provider_finalized_slots
                   FROM collector_global_finalized_slot_evidence
                   WHERE slot=$1 AND status='complete'
                   ORDER BY updated_at DESC LIMIT 1""",
                int(scan["anchor_slot"]),
            )
            if (anchor_evidence is None
                    or anchor_evidence["blockhash"] != scan["anchor_blockhash"]):
                return {"status": "anchor_block_evidence_missing_or_mismatched", "promoted": False}
            anchor_providers = _decode_pair(anchor_evidence["block_provider_ids"] or ())
            anchor_operators = sorted(
                PROVIDER_OPERATOR_BY_ID[item] for item in anchor_providers or ()
            )
            anchor_hosts = list(anchor_evidence["block_endpoint_hosts"] or [])
            anchor_finalized = _json_value(anchor_evidence["provider_finalized_slots"])
            if (anchor_providers is None
                    or list(anchor_evidence["block_operator_ids"] or []) != anchor_operators
                    or len(anchor_hosts) != 2
                    or any(not isinstance(host, str) or not host for host in anchor_hosts)
                    or anchor_hosts != sorted(set(anchor_hosts))
                    or not isinstance(anchor_finalized, dict)
                    or set(anchor_finalized) != set(anchor_providers)
                    or any(not isinstance(value, int) or isinstance(value, bool)
                           or value < int(scan["anchor_slot"])
                           for value in anchor_finalized.values())):
                return {"status": "anchor_block_provenance_invalid", "promoted": False}
            start_slot, end_slot = int(scan["start_slot"]), int(scan["end_slot"])
            if (start_slot != int(scan["anchor_slot"]) + 1
                    or int(cursor["last_slot"]) > int(scan["anchor_slot"])):
                return {"status": "journal_cursor_outside_anchor", "promoted": False}
            produced = list(scan["produced_slots"])
            if (not produced or produced[-1] != end_slot
                    or produced != sorted(set(produced))):
                return {"status": "range_end_not_verified", "promoted": False}
            provider_slot_lists = _json_value(scan["provider_slot_lists"])
            if (not isinstance(provider_slot_lists, dict)
                    or set(provider_slot_lists) != set(scan["block_provider_ids"])
                    or any(provider_slot_lists[item] != produced
                           for item in provider_slot_lists)):
                return {"status": "provider_slot_list_persistence_mismatch", "promoted": False}
            expected_block_providers = _decode_pair(scan["block_provider_ids"])
            expected_block_operators = sorted(
                PROVIDER_OPERATOR_BY_ID[item] for item in expected_block_providers or ()
            )
            range_finalized = _json_value(scan["provider_finalized_slots"])
            range_hosts = list(scan["block_endpoint_hosts"] or [])
            if (expected_block_providers is None
                    or list(scan["block_operator_ids"] or []) != expected_block_operators
                    or len(range_hosts) != 2
                    or any(not isinstance(host, str) or not host for host in range_hosts)
                    or range_hosts != sorted(set(range_hosts))
                    or not isinstance(range_finalized, dict)
                    or set(range_finalized) != set(expected_block_providers)
                    or any(not isinstance(value, int) or isinstance(value, bool) or value < end_slot
                           for value in range_finalized.values())):
                return {"status": "block_provider_provenance_invalid", "promoted": False}
            evidence_rows = await conn.fetch(
                """SELECT slot,blockhash,previous_blockhash,parent_slot,
                          pump_transactions,block_provider_ids,block_operator_ids,
                          block_endpoint_hosts,provider_finalized_slots,decode_provider_ids,
                          terminal_outcomes,provider_event_sets,status
                   FROM collector_global_finalized_slot_evidence
                   WHERE slot=ANY($1::bigint[]) ORDER BY slot""",
                produced,
            )
            if (len(evidence_rows) != len(produced)
                    or [int(row["slot"]) for row in evidence_rows] != produced
                    or any(row["status"] != "complete" for row in evidence_rows)):
                return {"status": "terminal_or_block_evidence_gap", "promoted": False}
            skips = _json_value(scan["skipped_ranges"])
            persisted_skips = await conn.fetch(
                """SELECT start_slot,end_slot,before_slot,after_slot,
                          before_blockhash,after_blockhash
                   FROM collector_global_finalized_slot_skips
                   WHERE scan_id=$1::uuid ORDER BY start_slot,end_slot""",
                scan_id,
            )
            persisted_skip_values = [{
                "start_slot": int(row["start_slot"]),
                "end_slot": int(row["end_slot"]),
                "before_slot": int(row["before_slot"]),
                "after_slot": int(row["after_slot"]),
                "before_blockhash": row["before_blockhash"],
                "after_blockhash": row["after_blockhash"],
            } for row in persisted_skips]
            if _canonical(persisted_skip_values) != _canonical(skips):
                return {"status": "persisted_skip_interval_mismatch", "promoted": False}
            previous_slot = int(scan["anchor_slot"])
            previous_hash = scan["anchor_blockhash"]
            transaction_index_by_signature: dict[str, tuple[int, int]] = {}
            outcomes_by_signature: dict[str, dict[str, str]] = {}
            event_sets_by_signature: dict[str, dict[str, list[dict]]] = {}
            decode_providers = set()
            for row in evidence_rows:
                block = {
                    "status": "complete",
                    "slot": int(row["slot"]),
                    "parent_slot": int(row["parent_slot"]),
                    "previous_blockhash": row["previous_blockhash"],
                    "blockhash": row["blockhash"],
                }
                lineage = advance_finalized_block_lineage(previous_slot, previous_hash, block)
                if not lineage.get("complete"):
                    return {"status": "persisted_lineage_discontinuity", "promoted": False}
                previous_slot, previous_hash = int(row["slot"]), row["blockhash"]
                transactions = _json_value(row["pump_transactions"])
                outcomes = _json_value(row["terminal_outcomes"])
                event_sets = _json_value(row["provider_event_sets"])
                if (not isinstance(transactions, list) or not isinstance(outcomes, dict)
                        or not isinstance(event_sets, dict)):
                    return {"status": "persisted_terminal_evidence_invalid", "promoted": False}
                block_pair = _decode_pair(row["block_provider_ids"] or ())
                decode_pair = _decode_pair(row["decode_provider_ids"] or ())
                block_finalized = _json_value(row["provider_finalized_slots"])
                if (block_pair is None or block_pair != expected_block_providers
                        or list(row["block_operator_ids"] or []) != expected_block_operators
                        or list(row["block_endpoint_hosts"] or []) != range_hosts
                        or not isinstance(block_finalized, dict)
                        or set(block_finalized) != set(expected_block_providers)
                        or any(not isinstance(value, int) or isinstance(value, bool)
                               or value < int(row["slot"])
                               for value in block_finalized.values())):
                    return {"status": "block_provider_provenance_mismatch", "promoted": False}
                if decode_pair is None or decode_pair != _decode_pair(configured_provider_ids()):
                    return {"status": "decode_quorum_not_configured_ab_pair", "promoted": False}
                providers = set(decode_pair)
                decode_providers.update(providers)
                for item in transactions:
                    if not isinstance(item, dict):
                        return {"status": "pump_transaction_identity_invalid", "promoted": False}
                    signature = item.get("signature")
                    transaction_index = item.get("transaction_index")
                    program_ids = item.get("program_ids")
                    if (not isinstance(signature, str) or not signature
                            or not isinstance(transaction_index, int)
                            or isinstance(transaction_index, bool) or transaction_index < 0
                            or not isinstance(program_ids, list) or not program_ids
                            or any(not isinstance(program, str) or not program for program in program_ids)):
                        return {"status": "pump_transaction_identity_invalid", "promoted": False}
                    if signature in transaction_index_by_signature:
                        return {"status": "duplicate_signature_in_prefix", "promoted": False}
                    transaction_index_by_signature[signature] = (
                        int(row["slot"]), transaction_index,
                    )
                    provider_map = outcomes.get(signature)
                    if (not isinstance(provider_map, dict) or set(provider_map) != providers
                            or any(status not in TERMINAL_DECODE_STATUSES
                                   for status in provider_map.values())
                            or len(set(provider_map.values())) != 1):
                        return {"status": "terminal_outcome_gap_or_provider_disagreement",
                                "promoted": False}
                    provider_event_map = event_sets.get(signature)
                    if (not isinstance(provider_event_map, dict)
                            or set(provider_event_map) != providers
                            or any(not isinstance(provider_event_map[item], list)
                                   for item in providers)):
                        return {"status": "provider_trade_event_set_missing", "promoted": False}
                    outcomes_by_signature[signature] = provider_map
                    event_sets_by_signature[signature] = provider_event_map
            if len(decode_providers) != 2:
                return {"status": "decode_provider_pair_changed", "promoted": False}
            if previous_slot != end_slot:
                return {"status": "range_end_not_verified", "promoted": False}

            expected_journal: dict[tuple[int, int, int], dict] = {}
            for signature, (slot, tx_index) in transaction_index_by_signature.items():
                status_map = outcomes_by_signature[signature]
                if len(set(status_map.values())) != 1:
                    return {"status": "provider_decode_status_disagreement", "promoted": False}
                provider_events = [
                    event_sets_by_signature[signature][provider_id]
                    for provider_id in sorted(decode_providers)
                ]
                if _canonical(provider_events[0]) != _canonical(provider_events[1]):
                    return {"status": "dual_provider_trade_event_disagreement", "promoted": False}
                if any(status == "decoded" for status in status_map.values()):
                    previous_event_index = -1
                    for event in provider_events[0]:
                        if not _valid_trade_event_payload(event, signature, slot, tx_index):
                            return {"status": "trade_event_payload_invalid", "promoted": False}
                        if event["event_index"] <= previous_event_index:
                            return {"status": "trade_event_order_invalid", "promoted": False}
                        previous_event_index = event["event_index"]
                        key = (slot, tx_index, event["event_index"])
                        if key in expected_journal:
                            return {"status": "duplicate_trade_event_position", "promoted": False}
                        expected_journal[key] = event
                elif any(provider_events):
                    return {"status": "unexpected_trade_event_for_terminal_nontrade", "promoted": False}
            journal_rows = await conn.fetch(
                """SELECT slot,transaction_index,event_index,signature,event_payload
                   FROM collector_runtime_trade_event_journal
                   WHERE runtime_id=$1 AND slot BETWEEN $2 AND $3
                   ORDER BY slot,transaction_index,event_index""",
                runtime_id, start_slot, end_slot,
            )
            actual_journal = {}
            for row in journal_rows:
                key = (int(row["slot"]), int(row["transaction_index"]), int(row["event_index"]))
                payload = _json_value(row["event_payload"])
                if (row["signature"] not in transaction_index_by_signature
                        or key in actual_journal or not isinstance(payload, dict)):
                    return {"status": "journal_contains_uncovered_or_duplicate_event", "promoted": False}
                actual_journal[key] = payload
            if (set(actual_journal) != set(expected_journal)
                    or any(_canonical(actual_journal[key]) != _canonical(expected_journal[key])
                           for key in expected_journal)):
                return {"status": "journal_trade_event_reconciliation_gap", "promoted": False}

            cursor_key = (
                int(cursor["last_slot"]),
                int(cursor["last_transaction_index"]),
                int(cursor["last_event_index"]),
            )
            if cursor_key > (end_slot, MAX_PG_BIGINT, MAX_PG_INTEGER):
                return {"status": "journal_cursor_beyond_verified_range", "promoted": False}
            latest_journal_key = await conn.fetchrow(
                """SELECT slot,transaction_index,event_index
                   FROM collector_runtime_trade_event_journal
                   WHERE runtime_id=$1
                   ORDER BY slot DESC,transaction_index DESC,event_index DESC LIMIT 1""",
                runtime_id,
            )
            observed_journal_key = (
                (int(latest_journal_key["slot"]), int(latest_journal_key["transaction_index"]),
                 int(latest_journal_key["event_index"]))
                if latest_journal_key is not None else (0, 0, 0)
            )
            if observed_journal_key != cursor_key:
                return {"status": "journal_cursor_row_mismatch", "promoted": False}
            snapshot_diff = await conn.fetchval(
                """WITH latest AS (
                     SELECT DISTINCT ON (event_payload->>'mint')
                       event_payload->>'mint' AS mint,slot,transaction_index,event_index,event_payload
                     FROM collector_runtime_trade_event_journal
                     WHERE runtime_id=$1
                     ORDER BY event_payload->>'mint',slot DESC,transaction_index DESC,event_index DESC
                   ), expected AS (
                     SELECT * FROM latest
                     ORDER BY slot DESC,transaction_index DESC,event_index DESC,mint DESC
                     LIMIT $2
                   ), actual AS (
                     SELECT mint,slot,transaction_index,event_index,event_payload
                     FROM collector_runtime_trade_event_mirror_state WHERE runtime_id=$1
                   )
                   SELECT COUNT(*)::bigint FROM (
                     SELECT 1 FROM expected e FULL OUTER JOIN actual a USING(mint)
                     WHERE e.mint IS NULL OR a.mint IS NULL
                        OR ROW(e.slot,e.transaction_index,e.event_index,e.event_payload)
                           IS DISTINCT FROM
                           ROW(a.slot,a.transaction_index,a.event_index,a.event_payload)
                   ) differences""",
                runtime_id, MAX_MIRROR_STATE,
            )
            actual_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_mirror_state WHERE runtime_id=$1",
                runtime_id,
            )
            if (int(snapshot_diff or 0) != 0
                    or int(actual_count or 0) != int(cursor["mirror_state_count"] or 0)):
                return {"status": "snapshot_journal_reconciliation_gap", "promoted": False}
            await conn.execute(
                """UPDATE collector_runtime_trade_event_cursors
                   SET safe_prefix_slot=$2,
                       safe_prefix_transaction_index=$3,
                       safe_prefix_event_index=$4,
                       safe_prefix_valid=TRUE,
                       checkpoint_invalidated=FALSE,
                       invalidation_reason='verified_global_finalized_prefix',
                       provider_quorum_state=$5::jsonb,
                       slot_coverage_state=$6::jsonb,
                       checkpoint_updated_at=now()
                   WHERE runtime_id=$1""",
                runtime_id, end_slot, MAX_PG_BIGINT, MAX_PG_INTEGER,
                _canonical({"block_provider_ids": sorted(scan["block_provider_ids"]),
                            "decode_provider_ids": sorted(decode_providers)}),
                _canonical({"scan_id": scan_id, "anchor_slot": int(scan["anchor_slot"]),
                            "end_slot": end_slot, "produced_slots": produced,
                            "skipped_ranges": skips}),
            )
            return {
                "status": "safe_prefix_advanced",
                "promoted": True,
                "runtime_id": runtime_id,
                "anchor_slot": int(scan["anchor_slot"]),
                "safe_prefix_slot": end_slot,
                "snapshot_generation": int(cursor["snapshot_generation"]),
                "journal_event_count": len(journal_rows),
                "verified_pump_transaction_count": len(transaction_index_by_signature),
            }
