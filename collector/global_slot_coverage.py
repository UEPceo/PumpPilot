"""Pure, fail-closed evidence reducer for global finalized Pump slot coverage.

This module deliberately does not perform RPC, persistence, or checkpoint promotion.
It canonicalizes independent finalized getBlock witnesses and proves produced-block
ancestry. Transaction terminality is a separate input and cannot be inferred from
an absent TradeEvent journal row.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable
from urllib.parse import urlsplit

from .slot_coverage import block_evidence


# Provider IDs are deployment identities, not arbitrary labels. Unknown IDs fail
# closed until their operator ownership is reviewed and added here.
PROVIDER_OPERATOR_BY_ID = {
    "publicnode": "publicnode",
    "solana-public": "solana-foundation",
    "helius": "helius",
    "alchemy": "alchemy",
    "orbitflare": "orbitflare",
    "solanatracker": "solanatracker",
    "ankr": "ankr",
}

TERMINAL_DECODE_STATUSES = frozenset({
    "decoded",
    "no_matching_instruction",
    "failed_transaction",
})


def _valid_slot(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _ordered_signatures(block: dict) -> list[str] | None:
    transactions = block.get("transactions")
    if not isinstance(transactions, list):
        return None
    signatures: list[str] = []
    for entry in transactions:
        if not isinstance(entry, dict):
            return None
        transaction = entry.get("transaction")
        signature_list = transaction.get("signatures") if isinstance(transaction, dict) else None
        if not isinstance(signature_list, list) or not signature_list:
            return None
        signature = signature_list[0]
        if not isinstance(signature, str) or not signature:
            return None
        signatures.append(signature)
    if len(signatures) != len(set(signatures)):
        return None
    return signatures


def _signature_digest(signatures: Iterable[str]) -> str:
    # Preserve canonical transaction order; do not sort away a provider's
    # transaction-index disagreement.
    encoded = json.dumps(list(signatures), separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("ascii")).hexdigest()


def build_finalized_provider_witness(
    slot: int,
    provider_id: str,
    endpoint_url: str,
    finalized_slot: int,
    block: Any,
    program_ids: set[str],
) -> dict | None:
    """Return a canonical provider witness, or None when any proof is absent.

    The caller must have requested getBlock at finalized commitment. The
    finalized_slot watermark is independently fetched from the same provider.
    """
    if (not _valid_slot(slot) or not isinstance(provider_id, str)
            or provider_id not in PROVIDER_OPERATOR_BY_ID
            or not isinstance(endpoint_url, str)
            or not _valid_slot(finalized_slot) or finalized_slot < slot
            or not isinstance(program_ids, set) or not program_ids):
        return None
    parsed_endpoint = urlsplit(endpoint_url)
    endpoint_host = (parsed_endpoint.hostname or "").lower().rstrip(".")
    if (parsed_endpoint.scheme != "https" or not endpoint_host
            or parsed_endpoint.username or parsed_endpoint.password):
        return None
    if not isinstance(block, dict):
        return None
    previous_blockhash = block.get("previousBlockhash")
    if not isinstance(previous_blockhash, str) or not previous_blockhash:
        return None
    evidence = block_evidence(block, program_ids)
    signatures = _ordered_signatures(block)
    if evidence is None or signatures is None:
        return None
    pump_transactions = []
    watched = evidence["watched_pairs"]
    for transaction_index, signature in enumerate(signatures):
        programs = sorted(program for sig, program in watched if sig == signature)
        if programs:
            pump_transactions.append({
                "signature": signature,
                "transaction_index": transaction_index,
                "program_ids": programs,
            })
    return {
        "slot": slot,
        "provider_id": provider_id,
        "operator_id": PROVIDER_OPERATOR_BY_ID[provider_id],
        "endpoint_host": endpoint_host,
        "finalized_slot": finalized_slot,
        "blockhash": evidence["blockhash"],
        "previous_blockhash": previous_blockhash,
        "parent_slot": evidence["parent_slot"],
        "signature_count": len(signatures),
        "signature_digest": _signature_digest(signatures),
        "pump_transactions": pump_transactions,
        "pump_transaction_count": len(pump_transactions),
    }


def reconcile_finalized_provider_witnesses(witnesses: Iterable[dict]) -> dict:
    """Require exactly two independent, fully matching finalized witnesses."""
    items = list(witnesses)
    if len(items) != 2 or any(not isinstance(item, dict) for item in items):
        return {"status": "incomplete_provider_witnesses", "complete": False}
    left, right = items
    # Revalidate identity at the trust boundary; do not trust caller-supplied
    # operator labels merely because the witness is a dict.
    if any(
        item.get("provider_id") not in PROVIDER_OPERATOR_BY_ID
        or item.get("operator_id") != PROVIDER_OPERATOR_BY_ID.get(item.get("provider_id"))
        or not isinstance(item.get("endpoint_host"), str)
        or not item.get("endpoint_host")
        for item in items
    ):
        return {"status": "invalid_provider_identity", "complete": False}
    if (left["provider_id"] == right["provider_id"]
            or left["operator_id"] == right["operator_id"]
            or left["endpoint_host"] == right["endpoint_host"]):
        return {"status": "non_independent_provider_witnesses", "complete": False}
    fields = (
        "slot", "blockhash", "previous_blockhash", "parent_slot",
        "signature_count", "signature_digest", "pump_transactions",
        "pump_transaction_count",
    )
    if any(left.get(field) != right.get(field) for field in fields):
        return {
            "status": "provider_disagreement",
            "complete": False,
            "provider_ids": [left["provider_id"], right["provider_id"]],
        }
    slot = left.get("slot")
    if not _valid_slot(slot):
        return {"status": "invalid_slot", "complete": False}
    if any(not _valid_slot(item.get("finalized_slot"))
           or item["finalized_slot"] < slot for item in items):
        return {"status": "not_finalized_by_both_providers", "complete": False}
    return {
        "status": "enumerated",
        "complete": False,
        "slot": slot,
        "blockhash": left["blockhash"],
        "previous_blockhash": left["previous_blockhash"],
        "parent_slot": left["parent_slot"],
        "provider_ids": sorted([left["provider_id"], right["provider_id"]]),
        "operator_ids": sorted([left["operator_id"], right["operator_id"]]),
        "endpoint_hosts": sorted([left["endpoint_host"], right["endpoint_host"]]),
        "provider_finalized_slots": {
            item["provider_id"]: item["finalized_slot"] for item in items
        },
        "signature_count": left["signature_count"],
        "signature_digest": left["signature_digest"],
        "pump_transactions": left["pump_transactions"],
        "pump_transaction_count": left["pump_transaction_count"],
        "terminal_transaction_count": 0,
        "decode_gap_signatures": [
            item["signature"] for item in left["pump_transactions"]
        ],
    }


def attach_terminal_decode_outcomes(
    reconciled: dict,
    outcomes: dict[str, dict[str, str]],
    *,
    decode_provider_ids: Iterable[str],
) -> dict:
    """Complete only after both providers terminally classify every Pump transaction."""
    if not isinstance(reconciled, dict) or reconciled.get("status") != "enumerated":
        return {"status": "coverage_not_enumerated", "complete": False}
    if not isinstance(outcomes, dict):
        return {"status": "invalid_terminal_outcomes", "complete": False}
    required = {
        item["signature"] for item in reconciled["pump_transactions"]
    }
    try:
        decode_ids = tuple(decode_provider_ids)
    except TypeError:
        return {"status": "invalid_decode_quorum", "complete": False}
    if (len(decode_ids) != 2 or len(set(decode_ids)) != 2
            or any(provider_id not in PROVIDER_OPERATOR_BY_ID for provider_id in decode_ids)
            or PROVIDER_OPERATOR_BY_ID[decode_ids[0]] == PROVIDER_OPERATOR_BY_ID[decode_ids[1]]):
        return {"status": "invalid_decode_quorum", "complete": False}
    provider_ids = set(decode_ids)
    if set(outcomes) - required:
        return {"status": "unexpected_terminal_outcome", "complete": False}
    if any(not isinstance(signature, str) or not isinstance(provider_map, dict)
           for signature, provider_map in outcomes.items()):
        return {"status": "invalid_terminal_outcomes", "complete": False}
    gaps = []
    accepted: dict[str, dict[str, str]] = {}
    for signature in sorted(required):
        provider_map = outcomes.get(signature)
        if not isinstance(provider_map, dict) or set(provider_map) != provider_ids:
            gaps.append(signature)
            continue
        if any(not isinstance(status, str) or status not in TERMINAL_DECODE_STATUSES
               for status in provider_map.values()):
            gaps.append(signature)
            continue
        accepted[signature] = {
            provider_id: provider_map[provider_id]
            for provider_id in sorted(provider_ids)
        }
    result = dict(reconciled)
    result["terminal_transaction_count"] = len(required) - len(gaps)
    result["decode_gap_signatures"] = gaps
    result["complete"] = not gaps
    result["status"] = "complete" if not gaps else "terminal_decode_gap"
    result["terminal_outcomes"] = accepted
    return result

def advance_finalized_block_lineage(
    previous_slot: int,
    previous_blockhash: str,
    current: dict,
) -> dict:
    """Prove the next produced block descends directly from the prior anchor.

    A parent-slot jump proves the intervening slot numbers were skipped on
    this finalized chain; it does not manufacture getBlock rows for them.
    """
    if (not _valid_slot(previous_slot) or not isinstance(previous_blockhash, str)
            or not previous_blockhash or not isinstance(current, dict)
            or current.get("status") not in {"enumerated", "complete"}):
        return {"status": "invalid_lineage_input", "complete": False}
    slot = current.get("slot")
    if not _valid_slot(slot) or slot <= previous_slot:
        return {"status": "non_monotonic_slot", "complete": False}
    if (current.get("parent_slot") != previous_slot
            or current.get("previous_blockhash") != previous_blockhash):
        return {"status": "block_lineage_discontinuity", "complete": False}
    return {
        "status": "lineage_verified",
        "complete": True,
        "previous_slot": previous_slot,
        "slot": slot,
        # Keep the reducer bounded even after a long collector outage.
        # The persistence worker materializes this interval in bounded batches.
        "skipped_slot_start": previous_slot + 1 if slot > previous_slot + 1 else None,
        "skipped_slot_end": slot - 1 if slot > previous_slot + 1 else None,
        "skipped_slot_count": max(0, slot - previous_slot - 1),
        "blockhash": current.get("blockhash"),
    }
