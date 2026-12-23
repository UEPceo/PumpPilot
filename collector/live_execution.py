"""Mainnet LIVE execution runner.

Accepts a single exact unsigned swap plan (Jupiter order or Pump/PumpSwap).
It validates the plan against the execution request, re-checks the durable
LIVE gate immediately before signing and immediately before broadcast,
enforces the dynamic risk limits (open positions, daily realized loss,
exact-quantity exits) and the USD calibration policy (collector/live_risk.py:
every BUY must carry a learner bucket and a fresh SOL/USD price in its
request evidence and reserves its USD notional against the $50-$100 policy
in the same transaction as the journal reservation, before signing; a
reconciled SELL records the realized USD PnL close), signs via Turnkey
Mainnet, dual-simulates, broadcasts
at most once, then reconciles finalized metadata from two independent
Mainnet RPCs. It never writes PAPER fills and never invents a fill: a fill
exists only after two providers agree on finalized metadata.

This mirrors ``devnet_pump_runner`` step for step, with the Mainnet genesis
hash, the LIVE gates and the LIVE journal. The Devnet runner is untouched.
"""
from __future__ import annotations

import base64
import hashlib
import os
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
from typing import Any
from uuid import UUID

import aiohttp

from .live_execution_journal import (
    LiveExecutionJournalConflict,
    append_execution_event,
    bind_execution_expiry,
    count_live_open_positions,
    live_daily_realized_pnl_lamports,
    load_execution,
    load_open_buy_for_sell,
    reserve_execution_with_event,
    transition_execution_with_event,
    transition_execution_with_events,
)
from .live_gates import (
    MAINNET_GENESIS_HASH,
    LiveGateError,
    require_live_gate,
)
from .live_order_preflight import (
    MAX_ENTRY_PRICE_IMPACT_PCT,
    MAX_EXIT_PRICE_IMPACT_PCT,
    SOL_MINT,
    check_dual_rpc_blockhash_expiry,
    fetch_execution_order,
    slippage_band_within_limit,
)
from .live_rpc import (
    LiveExecutionError,
    RpcEndpoint,
    broadcast_idempotently,
    fetch_finalized_transaction_pair,
    observe_signature_on_two_rpcs,
    reconcile_dual_finalized_attempts,
    reconcile_dual_finalized_swaps,
    resolve_mainnet_rpc_endpoints,
    simulate_signed_on_two_rpcs,
    simulate_unsigned_on_two_rpcs,
    verify_signed_transaction_pair,
    wait_finalized_on_two_rpcs,
)
from .live_risk import (
    LiveRiskBlocked,
    record_live_close_conn,
    record_live_open_conn,
    validate_bucket,
)
from .live_sell_preflight import reconcile_dual_rpc_owner_token_balance

JUPITER_AGGREGATOR_PROGRAM_ID = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4"
LAMPORTS_PER_SOL = 1_000_000_000
# All-in BUY cash reserve: the slippage reserve the cost model
# already assumes, 2 legs x 50 bps of input (mirrors
# execution_venue.SLIPPAGE_RESERVE_FRACTION), rounded up.
ALL_IN_SLIPPAGE_RESERVE_BPS = 100


@dataclass(frozen=True)
class LiveSubmissionPermit:
    """Python runner equivalent of engine::MainnetSubmissionPermit (no expiry slot).

    Expiry is enforced by the fresh gate re-read immediately before broadcast,
    not by this object: a permit built from a stale gate read cannot survive
    the re-check. The Rust contract keeps its own slot-bounded permit.
    """
    operator_armed: bool
    kill_switch_disengaged: bool
    expected_genesis_hash: str

    def validate(self) -> None:
        if self.operator_armed is not True:
            raise LiveExecutionError("live_submission_not_armed")
        if self.kill_switch_disengaged is not True:
            raise LiveExecutionError("live_submission_kill_switch_engaged")
        if self.expected_genesis_hash != MAINNET_GENESIS_HASH:
            raise LiveExecutionError("live_submission_genesis_mismatch")


def validate_live_submission_receipt(
    receipt: dict[str, Any], *, expected_message_digest: str,
    expected_signature: str, simulation: dict[str, Any],
    permit: LiveSubmissionPermit,
) -> None:
    permit.validate()
    if (not isinstance(receipt, dict) or receipt.get("cluster") != "mainnet-beta"
            or receipt.get("accepted") is not True or receipt.get("finalized") is not False
            or receipt.get("message_digest") != expected_message_digest
            or receipt.get("signature") != expected_signature
            or not re.fullmatch(r"[0-9a-f]{64}", expected_message_digest or "")
            or not isinstance(expected_signature, str)
            or not 64 <= len(expected_signature) <= 88
            or not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]+", expected_signature)):
        raise LiveExecutionError("live_submission_receipt_contract_invalid")
    if (not isinstance(simulation, dict) or simulation.get("signature") != expected_signature
            or simulation.get("signature_verified") is not True
            or not isinstance(simulation.get("rpc_a"), dict)
            or not isinstance(simulation.get("rpc_b"), dict)):
        raise LiveExecutionError("live_submission_receipt_simulation_invalid")
    slots = [simulation["rpc_a"].get("slot"), simulation["rpc_b"].get("slot")]
    if any(isinstance(v, bool) or not isinstance(v, int) or v <= 0 for v in slots) or abs(slots[0] - slots[1]) > 32:
        raise LiveExecutionError("live_submission_receipt_simulation_invalid")


def _failure(exc: Exception) -> str:
    value = str(exc)
    return value if 1 <= len(value) <= 96 and re.fullmatch(r"[a-z0-9_]+", value) else type(exc).__name__.lower()


def _sha(value: str) -> str:
    return hashlib.sha256(base64.b64decode(value, validate=True)).hexdigest()


def _recent_blockhash_from_transaction(transaction_b64: str) -> str:
    from solders.transaction import VersionedTransaction
    try:
        raw = base64.b64decode(transaction_b64, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
        return str(tx.message.recent_blockhash)
    except Exception:
        raise LiveExecutionError("live_transaction_blockhash_unreadable") from None


def _require_live_broadcast_approval(confirm: bool) -> None:
    if confirm is not True:
        raise LiveExecutionError("live_explicit_confirmation_required")
    if os.getenv("PUMPPILOT_LIVE_BROADCAST_APPROVED", "").strip().lower() != "true":
        raise LiveExecutionError("live_broadcast_not_approved")


async def _persist_attempt_cost(conn, attempt, *, execution_id, trade_id=None, leg, wallet,
                                last_valid_block_height=None,
                                recent_blockhash=None) -> bool:
    """Adapt + persist the attempt-cost manifest; True iff complete.

    Incomplete evidence stays all_in_cost_complete=False and nothing
    is stored as zero cost.
    """
    from .all_in_cost_model import (
        AttemptCostError, attempt_cost_from_reconcile, persist_attempt_cost,
    )
    try:
        manifest = attempt_cost_from_reconcile(
            attempt, trade_id=str(trade_id or execution_id), attempt_id=str(execution_id),
            leg=leg or "unknown", wallet=wallet,
            last_valid_block_height=last_valid_block_height,
            recent_blockhash=recent_blockhash)
    except AttemptCostError:
        return False
    await persist_attempt_cost(conn, manifest)
    return True


async def _try_seal_live_trade(conn, *, buy_execution_id, sell_execution_id) -> dict[str, Any]:
    """Seal after execution reconciliation without rewriting its terminal status."""
    from .all_in_cost_model import seal_live_closed_trade_outcome
    try:
        sealed = await seal_live_closed_trade_outcome(
            conn, buy_execution_id=str(buy_execution_id),
            sell_execution_id=str(sell_execution_id),
        )
        return {
            "closed_trade_outcome_sealed": sealed is not None,
            "closed_trade_manifest_digest": sealed.get("manifest_digest") if sealed else None,
            "closed_trade_outcome_pending": sealed is None,
        }
    except Exception as exc:
        return {
            "closed_trade_outcome_sealed": False,
            "closed_trade_manifest_digest": None,
            "closed_trade_outcome_pending": True,
            "closed_trade_outcome_error": _failure(exc),
        }


async def _broadcast_live(session, rpc_a, rpc_b, signed_b64, signature, *,
                          wallet, simulation, permit: LiveSubmissionPermit):
    from solders.transaction import VersionedTransaction
    permit.validate()
    raw = base64.b64decode(signed_b64, validate=True)
    tx = VersionedTransaction.from_bytes(raw)
    if str(tx.signatures[0]) != signature or str(tx.message.account_keys[0]) != wallet:
        raise LiveExecutionError("live_signed_transaction_binding_mismatch")
    result = await broadcast_idempotently(
        session, rpc_a, rpc_b, signed_b64, signature,
        expected_wallet=wallet, simulation_evidence=simulation,
        execution_status="simulated", confirm_live_execution=True,
    )
    return result



def _evidence_fee_caps(request: dict[str, Any]) -> tuple[int | None, int | None]:
    """Declared (priority, all-in) fee caps from request evidence.

    Caps are enforced only when present; a present-but-invalid cap
    is a malformed request and raises rather than being ignored.
    """
    evidence = request.get("request_evidence")
    if not isinstance(evidence, dict):
        return None, None
    caps = []
    for field in ("max_priority_fee_lamports", "max_all_in_fee_lamports"):
        value = evidence.get(field)
        if value is None:
            caps.append(None)
            continue
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise LiveExecutionError(f"live_{field}_invalid")
        caps.append(value)
    return caps[0], caps[1]


def _plan_fee_lamports(plan: dict[str, Any], request: dict[str, Any]):
    """(signature, priority, rent, jito_tip) lamports, None if unknown.

    Jupiter plans carry the router network fees; Pump/PumpSwap
    callers declare the same fields in request evidence. Unknown is
    None, never zero: an unmeasured fee cannot enter an all-in
    notional or satisfy a declared cap.
    """
    fees = plan.get("jupiter_network_fees")
    if isinstance(fees, dict):
        values = (fees.get("signatureFeeLamports"),
                  fees.get("prioritizationFeeLamports"),
                  fees.get("rentFeeLamports"))
    else:
        evidence = request.get("request_evidence")
        evidence = evidence if isinstance(evidence, dict) else {}
        values = (evidence.get("signature_fee_lamports"),
                  evidence.get("priority_fee_lamports"),
                  evidence.get("rent_fee_lamports",
                                       evidence.get("rent_lamports")))
    evidence = request.get("request_evidence")
    tip = evidence.get("jito_tip_lamports") if isinstance(evidence, dict) else None
    if tip is None:
        tip = plan.get("jito_tip_lamports")
    parsed = []
    for value in (*values, tip):
        if value is None:
            parsed.append(None)
        elif isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise LiveExecutionError("live_plan_fee_lamports_invalid")
        else:
            parsed.append(value)
    return tuple(parsed)


def _enforce_plan_fee_caps(plan: dict[str, Any], request: dict[str, Any]) -> None:
    """Declared priority/all-in caps bind the plan's actual fees."""
    max_priority, max_all_in = _evidence_fee_caps(request)
    if max_priority is None and max_all_in is None:
        return
    signature, priority, rent, tip = _plan_fee_lamports(plan, request)
    if max_priority is not None:
        if priority is None:
            raise LiveExecutionError("live_priority_fee_missing_for_cap")
        if priority > max_priority:
            raise LiveExecutionError("live_priority_fee_above_cap")
    if max_all_in is not None:
        if signature is None or priority is None or rent is None:
            raise LiveExecutionError("live_all_in_fees_incomplete_for_cap")
        if signature + priority + rent + (tip or 0) > max_all_in:
            raise LiveExecutionError("live_all_in_fees_above_cap")


def _enforce_impact_gate(leg: str, raw_impact: Any) -> None:
    try:
        impact = Decimal(str(raw_impact))
    except (InvalidOperation, ValueError, TypeError):
        raise LiveExecutionError("live_price_impact_missing_or_invalid") from None
    cap = (MAX_ENTRY_PRICE_IMPACT_PCT if leg == "buy"
           else MAX_EXIT_PRICE_IMPACT_PCT)
    if not impact.is_finite() or abs(impact) > cap:
        raise LiveExecutionError("live_price_impact_above_gate")

# ---------------------------------------------------------------------------
# Unsigned plan builders
# ---------------------------------------------------------------------------

async def build_unsigned_live_jupiter_plan(
    session: aiohttp.ClientSession, *, request: dict[str, Any],
) -> dict[str, Any]:
    """Fetch one exact Jupiter order for the request leg; never signs or simulates a fill.

    For a SELL the wallet's token balance is reconciled on two RPCs first, so
    the order is only built for tokens the wallet actually holds. The order
    parser already binds input/output mints, taker and exact input amount;
    this builder additionally requires the router's minimum output to meet
    the request floor.
    """
    if request.get("cluster") != "mainnet-beta":
        raise ValueError("live_jupiter_plan_request_must_be_mainnet")
    leg = request.get("leg")
    if leg not in {"buy", "sell"}:
        raise ValueError("live_jupiter_plan_leg_invalid")
    wallet = request.get("wallet")
    mint = request.get("input_mint") if leg == "sell" else request.get("output_mint")
    if leg == "buy":
        if request.get("input_mint") != SOL_MINT or request.get("output_mint") == SOL_MINT:
            raise ValueError("live_jupiter_buy_mint_direction_invalid")
        input_mint, output_mint = SOL_MINT, request["output_mint"]
    else:
        if request.get("output_mint") != SOL_MINT or request.get("input_mint") == SOL_MINT:
            raise ValueError("live_jupiter_sell_mint_direction_invalid")
        input_mint, output_mint = request["input_mint"], SOL_MINT
        await reconcile_dual_rpc_owner_token_balance(
            session, mint=input_mint, owner=wallet,
            required_amount_raw=int(request["input_amount_raw"]),
        )
    max_priority, max_all_in = _evidence_fee_caps(request)
    order = await fetch_execution_order(
        session, input_mint=input_mint, output_mint=output_mint,
        amount=int(request["input_amount_raw"]), taker=wallet,
        max_priority_fee_lamports=max_priority,
        max_all_in_fee_lamports=max_all_in,
    )
    if order["min_out_amount"] < int(request["minimum_output_raw"]):
        raise LiveExecutionError("live_jupiter_minimum_output_below_request_floor")
    # Blockhash freshness is checked again immediately before signing; this
    # call only rejects a plan that is already stale at build time.
    await check_dual_rpc_blockhash_expiry(session, order["last_valid_block_height"])
    return {
        "status": "unsigned_live_plan", "cluster": "mainnet-beta",
        "signed": False, "simulated": False, "broadcast": False,
        "execution_ready": False, "paper_fill_created": False,
        "unsigned_transaction_base64": order["transaction"],
        "transaction_sha256": hashlib.sha256(
            base64.b64decode(order["transaction"], validate=True)
        ).hexdigest(),
        "wallet": wallet, "mint": mint, "quote_mint": SOL_MINT,
        "curve_or_pool": JUPITER_AGGREGATOR_PROGRAM_ID, "venue": "jupiter", "leg": leg,
        "input_mint": input_mint, "output_mint": output_mint,
        "input_amount_raw": str(request["input_amount_raw"]),
        "minimum_output_raw": str(request["minimum_output_raw"]),
        "jupiter_request_id": order["request_id"],
        "jupiter_router": order["router"],
        "jupiter_route_labels": order["route_labels"],
        "jupiter_out_amount": str(order["out_amount"]),
        "jupiter_min_out_amount": str(order["min_out_amount"]),
        "jupiter_price_impact": order["price_impact"],
        "jupiter_network_fees": order["network_fees"],
        "jupiter_missing_network_fees": order["missing_network_fees"],
        "last_valid_block_height": order["last_valid_block_height"],
        "recent_blockhash": _recent_blockhash_from_transaction(order["transaction"]),
        "lookup_table_evidence": order["lookup_table_evidence"],
        "transaction_integrity": order["transaction_integrity"],
    }


def build_unsigned_live_pump_plan(*, request: dict[str, Any], accounts: dict[str, str],
                                  account_evidence: dict[str, Any], venue: str, leg: str,
                                  recent_blockhash: str,
                                  last_valid_block_height: int) -> dict[str, Any]:
    """Compile one exact unsigned Pump/PumpSwap transaction; never signs or simulates."""
    from .pump_instruction_builder import build_unsigned_swap_transaction
    if not isinstance(request, dict) or request.get("cluster") != "mainnet-beta":
        raise ValueError("live_pump_plan_request_must_be_mainnet")
    if venue not in {"pump", "pumpswap"} or leg not in {"buy", "sell"}:
        raise ValueError("live_pump_venue_or_leg_invalid")
    if not isinstance(accounts, dict) or not isinstance(account_evidence, dict):
        raise ValueError("live_pump_plan_account_map_invalid")
    wallet = accounts.get("user")
    mint = accounts.get("base_mint")
    quote_mint = accounts.get("quote_mint")
    curve_or_pool = accounts.get("bonding_curve") if venue == "pump" else accounts.get("pool")
    if (wallet != request.get("wallet") or curve_or_pool != request.get("pool")
            or mint is None or quote_mint is None
            or quote_mint != "So11111111111111111111111111111111111111112"):
        raise ValueError("live_pump_plan_request_account_binding_mismatch")
    if (accounts.get("base_token_program") is None or accounts.get("quote_token_program") is None):
        raise ValueError("live_pump_plan_token_program_missing")
    input_amount = int(request.get("input_amount_raw", 0))
    minimum_output = int(request.get("minimum_output_raw", 0))
    if input_amount <= 0 or minimum_output <= 0:
        raise ValueError("live_pump_plan_amount_invalid")
    if leg == "buy":
        if request.get("input_mint") != quote_mint or request.get("output_mint") != mint:
            raise ValueError("live_pump_buy_mint_direction_invalid")
        amount_raw, limit_amount_raw = minimum_output, input_amount
    else:
        if request.get("input_mint") != mint or request.get("output_mint") != quote_mint:
            raise ValueError("live_pump_sell_mint_direction_invalid")
        amount_raw, limit_amount_raw = input_amount, minimum_output
    unsigned_b64 = build_unsigned_swap_transaction(
        venue=venue, leg=leg, accounts=accounts,
        amount_raw=amount_raw, limit_amount_raw=limit_amount_raw,
        recent_blockhash=recent_blockhash,
    )
    plan = {
        "status": "unsigned_live_plan", "cluster": "mainnet-beta",
        "signed": False, "simulated": False, "broadcast": False,
        "execution_ready": False, "paper_fill_created": False,
        "unsigned_transaction_base64": unsigned_b64,
        "transaction_sha256": hashlib.sha256(
            base64.b64decode(unsigned_b64, validate=True)
        ).hexdigest(),
        "wallet": wallet, "mint": mint, "quote_mint": quote_mint,
        "curve_or_pool": curve_or_pool, "venue": venue, "leg": leg,
        "amount_raw": str(amount_raw), "limit_amount_raw": str(limit_amount_raw),
        "input_mint": request["input_mint"], "output_mint": request["output_mint"],
        "input_amount_raw": str(input_amount), "minimum_output_raw": str(minimum_output),
        "last_valid_block_height": last_valid_block_height,
        "recent_blockhash": recent_blockhash,
        "base_token_program": accounts["base_token_program"],
        "quote_token_program": accounts["quote_token_program"],
        "pool_base_vault": accounts.get("pool_base_token_account"),
        "pool_quote_vault": accounts.get("pool_quote_token_account"),
        "account_evidence": account_evidence,
    }
    _account_evidence_entries(plan)
    bound_request = dict(request)
    request_evidence = dict(request.get("request_evidence") or {})
    request_evidence.update({"venue": venue, "leg": leg, "account_evidence": account_evidence})
    bound_request["request_evidence"] = request_evidence
    return {"request": bound_request, "unsigned_plan": plan}


# ---------------------------------------------------------------------------
# Pump account evidence (Mainnet mirrors of the Devnet account quorum)
# ---------------------------------------------------------------------------

def _account_evidence_entries(plan: dict[str, Any]) -> list[dict[str, str]]:
    evidence = plan.get("account_evidence")
    if not isinstance(evidence, dict):
        raise LiveExecutionError("live_pump_dual_rpc_account_evidence_missing")
    required = {"mint", "quote_mint", "curve_or_pool", "global_or_global_config", "fee_config",
                "user_base_token_account", "buyback_fee_recipient"}
    if plan.get("venue") == "pumpswap":
        required |= {"base_vault", "quote_vault", "user_quote_token_account"}
        if not plan.get("pool_base_vault") or not plan.get("pool_quote_vault"):
            raise LiveExecutionError("live_pump_pool_vault_bindings_missing")
    elif plan.get("venue") == "pump":
        required |= {"curve_base_vault"}
    if not required.issubset(evidence):
        raise LiveExecutionError("live_pump_required_account_evidence_missing")
    entries = []
    for role in sorted(required):
        item = evidence.get(role)
        if not isinstance(item, dict):
            raise LiveExecutionError("live_pump_account_evidence_invalid")
        address, owner, digest = item.get("address"), item.get("owner"), item.get("sha256")
        if (not isinstance(address, str) or not 32 <= len(address) <= 64
            or not isinstance(owner, str) or not 32 <= len(owner) <= 64
            or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
            raise LiveExecutionError("live_pump_account_evidence_invalid")
        pump_program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        pumpswap_program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        fee_program = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV"
        token_programs = {"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                         "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"}
        expected_owner = {
            "mint": token_programs,
            "quote_mint": token_programs,
            "curve_or_pool": {pump_program if plan.get("venue") == "pump" else pumpswap_program},
            "global_or_global_config": {pump_program if plan.get("venue") == "pump" else pumpswap_program},
            "fee_config": {fee_program},
            "base_vault": token_programs,
            "quote_vault": token_programs,
            "curve_base_vault": token_programs,
            "user_base_token_account": token_programs,
            "user_quote_token_account": token_programs,
            "buyback_fee_recipient": ({ "11111111111111111111111111111111" } if plan.get("venue") == "pump" and plan.get("quote_mint") == "So11111111111111111111111111111111111111112" else token_programs),
        }[role]
        if owner not in expected_owner:
            raise LiveExecutionError("live_pump_account_expected_owner_invalid")
        entries.append({"role": role, "address": address, "owner": owner, "sha256": digest})
    by_role = {item["role"]: item["address"] for item in entries}
    by_owner = {item["role"]: item["owner"] for item in entries}
    if (by_role["mint"] != plan.get("mint") or by_role["quote_mint"] != plan.get("quote_mint")
            or by_role["curve_or_pool"] != plan.get("curve_or_pool")):
        raise LiveExecutionError("live_pump_account_address_binding_mismatch")
    from .devnet_pump_signer_guard import BUYBACK_FEE_RECIPIENTS, _ata
    if by_owner["mint"] != plan.get("base_token_program") or by_owner["quote_mint"] != plan.get("quote_token_program"):
        raise LiveExecutionError("live_pump_mint_token_program_binding_mismatch")
    if plan.get("venue") == "pump":
        if by_owner["curve_base_vault"] != by_owner["mint"] or by_owner["user_base_token_account"] != by_owner["mint"]:
            raise LiveExecutionError("live_pump_base_token_program_binding_mismatch")
        if by_role["curve_base_vault"] != _ata(plan["curve_or_pool"], plan["mint"], by_owner["curve_base_vault"]):
            raise LiveExecutionError("live_pump_curve_base_vault_binding_mismatch")
        if by_role["user_base_token_account"] != _ata(plan["wallet"], plan["mint"], by_owner["user_base_token_account"]):
            raise LiveExecutionError("live_pump_user_base_ata_binding_mismatch")
        if plan.get("quote_mint") == "So11111111111111111111111111111111111111112":
            if by_role["buyback_fee_recipient"] not in BUYBACK_FEE_RECIPIENTS:
                raise LiveExecutionError("live_pump_buyback_recipient_not_allowed")
        else:
            allowed = {_ata(recipient, plan["quote_mint"], by_owner["buyback_fee_recipient"]) for recipient in BUYBACK_FEE_RECIPIENTS}
            if by_role["buyback_fee_recipient"] not in allowed:
                raise LiveExecutionError("live_pump_buyback_recipient_not_allowed")
    else:
        if (by_owner["base_vault"] != by_owner["mint"] or by_owner["quote_vault"] != by_owner["quote_mint"]
                or by_owner["user_base_token_account"] != by_owner["mint"]
                or by_owner["user_quote_token_account"] != by_owner["quote_mint"]
                or by_owner["buyback_fee_recipient"] != by_owner["quote_mint"]):
            raise LiveExecutionError("live_pump_pumpswap_token_program_binding_mismatch")
        if by_role["base_vault"] != plan.get("pool_base_vault") or by_role["quote_vault"] != plan.get("pool_quote_vault"):
            raise LiveExecutionError("live_pump_pool_vault_evidence_binding_mismatch")
        if by_role["user_base_token_account"] != _ata(plan["wallet"], plan["mint"], by_owner["user_base_token_account"]):
            raise LiveExecutionError("live_pump_user_base_ata_binding_mismatch")
        if by_role["user_quote_token_account"] != _ata(plan["wallet"], plan["quote_mint"], by_owner["user_quote_token_account"]):
            raise LiveExecutionError("live_pump_user_quote_ata_binding_mismatch")
        allowed = {_ata(recipient, plan["quote_mint"], by_owner["buyback_fee_recipient"]) for recipient in BUYBACK_FEE_RECIPIENTS}
        if by_role["buyback_fee_recipient"] not in allowed:
            raise LiveExecutionError("live_pump_buyback_recipient_not_allowed")
    return entries


async def fetch_mainnet_pump_account_evidence(session, rpc_a: RpcEndpoint, rpc_b: RpcEndpoint,
                                              venue: str, accounts: dict[str, str]) -> dict[str, Any]:
    """Fetch the exact account manifest from both Mainnet RPCs and hash matching bytes."""
    from .devnet_pump_signer_guard import (
        PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID,
        SYSTEM_PROGRAM_ID, TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
    )
    from .live_rpc import _rpc
    if venue not in {"pump", "pumpswap"}:
        raise LiveExecutionError("live_pump_venue_invalid")
    if accounts.get("quote_mint") != "So11111111111111111111111111111111111111112":
        raise LiveExecutionError("live_pump_quote_mint_not_supported_yet")
    base_program, quote_program = accounts.get("base_token_program"), accounts.get("quote_token_program")
    if base_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID} or quote_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
        raise LiveExecutionError("live_pump_token_program_invalid")
    if venue == "pump":
        roles = {
            "mint": (accounts["base_mint"], base_program),
            "quote_mint": (accounts["quote_mint"], quote_program),
            "curve_or_pool": (accounts["bonding_curve"], PUMP_PROGRAM_ID),
            "global_or_global_config": (accounts["global"], PUMP_PROGRAM_ID),
            "fee_config": (accounts["fee_config"], PUMP_FEE_PROGRAM_ID),
            "curve_base_vault": (accounts["associated_base_bonding_curve"], base_program),
            "user_base_token_account": (accounts["associated_base_user"], base_program),
            "buyback_fee_recipient": (accounts["buyback_fee_recipient"], SYSTEM_PROGRAM_ID),
        }
    else:
        roles = {
            "mint": (accounts["base_mint"], base_program),
            "quote_mint": (accounts["quote_mint"], quote_program),
            "curve_or_pool": (accounts["pool"], PUMPSWAP_PROGRAM_ID),
            "global_or_global_config": (accounts["global_config"], PUMPSWAP_PROGRAM_ID),
            "fee_config": (accounts["fee_config"], PUMP_FEE_PROGRAM_ID),
            "base_vault": (accounts["pool_base_token_account"], base_program),
            "quote_vault": (accounts["pool_quote_token_account"], quote_program),
            "user_base_token_account": (accounts["user_base_token_account"], base_program),
            "user_quote_token_account": (accounts["user_quote_token_account"], quote_program),
            "buyback_fee_recipient": (accounts["buyback_fee_recipient"], quote_program),
        }
    entries = sorted(
        [{"role": role, "address": address, "owner": owner} for role, (address, owner) in roles.items()],
        key=lambda item: item["role"],
    )
    addresses = [item["address"] for item in entries]
    options = {"encoding": "base64", "commitment": "confirmed"}
    result_a, result_b = await asyncio.gather(
        _rpc(session, rpc_a, "getMultipleAccounts", [addresses, options]),
        _rpc(session, rpc_b, "getMultipleAccounts", [addresses, options]),
    )
    slot_a = result_a.get("context", {}).get("slot") if isinstance(result_a, dict) else None
    slot_b = result_b.get("context", {}).get("slot") if isinstance(result_b, dict) else None
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
            or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0
            or abs(slot_a - slot_b) > 32):
        raise LiveExecutionError("live_pump_account_slot_quorum_invalid")
    values_a, values_b = result_a.get("value"), result_b.get("value")
    if (not isinstance(values_a, list) or not isinstance(values_b, list)
            or len(values_a) != len(entries) or len(values_b) != len(entries)):
        raise LiveExecutionError("live_pump_account_response_shape_invalid")
    evidence = {}
    for expected, account_a, account_b in zip(entries, values_a, values_b):
        if not isinstance(account_a, dict) or not isinstance(account_b, dict):
            raise LiveExecutionError("live_pump_account_missing_on_provider")
        if account_a.get("owner") != expected["owner"] or account_b.get("owner") != expected["owner"]:
            raise LiveExecutionError("live_pump_account_owner_mismatch")
        data_a, data_b = account_a.get("data"), account_b.get("data")
        if (not isinstance(data_a, list) or len(data_a) < 2 or data_a[1] != "base64"
            or not isinstance(data_a[0], str) or not isinstance(data_b, list)
            or len(data_b) < 2 or data_b[1] != "base64" or not isinstance(data_b[0], str)):
            raise LiveExecutionError("live_pump_account_data_encoding_invalid")
        try:
            raw_a, raw_b = base64.b64decode(data_a[0], validate=True), base64.b64decode(data_b[0], validate=True)
        except Exception:
            raise LiveExecutionError("live_pump_account_data_decode_failed") from None
        if not raw_a or raw_a != raw_b:
            raise LiveExecutionError("live_pump_account_data_disagreement")
        evidence[expected["role"]] = {
            "address": expected["address"], "owner": expected["owner"],
            "sha256": hashlib.sha256(raw_a).hexdigest(),
        }
    return {"account_evidence": evidence, "rpc_a_slot": slot_a, "rpc_b_slot": slot_b}


async def verify_pump_mainnet_accounts_on_two_rpcs(session, rpc_a: RpcEndpoint, rpc_b: RpcEndpoint,
                                                   plan: dict[str, Any]) -> dict[str, Any]:
    """Require matching account owners and bytes for all execution-critical accounts."""
    from .live_rpc import _rpc
    entries = _account_evidence_entries(plan)
    addresses = [item["address"] for item in entries]
    options = {"encoding": "base64", "commitment": "confirmed"}
    result_a, result_b = await asyncio.gather(
        _rpc(session, rpc_a, "getMultipleAccounts", [addresses, options]),
        _rpc(session, rpc_b, "getMultipleAccounts", [addresses, options]),
    )
    context_a = result_a.get("context") if isinstance(result_a, dict) else None
    context_b = result_b.get("context") if isinstance(result_b, dict) else None
    slot_a = context_a.get("slot") if isinstance(context_a, dict) else None
    slot_b = context_b.get("slot") if isinstance(context_b, dict) else None
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
            or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0
            or abs(slot_a - slot_b) > 32):
        raise LiveExecutionError("live_pump_account_slot_quorum_invalid")
    values_a = result_a.get("value") if isinstance(result_a, dict) else None
    values_b = result_b.get("value") if isinstance(result_b, dict) else None
    if not isinstance(values_a, list) or not isinstance(values_b, list) or len(values_a) != len(entries) or len(values_b) != len(entries):
        raise LiveExecutionError("live_pump_account_response_shape_invalid")
    verified = []
    raw_by_role: dict[str, bytes] = {}
    for expected, account_a, account_b in zip(entries, values_a, values_b):
        if not isinstance(account_a, dict) or not isinstance(account_b, dict):
            raise LiveExecutionError("live_pump_account_missing_on_provider")
        if account_a.get("owner") != expected["owner"] or account_b.get("owner") != expected["owner"]:
            raise LiveExecutionError("live_pump_account_owner_mismatch")
        data_a, data_b = account_a.get("data"), account_b.get("data")
        if (not isinstance(data_a, list) or len(data_a) < 1 or not isinstance(data_a[0], str)
            or not isinstance(data_b, list) or len(data_b) < 1 or not isinstance(data_b[0], str)
            or data_a[1] != "base64" or data_b[1] != "base64"):
            raise LiveExecutionError("live_pump_account_data_encoding_invalid")
        try:
            raw_a = base64.b64decode(data_a[0], validate=True)
            raw_b = base64.b64decode(data_b[0], validate=True)
        except Exception:
            raise LiveExecutionError("live_pump_account_data_decode_failed") from None
        digest_a, digest_b = hashlib.sha256(raw_a).hexdigest(), hashlib.sha256(raw_b).hexdigest()
        if digest_a != expected["sha256"] or digest_b != expected["sha256"] or raw_a != raw_b:
            raise LiveExecutionError("live_pump_account_data_disagreement")
        raw_by_role[expected["role"]] = raw_a
        verified.append({"role": expected["role"], "address": expected["address"],
                         "owner": expected["owner"], "sha256": digest_a})
    from .pump_account_decoders import (
        decode_pump_fee_config, decode_pump_global_fees, decode_pumpswap_global_config,
    )
    fee_evidence = next(item for item in entries if item["role"] == "fee_config")
    global_evidence = next(item for item in entries if item["role"] == "global_or_global_config")
    decode_pump_fee_config(raw_by_role["fee_config"], actual_owner=fee_evidence["owner"])
    if plan.get("venue") == "pump":
        decode_pump_global_fees(raw_by_role["global_or_global_config"], actual_owner=global_evidence["owner"])
    else:
        decode_pumpswap_global_config(raw_by_role["global_or_global_config"], actual_owner=global_evidence["owner"])
    if plan.get("venue") == "pumpswap":
        from .pump_account_decoders import decode_pumpswap_pool, decode_pumpswap_vault
        pool_evidence = next(item for item in entries if item["role"] == "curve_or_pool")
        pool_state = decode_pumpswap_pool(
            raw_by_role["curve_or_pool"], actual_owner=pool_evidence["owner"],
            address=pool_evidence["address"], expected_base_mint=plan["mint"],
            expected_quote_mint=plan["quote_mint"],
        )
        if (pool_state.base_vault != next(item["address"] for item in entries if item["role"] == "base_vault")
            or pool_state.quote_vault != next(item["address"] for item in entries if item["role"] == "quote_vault")):
            raise LiveExecutionError("live_pump_pool_vault_address_mismatch")
        base_vault = next(item for item in entries if item["role"] == "base_vault")
        quote_vault = next(item for item in entries if item["role"] == "quote_vault")
        decode_pumpswap_vault(
            raw_by_role["base_vault"], actual_owner=base_vault["owner"],
            expected_mint=plan["mint"], expected_authority=pool_state.address,
        )
        decode_pumpswap_vault(
            raw_by_role["quote_vault"], actual_owner=quote_vault["owner"],
            expected_mint=plan["quote_mint"], expected_authority=pool_state.address,
        )
        user_base = next(item for item in entries if item["role"] == "user_base_token_account")
        user_quote = next(item for item in entries if item["role"] == "user_quote_token_account")
        buyback = next(item for item in entries if item["role"] == "buyback_fee_recipient")
        decode_pumpswap_vault(
            raw_by_role["user_base_token_account"], actual_owner=user_base["owner"],
            expected_mint=plan["mint"], expected_authority=plan["wallet"],
        )
        decode_pumpswap_vault(
            raw_by_role["user_quote_token_account"], actual_owner=user_quote["owner"],
            expected_mint=plan["quote_mint"], expected_authority=plan["wallet"],
        )
        from .devnet_pump_signer_guard import BUYBACK_FEE_RECIPIENTS, _ata
        recipient = next((wallet for wallet in BUYBACK_FEE_RECIPIENTS
                          if _ata(wallet, plan["quote_mint"], buyback["owner"]) == buyback["address"]), None)
        if recipient is None:
            raise LiveExecutionError("live_pump_buyback_recipient_not_allowed")
        decode_pumpswap_vault(
            raw_by_role["buyback_fee_recipient"], actual_owner=buyback["owner"],
            expected_mint=plan["quote_mint"], expected_authority=recipient,
        )
    else:
        from .pump_account_decoders import decode_pumpswap_vault
        curve_base = next(item for item in entries if item["role"] == "curve_base_vault")
        user_base = next(item for item in entries if item["role"] == "user_base_token_account")
        decode_pumpswap_vault(
            raw_by_role["curve_base_vault"], actual_owner=curve_base["owner"],
            expected_mint=plan["mint"], expected_authority=plan["curve_or_pool"],
        )
        decode_pumpswap_vault(
            raw_by_role["user_base_token_account"], actual_owner=user_base["owner"],
            expected_mint=plan["mint"], expected_authority=plan["wallet"],
        )
    return {"rpc_a_slot": slot_a, "rpc_b_slot": slot_b, "accounts": verified,
            "dual_rpc_account_quorum": True}


# ---------------------------------------------------------------------------
# Plan validation, gates, dynamic limits
# ---------------------------------------------------------------------------

def _validate_unsigned_live_plan(plan: dict[str, Any], request: dict[str, Any]) -> None:
    required = {"status", "cluster", "signed", "simulated", "broadcast", "execution_ready",
                "paper_fill_created", "unsigned_transaction_base64", "wallet", "mint",
                "quote_mint", "curve_or_pool", "venue", "leg",
                "input_mint", "output_mint", "input_amount_raw", "minimum_output_raw"}
    required.update({"last_valid_block_height", "recent_blockhash"})
    if not isinstance(plan, dict) or not required.issubset(plan):
        raise LiveExecutionError("live_unsigned_plan_incomplete")
    expiry = plan.get("last_valid_block_height")
    if (isinstance(expiry, bool) or not isinstance(expiry, int) or expiry <= 0):
        raise LiveExecutionError("live_last_valid_block_height_invalid")
    if (not isinstance(plan.get("recent_blockhash"), str)
            or not plan["recent_blockhash"]
            or _recent_blockhash_from_transaction(plan["unsigned_transaction_base64"])
               != plan["recent_blockhash"]):
        raise LiveExecutionError("live_plan_blockhash_expiry_binding_invalid")
    if (plan["cluster"] != "mainnet-beta" or plan["status"] != "unsigned_live_plan"
            or plan["signed"] is not False or plan["simulated"] is not False
            or plan["broadcast"] is not False or plan["execution_ready"] is not False
            or plan["paper_fill_created"] is not False):
        raise LiveExecutionError("live_plan_state_invalid")
    if (plan["wallet"] != request.get("wallet") or plan["curve_or_pool"] != request.get("pool")
            or plan["input_mint"] != request.get("input_mint") or plan["output_mint"] != request.get("output_mint")
            or str(plan["input_amount_raw"]) != str(request.get("input_amount_raw"))
            or str(plan["minimum_output_raw"]) != str(request.get("minimum_output_raw"))):
        raise LiveExecutionError("live_plan_request_mismatch")
    if request.get("cluster") != "mainnet-beta":
        raise LiveExecutionError("live_plan_cluster_must_be_mainnet")
    expected_transaction_sha256 = plan.get("transaction_sha256")
    if expected_transaction_sha256 is not None:
        if (not isinstance(expected_transaction_sha256, str)
                or not re.fullmatch(r"[0-9a-f]{64}", expected_transaction_sha256)
                or _sha(plan["unsigned_transaction_base64"]) != expected_transaction_sha256):
            raise LiveExecutionError("live_unsigned_transaction_hash_mismatch")
    if plan["quote_mint"] != SOL_MINT:
        raise LiveExecutionError("live_quote_mint_not_supported_yet")
    venue, leg = plan["venue"], plan["leg"]
    if venue not in {"jupiter", "pump", "pumpswap"} or leg not in {"buy", "sell"}:
        raise LiveExecutionError("live_plan_venue_or_leg_invalid")
    if venue == "jupiter":
        if plan["curve_or_pool"] != JUPITER_AGGREGATOR_PROGRAM_ID:
            raise LiveExecutionError("live_jupiter_pool_binding_invalid")
        for field in ("jupiter_request_id", "jupiter_router", "jupiter_route_labels",
                      "jupiter_out_amount", "jupiter_min_out_amount", "last_valid_block_height",
                      "lookup_table_evidence", "transaction_integrity"):
            if field not in plan:
                raise LiveExecutionError("live_jupiter_plan_incomplete")
        if int(plan["jupiter_min_out_amount"]) < int(request["minimum_output_raw"]):
            raise LiveExecutionError("live_jupiter_minimum_output_below_request_floor")
        if int(plan["jupiter_out_amount"]) <= 0:
            raise LiveExecutionError("live_jupiter_output_amount_invalid")
        # The 50 bps slippage band the cost model assumes, and the
        # strategy impact gate, bind the exact plan being signed --
        # not only the quote that produced it.
        if not slippage_band_within_limit(
                int(plan["jupiter_out_amount"]),
                int(plan["jupiter_min_out_amount"])):
            raise LiveExecutionError("live_slippage_band_above_50bps")
        _enforce_impact_gate(leg, plan.get("jupiter_price_impact"))
    else:
        for field in ("amount_raw", "limit_amount_raw", "base_token_program",
                      "quote_token_program", "account_evidence", "last_valid_block_height"):
            if field not in plan:
                raise LiveExecutionError("live_pump_plan_incomplete")
        if leg == "buy":
            amount_ok = (
                str(plan["limit_amount_raw"]) == str(plan["input_amount_raw"])
                and str(plan["amount_raw"]) == str(plan["minimum_output_raw"])
            )
            expected_pair = (plan["quote_mint"], plan["mint"])
        else:
            amount_ok = (
                str(plan["amount_raw"]) == str(plan["input_amount_raw"])
                and str(plan["limit_amount_raw"]) == str(plan["minimum_output_raw"])
            )
            expected_pair = (plan["mint"], plan["quote_mint"])
        if not amount_ok:
            raise LiveExecutionError("live_pump_amount_direction_binding_mismatch")
        if (plan["input_mint"], plan["output_mint"]) != expected_pair:
            raise LiveExecutionError("live_pump_leg_mint_direction_mismatch")
        _account_evidence_entries(plan)
        # Pump/PumpSwap plans carry no router out/impact: when the
        # caller declares the expected output / impact in evidence,
        # the same 50 bps band and impact gate bind them. Absent
        # declarations stay unmodelled here and the all-in notional
        # fee requirement below still fails closed for BUYs.
        evidence = request.get("request_evidence")
        evidence = evidence if isinstance(evidence, dict) else {}
        expected_output = evidence.get("expected_output_raw")
        if expected_output is not None:
            if (isinstance(expected_output, bool)
                    or not isinstance(expected_output, int)
                    or not slippage_band_within_limit(
                        expected_output, int(plan["minimum_output_raw"]))):
                raise LiveExecutionError("live_slippage_band_above_50bps")
        if evidence.get("price_impact_pct") is not None:
            _enforce_impact_gate(leg, evidence["price_impact_pct"])
    _enforce_plan_fee_caps(plan, request)


async def _gate_or_deny(conn, execution_id: UUID, account_id: str, *, phase: str,
                        amount_lamports: int | None, require_signing: bool = False,
                        require_broadcast: bool = False):
    """Evaluate the durable gate; on denial, journal it, then raise.

    The denial is journaled as a ``gate_denied`` event on the execution;
    arming/kill-switch audit rows live in ``live_arming_events`` /
    ``live_kill_switch_events`` and are written by their own CLIs.
    """
    try:
        return await require_live_gate(
            conn, account_id, amount_lamports=amount_lamports,
            require_signing=require_signing, require_broadcast=require_broadcast,
        )
    except LiveGateError as exc:
        try:
            await append_execution_event(
                conn, execution_id, "gate_denied", "live_gate",
                {"reason": exc.code, "phase": phase},
            )
        except Exception:
            pass
        raise LiveExecutionError(exc.code) from None


# --- USD calibration risk wiring (collector/live_risk.py) -------------------
# A BUY request must name its learner bucket and a fresh SOL/USD price in
# request_evidence (persisted and idempotency-bound by the journal):
#   {"bucket": "regime=2/setup=5", "sol_usd_price": "123.45",
#    "sol_usd_observed_at": "<ISO-8601 with timezone>",
#    "sol_usd_source": "<price source label>"}
# No price source is invented here: without a fresh caller-supplied price
# the USD notional cannot be checked against the $50-$100 policy, so the
# BUY refuses before anything is signed. A SELL is an exit and is never
# blocked by a missing/stale price; its risk close is then left pending
# (position stays open in the risk ledger, blocking new BUYs) until an
# operator records it with a defensible price.
SOL_USD_MAX_AGE_SECONDS = 60
SOL_USD_MAX_FUTURE_SKEW_SECONDS = 5
_CENT = Decimal("0.01")


def _parse_sol_usd_price(evidence: Any) -> Decimal:
    if not isinstance(evidence, dict) or "sol_usd_price" not in evidence:
        raise LiveExecutionError("live_sol_usd_price_required")
    raw = evidence["sol_usd_price"]
    if isinstance(raw, bool):
        raise LiveExecutionError("live_sol_usd_price_invalid")
    try:
        price = Decimal(str(raw))
    except (InvalidOperation, ValueError, TypeError):
        raise LiveExecutionError("live_sol_usd_price_invalid") from None
    if not price.is_finite() or price <= 0 or price > Decimal("100000"):
        raise LiveExecutionError("live_sol_usd_price_invalid")
    return price


def _sol_usd_price_is_fresh(evidence: Any, *, now: datetime | None = None) -> bool:
    """Fresh = sourced, timestamped, at most 60s old, not from the future."""
    if not isinstance(evidence, dict):
        return False
    source = evidence.get("sol_usd_source")
    if (not isinstance(source, str) or not 1 <= len(source) <= 64
            or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in source)):
        return False
    observed_raw = evidence.get("sol_usd_observed_at")
    if not isinstance(observed_raw, str):
        return False
    try:
        observed = datetime.fromisoformat(observed_raw.replace("Z", "+00:00"))
    except ValueError:
        return False
    if observed.tzinfo is None:
        return False
    age = ((now or datetime.now(timezone.utc)) - observed).total_seconds()
    return -SOL_USD_MAX_FUTURE_SKEW_SECONDS <= age <= SOL_USD_MAX_AGE_SECONDS


def _buy_risk_terms(request: dict[str, Any], plan: dict[str, Any] | None = None, *, now: datetime | None = None) -> dict[str, Any]:
    """Bucket + USD notional for a BUY, or raise before any reservation.

    Missing/invalid bucket or price is a malformed request and raises
    here, before the journal. Staleness is reported, not raised: a
    resumed signed/simulated execution was already reserved under a
    fresh price, while a still-planned one is failed and its reservation
    released by the runner. Notional rounds up to the cent so the USD
    caps are never undercounted.

    The notional is all-in cash at risk (2026-12-23 audit): input +
    signature/priority fees + ATA rent + Jito tip when present + the
    2-leg x 50 bps slippage reserve, not the bare swap input. Fees
    must be measured (router network fees on the plan, or declared
    evidence fields for Pump/PumpSwap); unknown fees fail closed
    instead of counting as zero against the $50-$100 policy.
    """
    evidence = request.get("request_evidence")
    if not isinstance(evidence, dict) or "bucket" not in evidence:
        raise LiveExecutionError("live_risk_bucket_required")
    try:
        validate_bucket(evidence["bucket"])
    except LiveRiskBlocked as exc:
        raise LiveExecutionError(exc.reason) from None
    price = _parse_sol_usd_price(evidence)
    try:
        input_lamports = int(request["input_amount_raw"])
    except (TypeError, ValueError):
        raise LiveExecutionError("live_risk_notional_invalid") from None
    if isinstance(request["input_amount_raw"], bool) or input_lamports <= 0:
        raise LiveExecutionError("live_risk_notional_invalid")
    signature, priority, rent, tip = _plan_fee_lamports(plan or {}, request)
    if signature is None or priority is None or rent is None:
        raise LiveExecutionError("live_all_in_fees_incomplete")
    reserve_lamports = -(
        -input_lamports * ALL_IN_SLIPPAGE_RESERVE_BPS // 10_000)
    all_in_lamports = (
        input_lamports + signature + priority + rent + (tip or 0)
        + reserve_lamports)
    notional = (
        Decimal(all_in_lamports) / LAMPORTS_PER_SOL * price
    ).quantize(_CENT, rounding=ROUND_CEILING)
    return {
        "bucket": evidence["bucket"],
        "sol_usd_price": price,
        "notional_usd": notional,
        "all_in_lamports": all_in_lamports,
        "input_lamports": input_lamports,
        "fee_lamports": signature + priority + rent + (tip or 0),
        "reserve_lamports": reserve_lamports,
        "price_fresh": _sol_usd_price_is_fresh(evidence, now=now),
    }


def _fresh_sell_sol_usd_price(request: dict[str, Any], *,
                              now: datetime | None = None) -> Decimal | None:
    """Usable SELL conversion price, or None (exit proceeds, close pends)."""
    evidence = request.get("request_evidence")
    try:
        price = _parse_sol_usd_price(evidence)
    except LiveExecutionError:
        return None
    return price if _sol_usd_price_is_fresh(evidence, now=now) else None


def _stored_sol_usd_price(evidence: Any) -> Decimal | None:
    try:
        return _parse_sol_usd_price(evidence)
    except LiveExecutionError:
        return None


def _attempt_cash_cost_lamports(evidence: Any) -> int | None:
    """Cash costs of one landed attempt, or None if evidence is incomplete.

    Network fee (priority fee is an attribution inside it, never added
    twice) + Jito tip + rent deposit - rent refund.
    """
    if not isinstance(evidence, dict):
        return None
    fields = ("network_fee_lamports", "jito_tip_paid_lamports",
              "rent_deposit_lamports", "rent_refund_lamports")
    values = []
    for field in fields:
        value = evidence.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        values.append(value)
    return values[0] + values[1] + values[2] - values[3]


def _live_risk_pnl_usd(pnl_lamports: int, sol_usd_price: Decimal) -> Decimal:
    """Lamport PnL to USD cents, rounded conservatively (floor): gains
    round down, losses round away from zero, never flattering the ledger."""
    return (Decimal(pnl_lamports) / LAMPORTS_PER_SOL * sol_usd_price).quantize(
        _CENT, rounding=ROUND_FLOOR)


async def _release_live_risk_reservation(conn, *, account_id: str,
                                         execution_id: UUID,
                                         realized_net_pnl_usd: Decimal,
                                         key_prefix: str) -> dict[str, Any]:
    """Close a BUY risk reservation that will never become a position.

    Used when a BUY definitively never landed (failed before broadcast:
    PnL 0; confirmed not landed: PnL 0; on-chain failure: PnL is the
    measured cash cost). A failure here leaves the position open in the
    risk ledger, which blocks new BUYs fail-closed until an operator
    records the close; it never masks the execution outcome.
    """
    try:
        result = await record_live_close_conn(
            conn, UUID(str(account_id)), position_id=str(execution_id),
            idempotency_key=f"{key_prefix}:{execution_id}",
            realized_net_pnl_usd=realized_net_pnl_usd,
        )
    except Exception as exc:
        if str(exc) == "live_risk_position_not_open":
            # No open reservation (legacy pre-wiring row, or already
            # released): nothing is blocking the account.
            return {"live_risk_reservation_released": True,
                    "live_risk_close_status": "no_open_reservation",
                    "live_risk_close_pending": False}
        return {"live_risk_reservation_released": False,
                "live_risk_close_pending": True,
                "live_risk_close_error": _failure(exc)}
    return {"live_risk_reservation_released": True,
            "live_risk_close_status": result["status"],
            "live_risk_close_pending": False}


async def _try_record_live_risk_close(conn, *, request: dict[str, Any],
                                      sell_price: Decimal | None, buy: dict | None,
                                      sell_actual_output_raw: Any,
                                      sell_attempt: dict | None,
                                      sell_cost_complete: bool) -> dict[str, Any]:
    """Record the USD close for a reconciled SELL, or leave it pending.

    Pending is fail-closed for entries (the risk position stays open and
    blocks new BUYs) without ever trapping the exit that already landed.
    PnL is sell proceeds minus buy input minus both legs' measured cash
    costs, converted at the SELL's fresh SOL/USD price.
    """
    position_id = str(request["closes_execution_id"])
    pending = {"live_risk_close_status": "pending",
               "live_risk_close_pending": True,
               "live_risk_position_id": position_id}
    if sell_price is None:
        return {**pending, "live_risk_close_error": "live_sol_usd_price_missing_or_stale"}
    buy_evidence = (buy or {}).get("final_evidence") or {}
    buy_costs = _attempt_cash_cost_lamports(buy_evidence)
    sell_costs = _attempt_cash_cost_lamports(sell_attempt)
    if (buy is None or not sell_cost_complete
            or buy_evidence.get("all_in_cost_complete") is not True
            or buy_costs is None or sell_costs is None
            or sell_actual_output_raw is None
            or buy.get("input_amount_raw") is None):
        return {**pending, "live_risk_close_error": "live_risk_close_costs_incomplete"}
    pnl_lamports = (
        int(sell_actual_output_raw) - int(buy["input_amount_raw"])
        - buy_costs - sell_costs
    )
    pnl_usd = _live_risk_pnl_usd(pnl_lamports, sell_price)
    try:
        result = await record_live_close_conn(
            conn, UUID(str(request["account_id"])), position_id=position_id,
            idempotency_key=f"live-close:{request['execution_id']}",
            realized_net_pnl_usd=pnl_usd,
        )
    except Exception as exc:
        return {**pending, "live_risk_close_error": _failure(exc)}
    return {
        "live_risk_close_status": result["status"],
        "live_risk_close_pending": False,
        "live_risk_position_id": position_id,
        "realized_net_pnl_usd": str(pnl_usd),
        "live_risk_close_events": result.get("events", []),
        "live_risk_halted": result.get("halted", False),
    }


@asynccontextmanager
async def _conn_transaction(conn):
    """Caller transaction when a real connection is present.

    Production always passes an asyncpg connection; the journal and the
    risk reservation then commit or roll back together. The None path
    exists only for unit tests that mock every journal/risk function.
    """
    if conn is not None and hasattr(conn, "transaction"):
        async with conn.transaction():
            yield
    else:
        yield


async def _enforce_dynamic_limits(conn, *, state, request: dict[str, Any]) -> dict | None:
    """Per-trade dynamic limits, enforced before signing.

    BUYs: open positions and daily realized loss. SELLs are exits and are
    never blocked by loss/position limits (blocking an exit would trap
    funds); instead a SELL must close one reconciled BUY for its exact
    filled quantity, and that BUY must not already be closed.
    """
    from .live_execution_journal import is_buy_closed
    if request["leg"] == "buy":
        open_positions = await count_live_open_positions(conn, state.account_id)
        if open_positions >= state.max_open_positions:
            raise LiveExecutionError("live_open_position_limit_reached")
        day_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        try:
            pnl = await live_daily_realized_pnl_lamports(
                conn, state.account_id, day_start=day_start,
            )
        except LiveExecutionJournalConflict as exc:
            raise LiveExecutionError(str(exc)) from None
        max_loss_lamports = int(state.max_daily_loss_sol * LAMPORTS_PER_SOL)
        if pnl <= -max_loss_lamports:
            raise LiveExecutionError("live_daily_loss_limit_reached")
        return None
    buy = await load_open_buy_for_sell(
        conn, buy_execution_id=str(request["closes_execution_id"]),
        account_id=str(request["account_id"]),
    )
    if buy is None or buy["status"] != "reconciled":
        raise LiveExecutionError("live_sell_buy_not_reconciled")
    evidence = buy.get("final_evidence") or {}
    actual = evidence.get("actual_output_amount_raw")
    if actual is None or int(actual) != int(request["input_amount_raw"]):
        raise LiveExecutionError("live_sell_amount_mismatch")
    if await is_buy_closed(conn, str(request["closes_execution_id"])):
        raise LiveExecutionError("live_buy_already_closed")
    return buy


async def _sign_live_plan(
    session, *, unsigned_plan: dict[str, Any], request: dict[str, Any],
    rpc_a=None, rpc_b=None,
) -> dict[str, Any]:
    """Sign the exact validated plan with Turnkey Mainnet.

    Every plan re-checks blockhash expiry against the exact runner RPC pair
    immediately before signing. Jupiter plans additionally re-resolve lookup
    tables; plan-time freshness evidence is never trusted across the sign boundary.
    """
    venue = unsigned_plan["venue"]
    if venue == "jupiter":
        from solders.transaction import VersionedTransaction
        raw = base64.b64decode(unsigned_plan["unsigned_transaction_base64"], validate=True)
        tx = VersionedTransaction.from_bytes(raw)
        from .live_jupiter_alt_resolver import resolve_jupiter_lookup_tables
        resolved, _ = await resolve_jupiter_lookup_tables(
            session, getattr(tx.message, "address_table_lookups", ()),
        )
        await check_dual_rpc_blockhash_expiry(
            session, unsigned_plan["last_valid_block_height"],
            rpc_a=rpc_a, rpc_b=rpc_b,
        )
        from .turnkey_signer import sign_mainnet_jupiter_transaction
        return await sign_mainnet_jupiter_transaction(
            unsigned_plan["unsigned_transaction_base64"],
            expected_account_id=str(request["account_id"]),
            expected_public_key=unsigned_plan["wallet"],
            resolved_lookup_tables=resolved,
        )
    await check_dual_rpc_blockhash_expiry(
        session, unsigned_plan["last_valid_block_height"],
        rpc_a=rpc_a, rpc_b=rpc_b,
    )
    from .turnkey_signer import sign_mainnet_pump_transaction
    return await sign_mainnet_pump_transaction(
        unsigned_plan["unsigned_transaction_base64"],
        expected_account_id=str(request["account_id"]),
        expected_public_key=unsigned_plan["wallet"],
        expected_mint=unsigned_plan["mint"],
        expected_quote_mint=unsigned_plan["quote_mint"],
        expected_curve_or_pool=unsigned_plan["curve_or_pool"],
        expected_amount=unsigned_plan["amount_raw"],
        expected_limit_amount=unsigned_plan["limit_amount_raw"],
        venue=venue, leg=unsigned_plan["leg"],
        expected_pool_base_vault=unsigned_plan.get("pool_base_vault"),
        expected_pool_quote_vault=unsigned_plan.get("pool_quote_vault"),
        expected_base_token_program=unsigned_plan["base_token_program"],
        expected_quote_token_program=unsigned_plan["quote_token_program"],
    )


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

async def execute_live_order(conn, *, request: dict[str, Any], unsigned_plan: dict[str, Any],
                             session: aiohttp.ClientSession,
                             rpc_a: RpcEndpoint | None = None, rpc_b: RpcEndpoint | None = None,
                             confirm_live_execution: bool = False) -> dict[str, Any]:
    """Execute one exact Mainnet order end to end, behind the LIVE gates.

    A BUY first reserves its USD calibration position
    (collector/live_risk.py) in the same transaction as the journal
    reservation, before any signing: no bucket, no fresh SOL/USD price,
    no initialized USD policy, a halted/daily/bucket limit, or a second
    open position all refuse with nothing signed and (on refusal) no
    journal row either. A SELL never waits on a price to exit; its USD
    risk close is recorded after reconciliation when a fresh price and
    complete costs allow, and otherwise left pending, which keeps the
    risk position open and blocks new BUYs fail-closed.
    """
    _validate_unsigned_live_plan(unsigned_plan, request)
    if rpc_a is None or rpc_b is None:
        rpc_a, rpc_b = resolve_mainnet_rpc_endpoints()
    eid = UUID(str(request["execution_id"]))
    buy_terms = _buy_risk_terms(request, unsigned_plan) if request["leg"] == "buy" else None
    sell_price = (
        _fresh_sell_sol_usd_price(request) if request["leg"] == "sell" else None)
    risk_reservation = None
    try:
        async with _conn_transaction(conn):
            reservation = await reserve_execution_with_event(conn, request)
            phase = reservation["status"]
            if request["leg"] == "buy" and phase in {"planned", "signed", "simulated"}:
                risk_reservation = await record_live_open_conn(
                    conn, UUID(str(request["account_id"])),
                    position_id=str(eid),
                    idempotency_key=f"live-open:{eid}",
                    notional_usd=buy_terms["notional_usd"],
                    bucket=buy_terms["bucket"],
                )
                if risk_reservation.get("position_status") != "open":
                    raise LiveExecutionError("live_risk_position_not_open")
    except LiveRiskBlocked as exc:
        raise LiveExecutionError(exc.reason) from None
    except ValueError as exc:
        if str(exc).startswith("live_risk_"):
            raise LiveExecutionError(str(exc)) from None
        raise
    if phase not in {"planned", "signed", "simulated"}:
        return {"status": "existing_execution_requires_recovery", "execution_id": reservation["execution_id"],
                "stored_status": phase, "broadcasted": False}
    stored = await load_execution(conn, eid)
    if stored is None:
        raise RuntimeError("live_execution_journal_record_missing")
    signature = stored.get("signature")
    attempt = None
    expiry_bound = False
    sell_buy = None
    try:
        if buy_terms is not None and phase == "planned" and not buy_terms["price_fresh"]:
            # The USD notional was reserved at a stale price: fail before
            # signing and release the reservation (except handler). A
            # signed/simulated resume is exempt: it was reserved fresh
            # and the exact transaction is already bound.
            raise LiveExecutionError("live_sol_usd_price_stale")
        # Bind the original blockhash expiry durably before any signing request.
        # This value is immutable and is the only expiry allowed in later
        # dual-RPC confirmed-not-landed recovery.
        unsigned_hash = _sha(unsigned_plan["unsigned_transaction_base64"])
        await bind_execution_expiry(
            conn, eid, unsigned_plan["last_valid_block_height"],
            unsigned_plan["recent_blockhash"], unsigned_hash,
        )
        expiry_bound = True
        # Gate 1 (signing) + dynamic limits, before anything is signed.
        # The durable gate's per-trade SOL cap judges the same all-in
        # cash (input + fees + rent + reserve) as the USD notional.
        amount_lamports = buy_terms["all_in_lamports"] if buy_terms is not None else None
        state = await _gate_or_deny(
            conn, eid, str(request["account_id"]), phase=phase,
            amount_lamports=amount_lamports, require_signing=True,
        )
        await append_execution_event(
            conn, eid, "gate_passed", "live_gate",
            {"phase": phase, "step": "pre_sign", "max_trade_sol": str(state.max_trade_sol)},
        )
        sell_buy = await _enforce_dynamic_limits(conn, state=state, request=request)
        if unsigned_plan["venue"] in {"pump", "pumpswap"}:
            account_quorum = await verify_pump_mainnet_accounts_on_two_rpcs(
                session, rpc_a, rpc_b, unsigned_plan,
            )
        else:
            account_quorum = {"dual_rpc_account_quorum": False, "venue": "jupiter"}

        # Simulate the exact unsigned message on both Mainnet providers before
        # asking Turnkey for a signature. A failed/stale/disputed simulation
        # therefore cannot consume a signing request. This is only a single-leg
        # preflight; it does not prove stateful BUY→SELL continuity or
        # execution_ready.
        account_addresses = None
        if unsigned_plan["venue"] in {"pump", "pumpswap"}:
            account_addresses = [
                unsigned_plan["wallet"], unsigned_plan["mint"],
                unsigned_plan["quote_mint"], unsigned_plan["curve_or_pool"],
            ]
            account_addresses.extend(
                item["address"] for item in unsigned_plan["account_evidence"].values()
                if isinstance(item, dict) and isinstance(item.get("address"), str)
            )
            account_addresses = sorted(set(account_addresses))
        unsigned_simulation = await simulate_unsigned_on_two_rpcs(
            session, rpc_a, rpc_b, unsigned_plan["unsigned_transaction_base64"],
            account_addresses=account_addresses,
        )
        await append_execution_event(
            conn, eid, "unsigned_dual_simulation_passed", "dual_rpc",
            {"rpc_a": unsigned_simulation["rpc_a"],
             "rpc_b": unsigned_simulation["rpc_b"],
             "message_sha256": unsigned_simulation["message_sha256"],
             "transaction_sha256": unsigned_simulation["transaction_sha256"],
             "account_snapshots": unsigned_simulation["account_snapshots"],
             "signature_verified": False, "execution_ready": False,
             "account_quorum": account_quorum},
        )

        signed = await _sign_live_plan(session, unsigned_plan=unsigned_plan, request=request)
        signed_b64 = signed["signed_transaction"]
        signature = verify_signed_transaction_pair(
            unsigned_plan["unsigned_transaction_base64"], signed_b64, unsigned_plan["wallet"],
        )
        unsigned_hash = _sha(unsigned_plan["unsigned_transaction_base64"])
        signed_hash = _sha(signed_b64)
        turnkey_event = {
            "cluster": "mainnet-beta", "signed_hash": signed_hash,
            "unsigned_transaction_sha256": unsigned_hash,
            "recent_blockhash": unsigned_plan["recent_blockhash"],
            "broadcasted": False,
            "last_valid_block_height": unsigned_plan["last_valid_block_height"],
        }
        if phase == "planned":
            # Status and its evidencing event commit together.
            await transition_execution_with_event(
                conn, eid, "planned", "signed", signature=signature,
                unsigned_hash=unsigned_hash, signed_hash=signed_hash,
                event_type="turnkey_signed", provider="turnkey",
                payload=turnkey_event, event_signature=signature)
            phase = "signed"
        elif stored.get("signature") != signature or stored.get("unsigned_transaction_sha256") != unsigned_hash or stored.get("signed_transaction_sha256") != signed_hash:
            raise RuntimeError("live_resumed_signature_conflict")
        else:
            await append_execution_event(
                conn, eid, "turnkey_signed", "turnkey", turnkey_event,
                signature=signature,
            )
        simulation = await simulate_signed_on_two_rpcs(session, rpc_a, rpc_b, signed_b64)
        simulation_event = {
            "rpc_a": simulation["rpc_a"], "rpc_b": simulation["rpc_b"],
            "signature_verified": True, "account_quorum": account_quorum,
        }
        if phase == "signed":
            await transition_execution_with_event(
                conn, eid, "signed", "simulated",
                event_type="dual_simulation_passed", provider="dual_rpc",
                payload=simulation_event, event_signature=signature)
            phase = "simulated"
        else:
            await append_execution_event(
                conn, eid, "dual_simulation_passed", "dual_rpc",
                simulation_event, signature=signature,
            )
        # Gate 2 (broadcast), re-read immediately before broadcast.
        await _gate_or_deny(
            conn, eid, str(request["account_id"]), phase=phase,
            amount_lamports=amount_lamports, require_broadcast=True,
        )
        await append_execution_event(
            conn, eid, "gate_passed", "live_gate",
            {"phase": phase, "step": "pre_broadcast"},
        )
        permit = LiveSubmissionPermit(
            operator_armed=True, kill_switch_disengaged=True,
            expected_genesis_hash=MAINNET_GENESIS_HASH,
        )
        try:
            _require_live_broadcast_approval(confirm_live_execution)
            result = await _broadcast_live(
                session, rpc_a, rpc_b, signed_b64, signature,
                wallet=unsigned_plan["wallet"], simulation=simulation, permit=permit,
            )
            receipt = {"cluster": "mainnet-beta", "message_digest": signed_hash,
                       "signature": result.get("signature"),
                       "accepted": result.get("status") in {"broadcast_accepted", "already_submitted",
                                                            "submission_observed_after_transport_error"},
                       "finalized": False}
            validate_live_submission_receipt(
                receipt, expected_message_digest=signed_hash,
                expected_signature=signature, simulation=simulation, permit=permit,
            )
        except LiveExecutionError as exc:
            code = _failure(exc)
            if code in {"live_explicit_confirmation_required", "live_broadcast_not_approved"}:
                return {"status": "awaiting_manual_live_approval", "execution_id": str(eid),
                        "signature": signature, "broadcasted": False, "required_gate": code}
            if code == "live_broadcast_unknown_do_not_retry":
                await transition_execution_with_event(
                    conn, eid, "simulated", "unknown", failure_code=code,
                    event_type="recovery_observed", provider="dual_rpc",
                    payload={"status": "submission_unknown",
                             "retry_forbidden": True},
                    event_signature=signature)
                return {"status": "unknown", "execution_id": str(eid), "signature": signature,
                        "broadcasted": "unknown"}
            raise
        phase = "broadcast"
        await transition_execution_with_event(
            conn, eid, "simulated", "broadcast",
            event_type="broadcast_accepted", provider="rpc_a",
            payload={"status": result["status"],
                     "broadcasted_now": result["broadcasted_now"]},
            event_signature=signature)
        await wait_finalized_on_two_rpcs(session, rpc_a, rpc_b, signature)
        tx_a, tx_b = await fetch_finalized_transaction_pair(session, rpc_a, rpc_b, signature)
        attempt = reconcile_dual_finalized_attempts(
            tx_a, tx_b, expected_signature=signature, expected_wallet=unsigned_plan["wallet"],
        )
        if attempt["attempt_status"] == "confirmed_failure":
            cost_complete = await _persist_attempt_cost(
                conn, attempt, execution_id=eid,
                trade_id=request.get("closes_execution_id") or eid,
                leg=unsigned_plan["leg"], wallet=unsigned_plan["wallet"],
                last_valid_block_height=unsigned_plan["last_valid_block_height"],
                recent_blockhash=unsigned_plan["recent_blockhash"])
            failure_evidence = {
                **attempt, "venue": unsigned_plan["venue"], "leg": unsigned_plan["leg"],
                "all_in_cost_complete": cost_complete,
            }
            finalized_event = {
                "slot": attempt["finalized_slot"],
                "attempt_status": attempt["attempt_status"],
                "network_fee_lamports": attempt["network_fee_lamports"],
            }
            await transition_execution_with_events(
                conn, eid, "broadcast", "failed",
                [
                    {"event_type": "provider_finalized", "provider": "rpc_a",
                     "payload": finalized_event, "signature": signature,
                     "slot": attempt["finalized_slot"]},
                    {"event_type": "provider_finalized", "provider": "rpc_b",
                     "payload": finalized_event, "signature": signature,
                     "slot": attempt["finalized_slot"]},
                    {"event_type": "execution_failed", "provider": "dual_rpc",
                     "payload": failure_evidence, "signature": signature,
                     "slot": attempt["finalized_slot"]},
                ],
                final_evidence=failure_evidence,
                failure_code="live_onchain_transaction_failed",
            )
            if request["leg"] == "buy":
                cash_costs = _attempt_cash_cost_lamports(attempt)
                if cost_complete and cash_costs is not None:
                    risk_release = await _release_live_risk_reservation(
                        conn, account_id=str(request["account_id"]),
                        execution_id=eid,
                        realized_net_pnl_usd=_live_risk_pnl_usd(
                            -cash_costs, buy_terms["sol_usd_price"]),
                        key_prefix="live-failed",
                    )
                else:
                    risk_release = {"live_risk_reservation_released": False,
                                    "live_risk_close_pending": True,
                                    "live_risk_close_error": "live_risk_close_costs_incomplete"}
            else:
                # The exit failed on chain: the position is still held,
                # so the risk position correctly stays open.
                risk_release = {"live_risk_position_still_open": True,
                                "live_risk_close_pending": False}
            return {
                "status": "failed_on_chain", "execution_id": str(eid),
                "signature": signature, "broadcasted": True,
                "network_fee_lamports": attempt["network_fee_lamports"],
                "all_in_cost_complete": cost_complete, "paper_fill_created": False,
                "live_enabled": False, **risk_release,
            }
        cost_complete = await _persist_attempt_cost(
            conn, attempt, execution_id=eid,
            trade_id=request.get("closes_execution_id") or eid,
            leg=unsigned_plan["leg"], wallet=unsigned_plan["wallet"],
            last_valid_block_height=unsigned_plan["last_valid_block_height"],
            recent_blockhash=unsigned_plan["recent_blockhash"])
        reconciled = reconcile_dual_finalized_swaps(
            tx_a, tx_b, expected_signature=signature, expected_wallet=unsigned_plan["wallet"],
            input_mint=unsigned_plan["input_mint"], output_mint=unsigned_plan["output_mint"],
            input_amount_raw=unsigned_plan["input_amount_raw"],
            minimum_output_raw=unsigned_plan["minimum_output_raw"],
        )
        evidence = {
            **attempt,
            "finalized_slot": reconciled["finalized_slot"],
            "network_fee_lamports": reconciled["network_fee_lamports"],
            "wallet_native_delta_lamports": reconciled["wallet_native_delta_lamports"],
            "input_amount_raw": str(reconciled["input_amount_raw"]),
            "actual_output_amount_raw": str(reconciled["actual_output_amount_raw"]),
            "minimum_output_raw": str(reconciled["minimum_output_raw"]),
            "dual_rpc_reconciled": True, "venue": unsigned_plan["venue"],
            "leg": unsigned_plan["leg"], "all_in_cost_complete": cost_complete,
        }
        await transition_execution_with_events(
            conn, eid, "broadcast", "finalized",
            [
                {"event_type": "provider_finalized", "provider": "rpc_a",
                 "payload": {"slot": reconciled["finalized_slot"]},
                 "signature": signature, "slot": reconciled["finalized_slot"]},
                {"event_type": "provider_finalized", "provider": "rpc_b",
                 "payload": {"slot": reconciled["finalized_slot"]},
                 "signature": signature, "slot": reconciled["finalized_slot"]},
            ],
            final_evidence=evidence)
        await transition_execution_with_event(
            conn, eid, "finalized", "reconciled", final_evidence=evidence,
            event_type="balances_reconciled", provider="dual_rpc",
            payload=evidence, event_signature=signature,
            event_slot=reconciled["finalized_slot"])
        closeout = (
            await _try_seal_live_trade(
                conn, buy_execution_id=str(request["closes_execution_id"]),
                sell_execution_id=str(eid),
            )
            if request["leg"] == "sell" and request.get("closes_execution_id")
            else {"closed_trade_outcome_sealed": False,
                  "closed_trade_manifest_digest": None,
                  "closed_trade_outcome_pending": False}
        )
        if request["leg"] == "sell":
            risk_close = await _try_record_live_risk_close(
                conn, request=request, sell_price=sell_price, buy=sell_buy,
                sell_actual_output_raw=reconciled.get("actual_output_amount_raw"),
                sell_attempt=attempt, sell_cost_complete=cost_complete,
            )
        else:
            risk_close = {
                "live_risk_position_id": str(eid),
                "live_risk_bucket": buy_terms["bucket"],
                "live_risk_notional_usd": str(buy_terms["notional_usd"]),
                "live_risk_reservation_status": (
                    risk_reservation or {}).get("status"),
                "live_risk_close_pending": False,
            }
        return {"status": "reconciled", "execution_id": str(eid), "signature": signature,
                "broadcasted": True, **reconciled, **closeout, **risk_close,
                "paper_fill_created": False, "live_enabled": False}
    except Exception as exc:
        code = _failure(exc)
        if phase in {"planned", "signed", "simulated"}:
            # Once a signature exists, keep the attempt recoverable until
            # dual-RPC expiry proof or finalized metadata resolves it. A
            # signer response is not proof that the transaction was never
            # submitted (for example, a process may have crashed at a boundary).
            next_status = "unknown" if signature is not None else "failed"
            try:
                await transition_execution_with_event(
                    conn, eid, phase, next_status,
                    event_type="execution_failed", provider="runner",
                    payload={"failure_code": code, "broadcasted": False,
                             "signature_persisted": signature is not None,
                             "recovery_required": signature is not None},
                    event_signature=signature,
                    signature=signature,
                    unsigned_hash=(
                        _sha(unsigned_plan["unsigned_transaction_base64"])
                        if expiry_bound else stored.get("unsigned_transaction_sha256")
                    ),
                    signed_hash=(
                        _sha(signed_b64)
                        if expiry_bound and signature is not None and "signed_b64" in locals()
                        else stored.get("signed_transaction_sha256")
                    ),
                    failure_code=code,
                    final_evidence=({
                        "signature_persisted": True,
                        "last_valid_block_height": (
                            unsigned_plan["last_valid_block_height"]
                            if expiry_bound else stored.get("last_valid_block_height")
                        ),
                        "recent_blockhash": (
                            unsigned_plan["recent_blockhash"]
                            if expiry_bound else stored.get("recent_blockhash")
                        ),
                        "unsigned_transaction_sha256": (
                            unsigned_hash if expiry_bound
                            else stored.get("unsigned_transaction_sha256")
                        ),
                        "broadcast_receipt_observed": False,
                    } if signature is not None else None),
                )
            except Exception:
                pass
            risk_release = {}
            if (request["leg"] == "buy" and signature is None
                    and risk_reservation is not None):
                # Definitively never signed/broadcast: release the USD
                # reservation at PnL 0 so a refused attempt cannot block
                # the account forever. With a signature the outcome is
                # unknown and the reservation correctly stays open.
                risk_release = await _release_live_risk_reservation(
                    conn, account_id=str(request["account_id"]),
                    execution_id=eid, realized_net_pnl_usd=Decimal("0"),
                    key_prefix="live-void",
                )
            return {
                "status": "unknown_requires_recovery" if signature is not None else "failed_before_broadcast",
                "execution_id": str(eid), "signature": signature,
                "failure_code": code, "broadcasted": False,
                "recovery_required": signature is not None, **risk_release,
            }
        if phase in {"broadcast", "finalized"}:
            try:
                stored = await load_execution(conn, eid)
                current = stored["status"] if stored else phase
                recovery_event = {"failure_code": code,
                                  "manual_recovery_required": True}
                if current in {"simulated", "broadcast", "finalized"}:
                    attempt_evidence = (
                        {**attempt, "venue": unsigned_plan["venue"],
                         "leg": unsigned_plan["leg"], "all_in_cost_complete": False}
                        if isinstance(attempt, dict) and attempt.get("dual_rpc_reconciled") is True
                        else {}
                    )
                    await transition_execution_with_event(
                        conn, eid, current, "unknown",
                        final_evidence=attempt_evidence, failure_code=code,
                        event_type="recovery_observed", provider="runner",
                        payload=recovery_event, event_signature=signature)
                else:
                    await append_execution_event(
                        conn, eid, "recovery_observed", "runner",
                        recovery_event, signature=signature,
                    )
            except Exception:
                pass
            return {"status": "unknown_requires_recovery", "execution_id": str(eid),
                    "signature": signature, "failure_code": code, "broadcasted": "possibly"}
        raise


async def recover_live_execution(conn, execution_id: UUID, *, rpc_a: RpcEndpoint | None = None,
                                 rpc_b: RpcEndpoint | None = None,
                                 session: aiohttp.ClientSession | None = None,
                                 timeout_seconds: int = 180):
    """Resume an interrupted LIVE execution from the stored journal phase.

    Never rebroadcasts: if the signature was never observed, the execution is
    left unmodified until finalized metadata or dual-RPC expiry proof resolves
    it. Signed/simulated rows are also checked because a process may have
    stopped between persisting the signature and recording broadcast.
    """
    if rpc_a is None or rpc_b is None:
        rpc_a, rpc_b = resolve_mainnet_rpc_endpoints()
    execution = await load_execution(conn, execution_id)
    if execution is None:
        raise ValueError("live_execution_not_found")
    status = execution["status"]
    signature = execution.get("signature")
    if status == "reconciled":
        closeout = (
            await _try_seal_live_trade(
                conn, buy_execution_id=execution["closes_execution_id"],
                sell_execution_id=str(execution_id),
            )
            if execution.get("leg") == "sell" and execution.get("closes_execution_id")
            else {"closed_trade_outcome_sealed": False,
                  "closed_trade_manifest_digest": None,
                  "closed_trade_outcome_pending": False}
        )
        return {"status": "reconciled", "execution_id": str(execution_id),
                "signature": signature, "recovered": True, "rebroadcasted": False,
                **closeout}
    if status == "planned" and not signature:
        # A planned row without a persisted signature cannot have been
        # broadcast by this runner. Retire it so it cannot reserve the
        # one-active-SELL slot forever after a process crash.
        await transition_execution_with_event(
            conn, execution_id, "planned", "failed",
            failure_code="live_attempt_abandoned_before_signing",
            final_evidence={
                "signature_persisted": False,
                "broadcast_receipt_observed": False,
                "network_submission_possible": False,
            },
            event_type="execution_failed", provider="recovery",
            payload={"failure_code": "live_attempt_abandoned_before_signing",
                     "broadcasted": False, "signature_persisted": False})
        risk_release = {}
        if execution.get("leg") == "buy":
            risk_release = await _release_live_risk_reservation(
                conn, account_id=str(execution["account_id"]),
                execution_id=UUID(str(execution_id)),
                realized_net_pnl_usd=Decimal("0"), key_prefix="live-void",
            )
        return {
            "status": "failed_before_signing", "execution_id": str(execution_id),
            "signature": None, "rebroadcasted": False, **risk_release,
        }
    if not signature or status == "failed":
        return {"status": "not_submitted_or_not_recoverable", "execution_id": str(execution_id),
                "stored_status": status, "rebroadcasted": False}
    own_session = session is None
    if own_session:
        session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
    try:
        observed = await observe_signature_on_two_rpcs(session, rpc_a, rpc_b, signature)
        if not observed["rpc_a_observed"] and not observed["rpc_b_observed"]:
            expiry = execution.get("last_valid_block_height")
            if (expiry is not None and execution.get("recent_blockhash")
                    and status != "finalized"):
                from .all_in_cost_model import confirm_and_persist_not_landed_attempt
                trade_id = execution.get("closes_execution_id") or execution_id
                try:
                    manifest = await confirm_and_persist_not_landed_attempt(
                        conn, session=session, rpc_a=rpc_a, rpc_b=rpc_b,
                        signature=signature, last_valid_block_height=int(expiry),
                        recent_blockhash=execution["recent_blockhash"],
                        trade_id=str(trade_id), attempt_id=str(execution_id),
                        leg=execution.get("leg") or "unknown",
                        wallet=execution["wallet"],
                    )
                except Exception as proof_error:
                    return {
                        "status": "not_observed_no_rebroadcast",
                        "execution_id": str(execution_id), "signature": signature,
                        "last_valid_block_height": int(expiry),
                        "confirmed_not_landed": False, "proof_error": _failure(proof_error),
                        "rebroadcasted": False,
                    }
                evidence = {
                    "attempt_status": "confirmed_not_landed", "signature": signature,
                    "last_valid_block_height": int(expiry),
                    "recent_blockhash": execution["recent_blockhash"],
                    "not_landed_proof": manifest["not_landed_proof"],
                    "not_landed_proof_sha256": manifest["not_landed_proof_sha256"],
                    "attempt_cost_manifest_sha256": manifest["evidence_sha256"],
                    "network_fee_lamports": 0, "priority_fee_lamports": 0,
                    "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
                    "rent_refund_lamports": 0, "all_in_cost_complete": True,
                    "rebroadcasted": False,
                }
                await transition_execution_with_event(
                    conn, execution_id, status, "failed",
                    final_evidence=evidence,
                    failure_code="live_confirmed_not_landed",
                    event_type="recovery_observed", provider="dual_rpc",
                    payload={"status": "confirmed_not_landed", **evidence},
                    event_signature=signature, event_slot=manifest["slot"])
                risk_release = {}
                if execution.get("leg") == "buy":
                    risk_release = await _release_live_risk_reservation(
                        conn, account_id=str(execution["account_id"]),
                        execution_id=UUID(str(execution_id)),
                        realized_net_pnl_usd=Decimal("0"),
                        key_prefix="live-void",
                    )
                return {
                    "status": "confirmed_not_landed",
                    "execution_id": str(execution_id), "signature": signature,
                    "last_valid_block_height": int(expiry),
                    "recent_blockhash": execution["recent_blockhash"],
                    "all_in_cost_complete": True, "rebroadcasted": False,
                    **risk_release,
                }
            return {"status": "not_observed_no_rebroadcast", "execution_id": str(execution_id),
                    "signature": signature, "rebroadcasted": False,
                    "confirmed_not_landed": False,
                    "reason": (
                        "finalized_status_conflicts_with_dual_rpc_absence"
                        if status == "finalized" else
                        "transaction_binding_evidence_missing"
                        if expiry is not None else "expiry_evidence_missing"
                    )}
        if status in {"signed", "simulated"}:
            await transition_execution_with_event(
                conn, execution_id, status, "unknown",
                failure_code="live_recovery_observed_without_broadcast_receipt",
                event_type="recovery_observed", provider="dual_rpc",
                payload={"status": "observed_without_broadcast_receipt"},
                event_signature=signature)
            status = "unknown"
        await wait_finalized_on_two_rpcs(session, rpc_a, rpc_b, signature, timeout_seconds=timeout_seconds)
        tx_a, tx_b = await fetch_finalized_transaction_pair(session, rpc_a, rpc_b, signature)
        attempt = reconcile_dual_finalized_attempts(
            tx_a, tx_b, expected_signature=signature, expected_wallet=execution["wallet"],
        )
        if attempt["attempt_status"] == "confirmed_failure":
            cost_complete = await _persist_attempt_cost(
                conn, attempt, execution_id=execution_id,
                trade_id=execution.get("closes_execution_id") or execution_id,
                leg=execution.get("leg"), wallet=execution["wallet"],
                last_valid_block_height=execution.get("last_valid_block_height"),
                recent_blockhash=execution.get("recent_blockhash"))
            failure_evidence = {**attempt, "recovered_after_restart": True,
                                "all_in_cost_complete": cost_complete}
            finalized_event = {
                "slot": attempt["finalized_slot"],
                "attempt_status": attempt["attempt_status"],
                "network_fee_lamports": attempt["network_fee_lamports"],
            }
            provider_events = [
                {"event_type": "provider_finalized", "provider": provider,
                 "payload": finalized_event, "signature": signature,
                 "slot": attempt["finalized_slot"]}
                for provider in ("rpc_a", "rpc_b")
            ]
            if status == "finalized":
                await transition_execution_with_events(
                    conn, execution_id, "finalized", "unknown", provider_events,
                    failure_code="live_onchain_transaction_failed")
                status = "unknown"
                provider_events = []
            await transition_execution_with_events(
                conn, execution_id, status, "failed",
                provider_events + [
                    {"event_type": "execution_failed", "provider": "dual_rpc",
                     "payload": failure_evidence, "signature": signature,
                     "slot": attempt["finalized_slot"]},
                ],
                final_evidence=failure_evidence,
                failure_code="live_onchain_transaction_failed",
            )
            if execution.get("leg") == "buy":
                # The BUY price in stored evidence was freshness-checked
                # before signing; reuse it to convert the measured cost.
                stored_price = _stored_sol_usd_price(
                    execution.get("request_evidence"))
                cash_costs = _attempt_cash_cost_lamports(attempt)
                if cost_complete and cash_costs is not None and stored_price is not None:
                    risk_release = await _release_live_risk_reservation(
                        conn, account_id=str(execution["account_id"]),
                        execution_id=UUID(str(execution_id)),
                        realized_net_pnl_usd=_live_risk_pnl_usd(
                            -cash_costs, stored_price),
                        key_prefix="live-failed",
                    )
                else:
                    risk_release = {"live_risk_reservation_released": False,
                                    "live_risk_close_pending": True,
                                    "live_risk_close_error": "live_risk_close_costs_incomplete"}
            else:
                risk_release = {"live_risk_position_still_open": True,
                                "live_risk_close_pending": False}
            return {
                "status": "failed_on_chain", "execution_id": str(execution_id),
                "signature": signature, "recovered": True, "rebroadcasted": False,
                "network_fee_lamports": attempt["network_fee_lamports"],
                "all_in_cost_complete": cost_complete, "paper_fill_created": False,
                "live_enabled": False, **risk_release,
            }
        cost_complete = await _persist_attempt_cost(
            conn, attempt, execution_id=execution_id,
            trade_id=execution.get("closes_execution_id") or execution_id,
            leg=execution.get("leg"), wallet=execution["wallet"],
            last_valid_block_height=execution.get("last_valid_block_height"),
            recent_blockhash=execution.get("recent_blockhash"))
        reconciled = reconcile_dual_finalized_swaps(
            tx_a, tx_b, expected_signature=signature, expected_wallet=execution["wallet"],
            input_mint=execution["input_mint"], output_mint=execution["output_mint"],
            input_amount_raw=execution["input_amount_raw"],
            minimum_output_raw=execution["minimum_output_raw"],
        )
    finally:
        if own_session:
            await session.close()
    evidence = {
        **attempt,
        "finalized_slot": reconciled["finalized_slot"],
        "network_fee_lamports": reconciled["network_fee_lamports"],
        "wallet_native_delta_lamports": reconciled["wallet_native_delta_lamports"],
        "input_amount_raw": str(reconciled["input_amount_raw"]),
        "actual_output_amount_raw": str(reconciled["actual_output_amount_raw"]),
        "minimum_output_raw": str(reconciled["minimum_output_raw"]),
        "dual_rpc_reconciled": True, "recovered_after_restart": True,
        "all_in_cost_complete": cost_complete,
    }
    if status not in {"broadcast", "unknown", "finalized"}:
        return {"status": "recovery_state_not_supported", "stored_status": status,
                "rebroadcasted": False}
    recovery_events = [
        {"event_type": "recovery_observed", "provider": "dual_rpc",
         "payload": {"status": "finalized_and_reconciled",
                     "slot": reconciled["finalized_slot"]},
         "signature": signature, "slot": reconciled["finalized_slot"]},
        {"event_type": "provider_finalized", "provider": "rpc_a",
         "payload": {"slot": reconciled["finalized_slot"]},
         "signature": signature, "slot": reconciled["finalized_slot"]},
        {"event_type": "provider_finalized", "provider": "rpc_b",
         "payload": {"slot": reconciled["finalized_slot"]},
         "signature": signature, "slot": reconciled["finalized_slot"]},
    ]
    if status in {"broadcast", "unknown"}:
        await transition_execution_with_events(
            conn, execution_id, status, "finalized", recovery_events,
            final_evidence=evidence)
    else:
        for event in recovery_events:
            await append_execution_event(
                conn, execution_id, event["event_type"], event["provider"],
                event["payload"], signature=event["signature"],
                slot=event["slot"])
    await transition_execution_with_event(
        conn, execution_id, "finalized", "reconciled",
        final_evidence=evidence,
        event_type="balances_reconciled", provider="dual_rpc",
        payload=evidence, event_signature=signature,
        event_slot=reconciled["finalized_slot"])
    closeout = (
        await _try_seal_live_trade(
            conn, buy_execution_id=execution["closes_execution_id"],
            sell_execution_id=str(execution_id),
        )
        if execution.get("leg") == "sell" and execution.get("closes_execution_id")
        else {"closed_trade_outcome_sealed": False,
              "closed_trade_manifest_digest": None,
              "closed_trade_outcome_pending": False}
    )
    if execution.get("leg") == "sell":
        # Do not auto-close from the stored price: whether it was fresh
        # at signing time cannot be re-proven in recovery, and a stale
        # price could understate the loss. Pending keeps the risk
        # position open (new BUYs blocked) until an operator records
        # the close via collector/live_risk.py with a defensible price.
        risk_close = {"live_risk_close_status": "pending",
                      "live_risk_close_pending": True,
                      "live_risk_position_id": execution.get("closes_execution_id"),
                      "live_risk_close_error": "live_risk_close_requires_operator_price"}
    else:
        risk_close = {"live_risk_position_id": str(execution_id),
                      "live_risk_close_pending": False}
    return {"status": "reconciled", "execution_id": str(execution_id), "signature": signature,
            "recovered": True, "rebroadcasted": False, **reconciled, **closeout,
            **risk_close, "paper_fill_created": False, "live_enabled": False}
