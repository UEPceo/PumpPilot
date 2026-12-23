"""Exact-notional Jupiter order + dual-RPC simulation preflight.

This module may assemble and simulate an unsigned transaction, but it never signs,
submits, or records a fill. Missing transfer-fee/account-program evidence keeps
execution_ready false even when both simulations pass.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode, urlparse

import aiohttp
from solders.pubkey import Pubkey
from .live_rpc import (
    _rpc, resolve_mainnet_rpc_endpoints, simulate_unsigned_on_two_rpcs,
)
from .live_jupiter_amm_decoder import (
    AmmInstructionDecodeError, validate_jupiter_amm_cpi_semantics,
)
from .pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID,
)
from .rpc_rate_limit import wait_for_rpc_url, record_rpc_rate_limit
from .jupiter_route_quotes import fetch_order_quote
from .live_jupiter_alt_resolver import (
    LookupTableResolutionError, resolve_jupiter_lookup_tables,
)

ORDER_URL = "https://api.jup.ag/swap/v2/order"
SOL_MINT = "So11111111111111111111111111111111111111112"
MAX_TX_BYTES = 1232
MAX_SIMULATION_LOGS = 100
# Slippage band the cost model already assumes (50 bps per leg,
# PAPER slippage reserve): a LIVE order whose router minimum output
# sits further below the quoted output than the assumed band would
# execute outside the modelled cost, so it is rejected, never
# averaged in. Exact integer comparison: (out-min_out)/out <= 50bps.
MAX_SLIPPAGE_BAND_BPS = 50
# Price-impact gates, same bars as the strategy exitability gate
# (entry <=3%, exit <=5%, percentage points).
MAX_ENTRY_PRICE_IMPACT_PCT = Decimal("3")
MAX_EXIT_PRICE_IMPACT_PCT = Decimal("5")


def slippage_band_within_limit(out_amount: int, min_out_amount: int) -> bool:
    if (isinstance(out_amount, bool) or isinstance(min_out_amount, bool)
            or not isinstance(out_amount, int)
            or not isinstance(min_out_amount, int)
            or out_amount <= 0 or min_out_amount <= 0
            or min_out_amount > out_amount):
        return False
    return (out_amount - min_out_amount) * 10_000 <= out_amount * MAX_SLIPPAGE_BAND_BPS


class LiveOrderPreflightError(ValueError):
    pass


def _nonnegative_int(value, field: str) -> int:
    if isinstance(value, bool):
        raise LiveOrderPreflightError(f"invalid_{field}")
    try:
        decimal_value = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise LiveOrderPreflightError(f"invalid_{field}") from None
    if (not decimal_value.is_finite() or decimal_value < 0
            or decimal_value != decimal_value.to_integral_value()):
        raise LiveOrderPreflightError(f"invalid_{field}")
    return int(decimal_value)


def parse_execution_order(
    payload: dict,
    *,
    input_mint: str,
    output_mint: str,
    amount: int,
    taker: str,
    resolved_lookup_tables: dict[str, list[str]] | None = None,
    lookup_table_evidence: list[dict] | None = None,
    max_priority_fee_lamports: int | None = None,
    max_all_in_fee_lamports: int | None = None,
) -> dict:
    if not isinstance(payload, dict):
        raise LiveOrderPreflightError("order_payload_invalid")
    if payload.get("errorCode") or payload.get("error"):
        raise LiveOrderPreflightError("jupiter_order_rejected")
    # Bind the assembled transaction to the exact request identity. A valid
    # amount alone is insufficient: never accept a router response for another
    # mint direction or wallet.
    for field, expected, reason in (
        ("inputMint", input_mint, "order_input_mint_mismatch"),
        ("outputMint", output_mint, "order_output_mint_mismatch"),
        ("taker", taker, "order_taker_mismatch"),
    ):
        actual = payload.get(field)
        if not isinstance(actual, str) or actual != expected:
            raise LiveOrderPreflightError(reason)
    if payload.get("inAmount") != str(amount):
        raise LiveOrderPreflightError("order_input_amount_mismatch")
    out_amount = payload.get("outAmount")
    if not isinstance(out_amount, str) or not out_amount.isdigit() or int(out_amount) <= 0:
        raise LiveOrderPreflightError("order_output_amount_invalid")
    min_out_amount = payload.get("otherAmountThreshold")
    if (not isinstance(min_out_amount, str) or not min_out_amount.isdigit()
            or int(min_out_amount) <= 0 or int(min_out_amount) > int(out_amount)):
        raise LiveOrderPreflightError("order_minimum_output_invalid")
    if not slippage_band_within_limit(int(out_amount), int(min_out_amount)):
        raise LiveOrderPreflightError("order_slippage_band_above_50bps")
    last_valid_block_height = payload.get("lastValidBlockHeight")
    if (isinstance(last_valid_block_height, bool)
            or not isinstance(last_valid_block_height, int)
            or last_valid_block_height <= 0):
        raise LiveOrderPreflightError("order_blockhash_expiry_missing_or_invalid")
    transaction = payload.get("transaction")
    if not isinstance(transaction, str) or not transaction:
        raise LiveOrderPreflightError("assembled_transaction_missing")
    try:
        tx_bytes = base64.b64decode(transaction, validate=True)
    except Exception:
        raise LiveOrderPreflightError("assembled_transaction_base64_invalid") from None
    if not tx_bytes or len(tx_bytes) > MAX_TX_BYTES:
        raise LiveOrderPreflightError("assembled_transaction_size_invalid")
    from .live_jupiter_transaction_guard import (
        JupiterTransactionGuardError, validate_jupiter_unsigned_transaction,
    )
    raw_allowlist = os.getenv("PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS", "").strip()
    allowed_program_ids = {
        item.strip() for item in raw_allowlist.split(",") if item.strip()
    }
    if not allowed_program_ids:
        raise LiveOrderPreflightError("jupiter_program_allowlist_missing")
    try:
        transaction_integrity = validate_jupiter_unsigned_transaction(
            tx_bytes, expected_taker=taker, allowed_program_ids=allowed_program_ids,
            resolved_lookup_tables=resolved_lookup_tables,
        )
    except JupiterTransactionGuardError as exc:
        raise LiveOrderPreflightError(str(exc)) from None
    request_id = payload.get("requestId")
    if not isinstance(request_id, str) or not request_id.strip() or len(request_id) > 128:
        raise LiveOrderPreflightError("jupiter_request_id_missing")
    router = payload.get("router")
    if not isinstance(router, str) or not router.strip():
        raise LiveOrderPreflightError("jupiter_router_missing")
    version = payload.get("transactionVersion", 0)
    if version not in (0, 1, "0", "1"):
        raise LiveOrderPreflightError("unsupported_transaction_version")
    route_plan = payload.get("routePlan")
    if not isinstance(route_plan, list) or not route_plan:
        raise LiveOrderPreflightError("route_plan_missing")
    raw_amm_allowlist = os.getenv("PUMPPILOT_LIVE_ALLOWED_AMM_PROGRAM_IDS", "").strip()
    allowed_amm_program_ids = {
        item.strip() for item in raw_amm_allowlist.split(",") if item.strip()
    }
    if not allowed_amm_program_ids:
        raise LiveOrderPreflightError("jupiter_amm_owner_allowlist_missing")
    try:
        for program_id in allowed_amm_program_ids:
            Pubkey.from_string(program_id)
    except Exception:
        raise LiveOrderPreflightError("jupiter_amm_owner_allowlist_invalid") from None
    labels = []
    route_pools = []
    route_hops = []
    for item in route_plan:
        info = item.get("swapInfo") if isinstance(item, dict) else None
        label = info.get("label") if isinstance(info, dict) else None
        amm_key = info.get("ammKey") if isinstance(info, dict) else None
        hop_input_mint = info.get("inputMint") if isinstance(info, dict) else None
        hop_output_mint = info.get("outputMint") if isinstance(info, dict) else None
        if not isinstance(label, str) or not label.strip():
            raise LiveOrderPreflightError("route_label_missing")
        try:
            Pubkey.from_string(amm_key)
        except Exception:
            raise LiveOrderPreflightError("route_amm_pool_address_invalid_or_missing") from None
        for hop_mint in (hop_input_mint, hop_output_mint):
            try:
                Pubkey.from_string(hop_mint)
            except Exception:
                raise LiveOrderPreflightError("route_hop_mint_identity_missing_or_invalid") from None
        if hop_input_mint == hop_output_mint:
            raise LiveOrderPreflightError("route_hop_mint_pair_invalid")
        route_pools.append(amm_key)
        route_hops.append({
            "amm_key": amm_key, "input_mint": hop_input_mint,
            "output_mint": hop_output_mint,
        })
        labels.append(label.strip())
    impact_raw = payload.get("priceImpact")
    if impact_raw is None:
        impact_raw = payload.get("priceImpactPct")
    try:
        impact = Decimal(str(impact_raw))
    except (InvalidOperation, ValueError, TypeError):
        raise LiveOrderPreflightError("price_impact_missing_or_invalid") from None
    if not impact.is_finite() or impact < -100 or impact > 100:
        raise LiveOrderPreflightError("price_impact_out_of_range")
    # Impact gate: entry (SOL in) <=3pp, exit (SOL out) <=5pp, the
    # same bars the strategy gate enforces. Magnitude is judged: a
    # large favourable print is as unmodelled as a large adverse one.
    impact_cap = (MAX_ENTRY_PRICE_IMPACT_PCT if input_mint == SOL_MINT
                  else MAX_EXIT_PRICE_IMPACT_PCT)
    if abs(impact) > impact_cap:
        raise LiveOrderPreflightError("price_impact_above_gate")
    fee_bps = payload.get("feeBps")
    if isinstance(fee_bps, bool) or not isinstance(fee_bps, (int, float)) or not 0 <= fee_bps <= 10000:
        raise LiveOrderPreflightError("platform_fee_bps_missing_or_invalid")
    fee_fields = {}
    missing_fees = []
    for key in ("signatureFeeLamports", "prioritizationFeeLamports", "rentFeeLamports"):
        value = payload.get(key)
        if value is None:
            fee_fields[key] = None
            missing_fees.append(key)
        else:
            fee_fields[key] = _nonnegative_int(value, key)
    # Priority / all-in fee caps, enforced when the caller declares
    # them: a declared cap with the corresponding fee missing is
    # unverifiable and fails closed, never treated as zero.
    for cap, reason in (
            (max_priority_fee_lamports, "priority_fee_cap_invalid"),
            (max_all_in_fee_lamports, "all_in_fee_cap_invalid")):
        if cap is not None and (isinstance(cap, bool)
                                or not isinstance(cap, int) or cap < 0):
            raise LiveOrderPreflightError(reason)
    if max_priority_fee_lamports is not None:
        priority = fee_fields["prioritizationFeeLamports"]
        if priority is None:
            raise LiveOrderPreflightError("priority_fee_missing_for_cap")
        if priority > max_priority_fee_lamports:
            raise LiveOrderPreflightError("priority_fee_above_cap")
    if max_all_in_fee_lamports is not None:
        if missing_fees:
            raise LiveOrderPreflightError("all_in_fees_incomplete_for_cap")
        if sum(fee_fields.values()) > max_all_in_fee_lamports:
            raise LiveOrderPreflightError("all_in_fees_above_cap")
    return {
        "input_mint": input_mint,
        "output_mint": output_mint,
        "taker": taker,
        "in_amount": amount,
        "out_amount": int(out_amount),
        "min_out_amount": int(min_out_amount),
        "router": router,
        "route_labels": labels,
        "route_pools": route_pools,
        "route_hops": route_hops,
        "allowed_amm_program_ids": sorted(allowed_amm_program_ids),
        "price_impact": str(impact),
        "fee_bps": float(fee_bps),
        "fee_mint": payload.get("feeMint"),
        "platform_fee": payload.get("platformFee"),
        "network_fees": fee_fields,
        "missing_network_fees": missing_fees,
        "transaction": transaction,
        "transaction_bytes": tx_bytes,
        "transaction_integrity": transaction_integrity,
        "lookup_table_evidence": lookup_table_evidence or [],
        "request_id": request_id,
        "last_valid_block_height": last_valid_block_height,
        "transaction_version": int(version),
        "observed_at": datetime.now(timezone.utc),
    }


async def fetch_execution_order(
    session: aiohttp.ClientSession,
    *,
    input_mint: str,
    output_mint: str,
    amount: int,
    taker: str,
    max_priority_fee_lamports: int | None = None,
    max_all_in_fee_lamports: int | None = None,
) -> dict:
    if amount <= 0 or not input_mint or not output_mint or not taker:
        raise LiveOrderPreflightError("order_request_parameters_invalid")
    params = {
        "inputMint": input_mint,
        "outputMint": output_mint,
        "amount": str(amount),
        "taker": taker,
    }
    headers = {}
    api_key = os.getenv("JUPITER_API_KEY", "").strip()
    if api_key:
        headers["x-api-key"] = api_key
    async with session.get(ORDER_URL + "?" + urlencode(params), headers=headers) as response:
        if response.status == 429:
            raise LiveOrderPreflightError("jupiter_rate_limited")
        if response.status >= 500:
            raise LiveOrderPreflightError("jupiter_upstream_unavailable")
        response.raise_for_status()
        payload = await response.json(content_type=None)
    resolved_lookup_tables: dict[str, list[str]] = {}
    lookup_table_evidence: list[dict] = []
    transaction_b64 = payload.get("transaction") if isinstance(payload, dict) else None
    if isinstance(transaction_b64, str) and transaction_b64:
        try:
            raw_transaction = base64.b64decode(transaction_b64, validate=True)
            from solders.transaction import VersionedTransaction
            decoded_transaction = VersionedTransaction.from_bytes(raw_transaction)
            resolved_lookup_tables, lookup_table_evidence = await resolve_jupiter_lookup_tables(
                session, getattr(decoded_transaction.message, "address_table_lookups", ()),
            )
        except LookupTableResolutionError as exc:
            raise LiveOrderPreflightError(str(exc)) from None
        except Exception:
            # Let parse_execution_order return the canonical framing/base64 error.
            pass
    return parse_execution_order(
        payload, input_mint=input_mint, output_mint=output_mint,
        amount=amount, taker=taker,
        resolved_lookup_tables=resolved_lookup_tables,
        lookup_table_evidence=lookup_table_evidence,
        max_priority_fee_lamports=max_priority_fee_lamports,
        max_all_in_fee_lamports=max_all_in_fee_lamports,
    )


async def _simulate_on_provider(
    session: aiohttp.ClientSession, *, url: str, bearer: str, transaction: str,
) -> dict:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "simulateTransaction",
        "params": [transaction, {
            "encoding": "base64", "commitment": "confirmed",
            "sigVerify": False, "replaceRecentBlockhash": False,
            "innerInstructions": False,
        }],
    }
    await wait_for_rpc_url(url)
    async with session.post(url, json=request, headers=headers) as response:
        if response.status == 429:
            record_rpc_rate_limit(url, response.headers.get("Retry-After"))
            raise LiveOrderPreflightError("simulation_provider_transient_http")
        if response.status >= 500:
            raise LiveOrderPreflightError("simulation_provider_transient_http")
        response.raise_for_status()
        raw = await response.content.read(2_000_001)
        if len(raw) > 2_000_000:
            raise LiveOrderPreflightError("simulation_response_too_large")
        payload = json.loads(raw)
    if payload.get("error"):
        raise LiveOrderPreflightError("simulation_provider_rpc_error")
    result = payload.get("result") or {}
    context = result.get("context") or {}
    value = result.get("value") or {}
    if not isinstance(value, dict) or "err" not in value:
        raise LiveOrderPreflightError("simulation_result_incomplete")
    slot = context.get("slot")
    units = value.get("unitsConsumed")
    if not isinstance(slot, int) or slot <= 0:
        raise LiveOrderPreflightError("simulation_slot_missing")
    if not isinstance(units, int) or units <= 0:
        raise LiveOrderPreflightError("simulation_compute_units_missing")
    logs = value.get("logs") or []
    if not isinstance(logs, list) or len(logs) > MAX_SIMULATION_LOGS:
        raise LiveOrderPreflightError("simulation_logs_invalid")
    return {
        "slot": slot, "err": value.get("err"), "units_consumed": units,
        "logs": logs[:MAX_SIMULATION_LOGS],
        "return_data_present": value.get("returnData") is not None,
    }


async def simulate_dual_rpc(
    session: aiohttp.ClientSession, transaction: str,
) -> dict:
    configs = []
    for suffix in ("A", "B"):
        url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        bearer = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip()
        if not url.startswith("https://"):
            raise LiveOrderPreflightError("two_https_solana_rpc_providers_required")
        configs.append((url, bearer))
    if configs[0][0] == configs[1][0]:
        raise LiveOrderPreflightError("independent_solana_rpc_providers_required")
    a, b = await asyncio.gather(
        _simulate_on_provider(session, url=configs[0][0], bearer=configs[0][1], transaction=transaction),
        _simulate_on_provider(session, url=configs[1][0], bearer=configs[1][1], transaction=transaction),
    )
    if abs(a["slot"] - b["slot"]) > 2:
        raise LiveOrderPreflightError("simulation_provider_slot_disagreement")
    if a["err"] is not None or b["err"] is not None:
        raise LiveOrderPreflightError("transaction_simulation_failed")
    return {
        "passed": True, "provider_a": {k: v for k, v in a.items() if k != "logs"},
        "provider_b": {k: v for k, v in b.items() if k != "logs"},
        "slot_delta": abs(a["slot"] - b["slot"]),
    }


async def _get_block_height(
    session: aiohttp.ClientSession, *, url: str, bearer: str,
) -> int:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getBlockHeight",
        "params": [{"commitment": "confirmed"}],
    }
    await wait_for_rpc_url(url)
    async with session.post(url, json=request, headers=headers) as response:
        if response.status == 429:
            record_rpc_rate_limit(url, response.headers.get("Retry-After"))
            raise LiveOrderPreflightError("block_height_provider_transient_http")
        if response.status >= 500:
            raise LiveOrderPreflightError("block_height_provider_transient_http")
        response.raise_for_status()
        raw = await response.content.read(256_001)
        if len(raw) > 256_000:
            raise LiveOrderPreflightError("block_height_response_too_large")
        payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("error"):
        raise LiveOrderPreflightError("block_height_provider_rpc_error")
    height = (payload.get("result"))
    if isinstance(height, bool) or not isinstance(height, int) or height <= 0:
        raise LiveOrderPreflightError("block_height_result_invalid")
    return height


async def check_dual_rpc_blockhash_expiry(
    session: aiohttp.ClientSession, last_valid_block_height: int, *,
    rpc_a=None, rpc_b=None,
) -> dict:
    """Fail closed unless two independent RPCs agree the order blockhash is fresh.

    This is a preflight freshness check only. A signer must repeat it immediately
    before signing; this result must never be treated as a durable execution permit.
    """
    if (isinstance(last_valid_block_height, bool)
            or not isinstance(last_valid_block_height, int)
            or last_valid_block_height <= 0):
        raise LiveOrderPreflightError("order_blockhash_expiry_missing_or_invalid")
    try:
        min_remaining = int(os.getenv("PUMPPILOT_MIN_BLOCK_HEIGHT_REMAINING", "5"))
    except (TypeError, ValueError):
        raise LiveOrderPreflightError("block_height_safety_margin_invalid") from None
    if min_remaining < 1 or min_remaining > 32:
        raise LiveOrderPreflightError("block_height_safety_margin_invalid")

    if (rpc_a is None) != (rpc_b is None):
        raise LiveOrderPreflightError("two_independent_solana_rpc_providers_required")
    configs = []
    if rpc_a is not None:
        for endpoint in (rpc_a, rpc_b):
            url = getattr(endpoint, "url", "")
            bearer = getattr(endpoint, "bearer", "")
            if not isinstance(url, str) or not url.startswith("https://"):
                raise LiveOrderPreflightError("two_https_solana_rpc_providers_required")
            if not isinstance(bearer, str):
                raise LiveOrderPreflightError("solana_rpc_bearer_invalid")
            configs.append((url.strip(), bearer.strip()))
    else:
        for suffix in ("A", "B"):
            url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
            bearer = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip()
            if not url.startswith("https://"):
                raise LiveOrderPreflightError("two_https_solana_rpc_providers_required")
            configs.append((url, bearer))
    hosts = [urlparse(config[0]).hostname for config in configs]
    if not hosts[0] or not hosts[1] or hosts[0] == hosts[1]:
        raise LiveOrderPreflightError("independent_solana_rpc_providers_required")

    height_a, height_b = await asyncio.gather(
        _get_block_height(session, url=configs[0][0], bearer=configs[0][1]),
        _get_block_height(session, url=configs[1][0], bearer=configs[1][1]),
    )
    delta = abs(height_a - height_b)
    if delta > 2:
        raise LiveOrderPreflightError("block_height_provider_disagreement")
    remaining = last_valid_block_height - max(height_a, height_b)
    if remaining <= 0:
        raise LiveOrderPreflightError("order_blockhash_expired")
    if remaining < min_remaining:
        raise LiveOrderPreflightError("order_blockhash_expiry_too_close")
    return {
        "checked": True,
        "provider_a_block_height": height_a,
        "provider_b_block_height": height_b,
        "provider_delta": delta,
        "last_valid_block_height": last_valid_block_height,
        "remaining_blocks": remaining,
        "minimum_remaining_blocks": min_remaining,
        "signing_permitted": False,
    }


async def fetch_jupiter_mint_evidence(
    session: aiohttp.ClientSession, *, mint: str, rpc_a, rpc_b,
) -> dict:
    """Verify target/WSOL mint identity and decimals on both independent RPCs."""
    try:
        mint_key = Pubkey.from_string(mint)
    except Exception:
        raise LiveOrderPreflightError("invalid_target_mint_pubkey") from None
    addresses = [mint, SOL_MINT]
    a, b = await asyncio.gather(
        _rpc(session, rpc_a, "getMultipleAccounts", [
            addresses, {"encoding": "base64", "commitment": "confirmed"},
        ]),
        _rpc(session, rpc_b, "getMultipleAccounts", [
            addresses, {"encoding": "base64", "commitment": "confirmed"},
        ]),
    )
    slot_a = (a.get("context") or {}).get("slot") if isinstance(a, dict) else None
    slot_b = (b.get("context") or {}).get("slot") if isinstance(b, dict) else None
    values_a = a.get("value") if isinstance(a, dict) else None
    values_b = b.get("value") if isinstance(b, dict) else None
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
            or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0
            or abs(slot_a - slot_b) > 2
            or not isinstance(values_a, list) or not isinstance(values_b, list)
            or len(values_a) != 2 or len(values_b) != 2):
        raise LiveOrderPreflightError("mint_account_dual_rpc_quorum_invalid")
    if values_a != values_b:
        raise LiveOrderPreflightError("mint_account_dual_rpc_state_disagreement")
    target, wsol = values_a
    if not isinstance(target, dict) or not isinstance(wsol, dict):
        raise LiveOrderPreflightError("mint_account_missing")
    token_program = target.get("owner")
    if token_program not in {str(TOKEN_PROGRAM_ID), str(TOKEN_2022_PROGRAM_ID)}:
        raise LiveOrderPreflightError("target_mint_token_program_unsupported")
    if wsol.get("owner") != str(TOKEN_PROGRAM_ID):
        raise LiveOrderPreflightError("wsol_mint_owner_invalid")
    try:
        target_raw = base64.b64decode(target["data"][0], validate=True)
        wsol_raw = base64.b64decode(wsol["data"][0], validate=True)
    except Exception:
        raise LiveOrderPreflightError("mint_account_data_invalid") from None
    if len(target_raw) < 82 or len(wsol_raw) < 82:
        raise LiveOrderPreflightError("mint_account_layout_invalid")
    if target_raw[45] != 1 or wsol_raw[45] != 1:
        raise LiveOrderPreflightError("mint_account_not_initialized")
    decimals = target_raw[44]
    wsol_decimals = wsol_raw[44]
    if wsol_decimals != 9:
        raise LiveOrderPreflightError("wsol_mint_decimals_invalid")
    mint_digest = hashlib.sha256(target_raw).hexdigest()
    wsol_digest = hashlib.sha256(wsol_raw).hexdigest()
    return {
        "mint": mint, "token_program": token_program,
        "decimals": decimals, "wsol_decimals": wsol_decimals,
        "mint_account_sha256": mint_digest,
        "wsol_account_sha256": wsol_digest,
        "provider_a_slot": slot_a, "provider_b_slot": slot_b,
        "slot_delta": abs(slot_a - slot_b),
        "dual_rpc_account_state_agreement": True,
        "token_2022": token_program == str(TOKEN_2022_PROGRAM_ID),
    }


def derive_jupiter_user_token_accounts(*, taker: str, mint: str, token_program: str) -> dict:
    try:
        owner = Pubkey.from_string(taker)
        mint_key = Pubkey.from_string(mint)
        token_program_key = Pubkey.from_string(token_program)
        wsol = Pubkey.from_string(SOL_MINT)
    except Exception:
        raise LiveOrderPreflightError("jupiter_user_token_account_identity_invalid") from None
    input_ata = Pubkey.find_program_address(
        [bytes(owner), bytes(TOKEN_PROGRAM_ID), bytes(wsol)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]
    output_ata = Pubkey.find_program_address(
        [bytes(owner), bytes(token_program_key), bytes(mint_key)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]
    return {
        "wallet": str(owner),
        "input_wsol_ata": str(input_ata),
        "output_token_ata": str(output_ata),
    }


def validate_jupiter_route_pool_owner_evidence(
    *, route_pools: list[str], instruction_account_evidence: list[dict],
    inner_instruction_evidence: list[dict],
    allowed_amm_program_ids: list[str], account_snapshots: dict,
) -> list[dict]:
    """Bind every Jupiter routePlan AMM pool to a referenced, non-executable account
    whose owner is in the separately configured AMM program allowlist.
    """
    if not isinstance(route_pools, list) or not route_pools:
        raise LiveOrderPreflightError("jupiter_route_pool_evidence_missing")
    if not isinstance(instruction_account_evidence, list):
        raise LiveOrderPreflightError("jupiter_instruction_account_evidence_missing")
    if not isinstance(inner_instruction_evidence, list) or not inner_instruction_evidence:
        raise LiveOrderPreflightError("jupiter_amm_cpi_instruction_evidence_missing")
    for instruction in inner_instruction_evidence:
        if (not isinstance(instruction, dict)
                or not isinstance(instruction.get("program_id"), str)
                or not isinstance(instruction.get("account_addresses"), list)
                or any(not isinstance(address, str) for address in instruction["account_addresses"])):
            raise LiveOrderPreflightError("jupiter_amm_cpi_instruction_evidence_invalid")
    instruction_accounts = {
        address
        for instruction in instruction_account_evidence
        if isinstance(instruction, dict)
        for address in instruction.get("account_addresses", [])
        if isinstance(address, str)
    }
    if any(pool not in instruction_accounts for pool in route_pools):
        raise LiveOrderPreflightError("jupiter_route_pool_not_bound_to_instruction_accounts")
    if not isinstance(account_snapshots, dict):
        raise LiveOrderPreflightError("jupiter_route_pool_account_snapshots_missing")
    snapshots = account_snapshots.get("accounts")
    if not isinstance(snapshots, list):
        raise LiveOrderPreflightError("jupiter_route_pool_account_snapshots_missing")
    if account_snapshots.get("provider_state_agreement") is not True:
        raise LiveOrderPreflightError("jupiter_route_pool_snapshot_provider_disagreement")
    digest = account_snapshots.get("state_digest_sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise LiveOrderPreflightError("jupiter_route_pool_snapshot_state_digest_invalid")
    slot_fields = (
        "pre_state_slot_a", "pre_state_slot_b",
        "post_state_slot_a", "post_state_slot_b",
    )
    slots = [account_snapshots.get(field) for field in slot_fields]
    if any(isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0 for slot in slots):
        raise LiveOrderPreflightError("jupiter_route_pool_snapshot_slots_missing")
    if abs(slots[0] - slots[1]) > 2 or abs(slots[2] - slots[3]) > 2:
        raise LiveOrderPreflightError("jupiter_route_pool_snapshot_slot_disagreement")
    snapshots_by_address = {}
    for item in snapshots:
        if not isinstance(item, dict) or not isinstance(item.get("address"), str):
            raise LiveOrderPreflightError("jupiter_route_pool_account_snapshot_invalid")
        address = item["address"]
        if address in snapshots_by_address:
            raise LiveOrderPreflightError("jupiter_route_pool_account_snapshot_duplicate")
        snapshots_by_address[address] = item
    state_blob = json.dumps({
        "addresses": [item["address"] for item in snapshots],
        "pre": [item.get("pre") for item in snapshots],
        "post": [item.get("post") for item in snapshots],
    }, sort_keys=True, separators=(",", ":")).encode()
    if hashlib.sha256(state_blob).hexdigest() != digest:
        raise LiveOrderPreflightError("jupiter_route_pool_snapshot_state_digest_mismatch")
    allowed_owners = set(allowed_amm_program_ids) if isinstance(allowed_amm_program_ids, list) else set()
    if not allowed_owners:
        raise LiveOrderPreflightError("jupiter_amm_owner_allowlist_missing")
    evidence = []
    for pool in route_pools:
        snapshot = snapshots_by_address.get(pool)
        pre = snapshot.get("pre") if isinstance(snapshot, dict) else None
        post = snapshot.get("post") if isinstance(snapshot, dict) else None
        if (not isinstance(pre, dict) or not isinstance(post, dict)
                or pre.get("executable") is not False
                or post.get("executable") is not False
                or pre.get("owner") not in allowed_owners
                or pre.get("owner") != post.get("owner")):
            raise LiveOrderPreflightError("jupiter_route_pool_owner_not_allowlisted_or_stable")
        cpi_matches = [
            instruction for instruction in inner_instruction_evidence
            if instruction["program_id"] == pre["owner"]
            and pool in instruction["account_addresses"]
        ]
        if not cpi_matches:
            raise LiveOrderPreflightError("jupiter_route_pool_not_bound_to_owner_cpi")
        evidence.append({
            "pool": pool, "owner_program": pre["owner"],
            "owner_is_allowlisted_amm_program": True,
            "owner_program_cpi_references_pool": True,
            "matching_cpi_instruction_count": len(cpi_matches),
            "pool_is_non_executable": True,
            "pre_post_owner_stable": True,
            "snapshot_provider_state_agreement": True,
            "snapshot_state_digest_sha256": digest,
            "pre_state_slot_a": slots[0], "pre_state_slot_b": slots[1],
            "post_state_slot_a": slots[2], "post_state_slot_b": slots[3],
        })
    return evidence


async def run_live_order_preflight(
    session: aiohttp.ClientSession, *, mint: str, amount_lamports: int, taker: str,
) -> dict:
    buy = await fetch_execution_order(
        session, input_mint=SOL_MINT, output_mint=mint,
        amount=amount_lamports, taker=taker,
    )
    # Respect Jupiter's keyless 0.5 RPS limit (or configured keyed interval).
    interval = (
        max(0.1, float(os.getenv("JUPITER_REQUEST_INTERVAL_SECONDS", "1.1")))
        if os.getenv("JUPITER_API_KEY", "").strip() else 2.1
    )
    await asyncio.sleep(interval)
    # A sell quote is fetched for the exact expected token output. It is deliberately
    # quote-only: simulating a sell before owning the tokens would be misleading.
    sell = await fetch_order_quote(
        session, input_mint=mint, output_mint=SOL_MINT,
        amount=str(buy["out_amount"]),
    )
    rpc_a, rpc_b = resolve_mainnet_rpc_endpoints()
    mint_evidence = await fetch_jupiter_mint_evidence(
        session, mint=mint, rpc_a=rpc_a, rpc_b=rpc_b,
    )
    user_accounts = derive_jupiter_user_token_accounts(
        taker=taker, mint=mint, token_program=mint_evidence["token_program"],
    )
    route_account_keys = buy["transaction_integrity"].get("all_account_keys")
    instruction_account_evidence = buy["transaction_integrity"].get("instruction_account_evidence")
    if (not isinstance(route_account_keys, list) or not route_account_keys
            or any(not isinstance(address, str) for address in route_account_keys)
            or not isinstance(instruction_account_evidence, list)):
        raise LiveOrderPreflightError("jupiter_route_account_identity_evidence_missing")
    route_pools = buy.get("route_pools")
    if (not isinstance(route_pools, list) or not route_pools
            or any(pool not in route_account_keys for pool in route_pools)):
        raise LiveOrderPreflightError("jupiter_route_pool_not_bound_to_unsigned_message")
    account_addresses = sorted(set(route_account_keys + [
        user_accounts["wallet"], user_accounts["input_wsol_ata"],
        user_accounts["output_token_ata"], mint, SOL_MINT,
    ]))
    if len(account_addresses) > 64:
        raise LiveOrderPreflightError("jupiter_route_account_snapshot_limit_exceeded")
    simulation = await simulate_unsigned_on_two_rpcs(
        session, rpc_a, rpc_b, buy["transaction"],
        account_addresses=account_addresses,
        transaction_account_keys=route_account_keys,
    )
    simulation = {
        "passed": simulation["passed"],
        "provider_a": simulation["rpc_a"],
        "provider_b": simulation["rpc_b"],
        "slot_delta": simulation["slot_delta"],
        "transaction_sha256": simulation["transaction_sha256"],
        "message_sha256": simulation["message_sha256"],
        "account_snapshots": simulation["account_snapshots"],
        "inner_instruction_evidence": simulation.get("inner_instruction_evidence"),
    }
    blockhash_expiry = await check_dual_rpc_blockhash_expiry(
        session, buy["last_valid_block_height"],
    )
    pool_owner_evidence = validate_jupiter_route_pool_owner_evidence(
        route_pools=route_pools,
        instruction_account_evidence=instruction_account_evidence,
        inner_instruction_evidence=simulation.get("inner_instruction_evidence"),
        allowed_amm_program_ids=buy.get("allowed_amm_program_ids", []),
        account_snapshots=simulation.get("account_snapshots"),
    )
    try:
        amm_semantic_evidence = validate_jupiter_amm_cpi_semantics(
            inner_instruction_evidence=simulation.get("inner_instruction_evidence"),
            route_hops=buy.get("route_hops"), taker=taker,
            account_snapshots=simulation.get("account_snapshots"),
        )
    except AmmInstructionDecodeError as exc:
        raise LiveOrderPreflightError(str(exc)) from None
    round_trip_return = (
        Decimal(sell["out_amount"]) / Decimal(amount_lamports) - Decimal(1)
    ) * Decimal(100)
    missing = [
        "same_bank_pre_post_account_deltas",
        "stateful_buy_sell_round_trip_state_digest",
        "complete_stressed_round_trip_cost_model",
        "fresh_sell_transaction_and_simulation_at_exit",
        "turnkey_signer_transaction_signing",
        "finalized_transaction_reconciliation",
        "durable_live_arming_and_kill_switch",
    ]
    if mint_evidence["token_2022"]:
        missing.insert(0, "token_2022_transfer_fee_verification")
    if buy["missing_network_fees"]:
        missing.extend("buy_network_fee:" + item for item in buy["missing_network_fees"])
    sell_fee_missing = [
        name for name, value in (
            ("signatureFeeLamports", sell["signature_fee_lamports"]),
            ("prioritizationFeeLamports", sell["priority_fee_lamports"]),
            ("rentFeeLamports", sell["rent_fee_lamports"]),
        ) if value is None
    ]
    if sell_fee_missing:
        missing.extend("sell_network_fee:" + item for item in sell_fee_missing)
    return {
        "mint": mint, "taker": taker, "request_id": buy["request_id"],
        "mint_evidence": mint_evidence, "user_token_accounts": user_accounts,
        "account_identity_evidence": {
            "transaction_account_keys": route_account_keys,
            "route_pool_owner_evidence": pool_owner_evidence,
            "instruction_account_evidence": instruction_account_evidence,
            "amm_cpi_instruction_evidence": simulation.get("inner_instruction_evidence"),
            "amm_semantic_evidence": amm_semantic_evidence,
            "account_identity_sha256": buy["transaction_integrity"].get("account_identity_sha256"),
            "all_transaction_accounts_snapshotted": True,
            "snapshot_state_digest_sha256": (
                simulation["account_snapshots"]["state_digest_sha256"]
                if simulation.get("account_snapshots") else None
            ),
            "snapshot_quorum": {
                "provider_state_agreement": simulation["account_snapshots"].get("provider_state_agreement"),
                "pre_state_slot_a": simulation["account_snapshots"].get("pre_state_slot_a"),
                "pre_state_slot_b": simulation["account_snapshots"].get("pre_state_slot_b"),
                "post_state_slot_a": simulation["account_snapshots"].get("post_state_slot_a"),
                "post_state_slot_b": simulation["account_snapshots"].get("post_state_slot_b"),
                "exact_delta_ready": simulation["account_snapshots"].get("exact_delta_ready"),
            },
        },
        "quote_provider": "jupiter_swap_v2_order",
        "observed_at": buy["observed_at"].isoformat(),
        "in_amount_lamports": buy["in_amount"], "buy_out_amount_raw": buy["out_amount"],
        "buy_router": buy["router"], "buy_route_labels": buy["route_labels"],
        "buy_price_impact": buy["price_impact"], "buy_fee_bps": buy["fee_bps"],
        "buy_fee_mint": buy["fee_mint"], "buy_network_fees": buy["network_fees"],
        "sell_quote": {
            "in_amount_raw": sell["in_amount"], "out_amount_lamports": sell["out_amount"],
            "router": sell["router"], "route_labels": sell["route_labels"],
            "price_impact_pct": sell["price_impact_pct"], "fee_bps": sell["fee_bps"],
            "fee_mint": sell["fee_mint"],
            "network_fees": {
                "signature_fee_lamports": sell["signature_fee_lamports"],
                "priority_fee_lamports": sell["priority_fee_lamports"],
                "rent_fee_lamports": sell["rent_fee_lamports"],
            },
            "quote_only": True,
        },
        "round_trip_route_return_pct": str(round_trip_return),
        "simulation": simulation,
        "transaction_integrity": buy["transaction_integrity"],
        "lookup_table_evidence": buy["lookup_table_evidence"],
        "blockhash_expiry": blockhash_expiry,
        "unsigned_transaction_assembled": True,
        "transaction_simulated": True,
        "signature_created": False, "network_broadcast": False,
        "execution_ready": False, "missing": missing,
    }


async def main() -> None:
    mint = os.getenv("PUMPPILOT_ORDER_MINT", "").strip()
    taker = os.getenv("TURNKEY_SOLANA_PUBLIC_KEY", "").strip()
    amount = int(os.getenv("PUMPPILOT_ORDER_AMOUNT_LAMPORTS", "0"))
    if not mint or not taker or amount <= 0:
        raise RuntimeError("PUMPPILOT_ORDER_MINT, TURNKEY_SOLANA_PUBLIC_KEY and positive PUMPPILOT_ORDER_AMOUNT_LAMPORTS required")
    timeout = aiohttp.ClientTimeout(total=15)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            result = await run_live_order_preflight(session, mint=mint, amount_lamports=amount, taker=taker)
        print(json.dumps({"status": "preflight_observed", **result}, sort_keys=True))
    except LiveOrderPreflightError as exc:
        print(json.dumps({
            "status": "blocked", "execution_ready": False,
            "signature_created": False, "network_broadcast": False,
            "reason": str(exc),
        }, sort_keys=True))
        raise SystemExit(1)
    except Exception:
        print(json.dumps({
            "status": "blocked", "execution_ready": False,
            "signature_created": False, "network_broadcast": False,
            "reason": "preflight_unexpected_error",
        }, sort_keys=True))
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
