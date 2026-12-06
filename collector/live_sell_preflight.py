"""Exact-quantity Jupiter SELL transaction preflight.

Builds an unsigned SELL order for the caller-supplied raw token quantity and
simulates those exact transaction bytes on two independent RPC providers.
It never signs, broadcasts, executes, or records a fill. A preflight pass is
not an execution permit: wallet-balance reconciliation and other LIVE gates
remain explicit blockers.
"""
from __future__ import annotations

import asyncio
import json
import os
from solders.pubkey import Pubkey
from .rpc_rate_limit import wait_for_rpc_url, record_rpc_rate_limit

import aiohttp

from .live_order_preflight import (
    LiveOrderPreflightError,
    SOL_MINT,
    fetch_execution_order,
    simulate_dual_rpc,
    check_dual_rpc_blockhash_expiry,
)


def _validate_sell_identity(mint: str, token_amount_raw: int, taker: str) -> None:
    if isinstance(token_amount_raw, bool) or not isinstance(token_amount_raw, int) or token_amount_raw <= 0 or token_amount_raw > (2**64 - 1):
        raise LiveOrderPreflightError("sell_token_amount_raw_invalid")
    try:
        Pubkey.from_string(mint)
    except Exception:
        raise LiveOrderPreflightError("sell_mint_invalid") from None
    try:
        Pubkey.from_string(taker)
    except Exception:
        raise LiveOrderPreflightError("sell_taker_invalid") from None
    if mint == SOL_MINT:
        raise LiveOrderPreflightError("sell_input_mint_must_be_token")



TOKEN_PROGRAM_IDS = frozenset({
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
})


async def _fetch_owner_token_balance(
    session: aiohttp.ClientSession, *, url: str, bearer: str, mint: str, owner: str,
) -> dict:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getTokenAccountsByOwner",
        "params": [owner, {"mint": mint}, {"encoding": "jsonParsed", "commitment": "confirmed"}],
    }
    await wait_for_rpc_url(url)
    async with session.post(url, json=request, headers=headers) as response:
        if response.status == 429:
            record_rpc_rate_limit(url, response.headers.get("Retry-After"))
            raise LiveOrderPreflightError("owner_token_balance_provider_transient_http")
        if response.status >= 500:
            raise LiveOrderPreflightError("owner_token_balance_provider_transient_http")
        response.raise_for_status()
        raw = await response.content.read(1_000_001)
        if len(raw) > 1_000_000:
            raise LiveOrderPreflightError("owner_token_balance_response_too_large")
        payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("error"):
        raise LiveOrderPreflightError("owner_token_balance_rpc_error")
    result = payload.get("result")
    context = result.get("context") if isinstance(result, dict) else None
    slot = context.get("slot") if isinstance(context, dict) else None
    values = result.get("value") if isinstance(result, dict) else None
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0 or not isinstance(values, list):
        raise LiveOrderPreflightError("owner_token_balance_response_invalid")
    accounts = []
    total = 0
    decimals = None
    programs = set()
    seen = set()
    for item in values:
        address = item.get("pubkey") if isinstance(item, dict) else None
        account = item.get("account") if isinstance(item, dict) else None
        program = account.get("owner") if isinstance(account, dict) else None
        data = account.get("data") if isinstance(account, dict) else None
        parsed = data.get("parsed") if isinstance(data, dict) else None
        info = parsed.get("info") if isinstance(parsed, dict) else None
        token_amount = info.get("tokenAmount") if isinstance(info, dict) else None
        if not isinstance(address, str) or address in seen:
            raise LiveOrderPreflightError("owner_token_account_identity_invalid")
        seen.add(address)
        try:
            Pubkey.from_string(address)
        except Exception:
            raise LiveOrderPreflightError("owner_token_account_identity_invalid") from None
        if program not in TOKEN_PROGRAM_IDS or not isinstance(info, dict) or not isinstance(token_amount, dict):
            raise LiveOrderPreflightError("owner_token_account_program_or_data_unverified")
        if info.get("mint") != mint or info.get("owner") != owner or info.get("state") != "initialized":
            raise LiveOrderPreflightError("owner_token_account_identity_or_state_mismatch")
        raw_amount = token_amount.get("amount")
        token_decimals = token_amount.get("decimals")
        if (not isinstance(raw_amount, str) or not raw_amount.isdigit()
                or isinstance(token_decimals, bool) or not isinstance(token_decimals, int)
                or not 0 <= token_decimals <= 18):
            raise LiveOrderPreflightError("owner_token_account_amount_invalid")
        if decimals is not None and decimals != token_decimals:
            raise LiveOrderPreflightError("owner_token_account_decimals_disagree")
        decimals = token_decimals
        amount = int(raw_amount)
        total += amount
        if total > 2**64 - 1:
            raise LiveOrderPreflightError("owner_token_balance_overflow")
        programs.add(program)
        accounts.append((address, program, raw_amount, token_decimals))
    accounts.sort()
    return {
        "slot": slot, "balance_raw": total, "decimals": decimals,
        "account_count": len(accounts), "token_programs": sorted(programs),
        "accounts": accounts,
    }


async def reconcile_dual_rpc_owner_token_balance(
    session: aiohttp.ClientSession, *, mint: str, owner: str, required_amount_raw: int,
) -> dict:
    """Require two independent RPCs to agree on the owner's parsed token accounts."""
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
        _fetch_owner_token_balance(session, url=configs[0][0], bearer=configs[0][1], mint=mint, owner=owner),
        _fetch_owner_token_balance(session, url=configs[1][0], bearer=configs[1][1], mint=mint, owner=owner),
    )
    if abs(a["slot"] - b["slot"]) > 2:
        raise LiveOrderPreflightError("owner_token_balance_provider_slot_disagreement")
    if a["accounts"] != b["accounts"] or a["balance_raw"] != b["balance_raw"] or a["decimals"] != b["decimals"]:
        raise LiveOrderPreflightError("owner_token_balance_provider_state_disagreement")
    if required_amount_raw > a["balance_raw"]:
        raise LiveOrderPreflightError("sell_amount_exceeds_reconciled_owner_balance")
    return {
        "checked": True, "mint": mint, "owner": owner,
        "required_amount_raw": required_amount_raw,
        "available_balance_raw": a["balance_raw"], "token_decimals": a["decimals"],
        "token_account_count": a["account_count"], "token_programs": a["token_programs"],
        "provider_a_slot": a["slot"], "provider_b_slot": b["slot"],
        "provider_slot_delta": abs(a["slot"] - b["slot"]),
        "provider_state_agreement": True,
    }

async def run_live_sell_preflight(
    session: aiohttp.ClientSession,
    *,
    mint: str,
    token_amount_raw: int,
    taker: str,
) -> dict:
    """Build and dual-RPC simulate a SELL for exactly token_amount_raw."""
    _validate_sell_identity(mint, token_amount_raw, taker)
    owner_balance = await reconcile_dual_rpc_owner_token_balance(
        session, mint=mint, owner=taker, required_amount_raw=token_amount_raw,
    )
    interval = (
        max(0.1, float(os.getenv("JUPITER_REQUEST_INTERVAL_SECONDS", "1.1")))
        if os.getenv("JUPITER_API_KEY", "").strip() else 2.1
    )
    await asyncio.sleep(interval)
    sell = await fetch_execution_order(
        session,
        input_mint=mint,
        output_mint=SOL_MINT,
        amount=token_amount_raw,
        taker=taker,
    )
    simulation = await simulate_dual_rpc(session, sell["transaction"])
    blockhash_expiry = await check_dual_rpc_blockhash_expiry(
        session, sell["last_valid_block_height"],
    )
    missing = [
        "token_2022_transfer_fee_verification",
        "instruction_account_identity_allowlist",
        "complete_stressed_net_proceeds_and_cost_model",
        "turnkey_signer_transaction_signing",
        "finalized_transaction_reconciliation",
        "durable_live_arming_and_kill_switch",
    ]
    if sell["missing_network_fees"]:
        missing.extend("sell_network_fee:" + item for item in sell["missing_network_fees"])
    fees = sell["network_fees"]
    fee_total = None
    if not sell["missing_network_fees"]:
        fee_total = sum(int(fees[key]) for key in (
            "signatureFeeLamports", "prioritizationFeeLamports", "rentFeeLamports",
        ))
    return {
        "side": "SELL",
        "mint": mint,
        "taker": taker,
        "input_token_amount_raw": sell["in_amount"],
        "owner_token_balance_reconciliation": owner_balance,
        "quoted_output_lamports": sell["out_amount"],
        "minimum_output_lamports": sell["min_out_amount"],
        "router": sell["router"],
        "route_labels": sell["route_labels"],
        "price_impact_pct": sell["price_impact"],
        "platform_fee_bps": sell["fee_bps"],
        "platform_fee_mint": sell["fee_mint"],
        "network_fees": fees,
        "network_fee_total_lamports": fee_total,
        "request_id": sell["request_id"],
        "observed_at": sell["observed_at"].isoformat(),
        "transaction_integrity": sell["transaction_integrity"],
        "simulation": simulation,
        "blockhash_expiry": blockhash_expiry,
        "unsigned_transaction_assembled": True,
        "transaction_simulated": True,
        "signature_created": False,
        "network_broadcast": False,
        "execution_ready": False,
        "missing": missing,
    }


async def main() -> None:
    mint = os.getenv("PUMPPILOT_SELL_MINT", "").strip()
    taker = os.getenv("TURNKEY_SOLANA_PUBLIC_KEY", "").strip()
    raw = os.getenv("PUMPPILOT_SELL_TOKEN_AMOUNT_RAW", "").strip()
    if not raw.isdigit() or int(raw) <= 0:
        raise RuntimeError("PUMPPILOT_SELL_TOKEN_AMOUNT_RAW must be a positive raw integer")
    if not mint or not taker:
        raise RuntimeError("PUMPPILOT_SELL_MINT and TURNKEY_SOLANA_PUBLIC_KEY are required")
    timeout = aiohttp.ClientTimeout(total=15)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            result = await run_live_sell_preflight(
                session, mint=mint, token_amount_raw=int(raw), taker=taker,
            )
        import json
        print(json.dumps({"status": "preflight_observed", **result}, sort_keys=True))
    except LiveOrderPreflightError as exc:
        import json
        print(json.dumps({
            "status": "blocked", "execution_ready": False,
            "signature_created": False, "network_broadcast": False,
            "reason": str(exc),
        }, sort_keys=True))
        raise SystemExit(1)
    except Exception:
        import json
        print(json.dumps({
            "status": "blocked", "execution_ready": False,
            "signature_created": False, "network_broadcast": False,
            "reason": "sell_preflight_unexpected_error",
        }, sort_keys=True))
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
