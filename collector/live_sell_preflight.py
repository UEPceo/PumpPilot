"""Exact-quantity Jupiter SELL transaction preflight.

Builds an unsigned SELL order for the caller-supplied raw token quantity and
simulates those exact transaction bytes on two independent RPC providers.
It never signs, broadcasts, executes, or records a fill. A preflight pass is
not an execution permit: wallet-balance reconciliation and other LIVE gates
remain explicit blockers.
"""
from __future__ import annotations

import asyncio
import os
from decimal import Decimal
from solders.pubkey import Pubkey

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


async def run_live_sell_preflight(
    session: aiohttp.ClientSession,
    *,
    mint: str,
    token_amount_raw: int,
    taker: str,
) -> dict:
    """Build and dual-RPC simulate a SELL for exactly token_amount_raw."""
    _validate_sell_identity(mint, token_amount_raw, taker)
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
        "dual_rpc_owner_token_balance_reconciliation",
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
