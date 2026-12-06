"""Just-in-time dual-RPC blockhash lifetime checks for Devnet signing."""
from __future__ import annotations

import asyncio
import json
from urllib.parse import urlparse

import aiohttp


class DevnetBlockhashGuardError(ValueError):
    pass


def _validate_rpc_pair(rpc_a: str, rpc_b: str) -> None:
    try:
        a, b = urlparse(rpc_a), urlparse(rpc_b)
    except Exception:
        raise DevnetBlockhashGuardError("devnet_blockhash_rpc_pair_invalid") from None
    if (a.scheme != "https" or b.scheme != "https" or not a.hostname or not b.hostname):
        raise DevnetBlockhashGuardError("devnet_blockhash_https_rpcs_required")
    if a.hostname.lower() == b.hostname.lower():
        raise DevnetBlockhashGuardError("devnet_blockhash_independent_rpcs_required")


def _parse_last_valid_height(value: int | str) -> int:
    if isinstance(value, bool):
        raise DevnetBlockhashGuardError("devnet_last_valid_block_height_invalid")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and value.isdigit():
        parsed = int(value)
    else:
        raise DevnetBlockhashGuardError("devnet_last_valid_block_height_invalid")
    if parsed <= 0:
        raise DevnetBlockhashGuardError("devnet_last_valid_block_height_invalid")
    return parsed


async def _fetch_block_height(session: aiohttp.ClientSession, url: str) -> int:
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getBlockHeight",
        "params": [{"commitment": "confirmed"}],
    }
    try:
        async with session.post(url, json=request) as response:
            if response.status == 429 or response.status >= 500:
                raise DevnetBlockhashGuardError("devnet_block_height_rpc_transient")
            response.raise_for_status()
            raw = await response.content.read(256_001)
            if len(raw) > 256_000:
                raise DevnetBlockhashGuardError("devnet_block_height_response_too_large")
            payload = json.loads(raw)
    except DevnetBlockhashGuardError:
        raise
    except Exception:
        raise DevnetBlockhashGuardError("devnet_block_height_rpc_unavailable") from None
    if not isinstance(payload, dict) or payload.get("error"):
        raise DevnetBlockhashGuardError("devnet_block_height_rpc_error")
    height = payload.get("result")
    if isinstance(height, bool) or not isinstance(height, int) or height <= 0:
        raise DevnetBlockhashGuardError("devnet_block_height_result_invalid")
    return height


async def check_devnet_blockhash_freshness(
    session: aiohttp.ClientSession,
    rpc_a: str,
    rpc_b: str,
    last_valid_block_height: int | str,
    *,
    min_remaining_blocks: int = 5,
) -> dict:
    """Require two independent RPCs to agree and leave a minimum signing margin."""
    _validate_rpc_pair(rpc_a, rpc_b)
    last_valid = _parse_last_valid_height(last_valid_block_height)
    if (isinstance(min_remaining_blocks, bool)
            or not isinstance(min_remaining_blocks, int)
            or not 1 <= min_remaining_blocks <= 32):
        raise DevnetBlockhashGuardError("devnet_block_height_margin_invalid")
    height_a, height_b = await asyncio.gather(
        _fetch_block_height(session, rpc_a),
        _fetch_block_height(session, rpc_b),
    )
    delta = abs(height_a - height_b)
    if delta > 2:
        raise DevnetBlockhashGuardError("devnet_block_height_provider_disagreement")
    remaining = last_valid - max(height_a, height_b)
    if remaining <= 0:
        raise DevnetBlockhashGuardError("devnet_blockhash_expired")
    if remaining < min_remaining_blocks:
        raise DevnetBlockhashGuardError("devnet_blockhash_expiry_too_close")
    return {
        "checked": True,
        "provider_a_block_height": height_a,
        "provider_b_block_height": height_b,
        "provider_delta": delta,
        "last_valid_block_height": last_valid,
        "remaining_blocks": remaining,
        "minimum_remaining_blocks": min_remaining_blocks,
        "signing_permitted": False,
    }
