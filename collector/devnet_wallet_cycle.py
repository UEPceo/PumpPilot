"""Explicitly opt-in, ephemeral-key Solana Devnet transfer round-trip test.

Devnet's public Solana RPC no longer serves requestAirdrop (HTTP 410).
Configure DEVNET_RPC_URL with a Devnet RPC provider that explicitly supports
faucets (e.g. Helius, QuickNode or Triton). The public endpoint remains the
default for reads only. No user or Turnkey key is imported or persisted.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import time
from typing import Any
from urllib.parse import urlparse

import aiohttp
from solders.hash import Hash
from solders.keypair import Keypair
from solders.system_program import TransferParams, transfer
from solders.transaction import Transaction

PUBLIC_DEVNET_RPC_URL = "https://api.devnet.solana.com"
LAMPORTS_PER_SOL = 1_000_000_000
AIRDROP_LAMPORTS = 100_000_000
TRANSFER_LAMPORTS = 1_000
MAX_WAIT_SECONDS = 90


class DevnetCycleError(RuntimeError):
    pass


def configured_rpc_url() -> str:
    url = os.getenv("DEVNET_RPC_URL", "").strip()
    if not url:
        raise DevnetCycleError(
            "devnet_faucet_provider_required: set GitHub Actions secret DEVNET_RPC_URL "
            "to a Devnet RPC provider endpoint with requestAirdrop enabled; "
            "api.devnet.solana.com returns HTTP 410 for faucet requests"
        )
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname:
        raise DevnetCycleError("devnet_rpc_url_must_be_https")
    if parsed.hostname in {"api.mainnet-beta.solana.com", "api.mainnet.solana.com"}:
        raise DevnetCycleError("mainnet_rpc_forbidden")
    return url


class SolanaDevnetRpc:
    def __init__(self, session: aiohttp.ClientSession, url: str):
        self.session = session
        self.url = url
        self._request_id = 0

    async def call(self, method: str, params: list[Any]) -> Any:
        self._request_id += 1
        async with self.session.post(
            self.url,
            json={"jsonrpc": "2.0", "id": self._request_id, "method": method, "params": params},
        ) as response:
            if response.status == 410 and method == "requestAirdrop":
                raise DevnetCycleError("devnet_rpc_faucet_closed_http_410")
            if response.status != 200:
                raise DevnetCycleError(f"devnet_rpc_http_{response.status}")
            payload = await response.json(content_type=None)
        if payload.get("error"):
            error_code = payload["error"].get("code")
            if method == "requestAirdrop":
                raise DevnetCycleError(f"devnet_provider_airdrop_rejected_{error_code}")
            raise DevnetCycleError("devnet_rpc_" + method + "_failed")
        if "result" not in payload:
            raise DevnetCycleError("devnet_rpc_result_missing")
        return payload["result"]


async def _wait_balance(rpc: SolanaDevnetRpc, address: str, minimum: int) -> int:
    deadline = time.monotonic() + MAX_WAIT_SECONDS
    while time.monotonic() < deadline:
        result = await rpc.call("getBalance", [address, {"commitment": "confirmed"}])
        balance = int(result["value"])
        if balance >= minimum:
            return balance
        await asyncio.sleep(2)
    raise DevnetCycleError("devnet_airdrop_balance_timeout")


async def _confirm(rpc: SolanaDevnetRpc, signature: str) -> dict:
    deadline = time.monotonic() + MAX_WAIT_SECONDS
    while time.monotonic() < deadline:
        result = await rpc.call(
            "getSignatureStatuses",
            [[signature], {"searchTransactionHistory": True}],
        )
        status = (result.get("value") or [None])[0]
        if status:
            if status.get("err") is not None:
                raise DevnetCycleError("devnet_transaction_failed")
            if status.get("confirmationStatus") in ("confirmed", "finalized"):
                return status
        await asyncio.sleep(2)
    raise DevnetCycleError("devnet_confirmation_timeout")


async def run_devnet_wallet_cycle() -> dict:
    rpc_url = configured_rpc_url()
    payer = Keypair()
    receiver = Keypair()
    payer_address = str(payer.pubkey())
    receiver_address = str(receiver.pubkey())
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        rpc = SolanaDevnetRpc(session, rpc_url)
        # Only the payer needs SOL. The receiver is intentionally unfunded.
        airdrop = await rpc.call(
            "requestAirdrop",
            [payer_address, AIRDROP_LAMPORTS, {"commitment": "confirmed"}],
        )
        await _wait_balance(rpc, payer_address, AIRDROP_LAMPORTS)
        before_receiver = int((await rpc.call(
            "getBalance", [receiver_address, {"commitment": "confirmed"}]
        ))["value"])
        latest = await rpc.call("getLatestBlockhash", [{"commitment": "confirmed"}])
        blockhash = Hash.from_string(latest["value"]["blockhash"])
        instruction = transfer(TransferParams(
            from_pubkey=payer.pubkey(),
            to_pubkey=receiver.pubkey(),
            lamports=TRANSFER_LAMPORTS,
        ))
        transaction = Transaction.new_signed_with_payer(
            [instruction], payer.pubkey(), [payer], blockhash
        )
        encoded = base64.b64encode(bytes(transaction)).decode("ascii")
        signature = await rpc.call(
            "sendTransaction",
            [encoded, {"encoding": "base64", "skipPreflight": False,
                       "preflightCommitment": "confirmed", "maxRetries": 3}],
        )
        confirmation = await _confirm(rpc, signature)
        after_receiver = int((await rpc.call(
            "getBalance", [receiver_address, {"commitment": "confirmed"}]
        ))["value"])
        if after_receiver - before_receiver != TRANSFER_LAMPORTS:
            raise DevnetCycleError("devnet_receiver_balance_delta_mismatch")
        if confirmation.get("confirmationStatus") not in ("confirmed", "finalized"):
            raise DevnetCycleError("devnet_confirmation_not_final")
        return {
            "cluster": "devnet",
            "wallet_generated_ephemerally": True,
            "payer": payer_address,
            "receiver": receiver_address,
            "faucet_signature": airdrop,
            "transfer_signature": signature,
            "transfer_lamports": TRANSFER_LAMPORTS,
            "receiver_balance_delta_lamports": after_receiver - before_receiver,
            "confirmation": confirmation.get("confirmationStatus"),
            "signed_and_broadcast": True,
            "mainnet_access": False,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run an ephemeral-key Solana Devnet transfer smoke test")
    parser.add_argument("--run-devnet", action="store_true", help="explicitly request Devnet faucet and transfer")
    args = parser.parse_args()
    if not args.run_devnet or os.getenv("PUMPPILOT_ALLOW_DEVNET_WALLET_TEST") != "1":
        parser.error("requires --run-devnet and PUMPPILOT_ALLOW_DEVNET_WALLET_TEST=1")
    try:
        result = asyncio.run(run_devnet_wallet_cycle())
    except Exception as exc:
        # Never include SDK/RPC bodies, endpoint credentials, or key material in logs.
        safe_error = exc.args[0] if isinstance(exc, DevnetCycleError) and exc.args else type(exc).__name__
        print(json.dumps({"status": "failed", "error": safe_error}))
        return 1
    print(json.dumps({"status": "success", **result}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
