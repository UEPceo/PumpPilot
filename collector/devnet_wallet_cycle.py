"""Explicitly opt-in, ephemeral-key Solana Devnet transfer round-trip test.

This is a connectivity/signing/confirmation smoke test, not a Pump.fun swap test.
It has no mainnet URL, accepts no user secret, and never prints key material.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import time
from typing import Any

import aiohttp
from solders.hash import Hash
from solders.keypair import Keypair
from solders.system_program import TransferParams, transfer
from solders.transaction import Transaction

DEVNET_RPC_URL = "https://api.devnet.solana.com"
LAMPORTS_PER_SOL = 1_000_000_000
AIRDROP_LAMPORTS = 100_000_000
TRANSFER_LAMPORTS = 1_000
MAX_WAIT_SECONDS = 90


class DevnetCycleError(RuntimeError):
    pass


class SolanaDevnetRpc:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self._request_id = 0

    async def call(self, method: str, params: list[Any]) -> Any:
        self._request_id += 1
        async with self.session.post(
            DEVNET_RPC_URL,
            json={"jsonrpc": "2.0", "id": self._request_id, "method": method, "params": params},
        ) as response:
            if response.status != 200:
                raise DevnetCycleError("devnet_rpc_http_error")
            payload = await response.json(content_type=None)
        if payload.get("error"):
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
    # Keys are generated in memory for this invocation; no imported wallet or secret.
    payer = Keypair()
    receiver = Keypair()
    payer_address = str(payer.pubkey())
    receiver_address = str(receiver.pubkey())
    timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        rpc = SolanaDevnetRpc(session)
        airdrop = await rpc.call("requestAirdrop", [payer_address, AIRDROP_LAMPORTS, {"commitment": "confirmed"}])
        receiver_airdrop = await rpc.call("requestAirdrop", [receiver_address, AIRDROP_LAMPORTS, {"commitment": "confirmed"}])
        await _wait_balance(rpc, payer_address, AIRDROP_LAMPORTS)
        await _wait_balance(rpc, receiver_address, AIRDROP_LAMPORTS)
        before_receiver = int((await rpc.call("getBalance", [receiver_address, {"commitment": "confirmed"}]))["value"])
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
            [encoded, {"encoding": "base64", "skipPreflight": False, "preflightCommitment": "confirmed", "maxRetries": 3}],
        )
        confirmation = await _confirm(rpc, signature)
        after_receiver = int((await rpc.call("getBalance", [receiver_address, {"commitment": "confirmed"}]))["value"])
        if after_receiver - before_receiver != TRANSFER_LAMPORTS:
            raise DevnetCycleError("devnet_receiver_balance_delta_mismatch")
        if confirmation.get("confirmationStatus") not in ("confirmed", "finalized"):
            raise DevnetCycleError("devnet_confirmation_not_final")
        return {
            "cluster": "devnet",
            "wallet_generated_ephemerally": True,
            "payer": payer_address,
            "receiver": receiver_address,
            "payer_airdrop_signature": airdrop,
            "receiver_airdrop_signature": receiver_airdrop,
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
        # Never include SDK/RPC bodies or key material in logs.
        print(json.dumps({"status": "failed", "error": exc.args[0] if isinstance(exc, DevnetCycleError) and exc.args else type(exc).__name__}))
        return 1
    print(json.dumps({"status": "success", **result}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
