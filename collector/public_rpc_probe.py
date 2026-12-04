"""Read-only connectivity probe for Solana's shared public mainnet RPC."""
from __future__ import annotations

import asyncio
import json
import time

import aiohttp
import websockets

HTTP_URL = "https://api.mainnet.solana.com"
WS_URL = "wss://api.mainnet.solana.com/"
SYSTEM_PROGRAM = "11111111111111111111111111111111"


async def rpc(session: aiohttp.ClientSession, method: str, params: list | None = None):
    async with session.post(
        HTTP_URL,
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []},
    ) as response:
        response.raise_for_status()
        body = await response.json(content_type=None)
        if body.get("error") or "result" not in body:
            raise RuntimeError(f"{method}_rpc_error")
        return body["result"]


async def main():
    timeout = aiohttp.ClientTimeout(total=12)
    started = time.monotonic()
    async with aiohttp.ClientSession(timeout=timeout) as session:
        version = await rpc(session, "getVersion")
        slot = await rpc(session, "getSlot", [{"commitment": "confirmed"}])
        blockhash = await rpc(session, "getLatestBlockhash", [{"commitment": "confirmed"}])
    http_ms = round((time.monotonic() - started) * 1000)
    subscriptions = {}
    async with websockets.connect(
        WS_URL, open_timeout=10, close_timeout=3, ping_interval=20, ping_timeout=20,
        max_size=2**20,
    ) as ws:
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "slotSubscribe", "params": []},
            {"jsonrpc": "2.0", "id": 2, "method": "logsSubscribe",
             "params": [{"mentions": [SYSTEM_PROGRAM]}, {"commitment": "confirmed"}]},
        ]
        for request in requests:
            await ws.send(json.dumps(request))
        pending = {1, 2}
        deadline = asyncio.get_running_loop().time() + 10
        while pending:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise TimeoutError("websocket_subscription_ack_timeout")
            message = json.loads(await asyncio.wait_for(ws.recv(), timeout=remaining))
            request_id = message.get("id")
            if request_id in pending:
                if message.get("error") or not isinstance(message.get("result"), int):
                    raise RuntimeError(f"websocket_subscription_rejected_{request_id}")
                subscriptions[str(request_id)] = message["result"]
                pending.remove(request_id)
    print(json.dumps({
        "provider": "solana-public-mainnet",
        "http": "ok",
        "websocket": "ok",
        "get_version": version.get("solana-core"),
        "confirmed_slot": slot,
        "latest_blockhash_available": bool(blockhash.get("value", {}).get("blockhash")),
        "http_probe_ms": http_ms,
        "subscriptions_acknowledged": sorted(subscriptions),
        "mode": "read-only",
        "limitations": ["shared rate-limited endpoint", "no SLA", "not production-grade redundancy"],
    }, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
