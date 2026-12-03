"""Authenticated collector -> Rust StrategyInput adapter for observe-only LIVE preflight."""
from __future__ import annotations
import asyncio, hashlib, hmac, json, os, secrets, time
import aiohttp


def _signature(secret: str, timestamp: str, nonce: str, method: str, path: str, body: bytes) -> str:
    if len(secret.encode()) < 32:
        raise ValueError("internal_secret_too_short")
    body_hash = hashlib.sha256(body).hexdigest()
    canonical = f"{timestamp}\n{nonce}\n{method.upper()}\n{path}\n{body_hash}"
    return hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()


async def fetch_strategy_input_envelope(base_url: str, mint: str, secret: str) -> dict:
    if not base_url.startswith("https://") and not base_url.startswith("http://127.0.0.1"):
        raise ValueError("collector_url_must_be_https_or_loopback")
    path = f"/internal/v1/market/{mint}/strategy-input-evidence"
    timestamp, nonce = str(int(time.time())), secrets.token_urlsafe(24)
    headers = {
        "X-PumpPilot-Timestamp": timestamp,
        "X-PumpPilot-Nonce": nonce,
        "X-PumpPilot-Signature": _signature(secret, timestamp, nonce, "GET", path, b""),
    }
    timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(base_url.rstrip("/") + path, headers=headers) as response:
            if response.status != 200:
                raise RuntimeError(f"collector_http_{response.status}")
            payload = await response.json(content_type=None)
    if not isinstance(payload, dict) or payload.get("schema_version") != 1 or payload.get("mint") != mint:
        raise ValueError("collector_envelope_contract_mismatch")
    return payload


async def evaluate_live_observation(mint: str) -> dict:
    base_url = os.getenv("PUMPPILOT_COLLECTOR_URL", "").strip()
    secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    binary = os.getenv("PUMPPILOT_LIVE_ADAPTER_BIN", "live_strategy_input_adapter")
    if not base_url or not secret:
        raise RuntimeError("collector_adapter_configuration_missing")
    envelope = await fetch_strategy_input_envelope(base_url, mint, secret)
    process = await asyncio.create_subprocess_exec(
        binary, mint, stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, _ = await process.communicate(json.dumps(envelope, separators=(",", ":")).encode())
    if process.returncode != 0:
        try: return json.loads(stdout.decode())
        except Exception: raise RuntimeError("rust_strategy_input_adapter_rejected_envelope") from None
    try: result = json.loads(stdout.decode())
    except (ValueError, UnicodeDecodeError): raise RuntimeError("rust_strategy_input_adapter_invalid_response") from None
    if result.get("network_broadcast") is not False or result.get("signature_created") is not False:
        raise RuntimeError("live_adapter_execution_boundary_violation")
    return result


async def main() -> None:
    mint = os.getenv("PUMPPILOT_ADAPTER_MINT", "").strip()
    if not mint: raise RuntimeError("PUMPPILOT_ADAPTER_MINT_required")
    print(json.dumps(await evaluate_live_observation(mint), sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
