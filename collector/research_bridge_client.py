"""Small stdlib-only client for the private Muse Research Bridge.

The caller supplies the bridge secret through the environment. This module
never persists credentials and permits cleartext HTTP only on loopback, for
an SSH/Tailscale local port-forward.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import secrets
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

MAX_RESPONSE_BYTES = 2 * 1024 * 1024
ALLOWED_PREFIX = "/research/v1/"


def signed_headers(secret: str, raw_target: str, *, timestamp: str | None = None,
                   nonce: str | None = None) -> dict[str, str]:
    if len(secret.encode("utf-8")) < 32:
        raise ValueError("research bridge secret must contain at least 32 bytes")
    if not raw_target.startswith(ALLOWED_PREFIX) or "#" in raw_target:
        raise ValueError("only /research/v1 endpoints are allowed")
    timestamp = timestamp or str(int(time.time()))
    nonce = nonce or secrets.token_hex(16)
    body_hash = hashlib.sha256(b"").hexdigest()
    canonical = f"{timestamp}\n{nonce}\nGET\n{raw_target}\n{body_hash}"
    signature = hmac.new(
        secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256,
    ).hexdigest()
    return {
        "X-PumpPilot-Timestamp": timestamp,
        "X-PumpPilot-Nonce": nonce,
        "X-PumpPilot-Signature": signature,
        "Accept": "application/json",
    }


def fetch_json(base_url: str, path_and_query: str, secret: str,
               timeout_seconds: float = 10.0) -> dict:
    if not path_and_query.startswith(ALLOWED_PREFIX) or "#" in path_and_query:
        raise ValueError("only /research/v1 endpoints are allowed")
    parsed_base = urlsplit(base_url)
    if parsed_base.scheme not in {"https", "http"} or not parsed_base.hostname:
        raise ValueError("invalid bridge base URL")
    if parsed_base.username or parsed_base.password or parsed_base.query or parsed_base.fragment:
        raise ValueError("bridge base URL must not contain credentials, query or fragment")
    if parsed_base.scheme == "http" and parsed_base.hostname not in {
        "127.0.0.1", "localhost", "::1",
    }:
        raise ValueError("cleartext HTTP is permitted only on loopback")
    if parsed_base.path not in {"", "/"}:
        raise ValueError("bridge base URL must not contain a path")
    url = base_url.rstrip("/") + path_and_query
    headers = signed_headers(secret, path_and_query)
    request = Request(url, headers=headers, method="GET")
    with urlopen(request, timeout=timeout_seconds) as response:
        payload = response.read(MAX_RESPONSE_BYTES + 1)
        if len(payload) > MAX_RESPONSE_BYTES:
            raise ValueError("research bridge response exceeds 2 MiB")
        if response.status != 200:
            raise RuntimeError(f"research bridge returned HTTP {response.status}")
    value = json.loads(payload.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("research bridge response must be a JSON object")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", help="e.g. /research/v1/capabilities")
    parser.add_argument(
        "--base-url",
        default=os.getenv("PUMPPILOT_RESEARCH_BRIDGE_URL", "http://127.0.0.1:18080"),
    )
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args()
    secret = os.getenv("PUMPPILOT_RESEARCH_BRIDGE_SECRET", "")
    if not secret:
        raise SystemExit("PUMPPILOT_RESEARCH_BRIDGE_SECRET is required")
    result = fetch_json(args.base_url, args.path, secret, args.timeout)
    print(json.dumps(result, indent=2, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
