"""Turnkey connection preflight for the dedicated PumpPilot execution wallet.

This module deliberately exposes availability checks only. It does not expose a
transaction-signing or broadcasting operation; live execution remains disabled.
"""
from __future__ import annotations

import asyncio
import os
import time
from typing import Any

_CACHE_TTL_SECONDS = 30.0
_cache: dict[str, Any] | None = None
_cache_at = 0.0
_cache_account_id: str | None = None
_cache_lock = asyncio.Lock()


def _configuration() -> dict[str, str]:
    return {
        "api_public_key": os.getenv("TURNKEY_API_PUBLIC_KEY", "").strip(),
        "api_private_key": os.getenv("TURNKEY_API_PRIVATE_KEY", "").strip(),
        "organization_id": os.getenv("TURNKEY_ORGANIZATION_ID", "").strip(),
        "private_key_id": os.getenv("TURNKEY_PRIVATE_KEY_ID", "").strip(),
        "public_key": os.getenv("TURNKEY_SOLANA_PUBLIC_KEY", "").strip(),
        "api_base_url": os.getenv("TURNKEY_API_BASE_URL", "https://api.turnkey.com").strip(),
        "paper_account_id": os.getenv("TURNKEY_PAPER_ACCOUNT_ID", "").strip(),
    }


async def turnkey_connection_status(
    expected_account_id: str | None = None, force_refresh: bool = False
) -> dict[str, Any]:
    """Return redacted Turnkey connectivity and key-match status; never signs."""
    global _cache, _cache_at, _cache_account_id
    async with _cache_lock:
        now = time.monotonic()
        if (not force_refresh and _cache is not None
                and _cache_account_id == expected_account_id
                and now - _cache_at < _CACHE_TTL_SECONDS):
            return dict(_cache)

        config = _configuration()
        required = ("api_public_key", "api_private_key", "organization_id",
                    "private_key_id", "public_key", "paper_account_id")
        missing = [key for key in required if not config[key]]
        base_url = config["api_base_url"]
        if expected_account_id and config["paper_account_id"] and config["paper_account_id"] != expected_account_id:
            result = {
                "provider": "turnkey", "status": "account_binding_mismatch",
                "configured": False, "available": False, "missing_fields": [],
                "wallet_public_key": None, "cluster": "mainnet-beta",
                "signing_enabled": False, "live_execution_enabled": False,
            }
        elif missing:
            result = {
                "provider": "turnkey", "status": "not_configured",
                "configured": False, "available": False,
                "missing_fields": missing, "wallet_public_key": None,
                "cluster": "mainnet-beta", "signing_enabled": False,
                "live_execution_enabled": False,
            }
        elif expected_account_id is None:
            result = {
                "provider": "turnkey", "status": "account_context_missing",
                "configured": False, "available": False, "missing_fields": [],
                "wallet_public_key": None, "cluster": "mainnet-beta",
                "signing_enabled": False, "live_execution_enabled": False,
            }
        elif not base_url.startswith("https://") or len(base_url) > 256:
            result = {
                "provider": "turnkey", "status": "invalid_configuration",
                "configured": False, "available": False,
                "missing_fields": [], "wallet_public_key": None,
                "cluster": "mainnet-beta", "signing_enabled": False,
                "live_execution_enabled": False,
            }
        else:
            try:
                from solana_keychain.turnkey import TurnkeySigner, TurnkeySignerConfig

                signer_config = {
                    key: config[key] for key in (
                        "api_public_key", "api_private_key", "organization_id",
                        "private_key_id", "public_key", "api_base_url",
                    )
                }
                signer = TurnkeySigner(TurnkeySignerConfig(**signer_config))
                available = await asyncio.wait_for(signer.is_available(), timeout=10.0)
                result = {
                    "provider": "turnkey",
                    "status": "connected" if available else "unavailable_or_key_mismatch",
                    "configured": True, "available": bool(available),
                    "missing_fields": [], "wallet_public_key": str(signer.pubkey),
                    "cluster": "mainnet-beta", "signing_enabled": False,
                    "live_execution_enabled": False,
                }
            except ImportError:
                result = {
                    "provider": "turnkey", "status": "signer_dependency_missing",
                    "configured": True, "available": False, "missing_fields": [],
                    "wallet_public_key": config["public_key"],
                    "cluster": "mainnet-beta", "signing_enabled": False,
                    "live_execution_enabled": False,
                }
            except asyncio.TimeoutError:
                result = {
                    "provider": "turnkey", "status": "preflight_timeout",
                    "configured": True, "available": False, "missing_fields": [],
                    "wallet_public_key": config["public_key"],
                    "cluster": "mainnet-beta", "signing_enabled": False,
                    "live_execution_enabled": False,
                }
            except Exception:
                # Do not leak SDK exceptions, HTTP response bodies, or secret values.
                result = {
                    "provider": "turnkey", "status": "preflight_failed",
                    "configured": True, "available": False, "missing_fields": [],
                    "wallet_public_key": config["public_key"],
                    "cluster": "mainnet-beta", "signing_enabled": False,
                    "live_execution_enabled": False,
                }

        _cache = result
        _cache_account_id = expected_account_id
        _cache_at = time.monotonic()
        return dict(result)


def reset_turnkey_status_cache_for_tests() -> None:
    global _cache, _cache_at, _cache_account_id
    _cache = None
    _cache_at = 0.0
    _cache_account_id = None
