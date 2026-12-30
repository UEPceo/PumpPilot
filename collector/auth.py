"""Short-lived scoped access tokens and strict lab telemetry validation."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from datetime import datetime
from typing import Any

ISSUER = "pumppilot"
ACCESS_TTL_SECONDS = 900
ALLOWED_SCOPES = {"graph:read", "lab:read", "lab:write", "wallet:read", "market:read", "assistant:chat", "strategy:read", "strategy:control", "events:read"}
ALLOWED_LAB_EVENT_TYPES = {
    "session_started", "session_ended", "lab_scenario",
    "wallet_graph_view", "collector_status", "paper_trade", "risk_decision",
}
SENSITIVE_KEYS = {
    "privatekey", "walletprivatekey", "seedphrase", "mnemonic",
    "secret", "authorization", "accesstoken", "refreshtoken",
    "apikey", "password", "signingkey", "keypair",
}


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _unb64url(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def hash_secret(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def issue_access_token(
    secret: str, device_id: str, session_id: str, scopes: list[str],
    now: int | None = None,
) -> str:
    if len(secret.encode("utf-8")) < 32:
        raise ValueError("JWT signing secret must contain at least 32 bytes")
    if not device_id or len(device_id) > 128:
        raise ValueError("invalid device id")
    if not scopes or any(scope not in ALLOWED_SCOPES for scope in scopes):
        raise ValueError("invalid token scopes")
    issued = int(time.time() if now is None else now)
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "iss": ISSUER, "sub": device_id, "sid": session_id,
        "scopes": sorted(set(scopes)), "iat": issued,
        "exp": issued + ACCESS_TTL_SECONDS,
    }
    signing_input = f"{_b64url(json.dumps(header,separators=(',',':')).encode())}.{_b64url(json.dumps(payload,separators=(',',':')).encode())}"
    signature = hmac.new(secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256).digest()
    return f"{signing_input}.{_b64url(signature)}"


def verify_access_token(token: str, secret: str, now: int | None = None) -> dict[str, Any]:
    if len(secret.encode("utf-8")) < 32:
        raise ValueError("JWT signing secret must contain at least 32 bytes")
    if len(token) > 8192:
        raise ValueError("token too large")
    parts = token.split(".")
    if len(parts) != 3:
        raise ValueError("malformed token")
    signing_input = f"{parts[0]}.{parts[1]}"
    expected = hmac.new(secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256).digest()
    try:
        supplied = _unb64url(parts[2])
        header = json.loads(_unb64url(parts[0]))
        payload = json.loads(_unb64url(parts[1]))
    except Exception as exc:
        raise ValueError("malformed token encoding") from exc
    if not hmac.compare_digest(expected, supplied):
        raise ValueError("invalid token signature")
    if header != {"alg": "HS256", "typ": "JWT"}:
        raise ValueError("unsupported token header")
    current = int(time.time() if now is None else now)
    if not isinstance(payload, dict) or payload.get("iss") != ISSUER or not isinstance(payload.get("exp"), int):
        raise ValueError("invalid token claims")
    if payload["exp"] <= current or payload.get("iat", current + 1) > current + 60:
        raise ValueError("expired or future token")
    scopes = payload.get("scopes")
    if not isinstance(scopes, list) or not scopes or any(s not in ALLOWED_SCOPES for s in scopes):
        raise ValueError("invalid token scopes")
    if not isinstance(payload.get("sub"), str) or not isinstance(payload.get("sid"), str):
        raise ValueError("invalid token subject")
    return payload


def has_scope(claims: dict[str, Any], scope: str) -> bool:
    return scope in claims.get("scopes", [])


def contains_sensitive_key(value: Any, depth: int = 0) -> bool:
    if depth > 12:
        return True
    if isinstance(value, dict):
        for key, child in value.items():
            normalized = str(key).strip().lower().replace("-", "").replace("_", "").replace(" ", "")
            if any(sensitive in normalized for sensitive in SENSITIVE_KEYS) or contains_sensitive_key(child, depth + 1):
                return True
    elif isinstance(value, list):
        return any(contains_sensitive_key(item, depth + 1) for item in value)
    return False


def validate_lab_event(message: dict[str, Any]) -> dict[str, Any]:
    sequence = message.get("sequence_no")
    event_type = message.get("event_type")
    occurred = message.get("occurred_at")
    payload = message.get("payload")
    scenario = message.get("scenario")
    if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
        raise ValueError("sequence_no must be a non-negative integer")
    if not isinstance(event_type, str) or event_type not in ALLOWED_LAB_EVENT_TYPES:
        raise ValueError("unsupported event_type")
    if not isinstance(occurred, str) or len(occurred) > 64:
        raise ValueError("occurred_at must be an ISO-8601 timestamp")
    parsed = datetime.fromisoformat(occurred.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("occurred_at must include a timezone")
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    if contains_sensitive_key(payload):
        raise ValueError("sensitive credential-like fields are not accepted")
    if len(json.dumps(payload, separators=(",", ":")).encode("utf-8")) > 48 * 1024:
        raise ValueError("payload exceeds 48 KiB")
    if scenario is not None and (not isinstance(scenario, str) or len(scenario) > 64):
        raise ValueError("scenario must be a string of at most 64 characters")
    return {
        "sequence_no": sequence, "event_type": event_type,
        "occurred_at": parsed, "scenario": scenario, "payload": payload,
    }


def internal_request_signature(
    secret: str, timestamp: str, nonce: str, method: str, path: str, body: bytes,
) -> str:
    """Return the canonical HMAC-SHA256 signature for an internal runtime request."""
    if len(secret.encode("utf-8")) < 32:
        raise ValueError("internal paper secret must contain at least 32 bytes")
    body_hash = hashlib.sha256(body).hexdigest()
    canonical = f"{timestamp}\n{nonce}\n{method.upper()}\n{path}\n{body_hash}"
    return hmac.new(secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()


def verify_internal_request(
    secret: str, timestamp: str, nonce: str, method: str, path: str,
    body: bytes, signature: str, now: int | None = None,
) -> None:
    """Validate HMAC, request age and nonce shape; DB enforces one-time use."""
    if len(secret.encode("utf-8")) < 32:
        raise ValueError("internal paper secret must contain at least 32 bytes")
    if not isinstance(timestamp, str) or not timestamp.isdigit() or len(timestamp) > 12:
        raise ValueError("invalid_internal_timestamp")
    issued = int(timestamp)
    current = int(time.time() if now is None else now)
    if abs(current - issued) > 30:
        raise ValueError("internal_request_expired")
    if (not isinstance(nonce, str) or not 16 <= len(nonce) <= 128
            or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-" for ch in nonce)):
        raise ValueError("invalid_internal_nonce")
    if (not isinstance(signature, str) or len(signature) != 64
            or any(ch not in "0123456789abcdef" for ch in signature)):
        raise ValueError("invalid_internal_signature")
    expected = internal_request_signature(secret, timestamp, nonce, method, path, body)
    if not hmac.compare_digest(expected, signature):
        raise ValueError("invalid_internal_signature")
