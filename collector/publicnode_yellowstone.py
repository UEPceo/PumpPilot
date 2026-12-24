"""Optional PublicNode Yellowstone Geyser stream and lossless RPC-shape adapter.

The stream is one transport for provider A (PublicNode), not an additional
quorum member. Confirmed transaction data is converted into the JSON shape
consumed by the existing pinned Pump decoder.
"""
from __future__ import annotations

import asyncio
import base64
import os
import math
import time
from collections import OrderedDict
from dataclasses import dataclass
from urllib.parse import urlparse

import grpc

from .decoder import b58encode


def _proto_modules():
    try:
        from .yellowstone_generated import geyser_pb2, geyser_pb2_grpc
    except ImportError as exc:
        raise RuntimeError(
            "yellowstone_proto_bindings_missing: run python -m collector.generate_yellowstone_proto"
        ) from exc
    return geyser_pb2, geyser_pb2_grpc


DEFAULT_ENDPOINT = "solana-yellowstone-grpc.publicnode.com:443"
GRPC_MAX_RECEIVE_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True)
class PublicNodeYellowstoneConfig:
    enabled: bool
    endpoint: str
    token: str
    stale_seconds: float
    reconnect_max_seconds: float


def load_publicnode_yellowstone_config(env=None) -> PublicNodeYellowstoneConfig:
    env = os.environ if env is None else env
    raw_enabled = str(env.get("COLLECTOR_PUBLICNODE_GRPC_ENABLED", "false")).strip().lower()
    if raw_enabled not in {"true", "false", "1", "0"}:
        raise RuntimeError("collector_publicnode_grpc_enabled_invalid")
    enabled = raw_enabled in {"true", "1"}
    endpoint = str(env.get("COLLECTOR_PUBLICNODE_GRPC_ENDPOINT", DEFAULT_ENDPOINT)).strip()
    token = str(env.get("COLLECTOR_PUBLICNODE_GRPC_TOKEN", "")).strip()
    parsed = urlparse("//" + endpoint)
    try:
        valid_endpoint = bool(parsed.hostname) and parsed.port == 443 and not parsed.path
    except ValueError:
        valid_endpoint = False
    if not valid_endpoint or "://" in endpoint:
        raise RuntimeError("collector_publicnode_grpc_endpoint_invalid")
    try:
        stale_seconds = float(env.get("COLLECTOR_PUBLICNODE_GRPC_STALE_SECONDS", "45"))
        reconnect_max = float(env.get("COLLECTOR_PUBLICNODE_GRPC_RECONNECT_MAX_SECONDS", "30"))
    except (TypeError, ValueError) as exc:
        raise RuntimeError("collector_publicnode_grpc_timing_invalid") from exc
    if not 15 <= stale_seconds <= 300 or not 1 <= reconnect_max <= 120:
        raise RuntimeError("collector_publicnode_grpc_timing_out_of_range")
    if enabled and not token:
        raise RuntimeError("collector_publicnode_grpc_token_required")
    if enabled:
        _proto_modules()
    return PublicNodeYellowstoneConfig(
        enabled=enabled,
        endpoint=endpoint,
        token=token,
        stale_seconds=stale_seconds,
        reconnect_max_seconds=reconnect_max,
    )


def validate_publicnode_provider_binding(
    provider_id: str, ws_url: str, http_url: str, endpoint: str,
) -> None:
    """Prevent a PublicNode stream from being mislabeled as another provider's evidence."""
    ws = urlparse(ws_url)
    http = urlparse(http_url)
    grpc_endpoint = urlparse("//" + endpoint)
    if (
        provider_id != "publicnode"
        or ws.scheme != "wss" or ws.hostname != "solana-rpc.publicnode.com"
        or http.scheme != "https" or http.hostname != "solana-rpc.publicnode.com"
        or grpc_endpoint.hostname != "solana-yellowstone-grpc.publicnode.com"
        or grpc_endpoint.port != 443
    ):
        raise RuntimeError("publicnode_yellowstone_provider_binding_invalid")


def _has_field(message, name: str) -> bool:
    try:
        return message.HasField(name)
    except (AttributeError, ValueError):
        return False


def _pubkey(raw: bytes, field: str) -> str:
    if not isinstance(raw, bytes) or len(raw) != 32:
        raise ValueError(f"yellowstone_invalid_pubkey:{field}")
    return b58encode(raw)


def _compiled_instruction(instruction, *, inner: bool = False) -> dict:
    result = {
        "programIdIndex": int(instruction.program_id_index),
        "accounts": list(instruction.accounts),
        "data": b58encode(bytes(instruction.data)),
    }
    if inner and _has_field(instruction, "stack_height"):
        result["stackHeight"] = int(instruction.stack_height)
    return result


def _token_balance(balance) -> dict:
    if not _has_field(balance, "ui_token_amount"):
        raise ValueError("yellowstone_token_balance_amount_missing")
    amount = str(balance.ui_token_amount.amount)
    owner = str(balance.owner)
    decimals = int(balance.ui_token_amount.decimals)
    if not amount.isdigit():
        raise ValueError("yellowstone_token_balance_amount_invalid")
    if not owner or not 0 <= decimals <= 18:
        raise ValueError("yellowstone_token_balance_owner_or_decimals_invalid")
    return {
        "accountIndex": int(balance.account_index),
        "mint": str(balance.mint),
        "owner": owner,
        "programId": str(balance.program_id),
        "uiTokenAmount": {
            "amount": amount,
            "decimals": decimals,
        },
    }


def transaction_to_rpc_json(info, slot: int) -> dict:
    """Convert a confirmed Yellowstone transaction to the collector's RPC JSON shape.

    The converter preserves every field used by decoder.py and balance_deltas.py.
    It rejects incomplete transaction/meta payloads instead of manufacturing data.
    """
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise ValueError("yellowstone_transaction_slot_invalid")
    if not _has_field(info, "transaction") or not _has_field(info.transaction, "message"):
        raise ValueError("yellowstone_transaction_message_missing")
    if not _has_field(info, "meta"):
        raise ValueError("yellowstone_transaction_meta_missing")

    tx = info.transaction
    message = tx.message
    if not _has_field(message, "header"):
        raise ValueError("yellowstone_transaction_header_missing")

    raw_signatures = [bytes(item) for item in tx.signatures]
    if (not raw_signatures or any(len(item) != 64 for item in raw_signatures)
            or len(raw_signatures) != int(message.header.num_required_signatures)):
        raise ValueError("yellowstone_transaction_signature_vector_invalid")
    signatures = [b58encode(item) for item in raw_signatures]
    raw_signature = bytes(info.signature) if info.signature else raw_signatures[0]
    if len(raw_signature) != 64:
        raise ValueError("yellowstone_transaction_signature_invalid")
    signature = b58encode(raw_signature)
    if signatures[0] != signature:
        raise ValueError("yellowstone_transaction_signature_mismatch")

    account_keys = [_pubkey(bytes(item), "message.account_keys") for item in message.account_keys]
    if not account_keys:
        raise ValueError("yellowstone_transaction_account_keys_missing")
    if (
        int(message.header.num_required_signatures) > len(account_keys)
        or int(message.header.num_readonly_signed_accounts) > int(message.header.num_required_signatures)
        or int(message.header.num_readonly_unsigned_accounts)
            > len(account_keys) - int(message.header.num_required_signatures)
    ):
        raise ValueError("yellowstone_transaction_header_inconsistent")
    loaded_writable = [
        _pubkey(bytes(item), "meta.loaded_writable_addresses")
        for item in info.meta.loaded_writable_addresses
    ]
    loaded_readonly = [
        _pubkey(bytes(item), "meta.loaded_readonly_addresses")
        for item in info.meta.loaded_readonly_addresses
    ]
    expected_writable = sum(len(item.writable_indexes) for item in message.address_table_lookups)
    expected_readonly = sum(len(item.readonly_indexes) for item in message.address_table_lookups)
    if len(loaded_writable) != expected_writable or len(loaded_readonly) != expected_readonly:
        raise ValueError("yellowstone_loaded_address_count_mismatch")
    if info.meta.inner_instructions_none:
        raise ValueError("yellowstone_inner_instructions_missing")

    rpc_message = {
        "header": {
            "numRequiredSignatures": int(message.header.num_required_signatures),
            "numReadonlySignedAccounts": int(message.header.num_readonly_signed_accounts),
            "numReadonlyUnsignedAccounts": int(message.header.num_readonly_unsigned_accounts),
        },
        "accountKeys": account_keys,
        "recentBlockhash": _pubkey(bytes(message.recent_blockhash), "message.recent_blockhash"),
        "instructions": [_compiled_instruction(item) for item in message.instructions],
    }
    if message.address_table_lookups:
        rpc_message["addressTableLookups"] = [
            {
                "accountKey": _pubkey(bytes(item.account_key), "message.address_table_lookups.account_key"),
                "writableIndexes": list(item.writable_indexes),
                "readonlyIndexes": list(item.readonly_indexes),
            }
            for item in message.address_table_lookups
        ]

    meta = info.meta
    expected_key_count = len(account_keys) + len(loaded_writable) + len(loaded_readonly)
    if (len(meta.pre_balances) != expected_key_count
            or len(meta.post_balances) != expected_key_count):
        raise ValueError("yellowstone_balance_vector_length_mismatch")
    for instruction in rpc_message["instructions"]:
        if instruction["programIdIndex"] >= expected_key_count or any(
            index >= expected_key_count for index in instruction["accounts"]
        ):
            raise ValueError("yellowstone_outer_instruction_account_index_invalid")
    if _has_field(meta, "err"):
        err = {"yellowstone_error_base64": base64.b64encode(bytes(meta.err.err)).decode("ascii")}
    else:
        err = None
    inner_instructions = []
    if not meta.inner_instructions_none:
        for group in meta.inner_instructions:
            if int(group.index) >= len(rpc_message["instructions"]):
                raise ValueError("yellowstone_inner_instruction_group_index_invalid")
            converted_inner = [
                _compiled_instruction(item, inner=True) for item in group.instructions
            ]
            for instruction in converted_inner:
                if instruction["programIdIndex"] >= expected_key_count or any(
                    index >= expected_key_count for index in instruction["accounts"]
                ):
                    raise ValueError("yellowstone_inner_instruction_account_index_invalid")
            inner_instructions.append({
                "index": int(group.index),
                "instructions": converted_inner,
            })
    pre_token_balances = [_token_balance(item) for item in meta.pre_token_balances]
    post_token_balances = [_token_balance(item) for item in meta.post_token_balances]
    for token_balance in pre_token_balances + post_token_balances:
        if token_balance["accountIndex"] >= expected_key_count:
            raise ValueError("yellowstone_token_balance_account_index_invalid")
    rpc_meta = {
        "err": err,
        "fee": int(meta.fee),
        "preBalances": [int(item) for item in meta.pre_balances],
        "postBalances": [int(item) for item in meta.post_balances],
        "innerInstructions": inner_instructions,
        "logMessages": None if meta.log_messages_none else list(meta.log_messages),
        "preTokenBalances": pre_token_balances,
        "postTokenBalances": post_token_balances,
        "loadedAddresses": {
            "writable": loaded_writable,
            "readonly": loaded_readonly,
        },
    }
    if _has_field(meta, "compute_units_consumed"):
        rpc_meta["computeUnitsConsumed"] = int(meta.compute_units_consumed)
    if _has_field(meta, "cost_units"):
        rpc_meta["costUnits"] = int(meta.cost_units)

    return {
        "slot": slot,
        "signature": signature,
        "transaction": {
            "signatures": signatures,
            "message": rpc_message,
        },
        "meta": rpc_meta,
    }


def notification_from_yellowstone(transaction: dict) -> dict:
    """Build the logsNotification envelope expected by durable raw-first intake."""
    meta = transaction.get("meta") or {}
    return {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "context": {"slot": int(transaction["slot"])},
                "value": {
                    "signature": transaction["signature"],
                    "err": meta.get("err"),
                    "logs": meta.get("logMessages"),
                },
            },
        },
        "_transport": "publicnode_yellowstone_grpc",
    }


def fallback_notification_from_yellowstone(info, slot: int) -> dict:
    """Extract only signature/log evidence when full transaction metadata is incomplete.

    The caller must not persist a transaction payload from this path; the decoder
    will fetch both independent HTTP views instead.
    """
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise ValueError("yellowstone_fallback_slot_invalid")
    raw_signature = bytes(info.signature) if info.signature else b""
    if not raw_signature and _has_field(info, "transaction") and info.transaction.signatures:
        raw_signature = bytes(info.transaction.signatures[0])
    if len(raw_signature) != 64:
        raise ValueError("yellowstone_fallback_signature_invalid")
    if _has_field(info, "transaction") and info.transaction.signatures:
        if bytes(info.transaction.signatures[0]) != raw_signature:
            raise ValueError("yellowstone_fallback_signature_mismatch")

    err = None
    logs = None
    if _has_field(info, "meta"):
        if _has_field(info.meta, "err"):
            err = {
                "yellowstone_error_base64": base64.b64encode(
                    bytes(info.meta.err.err)
                ).decode("ascii")
            }
        logs = None if info.meta.log_messages_none else list(info.meta.log_messages)
    return {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "context": {"slot": slot},
                "value": {
                    "signature": b58encode(raw_signature),
                    "err": err,
                    "logs": logs,
                },
            },
        },
        "_transport": "publicnode_yellowstone_grpc_incomplete_fallback",
    }


def matching_program_ids(transaction: dict, program_ids: list[str]) -> list[str]:
    """Return watched programs present in static or ALT-loaded transaction keys."""
    message = (transaction.get("transaction") or {}).get("message") or {}
    keys = set(message.get("accountKeys") or [])
    loaded = (transaction.get("meta") or {}).get("loadedAddresses") or {}
    keys.update(loaded.get("writable") or [])
    keys.update(loaded.get("readonly") or [])
    return [program_id for program_id in program_ids if program_id in keys]


def build_subscribe_request(
    program_ids: list[str], commitment: str = "confirmed",
    *, from_slot: int | None = None,
):
    geyser_pb2, _ = _proto_modules()
    if not program_ids or any(not isinstance(item, str) or not item for item in program_ids):
        raise ValueError("yellowstone_program_ids_required")
    if from_slot is not None and (
        isinstance(from_slot, bool) or not isinstance(from_slot, int)
        or from_slot <= 0
    ):
        raise ValueError("yellowstone_from_slot_invalid")
    normalized = str(commitment).strip().lower()
    commitment_value = {"confirmed": geyser_pb2.CONFIRMED, "processed": geyser_pb2.PROCESSED}.get(normalized)
    if commitment_value is None:
        raise ValueError("yellowstone_commitment_unsupported")
    request = geyser_pb2.SubscribeRequest(commitment=commitment_value)
    if from_slot is not None:
        # Replay is a gap-recovery request, never evidence by itself:
        # replayed transactions still pass durable dedupe, dual-RPC
        # quorum and every existing decoder gate before they can count.
        request.from_slot = from_slot
    transaction_filter = request.transactions["pump-programs"]
    transaction_filter.vote = False
    transaction_filter.failed = False
    transaction_filter.account_include.extend(sorted(set(program_ids)))
    request.slots[normalized].filter_by_commitment = True
    return request


async def ping_publicnode_yellowstone(
    config: PublicNodeYellowstoneConfig, timeout_seconds: float = 8.0,
) -> dict:
    """Verify TLS, token authentication and the PublicNode Yellowstone service."""
    if not config.enabled:
        return {"enabled": False, "checked": False}
    geyser_pb2, geyser_pb2_grpc = _proto_modules()
    channel = grpc.aio.secure_channel(
        config.endpoint,
        grpc.ssl_channel_credentials(),
        options=[("grpc.max_receive_message_length", GRPC_MAX_RECEIVE_BYTES)],
    )
    try:
        stub = geyser_pb2_grpc.GeyserStub(channel)
        response = await stub.Ping(
            geyser_pb2.PingRequest(count=1),
            metadata=(("x-token", config.token),),
            timeout=timeout_seconds,
        )
        if int(response.count) != 1:
            raise RuntimeError("publicnode_yellowstone_ping_mismatch")
        return {
            "enabled": True,
            "checked": True,
            "endpoint": config.endpoint,
            "authenticated": True,
        }
    finally:
        await channel.close()


async def publicnode_yellowstone_updates(
    config: PublicNodeYellowstoneConfig, program_ids: list[str],
    commitment: str = "confirmed", *, from_slot: int | None = None,
):
    """Yield one stream's updates; caller owns reconnect/backoff and health persistence.

    Confirmed remains the default. Processed consumers must treat events as advisory only.
    """
    if not config.enabled:
        raise RuntimeError("collector_publicnode_grpc_disabled")
    geyser_pb2, geyser_pb2_grpc = _proto_modules()
    channel = grpc.aio.secure_channel(
        config.endpoint,
        grpc.ssl_channel_credentials(),
        options=[
            ("grpc.max_receive_message_length", GRPC_MAX_RECEIVE_BYTES),
        ],
    )
    # At most one control ping may wait for the bidirectional stream.
    requests: asyncio.Queue = asyncio.Queue(maxsize=1)

    async def request_stream():
        yield build_subscribe_request(
            program_ids, commitment=commitment, from_slot=from_slot)
        while True:
            request = await requests.get()
            if request is None:
                return
            yield request

    call = None
    ping_id = 0
    try:
        stub = geyser_pb2_grpc.GeyserStub(channel)
        call = stub.Subscribe(request_stream(), metadata=(("x-token", config.token),))
        while True:
            update = await asyncio.wait_for(call.read(), timeout=config.stale_seconds)
            if update is grpc.aio.EOF:
                raise ConnectionError("publicnode_yellowstone_stream_eof")
            if update.WhichOneof("update_oneof") == "ping":
                # SubscribeUpdatePing is intentionally empty in the Yellowstone
                # protocol. The client answers with its own monotonically
                # increasing SubscribeRequestPing ID; the server may reply
                # with a SubscribeUpdatePong carrying that ID.
                ping_id += 1
                await requests.put(geyser_pb2.SubscribeRequest(
                    ping=geyser_pb2.SubscribeRequestPing(id=ping_id),
                ))
            yield update
    finally:
        if call is not None:
            call.cancel()
        await channel.close()


class ProcessedSignalCache:
    """Bounded ephemeral correlation cache; processed signals are never persisted as fills."""
    def __init__(self, capacity: int = 8192, ttl_seconds: float = 30.0):
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError("yellowstone_processed_cache_capacity_invalid")
        if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, (int, float)) or not 1 <= ttl_seconds <= 300:
            raise ValueError("yellowstone_processed_cache_ttl_invalid")
        self.capacity = capacity
        self.ttl_seconds = float(ttl_seconds)
        self._items: OrderedDict[str, tuple[int, int, float]] = OrderedDict()
        # Conflicts poison a signature until TTL; a third observation cannot reinsert it.
        self._conflicts: OrderedDict[str, float] = OrderedDict()
        self._correlation_disabled_until = 0.0

    def _expire(self, now: float) -> None:
        if self._correlation_disabled_until:
            if now <= self._correlation_disabled_until:
                self._items.clear()
                self._conflicts.clear()
                return
            self._correlation_disabled_until = 0.0
        while self._items:
            _signature, (_slot, _index, received) = next(iter(self._items.items()))
            if now - received <= self.ttl_seconds:
                break
            self._items.popitem(last=False)
        while self._conflicts:
            _signature, received = next(iter(self._conflicts.items()))
            if now - received <= self.ttl_seconds:
                break
            self._conflicts.popitem(last=False)

    def record(self, signature: str, slot: int, transaction_index: int, now: float | None = None) -> None:
        if not isinstance(signature, str) or not signature or len(signature) > 128:
            raise ValueError("yellowstone_processed_signature_invalid")
        if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
            raise ValueError("yellowstone_processed_slot_invalid")
        if (isinstance(transaction_index, bool) or not isinstance(transaction_index, int)
                or transaction_index < 0):
            raise ValueError("yellowstone_processed_transaction_index_invalid")
        received = time.monotonic() if now is None else float(now)
        if not math.isfinite(received) or received < 0:
            raise ValueError("yellowstone_processed_timestamp_invalid")
        self._expire(received)
        if self._correlation_disabled_until or signature in self._conflicts:
            return
        existing = self._items.get(signature)
        if existing is not None:
            # A signature must identify one slot and transaction index. Any
            # disagreement invalidates the ephemeral correlation rather than
            # preserving an arbitrary processed observation.
            if existing[0] != slot or existing[1] != transaction_index:
                self._items.pop(signature, None)
                if len(self._conflicts) >= self.capacity:
                    # Fail closed globally rather than evicting a poison marker and
                    # allowing an ambiguous signature to re-enter the cache.
                    self._items.clear()
                    self._conflicts.clear()
                    self._correlation_disabled_until = received + self.ttl_seconds
                    return
                self._conflicts[signature] = received
                return
            return
        self._items[signature] = (slot, transaction_index, received)
        while len(self._items) > self.capacity:
            self._items.popitem(last=False)

    def match_confirmed(self, signature: str, slot: int, transaction_index: int | None = None, now: float | None = None) -> float | None:
        received = time.monotonic() if now is None else float(now)
        self._expire(received)
        if self._correlation_disabled_until or signature in self._conflicts:
            return None
        item = self._items.pop(signature, None)
        if item is None or item[0] != slot or (transaction_index is not None and item[1] != transaction_index):
            return None
        return max(0.0, (received - item[2]) * 1000.0)

    def __len__(self) -> int:
        return len(self._items)


class ConfirmedSignatureConflictTracker:
    """Bounded reorg diagnostic for the confirmed stream (batch 26).

    A signature identifies exactly one (slot, transaction_index). A
    re-emission with a different slot/index after a fork was previously
    swallowed silently by durable dedupe (first slot wins). This
    tracker only reports the conflict so the caller can drop the
    conflicting duplicate -- which the database would ignore anyway --
    and count it. Identical duplicates (e.g. bounded replay) are
    harmless and reported as such. When the poison tombstone fills,
    tracking disables itself for one TTL instead of evicting markers.
    """

    def __init__(self, capacity: int = 16384, ttl_seconds: float = 120.0):
        if isinstance(capacity, bool) or not isinstance(capacity, int) \
                or capacity < 1:
            raise ValueError("yellowstone_confirmed_tracker_capacity_invalid")
        if isinstance(ttl_seconds, bool) \
                or not isinstance(ttl_seconds, (int, float)) \
                or not 1 <= ttl_seconds <= 600:
            raise ValueError("yellowstone_confirmed_tracker_ttl_invalid")
        self.capacity = capacity
        self.ttl_seconds = float(ttl_seconds)
        self._items: OrderedDict[str, tuple[int, int, float]] = OrderedDict()
        self._conflicts: OrderedDict[str, float] = OrderedDict()
        self._disabled_until = 0.0
        self.conflicts = 0
        self.duplicates = 0

    def _expire(self, now: float) -> None:
        if self._disabled_until:
            if now <= self._disabled_until:
                self._items.clear()
                self._conflicts.clear()
                return
            self._disabled_until = 0.0
        while self._items:
            _sig, (_slot, _index, received) = next(iter(self._items.items()))
            if now - received <= self.ttl_seconds:
                break
            self._items.popitem(last=False)
        while self._conflicts:
            _sig, received = next(iter(self._conflicts.items()))
            if now - received <= self.ttl_seconds:
                break
            self._conflicts.popitem(last=False)

    def observe(
        self, signature: str, slot: int, transaction_index: int,
        now: float | None = None,
    ) -> str:
        if not isinstance(signature, str) or not signature \
                or len(signature) > 128:
            return "invalid"
        if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
            return "invalid"
        if isinstance(transaction_index, bool) \
                or not isinstance(transaction_index, int) \
                or transaction_index < 0:
            return "invalid"
        received = time.monotonic() if now is None else float(now)
        if not math.isfinite(received) or received < 0:
            return "invalid"
        self._expire(received)
        if self._disabled_until:
            return "disabled"
        if signature in self._conflicts:
            self.conflicts += 1
            return "conflict"
        existing = self._items.get(signature)
        if existing is not None:
            if existing[0] != slot or existing[1] != transaction_index:
                self._items.pop(signature, None)
                self.conflicts += 1
                if len(self._conflicts) >= self.capacity:
                    self._items.clear()
                    self._conflicts.clear()
                    self._disabled_until = received + self.ttl_seconds
                    return "disabled"
                self._conflicts[signature] = received
                return "conflict"
            self.duplicates += 1
            return "duplicate"
        self._items[signature] = (slot, transaction_index, received)
        while len(self._items) > self.capacity:
            self._items.popitem(last=False)
        return "new"
