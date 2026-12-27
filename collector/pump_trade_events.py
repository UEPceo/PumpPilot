"""Fail-closed Pump.fun TradeEvent decoder and provider-attributed persistence.

Consumes the already hydrated getTransaction/Yelllowstone transaction object.
It performs no RPC calls and stores observations only; it does not authorize fills.
"""
from __future__ import annotations

import os
import struct
from datetime import datetime
from typing import Any

from .decoder import _account_keys, _instructions_with_context, b58decode, b58encode

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
EVENT_IX_TAG = bytes((0xE4, 0x45, 0xA5, 0x2E, 0x51, 0xCB, 0x9A, 0x1D))
TRADE_EVENT_DISCRIMINATOR = bytes((189, 219, 127, 211, 78, 230, 97, 238))
TRADE_EVENT_DECODER_VERSION = "pump-trade-event-v1"
CORE_LEN = 217
MAX_SHAREHOLDERS = 64
MAX_IX_NAME = 64
SOL_QUOTE_MINTS = {None, "11111111111111111111111111111111", "So11111111111111111111111111111111111111112"}


class TradeEventError(ValueError):
    pass


class Cursor:
    def __init__(self, data: bytes):
        self.data = data
        self.offset = 0

    def take(self, size: int, field: str) -> bytes:
        if size < 0 or len(self.data) - self.offset < size:
            raise TradeEventError(f"trade_event_truncated:{field}")
        value = self.data[self.offset:self.offset + size]
        self.offset += size
        return value

    def remaining(self) -> int:
        return len(self.data) - self.offset

    def u64(self, field: str) -> int:
        return struct.unpack("<Q", self.take(8, field))[0]

    def i64(self, field: str) -> int:
        return struct.unpack("<q", self.take(8, field))[0]

    def u32(self, field: str) -> int:
        return struct.unpack("<I", self.take(4, field))[0]

    def boolean(self, field: str) -> bool:
        value = self.take(1, field)[0]
        if value not in (0, 1):
            raise TradeEventError(f"trade_event_invalid_bool:{field}")
        return bool(value)

    def pubkey(self, field: str) -> str:
        return b58encode(self.take(32, field))


def decode_trade_event_payload(payload: bytes) -> dict[str, Any]:
    if len(payload) < CORE_LEN:
        raise TradeEventError("trade_event_truncated_core")
    c = Cursor(payload)
    event = {
        "mint": c.pubkey("mint"),
        "sol_amount": c.u64("sol_amount"),
        "token_amount": c.u64("token_amount"),
        "is_buy": c.boolean("is_buy"),
        "user": c.pubkey("user"),
        "timestamp": c.i64("timestamp"),
        "virtual_sol_reserves": c.u64("virtual_sol_reserves"),
        "virtual_token_reserves": c.u64("virtual_token_reserves"),
        "real_sol_reserves": c.u64("real_sol_reserves"),
        "real_token_reserves": c.u64("real_token_reserves"),
        "fee_recipient": c.pubkey("fee_recipient"),
        "fee_basis_points": c.u64("fee_basis_points"),
        "fee": c.u64("fee"),
        "creator": c.pubkey("creator"),
        "creator_fee_basis_points": c.u64("creator_fee_basis_points"),
        "creator_fee": c.u64("creator_fee"),
    }
    optional = (
        "track_volume", "total_unclaimed_tokens", "total_claimed_tokens", "current_sol_volume",
        "last_update_timestamp", "ix_name", "mayhem_mode", "cashback_fee_basis_points",
        "cashback", "buyback_fee_basis_points", "buyback_fee", "shareholder_count", "quote_mint",
        "quote_amount", "virtual_quote_reserves", "real_quote_reserves", "holder_rewards_bps",
        "holder_rewards", "creator_fee_unclaimed", "quote_transfer_fee", "block0_fee",
    )
    event.update({name: None for name in optional})
    if c.remaining() == 0:
        return event

    event["track_volume"] = c.boolean("track_volume")
    for name in ("total_unclaimed_tokens", "total_claimed_tokens", "current_sol_volume"):
        if c.remaining() == 0:
            return event
        event[name] = c.u64(name)
    if c.remaining():
        event["last_update_timestamp"] = c.i64("last_update_timestamp")
    if c.remaining():
        length = c.u32("ix_name")
        if length > MAX_IX_NAME:
            raise TradeEventError("trade_event_invalid_ix_name")
        try:
            event["ix_name"] = c.take(length, "ix_name").decode("utf-8")
        except UnicodeDecodeError as exc:
            raise TradeEventError("trade_event_invalid_ix_name") from exc
    if c.remaining():
        event["mayhem_mode"] = c.boolean("mayhem_mode")
        for name in ("cashback_fee_basis_points", "cashback", "buyback_fee_basis_points", "buyback_fee"):
            if c.remaining() == 0:
                return event
            event[name] = c.u64(name)
    if c.remaining():
        count = c.u32("shareholders")
        if count > MAX_SHAREHOLDERS:
            raise TradeEventError("trade_event_too_many_shareholders")
        c.take(34 * count, "shareholders")
        event["shareholder_count"] = count
    if c.remaining():
        event["quote_mint"] = c.pubkey("quote_mint")
        for name in optional[13:]:
            if c.remaining() == 0:
                return event
            event[name] = c.u64(name)
    return event


def decode_trade_event_ix(data: bytes) -> dict[str, Any]:
    if len(data) < 16 or data[:8] != EVENT_IX_TAG:
        raise TradeEventError("not_event_cpi")
    if data[8:16] != TRADE_EVENT_DISCRIMINATOR:
        raise TradeEventError("not_trade_event")
    return decode_trade_event_payload(data[16:])


def is_sol_quoted(event: dict[str, Any]) -> bool:
    return event.get("quote_mint") in SOL_QUOTE_MINTS


def decode_transaction_trade_events(transaction: dict[str, Any]) -> list[dict[str, Any]]:
    result = transaction.get("result") or transaction
    if (result.get("meta") or {}).get("err") is not None:
        return []
    keys = _account_keys(transaction)
    events = []
    for ordinal, instruction, outer_index, inner_index, _stack_height in _instructions_with_context(transaction):
        if inner_index is None:
            continue
        program_id = instruction.get("programId")
        if not program_id:
            index = instruction.get("programIdIndex")
            if not isinstance(index, int) or not 0 <= index < len(keys):
                continue
            program_id = keys[index]
        if program_id != PUMP_PROGRAM_ID:
            continue
        encoded = instruction.get("data")
        if not isinstance(encoded, str):
            continue
        try:
            raw = b58decode(encoded)
        except ValueError:
            continue
        if raw[:8] != EVENT_IX_TAG or raw[8:16] != TRADE_EVENT_DISCRIMINATOR:
            continue
        event = decode_trade_event_ix(raw)
        event.update(event_index=ordinal, outer_instruction_index=outer_index, inner_instruction_index=inner_index)
        events.append(event)
    return events


def trade_events_enabled() -> bool:
    value = os.getenv("COLLECTOR_PERSIST_TRADE_EVENTS", "false").strip().lower()
    if value not in {"true", "false", "1", "0"}:
        raise RuntimeError("collector_persist_trade_events_flag_invalid")
    return value in {"true", "1"}


def queue_bounded_trade_events_enabled() -> bool:
    """Batch 55: bounded TradeEvent persistence for candidate-queue mints.

    The full persistence flag above stays opt-in (it stores every
    mint's events). The bounded mode is on by default and stores
    only events whose mint is in the PAPER candidate queue, which is
    what the curve-derived market observations consume; it exists so
    no-pair curve tokens can have a fresh, honestly-typed
    token_snapshot without persisting the whole stream.
    """
    value = os.getenv(
        "COLLECTOR_PERSIST_TRADE_EVENTS_QUEUE_BOUNDED",
        "true").strip().lower()
    if value not in {"true", "false", "1", "0"}:
        raise RuntimeError(
            "collector_persist_trade_events_queue_bounded_flag_invalid")
    return value in {"true", "1"}


async def persist_trade_events(
    pool: Any, provider_id: str, signature: str, slot: int,
    observed_at: datetime | None, received_at: datetime, transaction: dict[str, Any],
    transaction_index: int | None = None,
    mint_filter: Any = None,
) -> int:
    if (transaction_index is not None
            and (isinstance(transaction_index, bool)
                 or not isinstance(transaction_index, int)
                 or not 0 <= transaction_index <= 2**63 - 1)):
        raise ValueError("trade_event_transaction_index_invalid")
    events = decode_transaction_trade_events(transaction)
    if mint_filter is not None:
        # Bounded mode (batch 55): only candidate-queue mints are
        # persisted; every other mint's events are dropped here,
        # before any database write.
        events = [e for e in events if e["mint"] in mint_filter]
    if not events:
        return 0
    inserted = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for e in events:
                status = await conn.execute(
                    """INSERT INTO collector_pump_trade_events
                       (signature,event_index,provider_id,slot,transaction_index,mint,user_wallet,fee_recipient,is_buy,
                        sol_amount,token_amount,virtual_sol_reserves,virtual_token_reserves,
                        real_sol_reserves,real_token_reserves,fee_basis_points,fee,creator,
                        creator_fee_basis_points,creator_fee,block0_fee,quote_mint,ix_name,
                        event_timestamp,observed_at,received_at,decoder_version)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::numeric,$11::numeric,$12::numeric,$13::numeric,
                              $14::numeric,$15::numeric,$16,$17::numeric,$18,$19,$20::numeric,$21::numeric,
                              $22,$23,$24,$25,$26,$27)
                       ON CONFLICT(signature,event_index,provider_id) DO UPDATE
                         SET transaction_index=EXCLUDED.transaction_index
                         WHERE collector_pump_trade_events.transaction_index IS NULL
                           AND EXCLUDED.transaction_index IS NOT NULL""",
                    signature, e["event_index"], provider_id, slot, transaction_index,
                    e["mint"], e["user"], e["fee_recipient"], e["is_buy"],
                    e["sol_amount"], e["token_amount"], e["virtual_sol_reserves"], e["virtual_token_reserves"],
                    e["real_sol_reserves"], e["real_token_reserves"], e["fee_basis_points"], e["fee"], e["creator"],
                    e["creator_fee_basis_points"], e["creator_fee"], e["block0_fee"], e["quote_mint"], e["ix_name"],
                    e["timestamp"], observed_at, received_at, TRADE_EVENT_DECODER_VERSION,
                )
                inserted += status.endswith(" 1")
    return inserted
