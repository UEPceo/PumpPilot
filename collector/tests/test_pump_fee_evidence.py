from __future__ import annotations

import base64
import unittest
from unittest.mock import AsyncMock, patch

from collector.pump_fee_evidence import (
    PumpFeeEvidenceError, RpcAccountEvidence, fetch_dual_rpc_fee_evidence,
    fetch_dual_rpc_mint_fee_evidence,
)


class FakeRpcResponse:
    def __init__(self, status, payload=None, headers=None):
        self.status = status
        self.payload = payload or {}
        self.headers = headers or {}
    async def __aenter__(self):
        return self
    async def __aexit__(self, *args):
        return False
    async def json(self, content_type=None):
        return self.payload


class FakeRpcSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
    def post(self, url, *, headers, json):
        self.calls.append((url, headers, json))
        return self.responses.pop(0)




class PumpFeeEvidenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_account_rpc_retries_429_then_accepts_exact_response(self):
        from collector.pump_fee_evidence import _rpc_account
        raw = bytes([1, 2, 3, 4])
        payload = {
            "result": {
                "context": {"slot": 100},
                "value": {"owner": "owner", "data": [base64.b64encode(raw).decode(), "base64"]},
            }
        }
        session = FakeRpcSession([
            FakeRpcResponse(429, headers={"Retry-After": "0.25"}),
            FakeRpcResponse(200, payload),
        ])
        with patch("collector.pump_fee_evidence.asyncio.sleep", new=AsyncMock()):
            result = await _rpc_account(session, "https://a.example", "", "addr")
        self.assertEqual(result.data, raw)
        self.assertEqual(result.slot, 100)
        self.assertEqual(len(session.calls), 2)

    async def test_epoch_rpc_retries_429_without_downgrading_dual_provider_check(self):
        from collector.pump_fee_evidence import fetch_dual_rpc_epoch
        payload = {"result": {"epoch": 900}}
        session = FakeRpcSession([
            FakeRpcResponse(429), FakeRpcResponse(200, payload),
            FakeRpcResponse(429), FakeRpcResponse(200, payload),
        ])
        with patch("collector.pump_fee_evidence.asyncio.sleep", new=AsyncMock()):
            epoch = await fetch_dual_rpc_epoch(
                session, rpc_a="https://a.example", rpc_b="https://b.example",
            )
        self.assertEqual(epoch, 900)
        self.assertEqual(len(session.calls), 4)

    async def test_rejects_same_rpc_host(self):
        with self.assertRaisesRegex(PumpFeeEvidenceError, "independent_rpc_hosts"):
            await fetch_dual_rpc_fee_evidence(
                None, kind="pump_global", address="address",
                rpc_a="https://same.example/a", rpc_b="https://same.example/b",
            )

    async def test_rejects_provider_state_conflict(self):
        a = RpcAccountEvidence("addr", "owner", b"one", 100)
        b = RpcAccountEvidence("addr", "owner", b"two", 101)
        with patch("collector.pump_fee_evidence._rpc_account",
                   new=AsyncMock(side_effect=[a, b])):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "state_conflict"):
                await fetch_dual_rpc_fee_evidence(
                    object(), kind="pump_global", address="addr",
                    rpc_a="https://a.example", rpc_b="https://b.example",
                )

    async def test_token2022_base_length_mint_has_zero_transfer_tax(self):
        from collector.pump_account_decoders import TOKEN_2022_PROGRAM_ID
        raw = bytearray(82)
        raw[44] = 6
        raw[45] = 1
        a = RpcAccountEvidence("mint", TOKEN_2022_PROGRAM_ID, bytes(raw), 100)
        b = RpcAccountEvidence("mint", TOKEN_2022_PROGRAM_ID, bytes(raw), 101)
        with patch("collector.pump_fee_evidence._rpc_account",
                   new=AsyncMock(side_effect=[a, b])):
            owner, evidence = await fetch_dual_rpc_mint_fee_evidence(
                object(), mint="mint", rpc_a="https://a.example",
                rpc_b="https://b.example",
            )
        self.assertEqual(owner, TOKEN_2022_PROGRAM_ID)
        self.assertIsNone(evidence.decoded)

    async def test_rejects_slot_gap(self):
        a = RpcAccountEvidence("addr", "owner", b"same", 100)
        b = RpcAccountEvidence("addr", "owner", b"same", 103)
        with patch("collector.pump_fee_evidence._rpc_account",
                   new=AsyncMock(side_effect=[a, b])):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "slot_gap"):
                await fetch_dual_rpc_fee_evidence(
                    object(), kind="pump_global", address="addr",
                    rpc_a="https://a.example", rpc_b="https://b.example",
                )
