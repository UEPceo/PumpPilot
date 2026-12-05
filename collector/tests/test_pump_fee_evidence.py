from __future__ import annotations

import base64
import unittest
from unittest.mock import AsyncMock, patch

from collector.pump_fee_evidence import (
    PumpFeeEvidenceError, RpcAccountEvidence, fetch_dual_rpc_fee_evidence,
    fetch_dual_rpc_mint_fee_evidence,
)


class PumpFeeEvidenceTests(unittest.IsolatedAsyncioTestCase):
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


    async def test_transient_429_is_retried_without_relaxing_quorum(self):
        from collector.pump_fee_evidence import _post_rpc_json
        class Response:
            def __init__(self,status,payload=None,headers=None): self.status,self.payload,self.headers=status,payload,headers or {}
            async def json(self,content_type=None): return self.payload
        class Context:
            def __init__(self,response): self.response=response
            async def __aenter__(self): return self.response
            async def __aexit__(self,*args): return False
        class Session:
            def __init__(self): self.calls=0
            def post(self,*args,**kwargs):
                self.calls+=1
                return Context(Response(429,headers={"Retry-After":"0"})) if self.calls==1 else Context(Response(200,{"result":{"epoch":123}}))
        session=Session()
        payload=await _post_rpc_json(session,"https://rpc.example",{},{"method":"getEpochInfo"},"rpc_epoch")
        self.assertEqual(payload["result"]["epoch"],123)
        self.assertEqual(session.calls,2)

    async def test_persistent_429_fails_closed_after_bounded_retries(self):
        from collector.pump_fee_evidence import _post_rpc_json
        class Response:
            status=429
            headers={"Retry-After":"0"}
        class Context:
            async def __aenter__(self): return Response()
            async def __aexit__(self,*args): return False
        class Session:
            def __init__(self): self.calls=0
            def post(self,*args,**kwargs):
                self.calls+=1
                return Context()
        session=Session()
        with self.assertRaisesRegex(PumpFeeEvidenceError,"rpc_http_429"):
            await _post_rpc_json(session,"https://rpc.example",{},{},"rpc")
        self.assertEqual(session.calls,3)
