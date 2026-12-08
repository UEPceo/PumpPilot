from __future__ import annotations

import base64
import unittest
from unittest.mock import AsyncMock, patch

from collector.pump_fee_evidence import (
    PumpFeeEvidenceError, RpcAccountEvidence, fetch_dual_rpc_fee_evidence,
    fetch_dual_rpc_mint_fee_evidence, fetch_dual_rpc_account_batch,
    fetch_three_rpc_account_batch, fetch_three_rpc_epoch,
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


    async def test_account_batch_uses_one_request_per_provider_and_min_context_slot(self):
        import json
        class Response:
            status = 200
            headers = {}
            def __init__(self, payload): self.payload = payload
            async def json(self, content_type=None): return self.payload
        class Context:
            def __init__(self, response): self.response = response
            async def __aenter__(self): return self.response
            async def __aexit__(self, *args): return False
        class Session:
            def __init__(self): self.calls = []
            def post(self, url, *, headers, json):
                self.calls.append((url, json))
                slot = 101 if url.endswith("a.example") else 102
                values = [
                    {"owner": "owner", "data": [base64.b64encode(address.encode()).decode(), "base64"]}
                    for address in json["params"][0]
                ]
                return Context(Response({"result": {"context": {"slot": slot}, "value": values}}))
        session = Session()
        with patch("collector.pump_fee_evidence.wait_for_rpc_url", new=AsyncMock()):
            result = await fetch_dual_rpc_account_batch(
                session, addresses=["global", "fee_config", "mint"],
                rpc_a="https://a.example", rpc_b="https://b.example",
                min_context_slot=100,
            )
        self.assertEqual(len(session.calls), 2)
        self.assertEqual(set(result), {"global", "fee_config", "mint"})
        self.assertEqual(result["global"][0].slot, 101)
        self.assertEqual(result["global"][1].slot, 102)
        for _, request in session.calls:
            self.assertEqual(request["method"], "getMultipleAccounts")
            self.assertEqual(request["params"][1]["minContextSlot"], 100)

    async def test_account_batch_rejects_provider_data_conflict(self):
        class Response:
            status = 200
            headers = {}
            def __init__(self, value): self.value = value
            async def json(self, content_type=None):
                return {"result": {"context": {"slot": 100}, "value": [
                    {"owner": "owner", "data": [base64.b64encode(self.value).decode(), "base64"]}
                ]}}
        class Context:
            def __init__(self, response): self.response = response
            async def __aenter__(self): return self.response
            async def __aexit__(self, *args): return False
        class Session:
            def post(self, url, **kwargs):
                return Context(Response(b"left" if url.endswith("a.example") else b"right"))
        with patch("collector.pump_fee_evidence.wait_for_rpc_url", new=AsyncMock()):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "state_conflict"):
                await fetch_dual_rpc_account_batch(
                    Session(), addresses=["mint"], rpc_a="https://a.example",
                    rpc_b="https://b.example",
                )

    async def test_account_batch_rejects_provider_slot_gap(self):
        class Response:
            status = 200
            headers = {}
            def __init__(self, slot): self.slot = slot
            async def json(self, content_type=None):
                return {"result": {"context": {"slot": self.slot}, "value": [
                    {"owner": "owner", "data": [base64.b64encode(b"same").decode(), "base64"]}
                ]}}
        class Context:
            def __init__(self, response): self.response = response
            async def __aenter__(self): return self.response
            async def __aexit__(self, *args): return False
        class Session:
            def post(self, url, **kwargs):
                return Context(Response(100 if url.endswith("a.example") else 104))
        with patch("collector.pump_fee_evidence.wait_for_rpc_url", new=AsyncMock()):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "provider_slot_gap"):
                await fetch_dual_rpc_account_batch(
                    Session(), addresses=["mint"], rpc_a="https://a.example",
                    rpc_b="https://b.example", max_slot_gap=2,
                )

    async def test_account_batch_rejects_context_behind_minimum(self):
        class Response:
            status = 200
            headers = {}
            async def json(self, content_type=None):
                return {"result": {"context": {"slot": 99}, "value": [
                    {"owner": "owner", "data": [base64.b64encode(b"account").decode(), "base64"]}
                ]}}
        class Context:
            async def __aenter__(self): return Response()
            async def __aexit__(self, *args): return False
        class Session:
            def post(self, *args, **kwargs): return Context()
        with patch("collector.pump_fee_evidence.wait_for_rpc_url", new=AsyncMock()):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "context_behind_minimum"):
                await fetch_dual_rpc_account_batch(
                    Session(), addresses=["mint"], rpc_a="https://a.example",
                    rpc_b="https://b.example", min_context_slot=100,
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


class ThreeRpcAccountQuorumTests(unittest.IsolatedAsyncioTestCase):
    async def test_accepts_matching_pair_when_third_provider_disagrees(self):
        from collector import pump_fee_evidence as evidence
        a = RpcAccountEvidence("mint", "TokenProgram", b"same", 100)
        b = RpcAccountEvidence("mint", "TokenProgram", b"same", 101)
        c = RpcAccountEvidence("mint", "TokenProgram", b"different", 100)
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_rpc_multiple_accounts", new=AsyncMock(
            side_effect=[[a], [b], [c]],
        )):
            result = await fetch_three_rpc_account_batch(
                None, addresses=["mint"], providers=providers, max_slot_gap=2,
            )
        self.assertEqual({item.data for item in result["mint"]}, {b"same"})

    async def test_fails_when_only_one_provider_matches(self):
        from collector import pump_fee_evidence as evidence
        rows = [
            RpcAccountEvidence("mint", "TokenProgram", b"one", 100),
            RpcAccountEvidence("mint", "TokenProgram", b"two", 100),
            RpcAccountEvidence("mint", "TokenProgram", b"three", 100),
        ]
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_rpc_multiple_accounts", new=AsyncMock(
            side_effect=[[rows[0]], [rows[1]], [rows[2]]],
        )):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "provider_state_conflict"):
                await fetch_three_rpc_account_batch(
                    None, addresses=["mint"], providers=providers, max_slot_gap=2,
                )

    async def test_allows_two_healthy_providers_when_third_transport_fails(self):
        from collector import pump_fee_evidence as evidence
        a = RpcAccountEvidence("mint", "TokenProgram", b"same", 100)
        b = RpcAccountEvidence("mint", "TokenProgram", b"same", 101)
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_rpc_multiple_accounts", new=AsyncMock(
            side_effect=[[a], [b], RuntimeError("offline")],
        )):
            result = await fetch_three_rpc_account_batch(
                None, addresses=["mint"], providers=providers, max_slot_gap=2,
            )
        self.assertEqual(len(result["mint"]), 2)


class ThreeRpcEndpointValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_duplicate_hosts_and_non_https_endpoints(self):
        from collector import pump_fee_evidence as evidence
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://a.example/another-path", ""),
        ]
        with self.assertRaisesRegex(PumpFeeEvidenceError, "three_independent_rpc_providers_required"):
            await fetch_three_rpc_account_batch(None, addresses=["mint"], providers=providers)
        providers[2] = ("gamma", "http://c.example/rpc", "")
        with self.assertRaisesRegex(PumpFeeEvidenceError, "three_independent_rpc_providers_required"):
            await fetch_three_rpc_account_batch(None, addresses=["mint"], providers=providers)


class ThreeRpcCoherentBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_mixing_different_provider_pairs_across_accounts(self):
        from collector import pump_fee_evidence as evidence
        rows_a = [
            RpcAccountEvidence("mint", "TokenProgram", b"mint-state", 100),
            RpcAccountEvidence("pool", "PoolProgram", b"pool-a", 100),
        ]
        rows_b = [
            RpcAccountEvidence("mint", "TokenProgram", b"mint-state", 100),
            RpcAccountEvidence("pool", "PoolProgram", b"pool-b", 100),
        ]
        rows_c = [
            RpcAccountEvidence("mint", "TokenProgram", b"mint-other", 100),
            RpcAccountEvidence("pool", "PoolProgram", b"pool-a", 100),
        ]
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_rpc_multiple_accounts", new=AsyncMock(
            side_effect=[rows_a, rows_b, rows_c],
        )):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "provider_quorum_conflict"):
                await fetch_three_rpc_account_batch(
                    None, addresses=["mint", "pool"], providers=providers, max_slot_gap=2,
                )

    async def test_returns_provider_ids_for_selected_coherent_pair(self):
        from collector import pump_fee_evidence as evidence
        rows = [
            [RpcAccountEvidence("mint", "TokenProgram", b"same", 100)],
            [RpcAccountEvidence("mint", "TokenProgram", b"same", 101)],
            [RpcAccountEvidence("mint", "TokenProgram", b"other", 100)],
        ]
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_rpc_multiple_accounts", new=AsyncMock(side_effect=rows)):
            result = await fetch_three_rpc_account_batch(
                None, addresses=["mint"], providers=providers, max_slot_gap=2,
            )
        self.assertEqual(
            {item.provider_id for item in result["mint"]},
            {"alpha", "beta"},
        )

    async def test_required_pair_cannot_be_replaced_by_a_different_majority(self):
        from collector import pump_fee_evidence as evidence
        rows = [
            [RpcAccountEvidence("mint", "TokenProgram", b"same", 100)],
            [RpcAccountEvidence("mint", "TokenProgram", b"same", 100)],
            [RpcAccountEvidence("mint", "TokenProgram", b"other", 100)],
        ]
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_rpc_multiple_accounts", new=AsyncMock(side_effect=rows)):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "provider_quorum_conflict"):
                await fetch_three_rpc_account_batch(
                    None, addresses=["mint"], providers=providers,
                    required_provider_ids=("alpha", "gamma"),
                )


class ThreeRpcEpochQuorumTests(unittest.IsolatedAsyncioTestCase):
    async def test_epoch_read_uses_required_account_provider_pair(self):
        from collector import pump_fee_evidence as evidence
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_post_rpc_json", new=AsyncMock(side_effect=[
            {"result": {"epoch": 10}}, {"result": {"epoch": 10}}, {"result": {"epoch": 11}},
        ])):
            epoch = await fetch_three_rpc_epoch(
                None, providers=providers, required_provider_ids=("alpha", "beta"),
            )
        self.assertEqual(epoch, 10)

    async def test_epoch_read_fails_if_required_pair_disagrees_even_if_other_pair_matches(self):
        from collector import pump_fee_evidence as evidence
        providers = [
            ("alpha", "https://a.example/rpc", ""),
            ("beta", "https://b.example/rpc", ""),
            ("gamma", "https://c.example/rpc", ""),
        ]
        with patch.object(evidence, "_post_rpc_json", new=AsyncMock(side_effect=[
            {"result": {"epoch": 10}}, {"result": {"epoch": 11}}, {"result": {"epoch": 11}},
        ])):
            with self.assertRaisesRegex(PumpFeeEvidenceError, "provider_pair_disagreement"):
                await fetch_three_rpc_epoch(
                    None, providers=providers, required_provider_ids=("alpha", "beta"),
                )
