"""Alchemy tiebreaker for decode disputes (PR 2).

The resolver asks Alchemy one getTransaction when the A/B providers
disagree about a signature. It is fail-closed: no C configured, caps
reached, Alchemy silent, slot mismatch, or no A/B view matching Alchemy
all return None without touching the caller's flow.
"""
import os
import unittest
from unittest.mock import patch

from collector import alchemy_tiebreak
from collector.alchemy_tiebreak import (
    GET_TRANSACTION_CU,
    record_tiebreaker_cu,
    reset_tiebreak_state_for_tests,
    resolve_decode_dispute,
    set_cu_recorder,
)
from collector.rpc_rate_limit import reset_provider_rate_limits_for_tests
from collector.worker import Provider

# The production Alchemy gate floors pacing at 5 s; tests patch the
# constant (never env, which cannot lower it) to stay fast.
_ALCHEMY_PACING_PATCH = None


def setUpModule():
    global _ALCHEMY_PACING_PATCH
    _ALCHEMY_PACING_PATCH = patch(
        "collector.rpc_rate_limit.ALCHEMY_MIN_INTERVAL_SECONDS", 0.05)
    _ALCHEMY_PACING_PATCH.start()


def tearDownModule():
    _ALCHEMY_PACING_PATCH.stop()

C_ENV = {
    "SOLANA_PROVIDER_A_ID": "solana-public",
    "SOLANA_PROVIDER_B_ID": "publicnode",
    "SOLANA_PROVIDER_C_ID": "alchemy",
    "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/test-key",
    "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
}

EVENT_A = {"relation": "created", "mint": "MintA", "event_index": 0}
EVENT_B = {"relation": "created", "mint": "MintB", "event_index": 0}
EVENT_C = {"relation": "created", "mint": "MintC", "event_index": 0}


def make_tx(slot=100, err=None, events=None):
    return {
        "slot": slot,
        "meta": {"err": err},
        "events": list(events) if events is not None else [],
    }


def fake_decode(transaction, registry):
    result = transaction.get("result") or transaction
    meta = result.get("meta") or {}
    if meta.get("err") is not None:
        return []
    return list(transaction.get("events", []))


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status = status
        self._body = body if body is not None else {}
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def json(self, content_type=None):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.posts = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.posts.append((url, json))
        if not self._responses:
            return FakeResponse(body={"result": None})
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


def make_providers():
    provider_a = Provider(
        provider_id="solana-public",
        ws_url="wss://example.invalid",
        http_url="https://example.invalid",
    )
    provider_b = Provider(
        provider_id="publicnode",
        ws_url="wss://example.invalid",
        http_url="https://example.invalid",
    )
    return provider_a, provider_b


class ResolveDecodeDisputeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        reset_tiebreak_state_for_tests()
        reset_provider_rate_limits_for_tests()
        self._decode_patch = patch(
            "collector.alchemy_tiebreak.decode_transaction",
            side_effect=fake_decode,
        )
        self._decode_patch.start()

    def tearDown(self):
        self._decode_patch.stop()
        reset_tiebreak_state_for_tests()
        reset_provider_rate_limits_for_tests()

    def _views(self, tx_a, tx_b):
        provider_a, provider_b = make_providers()
        return [(provider_a, tx_a), (provider_b, tx_b)]

    async def test_c_absent_is_inert_without_http(self):
        env = {k: v for k, v in C_ENV.items() if not k.startswith("SOLANA_PROVIDER_C_")}
        session = FakeSession([FakeResponse(body={"result": make_tx(events=[EVENT_A])})])
        with patch.dict(os.environ, env, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100, self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B])),
                registry={},
            )
        self.assertIsNone(result)
        self.assertEqual(session.posts, [])

    async def test_dispute_resolved_by_alchemy(self):
        session = FakeSession([FakeResponse(body={"result": make_tx(events=[EVENT_A])})])
        provider_a, _ = make_providers()
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100,
                self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B])),
                registry={},
            )
        self.assertIsNotNone(result)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0][0].provider_id, provider_a.provider_id)
        self.assertEqual(result[1][0].provider_id, "alchemy")
        self.assertEqual(len(session.posts), 1)
        self.assertEqual(session.posts[0][0], C_ENV["SOLANA_PROVIDER_C_HTTP"])
        self.assertEqual(alchemy_tiebreak._tiebreak_cumulative_cu, GET_TRANSACTION_CU)

    async def test_alchemy_differs_from_both_returns_none(self):
        session = FakeSession([FakeResponse(body={"result": make_tx(events=[EVENT_C])})])
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100,
                self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B])),
                registry={},
            )
        self.assertIsNone(result)
        self.assertEqual(len(session.posts), 1)

    async def test_alchemy_no_response_returns_none(self):
        import aiohttp

        session = FakeSession([aiohttp.ClientError("boom")])
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100,
                self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B])),
                registry={},
            )
        self.assertIsNone(result)
        self.assertEqual(len(session.posts), 1)

    async def test_alchemy_result_none_returns_none(self):
        session = FakeSession([FakeResponse(body={"result": None})])
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100,
                self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B])),
                registry={},
            )
        self.assertIsNone(result)
        self.assertEqual(len(session.posts), 1)

    async def test_alchemy_429_returns_none(self):
        session = FakeSession([
            FakeResponse(status=429, body={}, headers={"Retry-After": "1"}),
        ])
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100,
                self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B])),
                registry={},
            )
        self.assertIsNone(result)
        self.assertEqual(len(session.posts), 1)

    async def test_matching_failed_transaction_returns_pair(self):
        session = FakeSession([FakeResponse(body={"result": make_tx(err={"InstructionError": [0, "Custom"]})})])
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100,
                self._views(
                    make_tx(err={"InstructionError": [0, "Custom"]}),
                    make_tx(events=[EVENT_A]),
                ),
                registry={},
            )
        self.assertIsNotNone(result)
        self.assertEqual(len(result), 2)

    async def test_alchemy_slot_mismatch_returns_none(self):
        session = FakeSession([FakeResponse(body={"result": make_tx(slot=101, events=[EVENT_A])})])
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(
                session, "sig", 100,
                self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B])),
                registry={},
            )
        self.assertIsNone(result)
        self.assertEqual(len(session.posts), 1)

    async def test_per_minute_cap(self):
        responses = [
            FakeResponse(body={"result": make_tx(events=[EVENT_A])})
            for _ in range(20)
        ]
        session = FakeSession(responses)
        views = self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B]))
        with patch.dict(os.environ, C_ENV, clear=True):
            results = [
                await resolve_decode_dispute(session, "sig", 100, views, registry={})
                for _ in range(21)
            ]
        self.assertEqual(len(session.posts), 20)
        self.assertTrue(all(result is not None for result in results[:20]))
        self.assertIsNone(results[20])

    async def test_monthly_budget_cap(self):
        env = dict(C_ENV)
        env["SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET"] = str(GET_TRANSACTION_CU)
        session = FakeSession([
            FakeResponse(body={"result": make_tx(events=[EVENT_A])}),
            FakeResponse(body={"result": make_tx(events=[EVENT_A])}),
        ])
        views = self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B]))
        with patch.dict(os.environ, env, clear=True):
            first = await resolve_decode_dispute(session, "sig", 100, views, registry={})
            second = await resolve_decode_dispute(session, "sig", 100, views, registry={})
        self.assertIsNotNone(first)
        self.assertIsNone(second)
        self.assertEqual(len(session.posts), 1)

    async def test_cumulative_cu_accounting(self):
        session = FakeSession([
            FakeResponse(body={"result": make_tx(events=[EVENT_A])}),
            FakeResponse(body={"result": make_tx(events=[EVENT_A])}),
        ])
        views = self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B]))
        with patch.dict(os.environ, C_ENV, clear=True):
            await resolve_decode_dispute(session, "sig", 100, views, registry={})
            await resolve_decode_dispute(session, "sig", 100, views, registry={})
        self.assertEqual(
            alchemy_tiebreak._tiebreak_cumulative_cu, 2 * GET_TRANSACTION_CU,
        )
        self.assertEqual(len(session.posts), 2)


class FakeRecorder:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    async def __call__(self, method, cost):
        self.calls.append((method, cost))
        if self.fail:
            raise RuntimeError("db down")


class RecorderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        reset_tiebreak_state_for_tests()
        reset_provider_rate_limits_for_tests()
        self._decode_patch = patch(
            "collector.alchemy_tiebreak.decode_transaction",
            side_effect=fake_decode,
        )
        self._decode_patch.start()

    def tearDown(self):
        self._decode_patch.stop()
        reset_tiebreak_state_for_tests()
        reset_provider_rate_limits_for_tests()

    def _views(self, tx_a, tx_b):
        provider_a, provider_b = make_providers()
        return [(provider_a, tx_a), (provider_b, tx_b)]

    async def test_recorder_called_after_accepted_charge(self):
        recorder = FakeRecorder()
        set_cu_recorder(recorder)
        session = FakeSession([FakeResponse(body={"result": make_tx(events=[EVENT_A])})])
        views = self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B]))
        with patch.dict(os.environ, C_ENV, clear=True):
            result = await resolve_decode_dispute(session, "sig", 100, views, registry={})
        self.assertIsNotNone(result)
        self.assertEqual(recorder.calls, [("getTransaction", GET_TRANSACTION_CU)])

    async def test_recorder_not_called_when_budget_rejects(self):
        env = dict(C_ENV)
        env["SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET"] = str(GET_TRANSACTION_CU)
        recorder = FakeRecorder()
        set_cu_recorder(recorder)
        session = FakeSession([
            FakeResponse(body={"result": make_tx(events=[EVENT_A])}),
            FakeResponse(body={"result": make_tx(events=[EVENT_A])}),
        ])
        views = self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B]))
        with patch.dict(os.environ, env, clear=True):
            first = await resolve_decode_dispute(session, "sig", 100, views, registry={})
            second = await resolve_decode_dispute(session, "sig", 100, views, registry={})
        self.assertIsNotNone(first)
        self.assertIsNone(second)
        self.assertEqual(recorder.calls, [("getTransaction", GET_TRANSACTION_CU)])

    async def test_recorder_failure_does_not_break_resolution(self):
        set_cu_recorder(FakeRecorder(fail=True))
        session = FakeSession([FakeResponse(body={"result": make_tx(events=[EVENT_A])})])
        views = self._views(make_tx(events=[EVENT_A]), make_tx(events=[EVENT_B]))
        with patch.dict(os.environ, C_ENV, clear=True):
            with self.assertLogs("pumppilot.collector", level="WARNING") as logs:
                result = await resolve_decode_dispute(session, "sig", 100, views, registry={})
        self.assertIsNotNone(result)
        self.assertTrue(
            any("alchemy_tiebreak_cu_record_failed" in m for m in logs.output),
        )

    async def test_record_without_recorder_is_a_noop(self):
        await record_tiebreaker_cu("getTransaction", GET_TRANSACTION_CU)
