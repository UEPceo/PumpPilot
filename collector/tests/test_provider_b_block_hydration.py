import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector.provider_b_block_hydration import (
    BlockHydrationConfig,
    METRICS,
    clear_block_cache,
    extract_transaction_from_block,
    fetch_block_transaction,
    load_block_hydration_config,
)

ENABLED = BlockHydrationConfig(enabled=True)


def transaction(signature="sig-1", *, lookups=None):
    message = {"accountKeys": ["payer"], "instructions": []}
    if lookups is not None:
        message["addressTableLookups"] = lookups
    return {"signatures": [signature], "message": message}


def metadata(**overrides):
    value = {
        "fee": 5000,
        "err": None,
        "preBalances": [10],
        "postBalances": [5],
        "innerInstructions": [],
        "logMessages": [],
        "preTokenBalances": [],
        "postTokenBalances": [],
    }
    value.update(overrides)
    return value


def block_with(*signatures, slot=123):
    return {
        "blockhash": "blockhash",
        "parentSlot": slot - 1,
        "blockTime": 1_800_000_000,
        "transactions": [
            {
                "transaction": transaction(signature),
                "meta": metadata(),
                "version": "legacy",
            }
            for signature in signatures
        ],
    }


class FakeContent:
    def __init__(self, raw: bytes):
        self._raw = raw
        self._offset = 0

    async def read(self, size):
        chunk = self._raw[self._offset:self._offset + size]
        self._offset += len(chunk)
        return chunk


class FakeResponse:
    def __init__(self, status=200, payload=None, headers=None, raw=None):
        self.status = status
        self.headers = headers or {}
        body = raw if raw is not None else json.dumps(payload).encode()
        self.content = FakeContent(body)
        self.content_length = len(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def raise_for_status(self):
        if self.status >= 400:
            raise RuntimeError(f"http_{self.status}")


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.requests.append((url, json))
        return self.responses.pop(0)


def provider(provider_id="beta"):
    return SimpleNamespace(
        provider_id=provider_id,
        http_url=f"https://{provider_id}.example/rpc",
        bearer_token=None,
    )


class ExtractionTests(unittest.TestCase):
    def setUp(self):
        self.block = block_with("sig-1")

    def test_extracts_exact_get_transaction_shape_without_signature_key(self):
        result = extract_transaction_from_block(self.block, slot=123, signature="sig-1")
        self.assertEqual(
            result,
            {
                "slot": 123,
                "blockTime": 1_800_000_000,
                "transaction": transaction("sig-1"),
                "meta": metadata(),
                "version": "legacy",
            },
        )
        # The raw-payload A/B dispute check compares this dict with provider
        # A's getTransaction result; an extra key would dispute every view.
        self.assertNotIn("signature", result)

    def test_wrong_signature_is_rejected(self):
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="not-this-signature",
        ))

    def test_duplicate_signature_is_rejected_as_ambiguous(self):
        self.block["transactions"].append(self.block["transactions"][0])
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_missing_metadata_is_rejected(self):
        self.block["transactions"][0]["meta"].pop("preTokenBalances")
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_lookup_transaction_requires_loaded_addresses(self):
        self.block["transactions"][0]["transaction"] = transaction(
            lookups=[{
                "accountKey": "lookup-table",
                "writableIndexes": [0],
                "readonlyIndexes": [],
            }],
        )
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_lookup_transaction_accepts_loaded_addresses(self):
        self.block["transactions"][0]["transaction"] = transaction(
            lookups=[{
                "accountKey": "lookup-table",
                "writableIndexes": [0],
                "readonlyIndexes": [],
            }],
        )
        self.block["transactions"][0]["meta"]["loadedAddresses"] = {
            "writable": ["loaded-account"], "readonly": [],
        }
        self.assertIsNotNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_boolean_and_invalid_slots_are_rejected(self):
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=True, signature="sig-1",
        ))
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=0, signature="sig-1",
        ))

    def test_inconsistent_parent_slot_is_rejected(self):
        self.block["parentSlot"] = 123
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))


class ConfigTests(unittest.TestCase):
    def test_disabled_by_default_with_bounded_defaults(self):
        config = load_block_hydration_config({})
        self.assertFalse(config.enabled)
        self.assertEqual(config.max_response_bytes, 16 * 1024 * 1024)
        self.assertEqual(config.cache_max_blocks, 4)

    def test_invalid_boolean_fails_closed(self):
        with self.assertRaises(ValueError):
            load_block_hydration_config(
                {"COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED": "maybe"}
            )

    def test_out_of_range_bound_fails_closed(self):
        with self.assertRaises(ValueError):
            load_block_hydration_config(
                {"COLLECTOR_PROVIDER_B_BLOCK_CACHE_MAX_BLOCKS": "99"}
            )


class FetchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        clear_block_cache()
        METRICS.snapshot(reset=True)
        self.wait_for_slot = AsyncMock()
        self.record_rate_limit = lambda provider_id, retry_after=None: 60.0

    async def fetch(self, session, signature="sig-1", slot=123, config=ENABLED,
                    deadline_seconds=None):
        return await fetch_block_transaction(
            session, provider(), signature, slot,
            wait_for_slot=self.wait_for_slot,
            record_rate_limit=self.record_rate_limit,
            config=config,
            deadline_seconds=deadline_seconds,
        )

    async def test_disabled_config_never_calls_rpc(self):
        session = FakeSession([])
        result = await self.fetch(session, config=BlockHydrationConfig())
        self.assertIsNone(result)
        self.assertEqual(session.requests, [])
        self.wait_for_slot.assert_not_awaited()

    async def test_happy_path_then_cache_serves_sibling_signature(self):
        session = FakeSession([
            FakeResponse(200, {"result": block_with("sig-1", "sig-2", "sig-3")}),
        ])
        first = await self.fetch(session, "sig-1")
        second = await self.fetch(session, "sig-2")
        third = await self.fetch(session, "sig-3")
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertIsNotNone(third)
        # One heavy call served three signatures: two slots saved.
        self.assertEqual(len(session.requests), 1)
        self.wait_for_slot.assert_awaited_once_with(
            "beta", priority="decode", caller="decode_get_block",
            deadline_seconds=None,
        )
        snapshot = METRICS.snapshot()
        self.assertEqual(snapshot["block_fetches"], 1)
        self.assertEqual(snapshot["cache_serves"], 2)
        self.assertEqual(snapshot["signatures_served"], 3)
        self.assertEqual(snapshot["slots_covered"], 1)
        self.assertEqual(snapshot["get_transaction_calls_saved_estimate"], 2)
        self.assertGreater(snapshot["response_bytes_total"], 0)

    async def test_concurrent_candidates_share_single_flight(self):
        session = FakeSession([
            FakeResponse(200, {"result": block_with("sig-1", "sig-2")}),
        ])
        results = await asyncio.gather(
            self.fetch(session, "sig-1"),
            self.fetch(session, "sig-2"),
        )
        self.assertTrue(all(result is not None for result in results))
        self.assertEqual(len(session.requests), 1)
        self.assertEqual(METRICS.snapshot()["singleflight_joins"], 1)

    async def test_missing_signature_falls_back_without_refetch(self):
        session = FakeSession([
            FakeResponse(200, {"result": block_with("sig-1")}),
        ])
        self.assertIsNone(await self.fetch(session, "sig-absent"))
        self.assertIsNone(await self.fetch(session, "sig-absent"))
        self.assertEqual(len(session.requests), 1)
        snapshot = METRICS.snapshot()
        self.assertEqual(snapshot["extraction_rejected"], 2)
        self.assertEqual(snapshot["fallbacks"], {"extraction_rejected": 2})

    async def test_429_records_cooldown_and_negative_caches_slot(self):
        recorded = []
        self.record_rate_limit = (
            lambda provider_id, retry_after=None: recorded.append(
                (provider_id, retry_after)
            ) or 60.0
        )
        session = FakeSession([
            FakeResponse(429, headers={"Retry-After": "30"}),
        ])
        self.assertIsNone(await self.fetch(session, "sig-1"))
        # Second candidate in the same slot falls back immediately instead
        # of burning another heavy getBlock attempt.
        self.assertIsNone(await self.fetch(session, "sig-2"))
        self.assertEqual(len(session.requests), 1)
        self.assertEqual(recorded, [("beta", "30")])
        snapshot = METRICS.snapshot()
        self.assertEqual(snapshot["http_429_events"], 1)
        self.assertEqual(snapshot["negative_cache_hits"], 1)
        self.assertEqual(
            snapshot["fallbacks"], {"http_429": 1, "negative_cache": 1},
        )

    async def test_rpc_behind_records_cooldown_and_falls_back(self):
        recorded = []
        self.record_rate_limit = (
            lambda provider_id, retry_after=None: recorded.append(provider_id) or 60.0
        )
        session = FakeSession([
            FakeResponse(200, {"error": {"code": -32005, "message": "behind"}}),
        ])
        self.assertIsNone(await self.fetch(session))
        self.assertEqual(recorded, ["beta"])
        snapshot = METRICS.snapshot()
        self.assertEqual(snapshot["rpc_behind_events"], 1)
        self.assertEqual(snapshot["fallbacks"], {"rpc_-32005": 1})

    async def test_oversized_response_falls_back(self):
        config = BlockHydrationConfig(enabled=True, max_response_bytes=64)
        session = FakeSession([
            FakeResponse(200, {"result": block_with("sig-1")}),
        ])
        self.assertIsNone(await self.fetch(session, config=config))
        snapshot = METRICS.snapshot()
        self.assertEqual(snapshot["oversized_responses"], 1)
        self.assertEqual(snapshot["fallbacks"], {"oversized": 1})

    async def test_block_null_falls_back(self):
        session = FakeSession([FakeResponse(200, {"result": None})])
        self.assertIsNone(await self.fetch(session))
        self.assertEqual(METRICS.snapshot()["fallbacks"], {"block_null": 1})

    async def test_caller_deadline_is_forwarded_to_slot_wait(self):
        session = FakeSession([
            FakeResponse(200, {"result": block_with("sig-1")}),
        ])
        result = await self.fetch(session, deadline_seconds=7.5)
        self.assertIsNotNone(result)
        self.wait_for_slot.assert_awaited_once_with(
            "beta", priority="decode", caller="decode_get_block",
            deadline_seconds=7.5,
        )

    async def test_slot_deadline_expiry_falls_back_without_negative_cache(self):
        # Queue pressure is not a failing slot: the expiry must not install
        # the negative cache, so the next candidate in the same slot makes
        # its own block attempt instead of skipping straight to fallback.
        self.wait_for_slot = AsyncMock(
            side_effect=TimeoutError("rpc_slot_deadline_expired"))
        session = FakeSession([
            FakeResponse(200, {"result": block_with("sig-1", "sig-2")}),
        ])
        self.assertIsNone(await self.fetch(session, "sig-1"))
        snapshot = METRICS.snapshot()
        self.assertEqual(snapshot["fallbacks"], {"slot_deadline_expired": 1})
        self.assertEqual(snapshot["block_fetches"], 0)
        self.assertEqual(snapshot["negative_cache_hits"], 0)
        self.assertEqual(session.requests, [])
        # Once the queue drains, the same slot is served by a fresh attempt.
        self.wait_for_slot = AsyncMock()
        self.assertIsNotNone(await self.fetch(session, "sig-2"))
        self.assertEqual(len(session.requests), 1)


class WorkerIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        clear_block_cache()
        METRICS.snapshot(reset=True)

    async def test_flag_off_is_identical_get_transaction_path(self):
        import collector.worker as worker
        from collector.worker import Provider, fetch_transaction

        session = FakeSession([
            FakeResponse(200, {"result": {"slot": 123, "meta": {"err": None}}}),
        ])
        # FakeSession.post signature differs from aiohttp; adapt via wrapper.
        session = _WorkerSession(session)
        with patch.object(
            worker, "_BLOCK_HYDRATION_CONFIG", BlockHydrationConfig(),
        ), patch.object(worker, "_wait_for_provider_slot", new=AsyncMock()):
            result = await fetch_transaction(
                session,
                Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc"),
                "sig-1",
                slot=123,
            )
        self.assertEqual(result, {"slot": 123, "meta": {"err": None}})
        self.assertEqual(len(session.requests), 1)
        self.assertEqual(session.requests[0][1]["method"], "getTransaction")

    async def test_enabled_provider_b_uses_block_provider_a_does_not(self):
        import collector.worker as worker
        from collector.worker import Provider, fetch_transaction

        env = {
            "SOLANA_PROVIDER_A_ID": "alpha",
            "SOLANA_PROVIDER_B_ID": "beta",
        }
        block_session = _WorkerSession(FakeSession([
            FakeResponse(200, {"result": block_with("sig-1")}),
        ]))
        with patch.dict("os.environ", env), patch.object(
            worker, "_BLOCK_HYDRATION_CONFIG", ENABLED,
        ), patch.object(worker, "_wait_for_provider_slot", new=AsyncMock()):
            result_b = await fetch_transaction(
                block_session,
                Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc"),
                "sig-1",
                slot=123,
            )
        self.assertIsNotNone(result_b)
        self.assertEqual(block_session.requests[0][1]["method"], "getBlock")

        tx_session = _WorkerSession(FakeSession([
            FakeResponse(200, {"result": {"slot": 123, "meta": {"err": None}}}),
        ]))
        with patch.dict("os.environ", env), patch.object(
            worker, "_BLOCK_HYDRATION_CONFIG", ENABLED,
        ), patch.object(worker, "_wait_for_provider_slot", new=AsyncMock()):
            result_a = await fetch_transaction(
                tx_session,
                Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc"),
                "sig-1",
                slot=123,
            )
        self.assertIsNotNone(result_a)
        self.assertEqual(tx_session.requests[0][1]["method"], "getTransaction")

    async def test_caller_slot_deadline_reaches_block_path(self):
        import collector.worker as worker
        from collector.worker import Provider, fetch_transaction

        env = {
            "SOLANA_PROVIDER_A_ID": "alpha",
            "SOLANA_PROVIDER_B_ID": "beta",
        }
        for caller, expected in (
            ("decode_get_transaction", 20.0),
            ("hot_activity_decode", 10.0),
            ("launch_repair_decode", 45.0),
        ):
            block_attempt = AsyncMock(return_value=None)
            session = _WorkerSession(FakeSession([
                FakeResponse(200, {"result": {"slot": 123, "meta": {"err": None}}}),
            ]))
            with patch.dict("os.environ", env), patch.object(
                worker, "_BLOCK_HYDRATION_CONFIG", ENABLED,
            ), patch.object(
                worker, "_fetch_block_transaction", new=block_attempt,
            ), patch.object(worker, "_wait_for_provider_slot", new=AsyncMock()):
                result = await fetch_transaction(
                    session,
                    Provider("beta", "wss://beta.example/ws",
                             "https://beta.example/rpc"),
                    "sig-1",
                    slot=123,
                    caller=caller,
                )
            self.assertIsNotNone(result)
            self.assertEqual(
                block_attempt.await_args.kwargs["deadline_seconds"], expected,
                f"caller={caller}",
            )
        # An explicit caller deadline wins over every per-caller default.
        block_attempt = AsyncMock(return_value=None)
        session = _WorkerSession(FakeSession([
            FakeResponse(200, {"result": {"slot": 123, "meta": {"err": None}}}),
        ]))
        with patch.dict("os.environ", env), patch.object(
            worker, "_BLOCK_HYDRATION_CONFIG", ENABLED,
        ), patch.object(
            worker, "_fetch_block_transaction", new=block_attempt,
        ), patch.object(worker, "_wait_for_provider_slot", new=AsyncMock()):
            await fetch_transaction(
                session,
                Provider("beta", "wss://beta.example/ws",
                         "https://beta.example/rpc"),
                "sig-1",
                slot=123,
                deadline_seconds=33.0,
            )
        self.assertEqual(
            block_attempt.await_args.kwargs["deadline_seconds"], 33.0)

    async def test_block_failure_falls_back_to_get_transaction(self):
        import collector.worker as worker
        from collector.worker import Provider, fetch_transaction

        env = {
            "SOLANA_PROVIDER_A_ID": "alpha",
            "SOLANA_PROVIDER_B_ID": "beta",
        }
        session = _WorkerSession(FakeSession([
            FakeResponse(429, headers={"Retry-After": "0"}),
            FakeResponse(200, {"result": {"slot": 123, "meta": {"err": None}}}),
        ]))
        with patch.dict("os.environ", env), patch.object(
            worker, "_BLOCK_HYDRATION_CONFIG", ENABLED,
        ), patch.object(worker, "_wait_for_provider_slot", new=AsyncMock()), \
                patch.object(worker, "_record_provider_rate_limit",
                             return_value=60.0):
            result = await fetch_transaction(
                session,
                Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc"),
                "sig-1",
                slot=123,
            )
        self.assertEqual(result, {"slot": 123, "meta": {"err": None}})
        self.assertEqual(
            [request[1]["method"] for request in session.requests],
            ["getBlock", "getTransaction"],
        )


class _WorkerResponse(FakeResponse):
    async def json(self, content_type=None):
        return json.loads(self.content._raw)


class _WorkerSession:
    """Adapt FakeSession responses to the aiohttp surface worker.py uses."""

    def __init__(self, inner):
        self.inner = inner
        self.requests = inner.requests

    def post(self, url, json=None, headers=None, timeout=None):
        response = self.inner.post(url, json=json, headers=headers)
        return _WorkerResponse(
            response.status, headers=response.headers,
            raw=response.content._raw,
        )


if __name__ == "__main__":
    unittest.main()
