import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from collector.worker import (
    is_slot_regression, provider_log_delivery_stale,
    provider_slot_delivery_stale,
    load_providers, fetch_transaction, Provider,
    process_pending_retry_batch, drain_decode_queue, reprocess_pending,
    fetch_transactions_from_providers, decoded_event_fingerprint,
    persist_token_launch_record, mark_decode_attempt_started,
    provider_disconnect_reason, provider_reconnect_delay, authorization_failure_reason,
    enqueue_persisted_notification,
    classify_notification_before_hydration, should_pause_pending_retries,
    DECODER_VERSION,
)


class FakeResponse:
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

    def raise_for_status(self):
        if self.status >= 400:
            from aiohttp import ClientResponseError
            from yarl import URL
            raise ClientResponseError(None, (), status=self.status, request_info=None, history=())


class RawNotificationAtomicPrefilterTests(unittest.IsolatedAsyncioTestCase):
    async def test_plain_raw_insert_persists_prefilter_status_in_one_statement(self):
        from collector.worker import store_raw_notification
        from collector.decoder import DECODER_VERSION

        class Connection:
            def __init__(self):
                self.calls = []
            async def fetchrow(self, sql, *args):
                self.calls.append((sql, args))
                return {"id": 99}

        class Acquire:
            def __init__(self, connection):
                self.connection = connection
            async def __aenter__(self):
                return self.connection
            async def __aexit__(self, *args):
                return False

        class Pool:
            def __init__(self):
                self.connection = Connection()
            def acquire(self):
                return Acquire(self.connection)

        pool = Pool()
        raw_id = await store_raw_notification(
            pool, "provider-a", "signature-a", 123, "program-a",
            {"logs": ["conclusive unsupported"]}, "no_matching_instruction",
            transaction_index=17,
        )
        self.assertEqual(raw_id, 99)
        self.assertEqual(len(pool.connection.calls), 1)
        sql, args = pool.connection.calls[0]
        self.assertIn("decode_status,decoder_version,last_decode_attempt_at", sql)
        self.assertIn("COALESCE($6,'pending')", sql)
        self.assertIn("CASE WHEN $6::text IS NULL THEN NULL ELSE $7 END", sql)
        self.assertEqual(args[5:], ("no_matching_instruction", DECODER_VERSION, 17, False))

    async def test_yellowstone_raw_insert_persists_prefilter_status_in_one_statement(self):
        from collector.worker import store_raw_yellowstone_notification
        from collector.decoder import DECODER_VERSION

        class Connection:
            def __init__(self):
                self.calls = []
            async def fetchrow(self, sql, *args):
                self.calls.append((sql, args))
                return {"id": 100}

        class Acquire:
            def __init__(self, connection):
                self.connection = connection
            async def __aenter__(self):
                return self.connection
            async def __aexit__(self, *args):
                return False

        class Pool:
            def __init__(self):
                self.connection = Connection()
            def acquire(self):
                return Acquire(self.connection)

        pool = Pool()
        raw_id = await store_raw_yellowstone_notification(
            pool, "provider-a", "signature-b", 124, "program-a",
            {"logs": ["conclusive unsupported"]}, {"transaction": "raw"},
            "failed_transaction", transaction_index=17,
        )
        self.assertEqual(raw_id, 100)
        self.assertEqual(len(pool.connection.calls), 1)
        sql, args = pool.connection.calls[0]
        self.assertIn("transaction_index", sql)
        self.assertIn("COALESCE($7,'pending')", sql)
        self.assertIn("CASE WHEN $7::text IS NULL THEN NULL ELSE $8 END", sql)
        self.assertEqual(args[6:], ("failed_transaction", DECODER_VERSION, 17))

    async def test_invalid_prefilter_status_is_rejected_before_database_write(self):
        from collector.worker import store_raw_notification
        with self.assertRaisesRegex(ValueError, "unsupported_raw_notification_prefilter_status"):
            await store_raw_notification(
                object(), "provider-a", "signature-c", 125, "program-a", {},
                "decoded",
            )

    async def test_invalid_yellowstone_transaction_index_is_rejected_before_database_write(self):
        from collector.worker import store_raw_yellowstone_notification
        with self.assertRaisesRegex(ValueError, "yellowstone_transaction_index_invalid"):
            await store_raw_yellowstone_notification(
                object(), "publicnode", "signature-d", 126, "program-a", {},
                {"transaction": "raw"}, transaction_index=-1,
            )


class NotificationInstructionPrefilterTests(unittest.TestCase):
    PROGRAM = "PumpProgram111111111111111111111111111111111"
    CHILD = "NestedProgram1111111111111111111111111111111"
    REGISTRY = {
        "known-unsupported": {"program_id": PROGRAM, "name": "withdraw"},
        "known-supported": {"program_id": PROGRAM, "name": "buy"},
    }

    def notification(self, logs):
        return {"params": {"result": {"value": {"err": None, "logs": logs}}}}

    def test_unrelated_account_mention_is_prefiltered(self):
        logs = [f"Program {self.CHILD} invoke [1]", "Program log: Instruction: Transfer",
                f"Program {self.CHILD} success"]
        self.assertEqual(classify_notification_before_hydration(
            self.notification(logs), self.PROGRAM, self.REGISTRY), "no_matching_instruction")

    def test_known_unsupported_instruction_is_prefiltered(self):
        logs = [f"Program {self.PROGRAM} invoke [1]", "Program log: Instruction: Withdraw",
                f"Program {self.PROGRAM} success"]
        registry = {"unsupported": {"program_id": self.PROGRAM, "name": "withdraw"}}
        self.assertEqual(classify_notification_before_hydration(
            self.notification(logs), self.PROGRAM, registry), "no_matching_instruction")

    def test_supported_instruction_fails_open_to_hydration(self):
        logs = [f"Program {self.PROGRAM} invoke [1]", "Program log: Instruction: Buy",
                f"Program {self.PROGRAM} success"]
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(logs), self.PROGRAM, self.REGISTRY))

    def test_unknown_instruction_fails_open(self):
        logs = [f"Program {self.PROGRAM} invoke [1]",
                "Program log: Instruction: NewInstructionNotInPinnedIdl",
                f"Program {self.PROGRAM} success"]
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(logs), self.PROGRAM, self.REGISTRY))

    def test_missing_idl_registry_fails_open(self):
        logs = [f"Program {self.PROGRAM} invoke [1]", "Program log: Instruction: Withdraw",
                f"Program {self.PROGRAM} success"]
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(logs), self.PROGRAM, {}))

    def test_malformed_invocation_depth_and_mismatched_exit_fail_open(self):
        bad_depth = [f"Program {self.PROGRAM} invoke [2]",
                     "Program log: Instruction: Withdraw", f"Program {self.PROGRAM} success"]
        bad_exit = [f"Program {self.PROGRAM} invoke [1]", "Program log: Instruction: Withdraw",
                    f"Program {self.CHILD} success"]
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(bad_depth), self.PROGRAM, self.REGISTRY))
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(bad_exit), self.PROGRAM, self.REGISTRY))

    def test_truncated_logs_fail_open(self):
        logs = [f"Program {self.PROGRAM} invoke [1]", "Program log: Instruction: Withdraw",
                "Log truncated"]
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(logs), self.PROGRAM, self.REGISTRY))

    def test_nested_cpi_instruction_is_not_attributed_to_parent_program(self):
        logs = [f"Program {self.PROGRAM} invoke [1]", f"Program {self.CHILD} invoke [2]",
                "Program log: Instruction: Buy", f"Program {self.CHILD} success",
                "Program log: Instruction: Withdraw", f"Program {self.PROGRAM} success"]
        self.assertEqual(classify_notification_before_hydration(
            self.notification(logs), self.PROGRAM, self.REGISTRY), "no_matching_instruction")

    def test_missing_instruction_log_and_unbalanced_stack_fail_open(self):
        missing = [f"Program {self.PROGRAM} invoke [1]", f"Program {self.PROGRAM} success"]
        unbalanced = [f"Program {self.PROGRAM} invoke [1]", "Program log: Instruction: Withdraw"]
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(missing), self.PROGRAM, self.REGISTRY))
        self.assertIsNone(classify_notification_before_hydration(
            self.notification(unbalanced), self.PROGRAM, self.REGISTRY))


class FakeSession:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.requests = []

    def post(self, *args, **kwargs):
        self.requests.append(kwargs.get("json", {}))
        return next(self.responses)


class ProviderDisconnectDiagnosticsTests(unittest.TestCase):
    def test_websocket_429_honors_retry_after_header(self):
        from unittest.mock import patch
        class Response:
            status_code = 429
            headers = {"Retry-After": "120"}
        class HandshakeError(Exception):
            response = Response()
        with patch("collector.worker._record_provider_rate_limit", return_value=120) as record:
            delay = provider_reconnect_delay(HandshakeError(), "helius", 1)
        self.assertEqual(delay, 120)
        record.assert_called_once_with("helius", "120")

    def test_http_403_is_authorization_not_a_transient_retry(self):
        self.assertEqual(authorization_failure_reason(403), "http_403_forbidden")
        self.assertEqual(authorization_failure_reason(401), "http_401_forbidden")
        self.assertIsNone(authorization_failure_reason(429))
        self.assertIsNone(authorization_failure_reason(500))

    def test_non_429_disconnect_keeps_exponential_fallback(self):
        class Response:
            status_code = 503
            headers = {"Retry-After": "120"}
        class HandshakeError(Exception):
            response = Response()
        self.assertEqual(provider_reconnect_delay(HandshakeError(), "helius", 8), 8)

    def test_429_without_retry_after_uses_shared_provider_cooldown(self):
        from unittest.mock import patch
        class Response:
            status_code = 429
            headers = {}
        class HandshakeError(Exception):
            response = Response()
        with patch("collector.worker._record_provider_rate_limit", return_value=60) as record:
            delay = provider_reconnect_delay(HandshakeError(), "helius", 1)
        self.assertEqual(delay, 60)
        record.assert_called_once_with("helius", None)

    def test_includes_http_status_without_exposing_response_headers(self):
        class Response:
            status_code = 401
        class HandshakeError(Exception):
            response = Response()
        self.assertEqual(provider_disconnect_reason(HandshakeError()), "HandshakeError_401")

    def test_falls_back_to_exception_type_when_status_is_unavailable(self):
        self.assertEqual(provider_disconnect_reason(ConnectionError()), "ConnectionError")


class ProviderConfigTests(unittest.TestCase):
    def test_requires_exactly_two_providers(self):
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(RuntimeError):
                load_providers()

    def test_rejects_duplicate_provider_hosts(self):
        env = {
            "SOLANA_PROVIDER_A_WS": "wss://rpc.example/a",
            "SOLANA_PROVIDER_A_HTTP": "https://rpc.example/a",
            "SOLANA_PROVIDER_B_WS": "wss://rpc.example/b",
            "SOLANA_PROVIDER_B_HTTP": "https://rpc.example/b",
        }
        with patch.dict("os.environ", env, clear=True):
            with self.assertRaises(RuntimeError):
                load_providers()

    def test_requires_explicit_stable_provider_ids(self):
        env = {
            "SOLANA_PROVIDER_A_WS": "wss://alpha.example/ws",
            "SOLANA_PROVIDER_A_HTTP": "https://alpha.example/rpc",
            "SOLANA_PROVIDER_B_WS": "wss://beta.example/ws",
            "SOLANA_PROVIDER_B_HTTP": "https://beta.example/rpc",
        }
        with patch.dict("os.environ", env, clear=True):
            with self.assertRaises(RuntimeError):
                load_providers()

    def test_accepts_two_distinct_secure_providers(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "alpha",
            "SOLANA_PROVIDER_A_WS": "wss://alpha.example/ws",
            "SOLANA_PROVIDER_A_HTTP": "https://alpha.example/rpc",
            "SOLANA_PROVIDER_A_BEARER_TOKEN": "secret-a",
            "SOLANA_PROVIDER_B_ID": "beta",
            "SOLANA_PROVIDER_B_WS": "wss://beta.example/ws",
            "SOLANA_PROVIDER_B_HTTP": "https://beta.example/rpc",
            "SOLANA_PROVIDER_B_BEARER_TOKEN": "secret-b",
        }
        with patch.dict("os.environ", env, clear=True):
            providers = load_providers()
        self.assertEqual([p.provider_id for p in providers], ["alpha", "beta"])
        self.assertEqual(providers[0].bearer_token, "secret-a")
        self.assertEqual(providers[1].bearer_token, "secret-b")


    def test_slot_regression_latches_only_when_slot_moves_backwards(self):
        self.assertFalse(is_slot_regression(0, 100))
        self.assertFalse(is_slot_regression(100, 100))
        self.assertFalse(is_slot_regression(100, 101))

    def test_small_slot_regressions_are_tolerated_not_latched(self):
        # The 1- and 5-slot regressions that latched both providers in Dec 2026.
        self.assertFalse(is_slot_regression(479273943, 479273942))
        self.assertFalse(is_slot_regression(477989433, 477989428))
        # Deficit exactly at the 32-slot tolerance is still tolerated.
        self.assertFalse(is_slot_regression(100, 68))
        self.assertFalse(is_slot_regression(100, 68, tolerance_slots=32))

    def test_large_slot_regression_still_latches(self):
        # One slot past the tolerance latches, as does a large drop.
        self.assertTrue(is_slot_regression(100, 67))
        self.assertTrue(is_slot_regression(100, 67, tolerance_slots=32))
        self.assertTrue(is_slot_regression(101, 100, tolerance_slots=0))
        self.assertTrue(is_slot_regression(1000, 900))

    def test_log_delivery_stale_after_threshold(self):
        # publicnode went hours without a single log while heartbeats flowed.
        self.assertFalse(provider_log_delivery_stale(1000.0, 1299.0))
        self.assertFalse(provider_log_delivery_stale(1000.0, 1300.0))
        self.assertTrue(provider_log_delivery_stale(1000.0, 1300.1))
        self.assertTrue(provider_log_delivery_stale(1000.0, 5000.0))
        # A fresh log resets the clock.
        self.assertFalse(provider_log_delivery_stale(1299.0, 1300.0))

    def test_slot_delivery_stale_after_threshold(self):
        # 2026-12-21: publicnode logs flowed while slotSubscribe went
        # silent; the heartbeat froze 17+ minutes with connected=true
        # and dual_feeds_healthy stayed false until a manual restart.
        self.assertFalse(provider_slot_delivery_stale(1000.0, 1029.0))
        self.assertFalse(provider_slot_delivery_stale(1000.0, 1030.0))
        self.assertTrue(provider_slot_delivery_stale(1000.0, 1030.1))
        self.assertTrue(provider_slot_delivery_stale(1000.0, 5000.0))
        # A fresh slot notification resets the clock.
        self.assertFalse(provider_slot_delivery_stale(1029.0, 1030.0))

    def test_rejects_insecure_transport(self):
        env = {
            "SOLANA_PROVIDER_A_WS": "ws://alpha.example/ws",
            "SOLANA_PROVIDER_A_HTTP": "http://alpha.example/rpc",
            "SOLANA_PROVIDER_B_WS": "wss://beta.example/ws",
            "SOLANA_PROVIDER_B_HTTP": "https://beta.example/rpc",
        }
        with patch.dict("os.environ", env, clear=True):
            with self.assertRaises(RuntimeError):
                load_providers()


class TransactionFetchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from collector.rpc_rate_limit import _PROVIDER_RATE_STATES
        import collector.worker as worker
        _PROVIDER_RATE_STATES.clear()
        worker._SIGNATURE_HYDRATION_TASKS.clear()
        worker._SIGNATURE_HYDRATION_CACHE.clear()
        worker._PROVIDER_TRANSACTION_CACHE.clear()
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()

    async def test_rate_limit_defers_without_inline_sleep_or_retry(self):
        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        session = FakeSession([
            FakeResponse(429, headers={"Retry-After": "0"}),
            FakeResponse(200, {"result": {"slot": 123}}),
        ])
        sleep = AsyncMock()
        with patch("collector.worker._wait_for_provider_slot", new=AsyncMock()), \
             patch("collector.worker.asyncio.sleep", new=sleep):
            result = await fetch_transaction(session, provider, "signature")
        self.assertIsNone(result)
        self.assertEqual(len(session.requests), 1)
        sleep.assert_not_awaited()

    async def test_429_sets_shared_provider_cooldown(self):
        from collector.rpc_rate_limit import _PROVIDER_RATE_STATES, record_provider_rate_limit
        provider_id = "rate-gate-test"
        _PROVIDER_RATE_STATES.pop(provider_id, None)
        # Retry-After extends the configured cooldown (default now 60 s,
        # matching deployment; pin 30 s here to exercise the extension).
        with patch.dict("os.environ", {"COLLECTOR_RPC_429_COOLDOWN_SECONDS": "30"}):
            delay = record_provider_rate_limit(provider_id, "45")
        state = _PROVIDER_RATE_STATES[provider_id]
        self.assertEqual(delay, 45.0)
        self.assertGreater(state.cooldown_until, asyncio.get_running_loop().time())
        _PROVIDER_RATE_STATES.pop(provider_id, None)

    async def test_provider_gate_spaces_requests(self):
        from collector.rpc_rate_limit import _PROVIDER_RATE_STATES, wait_for_provider_slot
        provider_id = "spacing-test"
        _PROVIDER_RATE_STATES.pop(provider_id, None)
        with patch.dict("os.environ", {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.5"}):
            await wait_for_provider_slot(provider_id)
            state = _PROVIDER_RATE_STATES[provider_id]
            self.assertGreater(state.next_request_at, asyncio.get_running_loop().time())
        _PROVIDER_RATE_STATES.pop(provider_id, None)

    async def test_rate_limit_retry_budget_is_bounded(self):
        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        session = FakeSession([
            FakeResponse(429),
            FakeResponse(429),
            FakeResponse(200, {"result": {"slot": 999}}),
        ])
        with patch("collector.worker._wait_for_provider_slot", new=AsyncMock()), \
             patch("collector.worker.asyncio.sleep", new=AsyncMock()):
            result = await fetch_transaction(session, provider, "signature")
        self.assertIsNone(result)
        self.assertEqual(len(session.requests), 1)

    async def test_null_result_is_reported_as_unindexed_and_returns_none(self):
        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        session = FakeSession([FakeResponse(200, {"result": None})])
        result = await fetch_transaction(session, provider, "signature")
        self.assertIsNone(result)

    async def test_transaction_hydration_reads_both_independent_providers(self):
        primary = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        peer = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")
        session = FakeSession([
            FakeResponse(200, {"result": {"slot": 456, "meta": {"err": None}}}),
            FakeResponse(200, {"result": {"slot": 456, "meta": {"err": None}}}),
        ])
        results = await fetch_transactions_from_providers(
            session, primary, {"alpha": primary, "beta": peer}, "signature",
        )
        self.assertEqual([source.provider_id for source, _ in results], ["alpha", "beta"])
        self.assertEqual(len(session.requests), 2)

    async def test_complete_dual_provider_hydration_is_reused_for_duplicate_wss_notifications(self):
        primary = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        peer = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")
        session = FakeSession([
            FakeResponse(200, {"result": {"slot": 789, "meta": {"err": None}}}),
            FakeResponse(200, {"result": {"slot": 789, "meta": {"err": None}}}),
        ])
        first = await fetch_transactions_from_providers(
            session, primary, {"alpha": primary, "beta": peer}, "duplicate-signature",
        )
        second = await fetch_transactions_from_providers(
            session, peer, {"alpha": primary, "beta": peer}, "duplicate-signature",
        )
        self.assertEqual(len(first), 2)
        self.assertEqual([source.provider_id for source, _ in second], ["alpha", "beta"])
        self.assertEqual(len(session.requests), 2)

    async def test_partial_hydration_retry_spends_grant_only_on_missing_provider(self):
        # Batch 33: the fetched provider view is cached per provider,
        # so completing the quorum pair never re-spends a grant on
        # the side that already answered. Provenance stays separate.
        from unittest.mock import AsyncMock
        primary = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        peer = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")
        attempts = {"alpha": 0, "beta": 0}

        async def fake_fetch(_session, provider, _signature, slot=None, caller="decode_get_transaction", deadline_seconds=None):
            attempts[provider.provider_id] += 1
            if provider.provider_id == "beta" and attempts["beta"] == 1:
                return None
            return {"slot": 900, "meta": {"err": None}}

        with patch("collector.worker.fetch_transaction", new=AsyncMock(side_effect=fake_fetch)):
            first = await fetch_transactions_from_providers(
                object(), primary, {"alpha": primary, "beta": peer}, "partial-signature",
            )
            second = await fetch_transactions_from_providers(
                object(), primary, {"alpha": primary, "beta": peer}, "partial-signature",
            )
        self.assertEqual(len(first), 1)
        self.assertEqual(len(second), 2)
        self.assertEqual(attempts, {"alpha": 1, "beta": 2})

    async def test_slot_deadline_expiry_is_not_retried_inline(self):
        # Batch 33: admission shedding must not re-queue itself.
        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        session = FakeSession([FakeResponse(200, {"result": {"slot": 123}})])
        wait = AsyncMock(side_effect=TimeoutError("rpc_slot_deadline_expired"))
        sleep = AsyncMock()
        with patch("collector.worker._wait_for_provider_slot", new=wait), \
             patch("collector.worker.asyncio.sleep", new=sleep):
            result = await fetch_transaction(session, provider, "signature")
        self.assertIsNone(result)
        self.assertEqual(wait.await_count, 1)
        self.assertEqual(len(session.requests), 0)
        sleep.assert_not_awaited()

    def test_decoded_event_fingerprint_detects_provider_account_disagreement(self):
        event = {"event_index": 1, "program_id": "Pump", "account_map": {"user": "WalletA"}}
        same = {"event_index": 1, "program_id": "Pump", "account_map": {"user": "WalletA"}}
        different = {"event_index": 1, "program_id": "Pump", "account_map": {"user": "WalletB"}}
        self.assertEqual(decoded_event_fingerprint([event]), decoded_event_fingerprint([same]))
        self.assertNotEqual(decoded_event_fingerprint([event]), decoded_event_fingerprint([different]))

    async def test_transaction_hydration_falls_back_to_independent_provider(self):
        from collector.worker import fetch_transaction_with_fallback
        primary = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        fallback = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")
        session = FakeSession([
            FakeResponse(200, {"result": None}),
            FakeResponse(200, {"result": {"slot": 456, "meta": {"err": None}}}),
        ])
        with patch("collector.worker.asyncio.sleep", new=AsyncMock()):
            result = await fetch_transaction_with_fallback(
                session, primary, {"alpha": primary, "beta": fallback}, "signature",
            )
        self.assertEqual(result["slot"], 456)
        self.assertEqual(len(session.requests), 2)



class TokenLaunchTrackingTests(unittest.IsolatedAsyncioTestCase):
    async def test_first_trade_tracks_mint_without_fabricating_creator_or_launch_time(self):
        from datetime import datetime, timezone

        class FakeConnection:
            async def execute(self, sql, *args):
                self.sql = sql
                self.args = args

        connection = FakeConnection()
        observed_at = datetime(2026, 12, 3, tzinfo=timezone.utc)
        event = {
            "relation": "bought", "mint": "TradeMint", "actor_wallet": "Trader",
            "program_id": "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
            "decoder_version": "test",
        }
        await persist_token_launch_record(connection, "helius", 123, observed_at, event)
        self.assertEqual(connection.args[0], "TradeMint")
        self.assertIsNone(connection.args[1])
        self.assertIsNone(connection.args[2])
        self.assertIsNone(connection.args[3])
        self.assertEqual(connection.args[6], "partial")
        self.assertEqual(connection.args[7], "helius")

    async def test_create_event_completes_metadata_only_with_actual_block_time(self):
        from datetime import datetime, timezone

        class FakeConnection:
            async def execute(self, sql, *args):
                self.sql = sql
                self.args = args

        connection = FakeConnection()
        observed_at = datetime(2026, 12, 3, tzinfo=timezone.utc)
        event = {
            "relation": "created", "mint": "TradeMint", "actor_wallet": "Creator",
            "program_id": "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
            "decoder_version": "test",
        }
        await persist_token_launch_record(
            connection, "helius", 456, observed_at, event, dual_complete=True)
        self.assertEqual(connection.args[1], "Creator")
        self.assertEqual(connection.args[2], 456)
        self.assertEqual(connection.args[3], observed_at)
        self.assertEqual(connection.args[6], "complete")
        self.assertEqual(connection.args[7], "helius")
        self.assertIn("EXCLUDED.completeness='complete'", connection.sql)

    async def test_pumpswap_create_pool_tracks_coin_creator_without_launch_timestamp(self):
        from datetime import datetime, timezone

        class FakeConnection:
            async def execute(self, sql, *args):
                self.sql = sql
                self.args = args

        connection = FakeConnection()
        observed_at = datetime(2026, 12, 7, tzinfo=timezone.utc)
        event = {
            "relation": "created", "instruction_name": "create_pool",
            "mint": "PoolMint", "actor_wallet": "PoolSigner",
            "account_map": {"coin_creator_argument": "CoinCreator"},
            "program_id": "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
            "decoder_version": "test",
        }
        await persist_token_launch_record(connection, "chainstack", 456, observed_at, event)
        self.assertEqual(connection.args[0], "PoolMint")
        self.assertEqual(connection.args[1], "CoinCreator")
        self.assertIsNone(connection.args[2])
        self.assertIsNone(connection.args[3])
        self.assertEqual(connection.args[4], event["program_id"])
        self.assertEqual(connection.args[6], "partial")
        self.assertEqual(connection.args[7], "chainstack")
        self.assertTrue(connection.args[8])
        self.assertIn("WHEN $9::boolean THEN token_launches.program_id", connection.sql)

    async def test_create_event_without_block_time_remains_partial(self):
        class FakeConnection:
            async def execute(self, sql, *args):
                self.args = args

        connection = FakeConnection()
        event = {
            "relation": "created", "mint": "TradeMint", "actor_wallet": "Creator",
            "program_id": "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
            "decoder_version": "test",
        }
        await persist_token_launch_record(connection, "helius", 456, None, event)
        self.assertEqual(connection.args[1], "Creator")
        self.assertEqual(connection.args[2], 456)
        self.assertIsNone(connection.args[3])
        self.assertEqual(connection.args[6], "partial")


    async def test_non_pump_create_instruction_cannot_complete_pump_metadata(self):
        from datetime import datetime, timezone

        class FakeConnection:
            async def execute(self, sql, *args):
                self.args = args

        connection = FakeConnection()
        event = {
            "relation": "created", "mint": "TradeMint", "actor_wallet": "Creator",
            "program_id": "OtherProgram1111111111111111111111111111111",
            "decoder_version": "test",
        }
        await persist_token_launch_record(
            connection, "helius", 456, datetime(2026, 12, 3, tzinfo=timezone.utc), event,
        )
        self.assertEqual(connection.args[6], "partial")
        self.assertIsNone(connection.args[3])


class DecodeAttemptAccountingTests(unittest.IsolatedAsyncioTestCase):
    async def test_attempt_is_counted_before_slow_rpc_work(self):
        class FakeConnection:
            def __init__(self):
                self.sql = ""
                self.args = ()
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            async def fetchrow(self, sql, *args):
                self.sql = sql
                self.args = args
                return {"decode_attempts": 1, "yellowstone_trace": True}

        class FakePool:
            def __init__(self):
                self.connection = FakeConnection()
            def acquire(self):
                return self.connection

        pool = FakePool()
        attempt = await mark_decode_attempt_started(
            pool, 42, queue_dispatch_us=12, queue_wait_us=34,
            decode_semaphore_wait_us=5, yellowstone_trace=True,
            received_monotonic_ns=123456, host_boot_id="boot-1",
            time_namespace_id="time:[42]")
        self.assertEqual(attempt, (1, True))
        self.assertIn("decode_attempts=decode_attempts+1", pool.connection.sql)
        self.assertIn("retry_exhausted=(decode_attempts+1 >= 20)", pool.connection.sql)
        self.assertIn("retry_exhaustion_reason=CASE", pool.connection.sql)
        self.assertIn("'max_decode_attempts'", pool.connection.sql)
        self.assertIn("decoder_version IS DISTINCT FROM $2", pool.connection.sql)
        self.assertIn("yellowstone_queue_wait_us", pool.connection.sql)
        self.assertIn("yellowstone_decode_started_at", pool.connection.sql)
        self.assertIn(
            "decode_first_claimed_at=COALESCE(\n                   decode_first_claimed_at, clock_timestamp())",
            pool.connection.sql)
        self.assertIn("yellowstone_stream_received_monotonic_ns", pool.connection.sql)
        self.assertIn("yellowstone_time_namespace_id", pool.connection.sql)
        self.assertIn("yellowstone_raw_persist_batch_us IS NOT NULL", pool.connection.sql)
        self.assertEqual(
            pool.connection.args,
            (42, DECODER_VERSION, 12, 34, 5, True, 123456, "boot-1", "time:[42]"))

    async def test_concurrent_notifications_share_one_signature_hydration(self):
        from collector.worker import _SIGNATURE_HYDRATION_TASKS
        from unittest.mock import AsyncMock, patch

        primary = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        peer = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")
        started = asyncio.Event()
        release = asyncio.Event()
        calls = []

        async def fake_fetch(session, provider, signature, slot=None, caller="decode_get_transaction", deadline_seconds=None):
            calls.append(provider.provider_id)
            started.set()
            await release.wait()
            return {"slot": 456, "meta": {"err": None}}

        _SIGNATURE_HYDRATION_TASKS.clear()
        with patch("collector.worker.fetch_transaction", new=AsyncMock(side_effect=fake_fetch)):
            first = asyncio.create_task(fetch_transactions_from_providers(
                object(), primary, {"alpha": primary, "beta": peer}, "shared-signature",
            ))
            await started.wait()
            second = asyncio.create_task(fetch_transactions_from_providers(
                object(), peer, {"alpha": primary, "beta": peer}, "shared-signature",
            ))
            await asyncio.sleep(0)
            release.set()
            first_result, second_result = await asyncio.gather(first, second)

        self.assertEqual(calls.count("alpha"), 1)
        self.assertEqual(calls.count("beta"), 1)
        self.assertEqual([p.provider_id for p, _ in first_result], ["alpha", "beta"])
        self.assertEqual([p.provider_id for p, _ in second_result], ["alpha", "beta"])
        await asyncio.sleep(0)
        self.assertNotIn("shared-signature", _SIGNATURE_HYDRATION_TASKS)


class PendingRetryBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_unconfigured_provider_retry_is_quarantined_once(self):
        class FakeConn:
            def __init__(self):
                self.calls = []
            async def execute(self, query, *args):
                self.calls.append((query, args))

        class Acquire:
            def __init__(self, conn):
                self.conn = conn
            async def __aenter__(self):
                return self.conn
            async def __aexit__(self, *args):
                return False

        class FakePool:
            def __init__(self):
                self.conn = FakeConn()
            def acquire(self):
                return Acquire(self.conn)

        pool = FakePool()
        rows = [{
            "id": 77, "provider_id": "solana-public",
            "signature": "legacy-signature", "slot": 100,
            "received_at": None,
        }]
        completed = await process_pending_retry_batch(
            pool, {"helius": Provider("helius", "wss://h.example", "https://h.example")},
            object(), {}, asyncio.Semaphore(1), rows,
        )
        self.assertEqual(completed, 0)
        self.assertEqual(len(pool.conn.calls), 1)
        query, args = pool.conn.calls[0]
        self.assertIn("retry_exhausted=TRUE", query)
        self.assertIn("provider_not_configured", query)
        self.assertEqual(args, (77, "solana-public"))

    async def test_batch_processes_rows_concurrently_with_shared_semaphore(self):
        import asyncio
        from datetime import datetime, timezone
        from unittest.mock import AsyncMock, patch

        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        rows = [
            {"id": i, "provider_id": "alpha", "signature": f"sig-{i}",
             "slot": 100+i, "received_at": datetime.now(timezone.utc)}
            for i in range(3)
        ]
        active = 0
        peak = 0

        async def fake_decode(*args):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            active -= 1

        with patch("collector.worker.decode_and_persist", new=AsyncMock(side_effect=fake_decode)):
            completed = await process_pending_retry_batch(
                object(), {"alpha": provider}, object(), {}, asyncio.Semaphore(2), rows,
            )
        self.assertEqual(completed, 3)
        self.assertEqual(peak, 2)


class ProviderSourceBackfillTests(unittest.IsolatedAsyncioTestCase):
    async def test_pending_retry_query_includes_decoded_rows_missing_peer_source(self):
        class FakeTransaction:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False

        class FakeConnection:
            def __init__(self):
                self.query = None
                self.args = None
                self.queries = []
            def transaction(self):
                return FakeTransaction()
            async def fetch(self, query, *args):
                self.query, self.args = query, args
                self.queries.append((query, args))
                return []
            async def execute(self, *args):
                return None

        class FakeAcquire:
            def __init__(self, connection):
                self.connection = connection
            async def __aenter__(self):
                return self.connection
            async def __aexit__(self, *args):
                return False

        class FakePool:
            def __init__(self):
                self.connection = FakeConnection()
            def acquire(self):
                return FakeAcquire(self.connection)

        providers = {
            "alpha": Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc"),
            "beta": Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc"),
        }
        pool = FakePool()
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.add(42)
        # Batch 61: the watchlist presence probe is cached across
        # cycles; reset it so this test always observes the probe.
        import collector.reception_attribution as reception_attribution
        reception_attribution._watchlist_present_cache = None
        with patch("collector.worker.asyncio.sleep", new=AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await reprocess_pending(pool, providers, object(), {}, asyncio.Semaphore(1))
        from collector.decoder import DECODER_VERSION
        self.assertIn("r.decode_status IN ('decoded','no_matching_instruction')", pool.connection.query)
        self.assertIn("no_matching_instruction", pool.connection.query)
        self.assertIn("r.decoder_version IS DISTINCT FROM $3", pool.connection.query)
        self.assertIn("r.received_at >= now() - ($4::int * interval '1 second')", pool.connection.query)
        self.assertNotIn("row_number() OVER", pool.connection.query)
        # Hot-activity pair completion reads decoded sources by
        # signature (bounded, inside the decode share).
        self.assertIn("collector_decoded_event_sources", pool.connection.query)
        # Claim phases: phase 1 is the pair-exact coverage claim
        # (bounded 12, no 900 s max-age), phase 2 the fresh-create
        # claim (batch 58, bounded, yield-exempt), phase 3 the
        # general claim with no slot-only coverage EXISTS competing
        # with strangers. Batch 61 inserts its M3-guided selection
        # inside phase 3, ahead of the general claim: a watchlist
        # presence probe (cached, so not one per cycle in
        # production) plus the attribution-driven claim itself,
        # carved out of the general claim's budget.
        self.assertEqual(len(pool.connection.queries), 5)
        probe_query, _probe_args = pool.connection.queries[2]
        self.assertIn("to_regclass", probe_query)
        m3_query, m3_args = pool.connection.queries[3]
        self.assertEqual(m3_args[0], 6)
        self.assertEqual(m3_args[2], 900)
        self.assertEqual(m3_args[3], 1200)
        self.assertIn("collector_reception_attributions", m3_query)
        fresh_query, fresh_args = pool.connection.queries[1]
        # 2026-12-29 (census P-1): the fresh-create cap doubled 6 -> 12
        # on its measured gate (create claim wait p90 430 s).
        self.assertEqual(fresh_args[0], 12)
        self.assertEqual(fresh_args[2], 300)
        self.assertEqual(fresh_args[3], 1200)
        self.assertIn("create_sigs", fresh_query)
        self.assertIn("Program log: Instruction: CreateV2", fresh_query)
        coverage_query, coverage_args = pool.connection.queries[0]
        self.assertEqual(coverage_args[0], 12)
        self.assertIn("collector_mint_slot_pairs", coverage_query)
        # 2027-01-02 simultaneity scheduling: the pair CTE is named
        # pair_set; the ranked per-signature winners are aliased
        # pairs in the outer select. The pair-exact join is unchanged.
        self.assertIn("r.signature=pair_set.signature", coverage_query)
        self.assertIn("r.program_id=pair_set.program_id", coverage_query)
        self.assertIn("r.slot=pair_set.slot", coverage_query)
        self.assertIn("cov.complete=FALSE", coverage_query)
        self.assertIn("'awaiting_engine_input','awaiting_evidence'",
                      coverage_query)
        self.assertNotIn("received_at >= now()", coverage_query)
        self.assertIn("r.decode_attempts < 20", coverage_query)
        # Hot/mature/mint/slot first, then sibling-terminal, then
        # provider/received inside the mint/slot.
        claim_order = coverage_query[
            coverage_query.rindex("ORDER BY pairs.near_gate_tier"):]
        self.assertLess(claim_order.index("pairs.near_gate_tier"),
                        claim_order.index("pairs.slot"))
        self.assertLess(claim_order.index("pairs.slot"),
                        claim_order.index("r.provider_id, r.received_at ASC"))
        query = pool.connection.query
        self.assertNotIn("collector_mint_slot_coverage", query)
        self.assertNotIn("cov.slot=r.slot", query)
        # Pair completion outranks provider grouping: a pending row whose
        # sibling provider already decoded the signature is claimed first.
        self.assertIn("CASE WHEN r.decode_status IN ('pending','transaction_unavailable')", query)
        self.assertIn("s.decode_status IN ('decoded','no_matching_instruction')", query)
        self.assertLess(
            query.index("ORDER BY CASE WHEN"),
            # Batch 10: recency before provider (no provider bias).
            query.index("r.last_decode_attempt_at ASC NULLS FIRST"),
        )
        self.assertIn("make_interval", pool.connection.query)
        self.assertIn("r.received_at >= now() - ($4::int * interval '1 second')", pool.connection.query)
        self.assertIn("r.signature = ANY($6::text[])", pool.connection.query)
        self.assertIn("r.id = ANY($5::bigint[])", pool.connection.query)
        self.assertEqual(pool.connection.args[1], ["alpha", "beta"])
        self.assertEqual(pool.connection.args[2], DECODER_VERSION)
        self.assertEqual(pool.connection.args[3], 900)
        self.assertEqual(pool.connection.args[4], [42])
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()


class CoveragePairClaimSaturationTests(unittest.IsolatedAsyncioTestCase):
    async def test_coverage_pairs_claimed_under_saturated_live_queue(self):
        # Live queue 1000/1000: general claim yields (limit 0) but the
        # bounded coverage-pair phase still claims and processes.
        class FakeTransaction:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False

        class FakeConnection:
            def __init__(self):
                self.queries = []
            def transaction(self):
                return FakeTransaction()
            async def fetch(self, query, *args):
                self.queries.append((query, args))
                if "collector_mint_slot_pairs" in query:
                    return [{
                        "id": 7, "provider_id": "alpha",
                        "signature": "pair-sig", "slot": 100,
                        "received_at": None,
                    }]
                if "RETURNING r.id" in query:
                    # Batch 18 claim seal: one UPDATE ... RETURNING id.
                    return [{"id": 7}]
                return []
            async def execute(self, *args):
                return None

        class FakeAcquire:
            def __init__(self, connection):
                self.connection = connection
            async def __aenter__(self):
                return self.connection
            async def __aexit__(self, *args):
                return False

        class FakePool:
            def __init__(self):
                self.connection = FakeConnection()
            def acquire(self):
                return FakeAcquire(self.connection)

        providers = {
            "alpha": Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc"),
            "beta": Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc"),
        }
        queue = asyncio.Queue(maxsize=1)
        queue.put_nowait(object())
        pool = FakePool()
        processed = AsyncMock(return_value=1)
        # Batch 61: reset the watchlist presence-probe cache so the
        # probe fetch is observed deterministically.
        import collector.reception_attribution as reception_attribution
        reception_attribution._watchlist_present_cache = None
        with patch("collector.worker.process_pending_retry_batch", new=processed), \
             patch("collector.worker.asyncio.sleep",
                   new=AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await reprocess_pending(
                    pool, providers, object(), {}, asyncio.Semaphore(1),
                    decode_queue=queue)
        # Coverage + claim seal + fresh-create + watchlist probe +
        # M3 claim + hot-sibling phases fetched (yield-exempt
        # phases, batches 11/58/61; seal batch 18); general yielded.
        self.assertEqual(len(pool.connection.queries), 6)
        self.assertIn("collector_mint_slot_pairs",
                      pool.connection.queries[0][0])
        self.assertIn("RETURNING r.id",
                      pool.connection.queries[1][0])
        self.assertEqual(pool.connection.queries[1][1][0], [7])
        self.assertIn("create_sigs", pool.connection.queries[2][0])
        self.assertIn("to_regclass", pool.connection.queries[3][0])
        self.assertIn("collector_reception_attributions",
                      pool.connection.queries[4][0])
        self.assertIn("collector_decoded_event_sources",
                      pool.connection.queries[5][0])
        claimed = processed.await_args.args[-1]
        self.assertEqual([row["id"] for row in claimed], [7])


class NotificationPreHydrationFilterTests(unittest.TestCase):
    PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"

    def notification(self, value):
        return {"params": {"result": {"value": value}}}

    def test_account_mention_without_program_invocation_is_skipped(self):
        message = self.notification({
            "err": None,
            "logs": [
                "Program ComputeBudget111111111111111111111111111111 invoke [1]",
                "Program ComputeBudget111111111111111111111111111111 success",
            ],
        })
        self.assertEqual(
            classify_notification_before_hydration(message, self.PROGRAM),
            "no_matching_instruction",
        )

    def test_actual_target_program_invocation_requires_full_hydration(self):
        message = self.notification({
            "err": None,
            "logs": [f"Program {self.PROGRAM} invoke [1]", "Program log: Instruction: Buy"],
        })
        self.assertIsNone(classify_notification_before_hydration(message, self.PROGRAM))

    def test_failed_transaction_is_classified_without_hydration(self):
        message = self.notification({
            "err": {"InstructionError": [0, "Custom"]},
            "logs": [f"Program {self.PROGRAM} invoke [1]", "Program failed"],
        })
        self.assertEqual(
            classify_notification_before_hydration(message, self.PROGRAM),
            "failed_transaction",
        )

    def test_missing_or_empty_logs_fail_open_to_full_hydration(self):
        self.assertIsNone(classify_notification_before_hydration({}, self.PROGRAM))
        self.assertIsNone(classify_notification_before_hydration(
            self.notification({"err": None, "logs": []}), self.PROGRAM,
        ))
        self.assertIsNone(classify_notification_before_hydration(
            self.notification({"err": None}), self.PROGRAM,
        ))

    def test_truncated_or_near_limit_logs_fail_open_to_full_hydration(self):
        self.assertIsNone(classify_notification_before_hydration(
            self.notification({"err": None, "logs": ["Log truncated"]}), self.PROGRAM,
        ))
        self.assertIsNone(classify_notification_before_hydration(
            self.notification({"err": None, "logs": ["x" * 9000]}), self.PROGRAM,
        ))


class DecodeQueueFreshnessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()

    async def test_full_queue_evicts_only_a_stale_head_for_newer_persisted_work(self):
        from datetime import datetime, timedelta, timezone
        import collector.worker as worker
        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        queue = asyncio.Queue(maxsize=1)
        old_at = datetime.now(timezone.utc) - timedelta(seconds=180)
        new_at = datetime.now(timezone.utc)
        queue.put_nowait((provider, 1, "old-signature", 100, old_at))
        worker._DECODE_QUEUE_ACTIVE_IDS.add(1)
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.add("old-signature")

        # Trade admission: unknown on a full queue is
        # saturation-shed (batch 18), trade stale-evicts.
        accepted = enqueue_persisted_notification(
            queue, (provider, 2, "new-signature", 200, new_at), "alpha",
            admission="trade",
        )
        self.assertTrue(accepted)
        self.assertEqual(queue.qsize(), 1)
        queued = queue.get_nowait()
        self.assertEqual(queued[1], 2)
        self.assertNotIn(1, worker._DECODE_QUEUE_ACTIVE_IDS)
        self.assertNotIn("old-signature", worker._DECODE_QUEUE_ACTIVE_SIGNATURES)
        self.assertIn(2, worker._DECODE_QUEUE_ACTIVE_IDS)
        queue.task_done()
        await asyncio.wait_for(queue.join(), timeout=0.1)

    async def test_full_queue_keeps_recent_head_and_defers_new_notification(self):
        from datetime import datetime, timedelta, timezone
        import collector.worker as worker
        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        queue = asyncio.Queue(maxsize=1)
        recent_at = datetime.now(timezone.utc) - timedelta(seconds=30)
        new_at = datetime.now(timezone.utc)
        queue.put_nowait((provider, 3, "recent-signature", 300, recent_at))
        worker._DECODE_QUEUE_ACTIVE_IDS.add(3)
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.add("recent-signature")

        accepted = enqueue_persisted_notification(
            queue, (provider, 4, "newer-signature", 400, new_at), "alpha",
        )
        self.assertFalse(accepted)
        queued = queue.get_nowait()
        self.assertEqual(queued[1], 3)
        self.assertIn(3, worker._DECODE_QUEUE_ACTIVE_IDS)
        self.assertNotIn(4, worker._DECODE_QUEUE_ACTIVE_IDS)
        queue.task_done()


class DecodeQueueClaimDedupTests(unittest.IsolatedAsyncioTestCase):
    async def test_duplicate_raw_id_is_not_enqueued_twice(self):
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        provider = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        queue = asyncio.Queue(maxsize=2)
        notification = (provider, 501, "same-signature", 900, None)

        self.assertTrue(enqueue_persisted_notification(queue, notification, "alpha"))
        self.assertTrue(enqueue_persisted_notification(queue, notification, "alpha"))
        self.assertEqual(queue.qsize(), 1)
        self.assertIn(501, worker._DECODE_QUEUE_ACTIVE_IDS)

        queue.get_nowait()
        worker._DECODE_QUEUE_ACTIVE_IDS.discard(501)
        queue.task_done()


class PendingRetryBackpressureTests(unittest.TestCase):
    def test_retry_pauses_at_high_watermark(self):
        queue = asyncio.Queue(maxsize=10)
        for item in range(6):
            queue.put_nowait(item)
        self.assertTrue(should_pause_pending_retries(queue, False, 0.60, 0.25))

    def test_retry_stays_paused_until_low_watermark(self):
        queue = asyncio.Queue(maxsize=10)
        for item in range(4):
            queue.put_nowait(item)
        self.assertTrue(should_pause_pending_retries(queue, True, 0.60, 0.25))
        queue.get_nowait()
        queue.get_nowait()
        self.assertFalse(should_pause_pending_retries(queue, True, 0.60, 0.25))

    def test_unbounded_or_missing_queue_does_not_pause_retry(self):
        self.assertFalse(should_pause_pending_retries(None, False, 0.60, 0.25))
        self.assertFalse(should_pause_pending_retries(asyncio.Queue(), False, 0.60, 0.25))

    def test_invalid_watermarks_are_rejected(self):
        with self.assertRaises(ValueError):
            should_pause_pending_retries(asyncio.Queue(maxsize=10), False, 0.25, 0.60)


class DecodeQueueShutdownTests(unittest.IsolatedAsyncioTestCase):
    async def test_drain_waits_for_queued_decode_work(self):
        queue = asyncio.Queue()
        queue.put_nowait("notification")

        async def worker():
            item = await queue.get()
            queue.task_done()

        task = asyncio.create_task(worker())
        self.assertTrue(await drain_decode_queue(queue, 0.5))
        await task
        self.assertEqual(queue.qsize(), 0)

    async def test_drain_is_bounded_and_reports_remaining_work(self):
        queue = asyncio.Queue()
        queue.put_nowait("notification")
        from collector.worker import drain_decode_queue
        self.assertFalse(await drain_decode_queue(queue, 0.01))
        self.assertEqual(queue.qsize(), 1)



class PendingRetryFailureResilienceTests(unittest.IsolatedAsyncioTestCase):
    async def test_database_timeout_does_not_escape_retry_background_task(self):
        class FakeTransaction:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False

        class FakeConnection:
            def transaction(self):
                return FakeTransaction()

            async def fetch(self, *args):
                raise asyncio.TimeoutError()

        class FakeAcquire:
            async def __aenter__(self):
                return FakeConnection()

            async def __aexit__(self, *args):
                return False

        class FakePool:
            def acquire(self):
                return FakeAcquire()

        providers = {
            "alpha": Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc"),
            "beta": Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc"),
        }
        with patch("collector.worker.asyncio.sleep", new=AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await reprocess_pending(
                    FakePool(), providers, object(), {}, asyncio.Semaphore(1),
                )


    async def test_same_signature_from_peer_provider_is_not_enqueued_twice(self):
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()
        alpha = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        beta = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")
        queue = asyncio.Queue(maxsize=4)

        self.assertTrue(enqueue_persisted_notification(
            queue, (alpha, 601, "shared-signature", 901, None), "alpha",
        ))
        self.assertTrue(enqueue_persisted_notification(
            queue, (beta, 602, "shared-signature", 901, None), "beta",
        ))
        self.assertEqual(queue.qsize(), 1)
        self.assertIn("shared-signature", worker._DECODE_QUEUE_ACTIVE_SIGNATURES)

        queued = queue.get_nowait()
        queue.task_done()
        worker._DECODE_QUEUE_ACTIVE_IDS.discard(queued[1])
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.discard(queued[2])


if __name__ == "__main__":
    unittest.main()
