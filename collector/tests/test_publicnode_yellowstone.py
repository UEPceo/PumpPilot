import asyncio
import base64
import unittest
from unittest.mock import patch

from collector.publicnode_yellowstone import (
    build_subscribe_request,
    fallback_notification_from_yellowstone,
    load_publicnode_yellowstone_config,
    matching_program_ids,
    notification_from_yellowstone,
    publicnode_yellowstone_updates,
    ProcessedSignalCache,
    transaction_to_rpc_json,
    validate_publicnode_provider_binding,
)
from collector.decoder import b58encode
from collector.yellowstone_generated import geyser_pb2, geyser_pb2_grpc


PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
OTHER_PROGRAM = "PumpSwap1111111111111111111111111111111111"


class PublicNodeYellowstoneConfigTests(unittest.TestCase):
    def test_disabled_defaults_do_not_require_token(self):
        config = load_publicnode_yellowstone_config({})
        self.assertFalse(config.enabled)
        self.assertEqual(config.endpoint, "solana-yellowstone-grpc.publicnode.com:443")
        self.assertEqual(config.stale_seconds, 45)

    def test_enabled_requires_token(self):
        with self.assertRaisesRegex(RuntimeError, "token_required"):
            load_publicnode_yellowstone_config({"COLLECTOR_PUBLICNODE_GRPC_ENABLED": "true"})

    def test_enabled_accepts_token_and_custom_timeout(self):
        config = load_publicnode_yellowstone_config({
            "COLLECTOR_PUBLICNODE_GRPC_ENABLED": "true",
            "COLLECTOR_PUBLICNODE_GRPC_TOKEN": "test-token",
            "COLLECTOR_PUBLICNODE_GRPC_STALE_SECONDS": "60",
        })
        self.assertTrue(config.enabled)
        self.assertEqual(config.token, "test-token")
        self.assertEqual(config.stale_seconds, 60)

    def test_rejects_non_tls_or_nonstandard_endpoint(self):
        with self.assertRaisesRegex(RuntimeError, "endpoint_invalid"):
            load_publicnode_yellowstone_config({
                "COLLECTOR_PUBLICNODE_GRPC_ENDPOINT": "http://example.com:443",
            })

    def test_provider_binding_requires_publicnode_http_ws_and_grpc_hosts(self):
        validate_publicnode_provider_binding(
            "publicnode",
            "wss://solana-rpc.publicnode.com",
            "https://solana-rpc.publicnode.com",
            "solana-yellowstone-grpc.publicnode.com:443",
        )
        with self.assertRaisesRegex(RuntimeError, "provider_binding_invalid"):
            validate_publicnode_provider_binding(
                "publicnode",
                "wss://solana-rpc.publicnode.com",
                "https://api.mainnet-beta.solana.com",
                "solana-yellowstone-grpc.publicnode.com:443",
            )

    def test_builds_processed_subscription_without_changing_confirmed_default(self):
        confirmed = build_subscribe_request([PROGRAM])
        processed = build_subscribe_request([PROGRAM], commitment="processed")
        self.assertEqual(confirmed.commitment, geyser_pb2.CONFIRMED)
        self.assertEqual(processed.commitment, geyser_pb2.PROCESSED)
        self.assertIn("confirmed", confirmed.slots)
        self.assertIn("processed", processed.slots)
        with self.assertRaisesRegex(ValueError, "commitment_unsupported"):
            build_subscribe_request([PROGRAM], commitment="finalized")

    def test_rejects_invalid_timing(self):
        with self.assertRaisesRegex(RuntimeError, "timing_out_of_range"):
            load_publicnode_yellowstone_config({
                "COLLECTOR_PUBLICNODE_GRPC_STALE_SECONDS": "2",
            })


class YellowstoneStreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_stream_subscribes_confirmed_and_answers_server_ping(self):
        from collector.publicnode_yellowstone import grpc

        config = load_publicnode_yellowstone_config({
            "COLLECTOR_PUBLICNODE_GRPC_ENABLED": "true",
            "COLLECTOR_PUBLICNODE_GRPC_TOKEN": "test-token",
        })

        class FakeChannel:
            closed = False
            async def close(self):
                self.closed = True

        class FakeCall:
            def __init__(self):
                self.responses = [
                    geyser_pb2.SubscribeUpdate(
                        ping=geyser_pb2.SubscribeUpdatePing(),
                    ),
                    geyser_pb2.SubscribeUpdate(
                        slot=geyser_pb2.SubscribeUpdateSlot(slot=456),
                    ),
                    grpc.aio.EOF,
                ]
                self.cancelled = False
            async def read(self):
                return self.responses.pop(0)
            def cancel(self):
                self.cancelled = True

        class FakeStub:
            def __init__(self, channel):
                self.call = FakeCall()
                self.metadata = None
                self.request_task = None
                self.initial_request = None
                self.ping_request = None
            def Subscribe(self, request_stream, metadata):
                self.metadata = metadata
                async def capture_requests():
                    self.initial_request = await anext(request_stream)
                    self.ping_request = await anext(request_stream)
                self.request_task = asyncio.create_task(capture_requests())
                return self.call

        channel = FakeChannel()
        stub = FakeStub(channel)
        with patch("collector.publicnode_yellowstone.grpc.aio.secure_channel", return_value=channel), \
             patch("collector.yellowstone_generated.geyser_pb2_grpc.GeyserStub", return_value=stub):
            updates = []
            with self.assertRaisesRegex(ConnectionError, "stream_eof"):
                async for update in publicnode_yellowstone_updates(config, [PROGRAM]):
                    updates.append(update)

        await stub.request_task
        self.assertEqual([item.WhichOneof("update_oneof") for item in updates], ["ping", "slot"])
        self.assertEqual(stub.initial_request.commitment, geyser_pb2.CONFIRMED)
        self.assertEqual(stub.ping_request.ping.id, 1)
        self.assertIn(("x-token", "test-token"), stub.metadata)
        self.assertTrue(stub.call.cancelled)
        self.assertTrue(channel.closed)


class YellowstoneTransactionConversionTests(unittest.TestCase):
    def make_info(self):
        signature = bytes([7]) * 64
        owner = bytes([8]) * 32
        loaded_writable = bytes([9]) * 32
        loaded_readonly = bytes([10]) * 32
        info = geyser_pb2.SubscribeUpdateTransactionInfo()
        info.signature = signature
        info.transaction.signatures.append(signature)
        message = info.transaction.message
        message.header.num_required_signatures = 1
        message.header.num_readonly_signed_accounts = 0
        message.header.num_readonly_unsigned_accounts = 1
        message.account_keys.extend([owner, bytes([11]) * 32])
        message.recent_blockhash = bytes([12]) * 32
        lookup = message.address_table_lookups.add()
        lookup.account_key = bytes([13]) * 32
        lookup.writable_indexes = bytes([0])
        lookup.readonly_indexes = bytes([1])
        instruction = message.instructions.add()
        instruction.program_id_index = 1
        instruction.accounts = bytes([0, 1, 2])
        instruction.data = bytes([1, 2, 3])
        meta = info.meta
        meta.fee = 5000
        meta.pre_balances.extend([100000, 0, 0, 0])
        meta.post_balances.extend([95000, 0, 0, 0])
        meta.log_messages.extend([
            f"Program {PROGRAM} invoke [1]",
            "Program log: Instruction: Buy",
            f"Program {PROGRAM} success",
        ])
        inner_group = meta.inner_instructions.add()
        inner_group.index = 0
        inner = inner_group.instructions.add()
        inner.program_id_index = 1
        inner.accounts = bytes([0, 2])
        inner.data = bytes([4, 5])
        inner.stack_height = 2
        pre = meta.pre_token_balances.add()
        pre.account_index = 0
        pre.mint = "Mint111111111111111111111111111111111111111"
        pre.owner = b58encode(owner)
        pre.program_id = PROGRAM
        pre.ui_token_amount.amount = "100"
        pre.ui_token_amount.decimals = 6
        post = meta.post_token_balances.add()
        post.account_index = 0
        post.mint = pre.mint
        post.owner = pre.owner
        post.program_id = PROGRAM
        post.ui_token_amount.amount = "125"
        post.ui_token_amount.decimals = 6
        meta.loaded_writable_addresses.append(loaded_writable)
        meta.loaded_readonly_addresses.append(loaded_readonly)
        return info, signature, owner, loaded_writable, loaded_readonly

    def test_converts_full_transaction_and_balance_evidence(self):
        info, signature, owner, loaded_writable, loaded_readonly = self.make_info()
        result = transaction_to_rpc_json(info, 12345)
        self.assertEqual(result["slot"], 12345)
        self.assertEqual(result["signature"], b58encode(signature))
        self.assertEqual(result["transaction"]["signatures"], [b58encode(signature)])
        message = result["transaction"]["message"]
        self.assertEqual(message["accountKeys"], [b58encode(owner), b58encode(bytes([11]) * 32)])
        self.assertEqual(message["instructions"][0]["accounts"], [0, 1, 2])
        self.assertEqual(message["instructions"][0]["data"], b58encode(bytes([1, 2, 3])))
        self.assertEqual(result["meta"]["fee"], 5000)
        self.assertEqual(result["meta"]["preBalances"], [100000, 0, 0, 0])
        self.assertEqual(result["meta"]["innerInstructions"][0]["instructions"][0]["stackHeight"], 2)
        self.assertEqual(result["meta"]["preTokenBalances"][0]["uiTokenAmount"]["amount"], "100")
        self.assertEqual(result["meta"]["postTokenBalances"][0]["uiTokenAmount"]["amount"], "125")
        self.assertEqual(result["meta"]["loadedAddresses"]["writable"], [b58encode(loaded_writable)])
        self.assertEqual(result["meta"]["loadedAddresses"]["readonly"], [b58encode(loaded_readonly)])
        self.assertNotIn("blockTime", result)

    def test_failed_transaction_error_is_preserved_as_non_null(self):
        info, *_ = self.make_info()
        info.meta.err.err = b"\x01\x02"
        result = transaction_to_rpc_json(info, 12345)
        self.assertEqual(
            result["meta"]["err"]["yellowstone_error_base64"],
            base64.b64encode(b"\x01\x02").decode("ascii"),
        )

    def test_rejects_missing_inner_instruction_metadata(self):
        info, *_ = self.make_info()
        info.meta.inner_instructions_none = True
        with self.assertRaisesRegex(ValueError, "inner_instructions_missing"):
            transaction_to_rpc_json(info, 12345)

    def test_rejects_incomplete_balance_vectors(self):
        info, *_ = self.make_info()
        del info.meta.pre_balances[-1]
        with self.assertRaisesRegex(ValueError, "balance_vector_length_mismatch"):
            transaction_to_rpc_json(info, 12345)

    def test_rejects_loaded_address_count_mismatch(self):
        info, *_ = self.make_info()
        del info.meta.loaded_writable_addresses[-1]
        with self.assertRaisesRegex(ValueError, "loaded_address_count_mismatch"):
            transaction_to_rpc_json(info, 12345)

    def test_incomplete_transaction_keeps_logs_for_http_fallback(self):
        info, signature, *_ = self.make_info()
        info.meta.inner_instructions_none = True
        notification = fallback_notification_from_yellowstone(info, 12345)
        value = notification["params"]["result"]["value"]
        self.assertEqual(value["signature"], b58encode(signature))
        self.assertEqual(value["logs"][1], "Program log: Instruction: Buy")
        self.assertEqual(notification["_transport"], "publicnode_yellowstone_grpc_incomplete_fallback")

    def test_incomplete_fallback_rejects_signature_mismatch(self):
        info, *_ = self.make_info()
        info.signature = bytes([14]) * 64
        with self.assertRaisesRegex(ValueError, "fallback_signature_mismatch"):
            fallback_notification_from_yellowstone(info, 12345)

    def test_rejects_mismatched_signature(self):
        info, *_ = self.make_info()
        info.signature = bytes([13]) * 64
        with self.assertRaisesRegex(ValueError, "signature_mismatch"):
            transaction_to_rpc_json(info, 12345)

    def test_notification_and_program_matching_preserve_transport(self):
        info, *_ = self.make_info()
        transaction = transaction_to_rpc_json(info, 12345)
        transaction["transaction"]["message"]["accountKeys"].append(PROGRAM)
        notification = notification_from_yellowstone(transaction)
        self.assertEqual(notification["_transport"], "publicnode_yellowstone_grpc")
        self.assertEqual(notification["params"]["result"]["context"]["slot"], 12345)
        self.assertEqual(matching_program_ids(transaction, [PROGRAM, OTHER_PROGRAM]), [PROGRAM])

    def test_subscription_requests_confirmed_program_transactions_and_slots(self):
        request = build_subscribe_request([PROGRAM, OTHER_PROGRAM])
        self.assertEqual(request.commitment, geyser_pb2.CONFIRMED)
        tx_filter = request.transactions["pump-programs"]
        self.assertFalse(tx_filter.vote)
        self.assertFalse(tx_filter.failed)
        self.assertEqual(set(tx_filter.account_include), {PROGRAM, OTHER_PROGRAM})
        self.assertTrue(request.slots["confirmed"].filter_by_commitment)

    def test_subscription_rejects_empty_program_list(self):
        with self.assertRaisesRegex(ValueError, "program_ids_required"):
            build_subscribe_request([])


if __name__ == "__main__":
    unittest.main()


class ProcessedSignalCacheTests(unittest.TestCase):
    def test_correlates_only_same_signature_and_slot(self):
        cache = ProcessedSignalCache(capacity=4, ttl_seconds=10)
        cache.record("sig-a", 100, 4, now=1.0)
        self.assertEqual(cache.match_confirmed("sig-a", 100, now=1.125), 125.0)
        self.assertIsNone(cache.match_confirmed("sig-a", 100, now=1.2))

    def test_wrong_slot_or_transaction_index_is_not_correlated(self):
        cache = ProcessedSignalCache()
        cache.record("sig-a", 100, 4, now=1.0)
        self.assertIsNone(cache.match_confirmed("sig-a", 101, 4, now=1.1))
        cache.record("sig-b", 100, 4, now=1.0)
        self.assertIsNone(cache.match_confirmed("sig-b", 100, 5, now=1.1))

    def test_conflicting_processed_transaction_index_invalidates_correlation(self):
        cache = ProcessedSignalCache()
        cache.record("sig-c", 100, 4, now=1.0)
        cache.record("sig-c", 100, 5, now=1.1)
        self.assertEqual(len(cache), 0)
        # A third processed observation cannot resurrect a poisoned signature.
        cache.record("sig-c", 100, 4, now=1.2)
        self.assertEqual(len(cache), 0)
        self.assertIsNone(cache.match_confirmed("sig-c", 100, 4, now=1.3))
        self.assertIsNone(cache.match_confirmed("sig-c", 100, 5, now=1.3))
        # The tombstone expires with the bounded correlation TTL.
        cache.record("sig-c", 100, 4, now=32.0)
        self.assertEqual(len(cache), 1)

    def test_conflict_tombstone_capacity_disables_correlation_until_ttl(self):
        cache = ProcessedSignalCache(capacity=1, ttl_seconds=30)
        cache.record("sig-a", 100, 1, now=1.0)
        cache.record("sig-a", 100, 2, now=1.1)
        cache.record("sig-b", 100, 1, now=1.2)
        cache.record("sig-b", 100, 2, now=1.3)
        self.assertEqual(len(cache), 0)
        cache.record("sig-c", 100, 1, now=1.4)
        self.assertIsNone(cache.match_confirmed("sig-c", 100, 1, now=1.5))
        cache.record("sig-c", 100, 1, now=32.0)
        self.assertEqual(len(cache), 1)

    def test_cache_is_bounded_and_expires(self):
        cache = ProcessedSignalCache(capacity=2, ttl_seconds=2)
        cache.record("a", 1, 0, now=1.0)
        cache.record("b", 2, 0, now=1.1)
        cache.record("c", 3, 0, now=1.2)
        self.assertEqual(len(cache), 2)
        self.assertIsNone(cache.match_confirmed("a", 1, now=1.3))
        self.assertIsNone(cache.match_confirmed("b", 2, now=4.0))
        self.assertEqual(len(cache), 0)

    def test_rejects_invalid_signal_fields(self):
        cache = ProcessedSignalCache()
        with self.assertRaisesRegex(ValueError, "signature_invalid"):
            cache.record("", 1, 0)
        with self.assertRaisesRegex(ValueError, "slot_invalid"):
            cache.record("sig", 0, 0)
