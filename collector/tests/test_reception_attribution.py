"""Batch 61 (2026-12-28): reception-time mint attribution tests.

The attribution index exists to steer one claim phase; these
tests pin the parser against the event layouts measured on
production payloads (pool at byte 120 of Buy/Sell events,
base/quote/pool at 50/82/173 of CreatePool events, events counted
only while the AMM program tops the invocation stack), the claim
SQL's gates (identical to the other phases), and the worker
wiring (phase order, unpaused-only, budget carved out of the
general claim).
"""

from __future__ import annotations

import base64
import inspect
import unittest
from datetime import datetime, timezone

from solders.pubkey import Pubkey

from collector import reception_attribution as ra
from collector import worker

AMM = ra.PUMPSWAP_PROGRAM_ID
OTHER_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"

POOL = Pubkey.from_bytes(bytes(range(32)))
POOL_B = Pubkey.from_bytes(bytes(range(32, 64)))
BASE = Pubkey.from_bytes(bytes([7] * 32))
# Wrapped SOL, the canonical PumpSwap quote mint: the decoder's
# mint resolver fails closed when neither side is a known quote
# asset, so a synthetic non-quote "quote" would resolve to None
# by design.
QUOTE = Pubkey.from_string("So11111111111111111111111111111111111111112")
USER = Pubkey.from_bytes(bytes([3] * 32))


def _b64(payload: bytes) -> str:
    return base64.b64encode(payload).decode()


def _event(discriminator: bytes, size: int,
           fields: dict[int, Pubkey]) -> str:
    payload = bytearray(size)
    payload[:8] = discriminator
    for offset, key in fields.items():
        payload[offset:offset + 32] = bytes(key)
    return _b64(bytes(payload))


def buy_data(pool: Pubkey = POOL) -> str:
    return _event(ra.BUY_EVENT_DISCRIMINATOR, 184, {120: pool, 152: USER})


def sell_data(pool: Pubkey = POOL) -> str:
    return _event(ra.SELL_EVENT_DISCRIMINATOR, 184, {120: pool, 152: USER})


def create_pool_data() -> str:
    return _event(ra.CREATE_POOL_EVENT_DISCRIMINATOR, 205,
                  {50: BASE, 82: QUOTE, 173: POOL})


def amm_logs(*data_lines: str) -> list[str]:
    logs = [f"Program {AMM} invoke [1]"]
    logs += [f"Program data: {d}" for d in data_lines]
    logs += [f"Program {AMM} success"]
    return logs


def payload_of(logs: list[str]) -> dict:
    return {"params": {"result": {"value": {"logs": logs}}}}


class ParserTests(unittest.TestCase):

    def test_buy_event_yields_pool_attribution(self) -> None:
        rows = ra.extract_attributions(payload_of(amm_logs(buy_data())))
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["pool_address"], str(POOL))
        self.assertIsNone(row["mint"])
        self.assertIsNone(row["base_mint"])
        self.assertEqual(row["method"], ra.METHOD_TRADE_EVENT_POOL)
        self.assertEqual(row["confidence"], ra.CONFIDENCE_POOL_MAPPED)

    def test_sell_event_yields_pool_attribution(self) -> None:
        rows = ra.extract_attributions(payload_of(amm_logs(sell_data())))
        self.assertEqual([r["pool_address"] for r in rows], [str(POOL)])

    def test_create_pool_event_yields_direct_mints(self) -> None:
        rows = ra.extract_attributions(
            payload_of(amm_logs(create_pool_data())))
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["pool_address"], str(POOL))
        self.assertEqual(row["base_mint"], str(BASE))
        self.assertEqual(row["quote_mint"], str(QUOTE))
        self.assertEqual(row["mint"], str(BASE))
        self.assertEqual(row["method"], ra.METHOD_CREATE_POOL_EVENT)
        self.assertEqual(row["confidence"], ra.CONFIDENCE_DIRECT)

    def test_create_pool_wins_over_trade_for_same_pool(self) -> None:
        rows = ra.extract_attributions(
            payload_of(amm_logs(buy_data(), create_pool_data())))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["method"], ra.METHOD_CREATE_POOL_EVENT)

    def test_distinct_pools_each_get_a_row(self) -> None:
        rows = ra.extract_attributions(
            payload_of(amm_logs(buy_data(), sell_data(POOL_B))))
        self.assertEqual(
            {r["pool_address"] for r in rows}, {str(POOL), str(POOL_B)})

    def test_event_below_another_program_is_ignored(self) -> None:
        # The AMM invoked, then called into another program; the
        # data line emitted while that program tops the stack is
        # not an AMM event even if its bytes look like one.
        logs = [
            f"Program {AMM} invoke [1]",
            f"Program {OTHER_PROGRAM} invoke [2]",
            f"Program data: {buy_data()}",
            f"Program {OTHER_PROGRAM} success",
            f"Program {AMM} success",
        ]
        self.assertEqual(ra.extract_attributions(payload_of(logs)), [])

    def test_event_of_unrelated_invocation_is_ignored(self) -> None:
        logs = [
            f"Program {OTHER_PROGRAM} invoke [1]",
            f"Program data: {buy_data()}",
            f"Program {OTHER_PROGRAM} success",
        ]
        self.assertEqual(ra.extract_attributions(payload_of(logs)), [])

    def test_cpi_amm_event_counts(self) -> None:
        # A router invoking the AMM as CPI: the event is emitted
        # while the AMM tops the stack, so it counts.
        logs = [
            f"Program {OTHER_PROGRAM} invoke [1]",
            f"Program {AMM} invoke [2]",
            f"Program data: {buy_data()}",
            f"Program {AMM} success",
            f"Program {OTHER_PROGRAM} success",
        ]
        rows = ra.extract_attributions(payload_of(logs))
        self.assertEqual([r["pool_address"] for r in rows], [str(POOL)])

    def test_malformed_and_unknown_lines_are_ignored(self) -> None:
        logs = amm_logs(
            "!!!not-base64!!!",
            _b64(b"\x01\x02\x03"),                       # too short
            _event(b"\xde\xad\xbe\xef\x00\x00\x00\x00",   # unknown disc
                   184, {120: POOL}),
            _event(ra.BUY_EVENT_DISCRIMINATOR, 100, {}),  # short buy
        )
        self.assertEqual(ra.extract_attributions(payload_of(logs)), [])

    def test_missing_logs_yield_nothing(self) -> None:
        self.assertEqual(ra.extract_attributions({}), [])
        self.assertEqual(ra.extract_attributions(payload_of([])), [])
        self.assertEqual(
            ra.extract_attributions({"params": {"result": {}}}), [])

    def test_attribution_rows_skip_other_programs(self) -> None:
        rows = ra.attribution_rows(
            provider_id="publicnode", signature="sig", slot=1,
            program_id=OTHER_PROGRAM, payload=payload_of(amm_logs(buy_data())),
            received_at=datetime.now(timezone.utc))
        self.assertEqual(rows, [])

    def test_attribution_rows_tuple_shape(self) -> None:
        received = datetime(2026, 12, 28, tzinfo=timezone.utc)
        rows = ra.attribution_rows(
            provider_id="publicnode", signature="sig", slot=42,
            program_id=AMM, payload=payload_of(amm_logs(create_pool_data())),
            received_at=received)
        self.assertEqual(rows, [(
            "sig", "publicnode", AMM, str(POOL), str(BASE), str(QUOTE),
            str(BASE), ra.METHOD_CREATE_POOL_EVENT, ra.CONFIDENCE_DIRECT,
            42, received)])


class ClaimSqlTests(unittest.TestCase):

    def test_gates_match_the_other_phases(self) -> None:
        for sql in (ra.M3_CLAIM_SQL, ra.M3_CLAIM_SQL_NO_WATCHLIST):
            self.assertIn(
                "r.decode_status IN ('pending','transaction_unavailable')",
                sql)
            self.assertIn("r.retry_exhausted=FALSE", sql)
            self.assertIn("r.decode_attempts < 20", sql)
            self.assertIn(
                "LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))",
                sql)
            self.assertIn("FOR UPDATE OF r SKIP LOCKED", sql)
            self.assertIn("NOT (r.id = ANY($8::bigint[]))", sql)
            self.assertIn("NOT (r.signature = ANY($9::text[]))", sql)

    def test_resolution_is_attribution_driven_and_lateral(self) -> None:
        for sql in (ra.M3_CLAIM_SQL, ra.M3_CLAIM_SQL_NO_WATCHLIST):
            self.assertIn("collector_reception_attributions", sql)
            self.assertIn("CROSS JOIN LATERAL", sql)
            self.assertIn("COALESCE(ra.mint, pm.token_mint)", sql)
            # The universe gate reads the mint's own fresh snapshot
            # volume, never the attribution row.
            self.assertIn("(SELECT s.volume_h1_usd", sql)
            self.assertIn(">= $5", sql)

    def test_watchlist_variant_only_difference(self) -> None:
        self.assertIn("paper_graduated_watchlist", ra.M3_CLAIM_SQL)
        self.assertIn("left_at IS NULL", ra.M3_CLAIM_SQL)
        self.assertNotIn("paper_graduated_watchlist",
                         ra.M3_CLAIM_SQL_NO_WATCHLIST)


class WorkerWiringTests(unittest.TestCase):

    def test_claim_sizing_constants(self) -> None:
        self.assertTrue(1 <= worker.M3_CLAIM_BATCH <= 50)
        self.assertTrue(60 <= worker.M3_CLAIM_WINDOW_SECONDS <= 3600)
        self.assertTrue(100 <= worker.M3_CLAIM_PREFILTER <= 5000)
        self.assertTrue(
            12 <= worker.RECEPTION_ATTRIBUTION_RETENTION_HOURS <= 168)
        worker.validate_pending_retry_config()

    def test_phase_order_and_budget_carve(self) -> None:
        source = inspect.getsource(worker.reprocess_pending)
        fresh_at = source.find("FRESH_CREATE_CLAIM_SQL")
        m3_at = source.find("M3_CLAIM_SQL")
        general_at = source.find("PENDING_RETRY_CLAIM_SQL")
        self.assertTrue(0 < fresh_at < m3_at < general_at)
        # The phase itself is yield-exempt (production's live
        # queue is permanently saturated); in unpaused cycles the
        # general claim spends what the M3 phase left of the
        # shared budget.
        self.assertIn("if m3_claim_enabled():", source)
        self.assertIn("retry_batch_limit >= PENDING_RETRY_BATCH_SIZE",
                      source)
        self.assertIn("general_claim_limit = max(", source)
        self.assertIn("retry_batch_limit - m3_claimed", source)
        self.assertIn("general_claim_limit, list(providers.keys())",
                      source)

    def test_reception_hooks_present(self) -> None:
        batch_source = inspect.getsource(
            worker.FeedPersistenceHub._persist_log_batch)
        self.assertIn("_persist_reception_attributions(rows)",
                      batch_source)
        item_source = inspect.getsource(
            worker.FeedPersistenceHub._persist_log_item)
        self.assertIn("reception_attribution_rows(", item_source)
        helper_source = inspect.getsource(
            worker.FeedPersistenceHub._persist_reception_attributions)
        self.assertIn("persist_attribution_rows", helper_source)
        # The hook must never fail intake: it swallows its own
        # persistence errors.
        self.assertIn("except Exception", helper_source)


if __name__ == "__main__":
    unittest.main()
