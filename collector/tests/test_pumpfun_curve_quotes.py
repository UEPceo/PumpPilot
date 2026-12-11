import base64
import unittest
from unittest.mock import AsyncMock, patch

from solders.pubkey import Pubkey

from collector.pumpfun_curve_quotes import (
    BONDING_CURVE_DISCRIMINATOR, PUMP_PROGRAM_ID,
    CurveState, curve_authorization_failure, decode_curve_account, derive_bonding_curve,
    quote_curve_round_trip, quote_curve_net_round_trip, _record_quote_poll_result, _rpc_curve,
)

MINT = "So11111111111111111111111111111111111111112"


def account_bytes(*, complete=0, quote_mint=None):
    raw = bytearray(BONDING_CURVE_DISCRIMINATOR)
    for value in (1_000_000_000_000, 30_000_000_000, 800_000_000_000,
                  1_000_000_000, 1_000_000_000_000_000):
        raw.extend(value.to_bytes(8, "little"))
    raw.append(complete)
    raw.extend(bytes(Pubkey.default()))
    if quote_mint is not None:
        raw.extend(bytes([0, 0]))
        raw.extend(bytes(Pubkey.from_string(quote_mint)))
    return bytes(raw)


class PumpFunCurveQuoteTests(unittest.TestCase):
    def test_derives_curve_pda(self):
        address = derive_bonding_curve(MINT)
        self.assertEqual(len(address), 44)

    def test_decodes_legacy_sol_curve_layout(self):
        raw = account_bytes()
        state = decode_curve_account(MINT, "Curve111", 123, PUMP_PROGRAM_ID,
                                     base64.b64encode(raw).decode())
        self.assertEqual(state.slot, 123)
        self.assertIsNone(state.quote_mint)
        self.assertFalse(state.complete)
        self.assertEqual(state.virtual_quote_reserves, 30_000_000_000)

    def test_computes_gross_buy_and_sell_quote(self):
        state = CurveState(MINT, "Curve111", 123, 1_000_000_000_000,
                           30_000_000_000, 800_000_000_000, 1_000_000_000,
                           1_000_000_000_000_000, False, str(Pubkey.default()), None)
        quote = quote_curve_round_trip(state, 100_000_000)
        self.assertGreater(quote["buy_tokens_raw_gross"], 0)
        self.assertGreater(quote["sell_quote_lamports_gross"], 0)
        self.assertGreater(float(quote["buy_impact_pct_gross"]), 0)
        self.assertIn("round_trip_gross_return_pct", quote)
        self.assertLessEqual(abs(float(quote["round_trip_gross_return_pct"])), 0.00001)


    def test_net_quote_does_not_assume_network_fees_without_transaction_evidence(self):
        from types import SimpleNamespace
        state = CurveState(MINT, "Curve111", 123, 1_000_000_000_000,
                           30_000_000_000, 800_000_000_000, 1_000_000_000,
                           1_000_000_000_000_000, False, str(Pubkey.default()), None)
        schedule = SimpleNamespace(
            token_transfer_fee_complete=True, source_slot=123, observed_slot=123,
            max_slot_age=2, block0_fee_bps=0, fee_epoch=None,
        )
        rates = SimpleNamespace(protocol_fee_bps=0, creator_fee_bps=0, lp_fee_bps=0)
        quote = quote_curve_net_round_trip(
            state, 100_000_000, (schedule, rates, {"token_transfer_fee_config": None}),
        )
        self.assertIsNone(quote["chain_costs"]["buy_network_fee_lamports"])
        self.assertIsNone(quote["chain_costs"]["sell_network_fee_lamports"])
        self.assertFalse(quote["chain_costs"]["execution_costs_complete"])
        self.assertIsNone(quote["chain_costs"]["all_in_net_pnl_lamports"])
        self.assertEqual(
            quote["chain_costs"]["network_fee_assumption"],
            "unobserved_requires_exact_transaction_fee",
        )

    def test_rejects_graduated_and_non_sol_curve(self):
        state = CurveState(MINT, "Curve111", 123, 1_000_000, 30_000, 800_000,
                           1_000, 1_000_000, True, str(Pubkey.default()), None)
        with self.assertRaisesRegex(ValueError, "graduated"):
            quote_curve_round_trip(state, 1_000)
        non_sol = CurveState(MINT, "Curve111", 123, 1_000_000, 30_000, 800_000,
                             1_000, 1_000_000, False, str(Pubkey.default()), "SomeMint")
        with self.assertRaisesRegex(ValueError, "non_sol"):
            quote_curve_round_trip(non_sol, 1_000)

    def test_rejects_wrong_owner_or_discriminator(self):
        raw = account_bytes()
        encoded = base64.b64encode(raw).decode()
        with self.assertRaisesRegex(ValueError, "owner"):
            decode_curve_account(MINT, "Curve111", 1, "WrongOwner", encoded)
        with self.assertRaisesRegex(ValueError, "layout"):
            decode_curve_account(MINT, "Curve111", 1, PUMP_PROGRAM_ID,
                                 base64.b64encode(b"bad").decode())


class PumpQuotePollSchedulerTests(unittest.IsolatedAsyncioTestCase):
    async def test_rpc_curve_uses_shared_rate_limiter_and_records_429(self):
        class Response:
            status = 429
            headers = {"Retry-After": "3"}
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
        class Session:
            def post(self, *args, **kwargs): return Response()

        with patch("collector.pumpfun_curve_quotes.wait_for_provider_slot", new=AsyncMock()) as wait, \
             patch("collector.pumpfun_curve_quotes.record_provider_rate_limit") as record:
            with self.assertRaisesRegex(RuntimeError, "pump_curve_rpc_transient_http_429"):
                await _rpc_curve(Session(), "helius", "https://rpc.example", "", MINT)
        wait.assert_awaited_once_with("helius", priority="background")
        record.assert_called_once_with("helius", "3")

    async def test_rate_limit_failure_uses_durable_backoff(self):
        class Connection:
            def __init__(self):
                self.query = None
                self.args = None
            async def execute(self, query, *args):
                self.query, self.args = query, args
        class Acquire:
            def __init__(self, conn):
                self.conn = conn
            async def __aenter__(self):
                return self.conn
            async def __aexit__(self, *args):
                return False
        class Pool:
            def __init__(self):
                self.conn = Connection()
            def acquire(self):
                return Acquire(self.conn)

        pool = Pool()
        await _record_quote_poll_result(pool, MINT, "rpc_http_429")
        self.assertIn("pump_quote_poll_state", pool.conn.query)
        self.assertIn("next_attempt_at", pool.conn.query)
        self.assertEqual(pool.conn.args[0:2], (MINT, "rpc_http_429"))
        self.assertEqual(pool.conn.args[3], 300)
        self.assertEqual(pool.conn.args[4], 1800)

    async def test_success_resets_failures_and_uses_refresh_interval(self):
        class Connection:
            async def execute(self, query, *args):
                self.query, self.args = query, args
        class Acquire:
            def __init__(self, conn):
                self.conn = conn
            async def __aenter__(self):
                return self.conn
            async def __aexit__(self, *args):
                return False
        class Pool:
            def __init__(self):
                self.conn = Connection()
            def acquire(self):
                return Acquire(self.conn)

        pool = Pool()
        await _record_quote_poll_result(pool, MINT, "ok")
        self.assertIn("consecutive_failures=CASE WHEN $2=\'ok\' THEN 0", pool.conn.query)
        self.assertEqual(pool.conn.args[1], "ok")
        self.assertEqual(pool.conn.args[2], 180)


class CurveAuthorizationTests(unittest.TestCase):
    def test_http_403_is_a_named_fail_closed_reason(self):
        self.assertEqual(
            curve_authorization_failure(403),
            "pump_curve_rpc_http_403_forbidden",
        )
        self.assertEqual(curve_authorization_failure(401), "pump_curve_rpc_http_401_forbidden")
        self.assertIsNone(curve_authorization_failure(429))
        self.assertIsNone(curve_authorization_failure(200))


if __name__ == "__main__":
    unittest.main()
