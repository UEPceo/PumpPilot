import base64
import unittest
from unittest.mock import AsyncMock, patch

from solders.pubkey import Pubkey

from collector.pumpfun_curve_quotes import (
    BONDING_CURVE_DISCRIMINATOR, DECISION_QUOTE_MIN_ATTEMPT_AGE_SECONDS,
    HOT_QUOTE_DUE_OVERRIDE_SECONDS, HOT_QUOTE_REFRESH_SECONDS,
    HOT_QUOTE_RETRY_BASE_SECONDS, HOT_QUOTE_RETRY_MAX_SECONDS,
    PUMP_PROGRAM_ID,
    CurveState, curve_authorization_failure, decode_curve_account, derive_bonding_curve,
    CURVE_QUOTE_CANDIDATE_SQL,
    quote_curve_round_trip, _record_quote_poll_result, _rpc_curve,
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
        derive_bonding_curve.cache_clear()
        address = derive_bonding_curve(MINT)
        self.assertEqual(len(address), 44)
        self.assertEqual(derive_bonding_curve(MINT), address)
        self.assertEqual(derive_bonding_curve.cache_info().hits, 1)
        self.assertEqual(derive_bonding_curve.cache_info().maxsize, 16_384)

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
        wait.assert_awaited_once_with("helius", priority="background", caller="curve_quotes", aged=False, deadline_seconds=45.0)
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


class CurveQuoteCandidatePriorityTests(unittest.TestCase):
    def test_mature_awaiting_tiers_before_young_awaiting(self):
        sql = CURVE_QUOTE_CANDIDATE_SQL
        self.assertIn("c.candidate_state='awaiting_engine_input' THEN 0", sql)
        self.assertIn("l.completeness='complete'", sql)
        # Batch 27 near-gate (1) sits behind hot (0); then mature
        # complete (2) > mature partial (3) > young complete (4) >
        # young partial (5): a young partial must not be quoted
        # ahead of a mature partial launch repair can turn into
        # the router's tier-0 intersection.
        self.assertIn("c.candles_1m_count>=35", sql)
        self.assertIn("COALESCE(c.unique_buyers_5m,0)>=20", sql)
        self.assertLess(sql.index(") THEN 2"), sql.index(") THEN 3"))
        self.assertLess(sql.index(") THEN 3"),
                        sql.index("l.created_at IS NOT NULL THEN 4"))
        self.assertIn("c.candidate_state='awaiting_evidence' THEN 5", sql)
        self.assertIn("ELSE 6 END", sql)

    def test_hot_mint_due_override_requotes_before_120s_bound(self):
        # A pre-promotion non-hot schedule stored next_attempt_at
        # +180 s; hot mints are due again 100 s after the last
        # attempt (2026-12-19, was 75) so the fresh quote lands
        # inside the 120 s envelope freshness bound without racing
        # the decision endpoint, whose minimum attempt age stays
        # 75 s: the endpoint owns the 75-100 s window exclusively.
        self.assertEqual(HOT_QUOTE_DUE_OVERRIDE_SECONDS, 100)
        self.assertLess(HOT_QUOTE_DUE_OVERRIDE_SECONDS, 120)
        self.assertEqual(DECISION_QUOTE_MIN_ATTEMPT_AGE_SECONDS, 75)
        self.assertLess(DECISION_QUOTE_MIN_ATTEMPT_AGE_SECONDS,
                        HOT_QUOTE_DUE_OVERRIDE_SECONDS)
        # Hot refresh 105 s, inside the 120 s component bound;
        # failure retries unchanged (15/60).
        self.assertEqual(HOT_QUOTE_REFRESH_SECONDS, 105)
        self.assertLess(HOT_QUOTE_REFRESH_SECONDS, 120)
        self.assertEqual(HOT_QUOTE_RETRY_BASE_SECONDS, 15)
        self.assertEqual(HOT_QUOTE_RETRY_MAX_SECONDS, 60)
        sql = CURVE_QUOTE_CANDIDATE_SQL
        self.assertIn("p.next_attempt_at<=now()", sql)
        self.assertIn(
            "AND p.last_attempt_source IS DISTINCT FROM 'decision_endpoint'\n"
            "              AND p.last_attempt_at\n"
            "                    <= now()-interval '100 seconds')", sql)
        # Source-aware: a decision-endpoint attempt is not re-spent
        # by the poller override, and a live claim excludes the mint.
        self.assertIn("p.claim_expires_at IS NULL", sql)


class HotQuoteRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_hot_failure_retries_from_15_seconds(self):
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
        await _record_quote_poll_result(
            pool, MINT, "rpc_http_429", hot=True)
        self.assertEqual(HOT_QUOTE_RETRY_BASE_SECONDS, 15)
        self.assertEqual(pool.conn.args[3], 15)
        self.assertEqual(pool.conn.args[4], 60)
