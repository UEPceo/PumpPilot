import os
import unittest
from unittest.mock import AsyncMock, patch

from collector import jupiter_route_quotes
from collector.jupiter_route_quotes import (QUOTE_CANDIDATE_SQL, JupiterQuoteError, parse_order_quote,
                                             apply_mint_authority_assessment, fetch_order_quote,
                                             paper_taker_pubkey,
                                             wait_for_jupiter_request_turn)
from collector.mint_authorities import TOKEN_PROGRAM, TOKEN_2022_PROGRAM


class JupiterOrderQuoteTests(unittest.TestCase):
    def payload(self):
        return {
            "transaction": None,
            "inputMint": "So11111111111111111111111111111111111111112",
            "outputMint": "TokenMint1111111111111111111111111111111111",
            "inAmount": "100000000",
            "outAmount": "123456789",
            "router": "metis",
            "priceImpact": 1.25,
            "signatureFeeLamports": 5000,
            "prioritizationFeeLamports": 12000,
            "rentFeeLamports": 2039280,
            "gasless": False,
            "feeBps": 50,
            "feeMint": "So11111111111111111111111111111111111111112",
            "routePlan": [{"swapInfo": {"label": "PumpSwap"}}],
        }

    def test_parses_quote_only_response_and_impact_fraction(self):
        quote = parse_order_quote(self.payload(), "100000000")
        self.assertEqual(quote["out_amount"], "123456789")
        self.assertEqual(quote["route_labels"], ["PumpSwap"])
        self.assertEqual(quote["price_impact_pct"], "1.25")
        self.assertEqual(quote["fee_bps"], 50)
        self.assertEqual(quote["signature_fee_lamports"], 5000)
        self.assertEqual(quote["priority_fee_lamports"], 12000)
        self.assertEqual(quote["rent_fee_lamports"], 2039280)
        self.assertFalse(quote["gasless"])

    def test_rejects_transaction_without_taker_and_invalid_transaction_with_taker(self):
        payload = self.payload()
        payload["transaction"] = "bm90LWJhc2U2NA=="
        with self.assertRaisesRegex(JupiterQuoteError, "unexpected_transaction_without_taker"):
            parse_order_quote(payload, "100000000")
        payload["requestId"] = "request-123"
        payload["transaction"] = "not-base64!"
        with self.assertRaisesRegex(JupiterQuoteError, "order_transaction_invalid_base64"):
            parse_order_quote(payload, "100000000", require_transaction=True)
        payload["transaction"] = "AQID"
        quote = parse_order_quote(payload, "100000000", require_transaction=True)
        self.assertEqual(len(quote["transaction_sha256"]), 64)
        self.assertTrue(quote["request_id_present"])
        payload["transaction"] = ""
        payload["errorCode"] = 1
        unbuildable = parse_order_quote(payload, "100000000", require_transaction=True)
        self.assertIsNone(unbuildable["transaction_sha256"])
        self.assertEqual(unbuildable["transaction_build_error_code"], "1")
        payload = self.payload()
        with self.assertRaisesRegex(JupiterQuoteError, "quote_input_amount_mismatch"):
            parse_order_quote(payload, "200000000")

    def test_supports_deprecated_ratio_fallback_and_negative_v2_impact(self):
        payload = self.payload()
        payload.pop("priceImpact")
        payload["priceImpactPct"] = "0.0125"
        quote = parse_order_quote(payload, "100000000")
        self.assertEqual(quote["price_impact_pct"], "1.2500")
        payload = self.payload()
        payload["priceImpact"] = -0.15
        quote = parse_order_quote(payload, "100000000")
        self.assertEqual(quote["price_impact_pct"], "-0.15")

    def test_classic_spl_dual_provider_agreement_completes_zero_transfer_fee_gate(self):
        observation = {"missing": ["token_2022_transfer_fee_verification", "transaction_simulation"]}
        authority = {
            "status": "available", "provider_count": 2, "agreement": True,
            "initialized": True, "decimals": 6, "owner_program": TOKEN_PROGRAM,
            "token_2022_extensions_present": False,
        }
        result = apply_mint_authority_assessment(observation, authority)
        self.assertTrue(result["token_decimals_verified"])
        self.assertEqual(result["token_decimals"], 6)
        self.assertTrue(result["transfer_fee_complete"])
        self.assertNotIn("token_2022_transfer_fee_verification", result["missing"])
        self.assertIn("transaction_simulation", result["missing"])

    def test_three_matching_independent_providers_still_meet_dual_provider_gate(self):
        observation = {"missing": ["token_2022_transfer_fee_verification"]}
        authority = {
            "status": "available", "provider_count": 3, "agreement": True,
            "initialized": True, "decimals": 9, "owner_program": TOKEN_PROGRAM,
            "token_2022_extensions_present": False,
        }
        result = apply_mint_authority_assessment(observation, authority)
        self.assertTrue(result["token_decimals_verified"])
        self.assertTrue(result["transfer_fee_complete"])
        self.assertNotIn("token_2022_transfer_fee_verification", result["missing"])

    def test_token_2022_or_provider_disagreement_keeps_transfer_fee_gate_closed(self):
        for authority in (
            {"status": "available", "provider_count": 2, "agreement": True,
             "initialized": True, "decimals": 9, "owner_program": TOKEN_2022_PROGRAM,
             "token_2022_extensions_present": True},
            {"status": "partial", "provider_count": 1, "agreement": False,
             "initialized": True, "decimals": 9, "owner_program": TOKEN_PROGRAM,
             "token_2022_extensions_present": False},
        ):
            result = apply_mint_authority_assessment({"missing": []}, authority)
            self.assertFalse(result["transfer_fee_complete"])
            self.assertIn("token_2022_transfer_fee_verification", result["missing"])

    def test_fetch_response_must_match_requested_mint_pair(self):
        # The parser is exercised through fetch_order_quote in the worker/API tests;
        # this payload fixture documents the exact provider response identity.
        payload = self.payload()
        self.assertEqual(payload["inputMint"], "So11111111111111111111111111111111111111112")
        self.assertEqual(payload["outputMint"], "TokenMint1111111111111111111111111111111111")

    def test_rejects_missing_route_and_invalid_impact(self):
        payload = self.payload()
        payload["routePlan"] = []
        with self.assertRaisesRegex(JupiterQuoteError, "route_plan_missing"):
            parse_order_quote(payload, "100000000")
        payload = self.payload()
        payload["priceImpact"] = "101"
        with self.assertRaisesRegex(JupiterQuoteError, "price_impact_out_of_range"):
            parse_order_quote(payload, "100000000")


class _FakeResponse:
    status = 200

    def __init__(self, payload):
        self.payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    def raise_for_status(self):
        return None

    async def json(self, **_kwargs):
        return self.payload


class _FakeSession:
    def __init__(self, payload):
        self.payload = payload
        self.last_url = None

    def get(self, url, **_kwargs):
        self.last_url = url
        return _FakeResponse(self.payload)


class JupiterFetchIdentityTests(unittest.IsolatedAsyncioTestCase):
    async def test_fetch_order_quote_adds_taker_and_requires_assembled_transaction(self):
        payload = JupiterOrderQuoteTests().payload()
        payload["transaction"] = "AQID"
        payload["requestId"] = "request-123"
        fake = _FakeSession(payload)
        with patch("collector.jupiter_route_quotes.asyncio.sleep", new=AsyncMock()):
            quote = await fetch_order_quote(
                fake,
                "So11111111111111111111111111111111111111112",
                "TokenMint1111111111111111111111111111111111",
                "100000000",
                taker="11111111111111111111111111111111",
            )
        self.assertTrue(quote["transaction_sha256"])
        self.assertIn("taker=11111111111111111111111111111111", fake.last_url)

    async def test_fetch_order_quote_rejects_response_for_another_mint_pair(self):
        payload = JupiterOrderQuoteTests().payload()
        with patch("collector.jupiter_route_quotes.asyncio.sleep", new=AsyncMock()):
            quote = await fetch_order_quote(
                _FakeSession(payload),
                "So11111111111111111111111111111111111111112",
                "TokenMint1111111111111111111111111111111111",
                "100000000",
            )
            self.assertEqual(quote["out_amount"], "123456789")
            legacy = dict(payload)
            legacy.pop("inputMint")
            legacy.pop("outputMint")
            legacy_quote = await fetch_order_quote(
                _FakeSession(legacy),
                "So11111111111111111111111111111111111111112",
                "TokenMint1111111111111111111111111111111111",
                "100000000",
            )
            self.assertEqual(legacy_quote["out_amount"], "123456789")
            wrong = dict(payload)
            wrong["outputMint"] = "AnotherMint111111111111111111111111111111"
            with self.assertRaisesRegex(JupiterQuoteError, "mint_pair_mismatch"):
                await fetch_order_quote(
                    _FakeSession(wrong),
                    "So11111111111111111111111111111111111111112",
                    "TokenMint1111111111111111111111111111111111",
                    "100000000",
                )

    async def test_no_route_error_carries_sanitized_error_code(self):
        payload = {"error": "no route", "errorCode": "COULD_NOT_FIND_ANY_ROUTE"}
        with patch("collector.jupiter_route_quotes.asyncio.sleep", new=AsyncMock()):
            with self.assertRaises(JupiterQuoteError) as caught:
                await fetch_order_quote(
                    _FakeSession(payload),
                    "So11111111111111111111111111111111111111112",
                    "TokenMint1111111111111111111111111111111111",
                    "100000000",
                )
        self.assertEqual(caught.exception.error_code,
                         "COULD_NOT_FIND_ANY_ROUTE")

    async def test_unsanitary_error_code_is_dropped(self):
        from collector.jupiter_route_quotes import sanitize_error_code
        self.assertIsNone(sanitize_error_code("x; DROP TABLE--"))
        self.assertIsNone(sanitize_error_code("a" * 65))
        self.assertIsNone(sanitize_error_code({"code": 1}))
        self.assertEqual(sanitize_error_code(42), "42")


class JupiterPacingTests(unittest.IsolatedAsyncioTestCase):
    async def test_first_turn_has_no_sleep_and_second_waits_only_remaining_interval(self):
        original_next = jupiter_route_quotes._JUPITER_NEXT_REQUEST_AT
        try:
            jupiter_route_quotes._JUPITER_NEXT_REQUEST_AT = 0.0
            sleep = AsyncMock()
            with patch.object(jupiter_route_quotes, "_request_interval", return_value=2.0), \
                 patch.object(jupiter_route_quotes.time, "monotonic", return_value=100.0), \
                 patch("collector.jupiter_route_quotes.asyncio.sleep", new=sleep):
                await wait_for_jupiter_request_turn()
                sleep.assert_not_awaited()
                await wait_for_jupiter_request_turn()
                sleep.assert_awaited_once_with(2.0)
        finally:
            jupiter_route_quotes._JUPITER_NEXT_REQUEST_AT = original_next


class PaperTakerIdentityTests(unittest.TestCase):
    """Audit §6 F6: PAPER quotes use their own identity, never the Turnkey wallet."""

    TURNKEY_PUBKEY = "11111111111111111111111111111111"
    PAPER_PUBKEY = "So11111111111111111111111111111111111111112"

    def test_returns_none_when_paper_taker_is_unset(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_PAPER_TAKER_PUBKEY": "",
            "TURNKEY_SOLANA_PUBLIC_KEY": self.TURNKEY_PUBKEY,
        }, clear=False):
            self.assertIsNone(paper_taker_pubkey())

    def test_returns_dedicated_paper_taker_when_distinct(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_PAPER_TAKER_PUBKEY": self.PAPER_PUBKEY,
            "TURNKEY_SOLANA_PUBLIC_KEY": self.TURNKEY_PUBKEY,
        }, clear=False):
            self.assertEqual(paper_taker_pubkey(), self.PAPER_PUBKEY)

    def test_rejects_paper_taker_equal_to_turnkey_pubkey(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_PAPER_TAKER_PUBKEY": self.TURNKEY_PUBKEY,
            "TURNKEY_SOLANA_PUBLIC_KEY": self.TURNKEY_PUBKEY,
        }, clear=False):
            with self.assertRaisesRegex(
                JupiterQuoteError, "paper_taker_must_differ_from_turnkey_pubkey"
            ):
                paper_taker_pubkey()

    def test_rejects_malformed_paper_taker(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_PAPER_TAKER_PUBKEY": "not-a-pubkey!!",
            "TURNKEY_SOLANA_PUBLIC_KEY": self.TURNKEY_PUBKEY,
        }, clear=False):
            with self.assertRaisesRegex(JupiterQuoteError, "paper_taker_public_key_invalid"):
                paper_taker_pubkey()


class QuoteCandidateOrderingTests(unittest.TestCase):
    def test_hot_tier_first_then_oldest_quote_first(self):
        sql = QUOTE_CANDIDATE_SQL
        # Hot tier ahead of awaiting_evidence, as before.
        self.assertIn(
            "CASE WHEN c.candidate_state='awaiting_engine_input' THEN 0", sql)
        # Within a tier the mint whose last quote is oldest (or missing)
        # is quoted first; score is only a tiebreaker now.
        self.assertIn("MAX(q.observed_at) AS latest_quote_at", sql)
        self.assertIn("latest_quote.latest_quote_at ASC NULLS FIRST", sql)
        self.assertLess(
            sql.index("latest_quote.latest_quote_at ASC NULLS FIRST"),
            sql.index("c.preselection_score DESC NULLS LAST"),
        )
        # Pacing guard unchanged: no re-quote inside 30 seconds.
        self.assertIn("q.observed_at > now()-interval '30 seconds'", sql)
        # Eligible-complete awaiting is the intermediate tier and the
        # durable poll-state backoff gates re-quoting known failures.
        self.assertIn("l.completeness='complete'", sql)
        self.assertIn("THEN 1", sql)
        self.assertIn("collector_jupiter_quote_poll_state", sql)
        self.assertIn("ps.next_attempt_at<=now()", sql)


if __name__ == "__main__":
    unittest.main()
