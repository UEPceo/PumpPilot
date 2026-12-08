import unittest

from collector.api import _matching_mint_authority_evidence


class ApiMintAuthorityQuorumTests(unittest.TestCase):
    def row(self, provider_id, *, supply="1000", slot=100):
        return {
            "provider_id": provider_id, "slot": slot,
            "owner_program": "TokenProgram", "mint_authority": None,
            "freeze_authority": None, "supply_raw": supply, "decimals": 9,
            "initialized": True, "token_2022_extensions_present": False,
        }

    def test_two_matching_sources_override_one_dissenting_source(self):
        result = _matching_mint_authority_evidence([
            self.row("A"), self.row("B", slot=101), self.row("C", supply="2000"),
        ])
        self.assertIsNotNone(result)
        self.assertEqual(result["provider_count"], 2)
        self.assertEqual(set(result["provider_ids"]), {"A", "B"})
        self.assertEqual(result["supply_raw"], "1000")

    def test_unanimous_three_provider_result_is_accepted(self):
        result = _matching_mint_authority_evidence([
            self.row("A"), self.row("B", slot=101), self.row("C", slot=102),
        ])
        self.assertEqual(result["provider_count"], 3)

    def test_one_provider_or_three_way_split_is_rejected(self):
        self.assertIsNone(_matching_mint_authority_evidence([self.row("A")]))
        self.assertIsNone(_matching_mint_authority_evidence([
            self.row("A", supply="1000"), self.row("B", supply="2000"),
            self.row("C", supply="3000"),
        ]))

    def test_matching_pair_with_excessive_slot_gap_is_rejected(self):
        self.assertIsNone(_matching_mint_authority_evidence([
            self.row("A", slot=100), self.row("B", slot=140), self.row("C", supply="2000"),
        ]))


if __name__ == "__main__":
    unittest.main()
