import unittest

from collector.api import _json_value


class CandidateQueueJsonWireTests(unittest.TestCase):
    def test_asyncpg_jsonb_object_string_is_returned_as_native_object(self):
        value = _json_value('{"source":"collector_preselection_only","onchain_graph":{"edge_count":2}}')
        self.assertIsInstance(value, dict)
        self.assertEqual(value["onchain_graph"]["edge_count"], 2)

    def test_asyncpg_jsonb_array_string_is_returned_as_native_array(self):
        value = _json_value('["missing_authority","missing_holders"]')
        self.assertEqual(value, ["missing_authority", "missing_holders"])

    def test_non_json_text_is_preserved_without_inventing_structure(self):
        self.assertEqual(_json_value("not-json"), "not-json")


if __name__ == "__main__":
    unittest.main()
