import os
import unittest
from unittest.mock import patch

from collector.database_url_guard import validated_database_url


class DatabaseUrlGuardTests(unittest.TestCase):
    def test_requires_database_url(self):
        for raw in (None, "", "   "):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(RuntimeError, "DATABASE_URL is required"):
                    validated_database_url(raw)

    def test_accepts_compose_postgres_and_loopback(self):
        for url in (
            "postgresql://pumppilot:pumppilot@postgres:5432/pumppilot",
            "postgres://pumppilot:pumppilot@postgres/pumppilot",
            "postgresql://pumppilot:pumppilot@127.0.0.1:5432/pumppilot",
            "postgresql://pumppilot:pumppilot@localhost:5433/pumppilot",
        ):
            with self.subTest(url=url):
                self.assertEqual(validated_database_url(url), url)

    def test_rejects_non_postgres_scheme_and_missing_host(self):
        for url in (
            "mysql://user:pass@postgres:5432/pumppilot",
            "postgresql:///pumppilot",
        ):
            with self.subTest(url=url):
                with self.assertRaises(RuntimeError):
                    validated_database_url(url)

    def test_rejects_compose_postgres_on_wrong_port(self):
        with self.assertRaisesRegex(RuntimeError, "compose_postgres_port_invalid"):
            validated_database_url("postgresql://u:p@postgres:5433/pumppilot")

    def test_rejects_remote_host_by_default(self):
        url = "postgresql://researcher:s3cret@ep-neon-12345.us-east-2.aws.neon.tech:5432/pumppilot"
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("PUMPPILOT_ALLOW_REMOTE_DATABASE", None)
            with self.assertRaisesRegex(RuntimeError, "remote_host_not_allowed") as ctx:
                validated_database_url(url)
        # The URL (and its password) must never appear in the error.
        self.assertNotIn("s3cret", str(ctx.exception))
        self.assertNotIn("neon.tech", str(ctx.exception))

    def test_remote_host_allowed_only_with_explicit_opt_in(self):
        url = "postgresql://researcher:s3cret@ep-neon-12345.us-east-2.aws.neon.tech:5432/pumppilot"
        with patch.dict(os.environ, {"PUMPPILOT_ALLOW_REMOTE_DATABASE": "true"}):
            self.assertEqual(validated_database_url(url), url)
        with patch.dict(os.environ, {"PUMPPILOT_ALLOW_REMOTE_DATABASE": "false"}):
            with self.assertRaises(RuntimeError):
                validated_database_url(url)
        self.assertEqual(validated_database_url(url, allow_remote=True), url)


if __name__ == "__main__":
    unittest.main()
