from __future__ import annotations

import importlib.util
import subprocess
import tempfile
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
HTTP_SCRIPT = ROOT / "scripts" / "paper-supervisor-http.py"
REPORT_SCRIPT = ROOT / "scripts" / "paper-supervisor-report.sh"


def load_server_module():
    spec = importlib.util.spec_from_file_location("paper_supervisor_http", HTTP_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


class PaperSupervisorHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.report = Path(self.temp.name) / "latest.txt"
        self.report.write_text("PAPER status: paused\n", encoding="utf-8")
        self.module = load_server_module()
        self.module.REPORT = self.report
        self.server = self.module.ThreadingHTTPServer(("127.0.0.1", 0), self.module.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.temp.cleanup()

    def request(self, method, path):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=3)
        conn.request(method, path)
        response = conn.getresponse()
        body = response.read()
        headers = dict(response.getheaders())
        conn.close()
        return response.status, headers, body

    def test_latest_report_is_readable_without_directory_listing(self):
        status, headers, body = self.request("GET", "/latest.txt")
        self.assertEqual(status, 200)
        self.assertIn("PAPER status: paused", body.decode())
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertNotIn("Directory listing", body.decode())

    def test_only_fixed_health_and_report_paths_are_exposed(self):
        self.assertEqual(self.request("GET", "/")[0], 404)
        status, _, body = self.request("GET", "/healthz")
        self.assertEqual(status, 200)
        self.assertIn(b'"mode":"read_only"', body)

    def test_mutating_http_methods_are_not_supported(self):
        self.assertEqual(self.request("POST", "/latest.txt")[0], 501)
        self.assertEqual(self.request("PUT", "/latest.txt")[0], 501)
        self.assertEqual(self.request("DELETE", "/latest.txt")[0], 501)

    def test_report_size_is_bounded(self):
        self.report.write_bytes(b"x" * (2 * 1024 * 1024 + 1))
        self.assertEqual(self.request("GET", "/latest.txt")[0], 413)

    def test_report_generator_has_valid_bash_syntax(self):
        result = subprocess.run(["bash", "-n", str(REPORT_SCRIPT)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
