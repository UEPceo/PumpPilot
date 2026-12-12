#!/usr/bin/env python3
"""Read-only loopback HTTP view of the latest sanitized PAPER supervisor report."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import os

REPORT = Path(os.environ.get("PUMPPILOT_SUPERVISOR_REPORT", "/var/lib/pumppilot-supervisor/latest.txt"))
MAX_BYTES = 2 * 1024 * 1024

class Handler(BaseHTTPRequestHandler):
    server_version = "PumpPilotReadOnly/1.0"
    def do_GET(self):
        if self.path == "/healthz":
            body = b'{"status":"ok","mode":"read_only"}\n'
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path != "/latest.txt":
            self.send_error(404)
            return
        try:
            if REPORT.stat().st_size > MAX_BYTES:
                self.send_error(413)
                return
            body = REPORT.read_bytes()
        except FileNotFoundError:
            self.send_error(404, "report_not_generated")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)
    def do_HEAD(self):
        if self.path != "/latest.txt":
            self.send_error(404)
            return
        try:
            size = REPORT.stat().st_size
        except FileNotFoundError:
            self.send_error(404)
            return
        if size > MAX_BYTES:
            self.send_error(413)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(size))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
    def log_message(self, fmt, *args):
        # Do not log request paths or report contents.
        return

if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", 8765), Handler).serve_forever()
