"""SIGTERM graceful shutdown for the collector worker (audit P2-10).

`docker stop` sends SIGTERM. Python's default SIGTERM action terminates the
process immediately, so without a handler the drain in ``worker.main()``
never runs. These tests cover the handler itself (cancel exactly once) and
the real signal path in a subprocess (SIGTERM cancels the running task and
the process exits cleanly instead of dying on the default action).
"""
from __future__ import annotations

import select
import signal
import subprocess
import sys
import unittest
from pathlib import Path

from collector.worker import _SigtermShutdown, install_sigterm_handler

ROOT = Path(__file__).resolve().parents[2]

_PROBE = (
    "import asyncio\n"
    "from collector.worker import install_sigterm_handler\n"
    "async def _probe():\n"
    "    handler = install_sigterm_handler()\n"
    "    print('installed', handler is not None, flush=True)\n"
    "    try:\n"
    "        await asyncio.sleep(30)\n"
    "    except asyncio.CancelledError:\n"
    "        print('cancelled', handler.requested if handler else None, flush=True)\n"
    "        return\n"
    "asyncio.run(_probe())\n"
)


class _FakeTask:
    def __init__(self) -> None:
        self.cancel_calls = 0

    def cancel(self) -> None:
        self.cancel_calls += 1


class SigtermShutdownTests(unittest.TestCase):
    def test_handler_cancels_task_exactly_once(self):
        task = _FakeTask()
        handler = _SigtermShutdown(task)
        self.assertFalse(handler.requested)
        handler(signal.SIGTERM)
        self.assertTrue(handler.requested)
        self.assertEqual(task.cancel_calls, 1)
        # A second SIGTERM must not interrupt a drain already in progress.
        handler(signal.SIGTERM)
        self.assertEqual(task.cancel_calls, 1)

    def test_install_returns_none_without_running_loop(self):
        self.assertIsNone(install_sigterm_handler())


class SigtermEndToEndTests(unittest.TestCase):
    def test_sigterm_cancels_running_loop_instead_of_killing(self):
        proc = subprocess.Popen(
            [sys.executable, "-c", _PROBE],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            ready, _, _ = select.select([proc.stdout], [], [], 30)
            self.assertTrue(ready, "probe did not print its installed line")
            first_line = proc.stdout.readline().strip()
            self.assertEqual(first_line, "installed True")
            proc.send_signal(signal.SIGTERM)
            try:
                stdout, stderr = proc.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                stdout, stderr = proc.communicate()
                self.fail("probe did not exit after SIGTERM")
            self.assertEqual(proc.returncode, 0, stderr)
            self.assertIn("installed True", first_line + stdout)
            self.assertIn("cancelled True", stdout)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


if __name__ == "__main__":
    unittest.main()
