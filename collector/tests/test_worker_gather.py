import asyncio
import os
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from collector.pumpfun_readonly import pumpfun_readonly_loop
from collector.worker import supervise_background_tasks


class SupervisorTests(unittest.IsolatedAsyncioTestCase):
    async def test_failing_task_restarts_while_sibling_keeps_running(self):
        calls = {"flaky": 0, "sibling": 0}

        async def flaky():
            calls["flaky"] += 1
            if calls["flaky"] == 1:
                raise RuntimeError("boom")
            await asyncio.Event().wait()

        async def sibling():
            while True:
                calls["sibling"] += 1
                await asyncio.sleep(0)

        entries = [("flaky", flaky), ("sibling", sibling)]
        tasks = [asyncio.create_task(factory(), name=name) for name, factory in entries]
        supervisor = asyncio.create_task(
            supervise_background_tasks(tasks, entries, restart_delay_seconds=0)
        )
        await asyncio.sleep(0.2)
        supervisor.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await supervisor
        self.assertGreaterEqual(calls["flaky"], 2)
        self.assertGreater(calls["sibling"], 0)
        # The restarted task is tracked in the shared list so main()'s
        # shutdown path can cancel it too.
        self.assertGreater(len(tasks), 2)
        self.assertTrue(all(task.done() or task.cancelled() for task in tasks))

    async def test_failure_is_logged_with_error_type(self):
        async def flaky():
            raise RuntimeError("boom")

        entries = [("flaky", flaky)]
        tasks = [asyncio.create_task(factory(), name=name) for name, factory in entries]
        with self.assertLogs("pumppilot.collector", level="ERROR") as logs:
            supervisor = asyncio.create_task(
                supervise_background_tasks(tasks, entries, restart_delay_seconds=0)
            )
            await asyncio.sleep(0.2)
            supervisor.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await supervisor
        self.assertTrue(
            any("task=flaky" in line and "error_type=RuntimeError" in line
                for line in logs.output),
            logs.output,
        )

    async def test_cancellation_propagates_and_cancels_siblings(self):
        started = asyncio.Event()

        async def sibling():
            started.set()
            await asyncio.Event().wait()

        entries = [("sibling", sibling)]
        tasks = [asyncio.create_task(factory(), name=name) for name, factory in entries]
        supervisor = asyncio.create_task(
            supervise_background_tasks(tasks, entries, restart_delay_seconds=0)
        )
        await asyncio.wait_for(started.wait(), timeout=5)
        supervisor.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await supervisor
        self.assertTrue(tasks[0].cancelled())

    async def test_normal_return_task_is_logged_and_restarted(self):
        calls = {"returns": 0}

        async def returns():
            calls["returns"] += 1

        entries = [("returns", returns)]
        tasks = [asyncio.create_task(factory(), name=name) for name, factory in entries]
        with self.assertLogs("pumppilot.collector", level="WARNING") as logs:
            supervisor = asyncio.create_task(
                supervise_background_tasks(tasks, entries, restart_delay_seconds=0)
            )
            await asyncio.sleep(0.2)
            supervisor.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await supervisor
        self.assertGreaterEqual(calls["returns"], 2)
        self.assertTrue(
            any("returned unexpectedly" in line and "task=returns" in line
                for line in logs.output),
            logs.output,
        )


class PumpfunReadonlyLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_cycle_failure_does_not_kill_loop(self):
        poll = AsyncMock(side_effect=[RuntimeError("db down"), 0, 0])
        sleeps = [None, asyncio.CancelledError()]
        session_cm = AsyncMock()
        with (
            patch.dict(os.environ, {"PUMPFUN_API_KEY": "test-key"}),
            patch("collector.pumpfun_readonly.poll_linked_wallets", poll),
            patch("collector.pumpfun_readonly.aiohttp.ClientSession", return_value=session_cm),
            patch("collector.pumpfun_readonly.asyncio.sleep", new=AsyncMock(side_effect=sleeps)),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await pumpfun_readonly_loop(MagicMock())
        # The loop survived the failed first cycle and polled again.
        self.assertGreaterEqual(poll.call_count, 2)

    async def test_cancellation_from_poll_propagates(self):
        poll = AsyncMock(side_effect=asyncio.CancelledError())
        session_cm = AsyncMock()
        with (
            patch.dict(os.environ, {"PUMPFUN_API_KEY": "test-key"}),
            patch("collector.pumpfun_readonly.poll_linked_wallets", poll),
            patch("collector.pumpfun_readonly.aiohttp.ClientSession", return_value=session_cm),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await pumpfun_readonly_loop(MagicMock())
        poll.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
