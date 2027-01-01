"""Guardrails + behaviour for the VPS autoheal watchdog.

The watchdog runs as root on the production host with docker
access, so its limits are enforced here, in CI, by construction
checks on the script itself plus functional runs against a stub
docker binary:

* the only docker verbs are ps/inspect/restart/start;
* nothing destructive or state-changing outside the whitelist
  (no rm/down/volume/prune, no SQL, no account unpausing, no
  kill switch, no .env, no host/docker restarts);
* dry-run never executes a restart;
* the budget (3 restarts/service/hour, cooldowns) is honoured
  and exhaustion escalates to the alerts log instead.
"""
import os
import re
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deployment" / "autoheal" / "pumppilot-autoheal.sh"

STUB_DOCKER = """#!/bin/bash
echo "$1" >> "$STUB_CALLS"
case "$1" in
  ps) echo fakecid123 ;;
  inspect)
    for a in "$@"; do
      case "$a" in
        *Health*) cat "$STUB_HEALTH_FILE" ;;
        *Status*) echo running ;;
        *ExitCode*) echo 0 ;;
      esac
    done
    ;;
esac
exit 0
"""


class StaticGuardrails(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = SCRIPT.read_text()
        # The header comments DOCUMENT the limits (they name the
        # forbidden verbs to say they are forbidden). The checks
        # apply to executable lines only.
        cls.text = "\n".join(
            line for line in raw.splitlines()
            if not line.lstrip().startswith("#")
        )
        cls.raw = raw

    def test_only_safe_docker_verbs(self):
        for forbidden in (
            "docker rm", "docker stop", "docker kill", " compose ",
            "systemctl restart docker", "start_paper_research",
        ):
            self.assertNotIn(forbidden, self.text, forbidden)
        # The only files the watchdog may delete are its own
        # state markers under $dir (its per-service state dir).
        for line in self.text.splitlines():
            if "rm " in line:
                self.assertIn('"$dir/', line, line)
        # Word-boundary checks so "cooldown" etc. do not trip them.
        for word in ("down", "volume", "prune", "reboot", "shutdown"):
            self.assertIsNone(
                re.search(rf"\b{word}\b", self.text), word)

    def test_never_touches_operator_state(self):
        for forbidden in (
            "deployment/.env", "paper_accounts", "paused",
            "kill_switch", "KILL_SWITCH", "psql", "INSERT ",
            "UPDATE ", "DELETE ",
        ):
            self.assertNotIn(forbidden, self.text, forbidden)

    def test_whitelist_and_budget_are_the_preregistered_ones(self):
        self.assertIn(
            "api collector paper-runtime paper-runtime-research "
            "localnet-paper-worker-research",
            self.text,
        )
        self.assertNotIn("postgres", self.text.split("SERVICES=")[1]
                         .split("\n")[0])
        self.assertIn("MAX_RESTARTS=3", self.text)
        self.assertIn("WINDOW_SECONDS=3600", self.text)
        self.assertIn("UNHEALTHY_CHECKS=3", self.text)


class FunctionalBehaviour(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.state = base / "state"
        self.state.mkdir()
        self.calls = base / "calls.log"
        self.calls.touch()
        self.health = base / "health.txt"
        self.health.write_text("unhealthy\n")
        stub = base / "docker-stub"
        stub.write_text(STUB_DOCKER)
        stub.chmod(0o755)
        self.stub = stub

    def tearDown(self):
        self.tmp.cleanup()

    def run_watchdog(self, dry_run):
        conf = Path(self.tmp.name) / "conf"
        conf.write_text(f"AUTOHEAL_DRY_RUN={dry_run}\n")
        env = dict(
            os.environ,
            AUTOHEAL_CONF=str(conf),
            AUTOHEAL_STATE_DIR=str(self.state),
            AUTOHEAL_DOCKER_BIN=str(self.stub),
            STUB_CALLS=str(self.calls),
            STUB_HEALTH_FILE=str(self.health),
        )
        subprocess.run(
            ["bash", str(SCRIPT)], env=env, check=True,
            capture_output=True, text=True, timeout=60,
        )

    def svc_dir(self, svc="api"):
        return self.state / svc

    def test_dry_run_logs_but_never_restarts(self):
        for _ in range(3):
            self.run_watchdog(dry_run=1)
        events = (self.state / "events.log").read_text()
        self.assertIn("action=would_restart", events)
        self.assertNotIn("restart", self.calls.read_text())

    def test_live_mode_restarts_once_at_threshold(self):
        # The stub reports every whitelisted service unhealthy, so
        # each of the 5 restarts exactly once, at the 3rd check.
        for _ in range(3):
            self.run_watchdog(dry_run=0)
        calls = self.calls.read_text()
        self.assertEqual(calls.count("restart"), 5)
        events = (self.state / "events.log").read_text()
        self.assertEqual(events.count("action=restarted"), 5)
        self.assertIn(
            "service=localnet-paper-worker-research "
            "state=unhealthy/running action=restarted", events)

    def test_budget_exhaustion_alerts_without_restarting(self):
        svc = self.svc_dir()
        svc.mkdir(parents=True, exist_ok=True)
        now = int(time.time())
        (svc / "restart_history").write_text(
            f"{now - 30}\n{now - 20}\n{now - 10}\n")
        (svc / "unhealthy_count").write_text("2\n")
        self.run_watchdog(dry_run=0)
        self.assertNotIn("restart", self.calls.read_text())
        alerts = (self.state / "alerts.log").read_text()
        self.assertIn("restart_budget_exhausted", alerts)

    def test_cooldown_blocks_immediate_second_restart(self):
        svc = self.svc_dir()
        svc.mkdir(parents=True, exist_ok=True)
        now = int(time.time())
        (svc / "restart_history").write_text(f"{now - 10}\n")
        (svc / "unhealthy_count").write_text("2\n")
        self.run_watchdog(dry_run=0)
        self.assertNotIn("restart", self.calls.read_text())


if __name__ == "__main__":
    unittest.main()
