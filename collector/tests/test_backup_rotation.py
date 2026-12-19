"""Backup rotation must bound /var/backups/pumppilot without ever reaching zero.

Incident 2026-12-16: six unrotated pre-deploy pg_dump copies accumulated
25 GB and helped fill the VPS disk. These tests run the real shell function
from deployment/backup_rotation.sh against a temporary directory.
"""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LIBRARY = ROOT / "deployment" / "backup_rotation.sh"


def run_prune(directory: Path, keep: int, max_gib: int) -> subprocess.CompletedProcess:
    script = (
        f'source "{LIBRARY}"; '
        f'prune_pumppilot_backups "{directory}" {keep} {max_gib}'
    )
    return subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, timeout=60,
    )


def make_backup(directory: Path, stamp: str, size: int, mtime: float) -> Path:
    path = directory / f"pumppilot-{stamp}-AbC123"
    path.write_bytes(b"x" * size)
    os.utime(path, (mtime, mtime))
    return path


class BackupRotationTests(unittest.TestCase):
    def test_keeps_newest_n_and_deletes_older(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            old = make_backup(directory, "20261211T193913Z", 100, 1000)
            mid = make_backup(directory, "20261213T210300Z", 100, 2000)
            new = make_backup(directory, "20261214T001424Z", 100, 3000)
            result = run_prune(directory, keep=2, max_gib=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(old.exists())
            self.assertTrue(mid.exists())
            self.assertTrue(new.exists())

    def test_size_cap_deletes_oldest_beyond_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            gib = 1024 ** 3
            # Sparse files: logical size counts, disk blocks do not.
            paths = []
            for index, stamp in enumerate(
                ("20261212T223754Z", "20261213T210300Z", "20261214T001424Z"),
            ):
                path = directory / f"pumppilot-{stamp}-AbC123"
                with open(path, "wb") as handle:
                    handle.truncate(8 * gib)
                os.utime(path, (1000 * (index + 1),) * 2)
                paths.append(path)
            result = run_prune(directory, keep=10, max_gib=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            # 3 x 8 GiB = 24 GiB over a 20 GiB cap: oldest goes, two remain.
            self.assertFalse(paths[0].exists())
            self.assertTrue(paths[1].exists())
            self.assertTrue(paths[2].exists())

    def test_newest_backup_survives_even_over_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            only = directory / "pumppilot-20261214T001424Z-AbC123"
            with open(only, "wb") as handle:
                handle.truncate(30 * 1024 ** 3)
            result = run_prune(directory, keep=2, max_gib=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(only.exists())

    def test_unrelated_files_and_symlinks_are_never_touched(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            unrelated = directory / "dpkg.status.2.gz"
            unrelated.write_bytes(b"x" * 10)
            target = make_backup(directory, "20261214T001424Z", 10, 3000)
            link = directory / "pumppilot-20261210T000000Z-link00"
            link.symlink_to(target)
            result = run_prune(directory, keep=1, max_gib=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(unrelated.exists())
            self.assertTrue(link.is_symlink())
            self.assertTrue(target.exists())

    def test_stale_reserve_removed_fresh_reserve_kept(self):
        # 2026-12-19: a reserve orphaned by a killed deploy held 5 GiB for a
        # day and pushed the disk to the 80% warning. Only old reserves go;
        # a fresh one may belong to a deploy still dumping.
        import time

        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            stale = directory / ".pumppilot-backup-reserve-stale1"
            stale.write_bytes(b"x" * 10)
            old = time.time() - 24 * 3600
            os.utime(stale, (old, old))
            fresh = directory / ".pumppilot-backup-reserve-fresh1"
            fresh.write_bytes(b"x" * 10)
            script = (
                f'source "{LIBRARY}"; '
                f'prune_stale_backup_reserves "{directory}" 360'
            )
            result = subprocess.run(
                ["bash", "-c", script],
                capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(stale.exists())
            self.assertTrue(fresh.exists())


class PreDeployBackupScopeTests(unittest.TestCase):
    """2026-12-19: a full-database pre-deploy pg_dump ran 1 h 45 min,
    held a snapshot blocking vacuum, and pushed the disk to 90%.
    Retention-bound telemetry data stays out of the dump; the ledger
    and evidence tables stay in."""

    def test_dump_excludes_retention_bound_telemetry_only(self):
        script = (ROOT / "deployment" / "apply_vps_update.sh").read_text()
        for table in (
            "collector_raw_notifications",
            "paper_strategy_observations",
            "collector_market_snapshots",
            "collector_ohlcv_candles",
            "paper_strategy_shadow_outcomes",
            "collector_transfer_observations",
        ):
            self.assertIn(f"--exclude-table-data={table}", script)
        for table in (
            "paper_accounts",
            "paper_positions",
            "paper_fills",
            "paper_decisions",
            "collector_decoded_events",
            "live_execution_controls",
        ):
            self.assertNotIn(f"--exclude-table-data={table}", script)


if __name__ == "__main__":
    unittest.main()
