"""Boundaries between worker, supervisor, and installed-launcher recovery."""
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tests.test_runtime import load_bootstrap


@unittest.skipUnless(os.name == "posix", "The managed Home Lab bootstrap is Linux-only")
class FinalLifecycleTests(unittest.TestCase):
    def test_long_lived_failed_supervisors_still_trigger_runtime_rollback(self):
        bootstrap = load_bootstrap()
        clock = [0]

        class StopAfterFiveFailures:
            waits = 0

            def is_set(self):
                return self.waits >= 5

            def wait(self, delay):
                self.waits += 1

        def failed_supervisor(*args, **kwargs):
            # Five stale-worker episodes take much longer than five minutes.
            clock[0] += 1501
            return 1, True

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            current, previous = root / "releases" / "current", root / "releases" / "previous"
            current.mkdir(parents=True)
            previous.mkdir()
            with (patch.object(bootstrap, "RUNTIME", root),
                  patch.object(bootstrap, "ROOT", root),
                  patch.object(bootstrap, "SOURCE_ROOT", root),
                  patch.object(bootstrap, "STOP", StopAfterFiveFailures()),
                  patch.object(bootstrap.time, "monotonic", side_effect=lambda: clock[0]),
                  patch.object(bootstrap, "run_supervisor", side_effect=failed_supervisor)):
                bootstrap.write_json("active-release.json", {
                    "path": str(current), "previous": str(previous),
                })
                bootstrap.run_locked(root / "key.json")
                self.assertEqual(bootstrap.read_json("active-release.json")["path"], str(previous))
                self.assertEqual(bootstrap.read_json("rejected-release.json")["path"], str(current))

    def test_restart_confirmation_requires_new_progress_after_five_minutes(self):
        bootstrap = load_bootstrap()
        clock = [0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (patch.object(bootstrap, "RUNTIME", root),
                  patch.object(bootstrap, "ROOT", root),
                  patch.object(bootstrap, "SOURCE_ROOT", root),
                  patch.object(bootstrap.time, "monotonic", side_effect=lambda: clock[0]),
                  patch.object(bootstrap.time, "time", side_effect=lambda: 1000 + clock[0])):
                bootstrap.write_json("restart-confirmation.json", {"candidate": str(root)})
                bootstrap.write_json("settings.json", {"feeds": {name: False for name in
                    ("notices", "placement_company", "internship_company")}})

                def observe(seconds, cycles, last_cycle):
                    clock[0] = seconds
                    bootstrap.write_json("worker-health.json", {
                        "pid": 12, "cycles": cycles, "last_cycle_at": 1000 + last_cycle,
                    })
                    # The independent heartbeat thread can stay healthy while polling hangs.
                    bootstrap.write_json("firestore-heartbeat.json", {"pid": 12, "at": 1000 + seconds})
                    bootstrap.confirm_installed_restart(root, {"worker_pid": 12})

                observe(0, 1, 0)
                observe(5, 2, 5)
                observe(300, 2, 5)
                self.assertTrue((root / "restart-confirmation.json").exists())
                observe(301, 3, 301)
                self.assertFalse((root / "restart-confirmation.json").exists())
                self.assertEqual(bootstrap.read_json("update-status.json")["state"], "complete")
