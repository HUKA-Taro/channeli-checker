import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
from tests.test_runtime import load_bootstrap


@unittest.skipUnless(os.name == "posix", "Installed bootstrap recovery is Linux-only")
class RestartConfirmationTests(unittest.TestCase):
    def test_confirmation_does_not_require_heartbeat_when_module_is_disabled(self):
        bootstrap = load_bootstrap()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (patch.object(bootstrap, "ROOT", root),
                  patch.object(bootstrap, "SOURCE_ROOT", root),
                  patch.object(bootstrap, "RUNTIME", root),
                  patch.object(bootstrap, "_heartbeat_confirmation_required", return_value=False),
                  patch.object(bootstrap.time, "monotonic", return_value=0)):
                bootstrap.write_json("restart-confirmation.json", {
                    "candidate": str(root), "version": "v1.1.7",
                })
                bootstrap.write_json("settings.json", {"feeds": {
                    name: False for name in ("notices", "placement_company", "internship_company")
                }})
                bootstrap.write_json("worker-health.json", {
                    "pid": 12, "cycles": 1, "last_cycle_at": time.time(),
                })
                bootstrap.confirm_installed_restart(root, {"worker_pid": 12})
                pending = bootstrap.read_json("restart-confirmation.json")
        self.assertEqual(pending.get("observed_worker_pid"), 12)
        self.assertEqual(pending.get("observation_started"), 0)

    def test_recovered_runtime_clears_mismatched_restart_target(self):
        bootstrap = load_bootstrap()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (patch.object(bootstrap, "ROOT", root),
                  patch.object(bootstrap, "SOURCE_ROOT", root),
                  patch.object(bootstrap, "RUNTIME", root),
                  patch.object(bootstrap, "run_supervisor", return_value=(0, True)),
                  patch.object(bootstrap.STOP, "wait", side_effect=lambda _: bootstrap.STOP.set())):
                bootstrap.STOP.clear()
                bootstrap.write_json("restart-confirmation.json", {
                    "candidate": str(root / "missing"), "version": "v1.1.7",
                })
                try:
                    bootstrap.run_locked(root / "key.json")
                    self.assertFalse((root / "restart-confirmation.json").exists())
                    self.assertEqual(bootstrap.read_json("update-status.json")["error_code"], "RESTART_TARGET_MISMATCH")
                finally:
                    bootstrap.STOP.clear()

    def test_confirmation_requires_current_worker_firestore_heartbeat(self):
        bootstrap = load_bootstrap()
        clock = [0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (patch.object(bootstrap, "ROOT", root),
                  patch.object(bootstrap, "SOURCE_ROOT", root),
                  patch.object(bootstrap, "RUNTIME", root),
                  patch.object(bootstrap.time, "monotonic", side_effect=lambda: clock[0])):
                bootstrap.write_json("restart-confirmation.json", {"candidate": str(root), "version": "v1.1.7"})
                # Isolate heartbeat confirmation while all feeds are intentionally paused.
                bootstrap.write_json("settings.json", {"feeds": {name: False for name in
                    ("notices", "placement_company", "internship_company")}})
                bootstrap.write_json("worker-health.json", {"pid": 12, "cycles": 1, "last_cycle_at": time.time()})
                bootstrap.write_json("firestore-heartbeat.json", {"pid": 11, "at": time.time()})
                bootstrap.confirm_installed_restart(root, {"worker_pid": 12})
                self.assertTrue((root / "restart-confirmation.json").exists())
                bootstrap.write_json("firestore-heartbeat.json", {"pid": 12, "at": time.time() - 91})
                bootstrap.confirm_installed_restart(root, {"worker_pid": 12})
                self.assertTrue((root / "restart-confirmation.json").exists())
                bootstrap.write_json("firestore-heartbeat.json", {"pid": 12, "at": time.time()})
                bootstrap.write_json("worker-health.json", {"pid": 12, "cycles": 2, "last_cycle_at": time.time()})
                bootstrap.confirm_installed_restart(root, {"worker_pid": 12})
                self.assertTrue((root / "restart-confirmation.json").exists())
                clock[0] = 299
                bootstrap.confirm_installed_restart(root, {"worker_pid": 12})
                self.assertTrue((root / "restart-confirmation.json").exists())
                clock[0] = 300
                bootstrap.write_json("worker-health.json", {"pid": 12, "cycles": 3, "last_cycle_at": time.time()})
                bootstrap.confirm_installed_restart(root, {"worker_pid": 12})
                self.assertFalse((root / "restart-confirmation.json").exists())
                self.assertEqual(bootstrap.read_json("update-status.json")["state"], "complete")

    def test_failed_installed_restart_restores_file_runtime_and_reports_error(self):
        bootstrap = load_bootstrap()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = root / "state"
            previous = state / "releases" / "previous"
            previous.mkdir(parents=True)
            (root / "run_homelab.py").write_text("# candidate\n")
            (state / "bootstrap-backup.py").write_text("# working backup\n")
            with (patch.object(bootstrap, "ROOT", root),
                  patch.object(bootstrap, "SOURCE_ROOT", root),
                  patch.object(bootstrap, "RUNTIME", state)):
                bootstrap.write_json("restart-confirmation.json", {
                    "candidate": str(state / "releases" / "failed"),
                    "previous_runtime": str(previous), "version": "v1.1.7",
                    "previous_bootstrap_version": "v1.1.6", "previous_bootstrap_commit": "old",
                })
                self.assertTrue(bootstrap.recover_installed_restart("No heartbeat"))
                self.assertEqual((root / "run_homelab.py").read_text(), "# working backup\n")
                self.assertEqual(bootstrap.read_json("active-release.json")["path"], str(previous))
                self.assertEqual(bootstrap.read_json("update-status.json")["error_code"], "INSTALLED_STARTUP_FAILED")
                self.assertFalse((state / "restart-confirmation.json").exists())
                self.assertEqual(len(list(state.glob("bootstrap-backup.py"))), 1)
