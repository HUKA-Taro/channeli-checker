import json
import os
from pathlib import Path
import tempfile
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from tests.test_runtime import load_bootstrap_updater


class CandidateObservationTests(unittest.TestCase):
    def test_requires_short_candidate_check_and_advancing_cycles(self):
        updater = load_bootstrap_updater()
        observation = updater.CandidateObservation()
        self.assertFalse(observation.observe(True, {"pid": 10, "cycles": 1}, 0))
        self.assertFalse(observation.observe(True, {"pid": 10, "cycles": 2}, 29))
        self.assertFalse(observation.observe(True, {"pid": 10, "cycles": 2}, 30))
        self.assertTrue(observation.observe(True, {"pid": 10, "cycles": 3}, 31))

    def test_stall_or_worker_restart_restarts_observation_window(self):
        updater = load_bootstrap_updater()
        observation = updater.CandidateObservation()
        observation.observe(True, {"pid": 10, "cycles": 1}, 0)
        observation.observe(False, {}, 29)
        self.assertFalse(observation.observe(True, {"pid": 10, "cycles": 2}, 30))
        self.assertFalse(observation.observe(True, {"pid": 11, "cycles": 3}, 60))
        self.assertFalse(observation.observe(True, {"pid": 11, "cycles": 4}, 89))
        self.assertFalse(observation.observe(True, {"pid": 11, "cycles": 4}, 90))
        self.assertTrue(observation.observe(True, {"pid": 11, "cycles": 5}, 91))

    def test_counter_regression_resets_candidate_window(self):
        updater = load_bootstrap_updater()
        observation = updater.CandidateObservation()
        observation.observe(True, {"pid": 10, "cycles": 3}, 0)
        observation.observe(True, {"pid": 10, "cycles": 5}, 29)
        self.assertFalse(observation.observe(True, {"pid": 10, "cycles": 2}, 30))
        self.assertFalse(observation.observe(True, {"pid": 10, "cycles": 3}, 31))
        self.assertTrue(observation.observe(True, {"pid": 10, "cycles": 4}, 60))

    @unittest.skipUnless(os.name == "posix", "Managed bootstrap paths are Linux-only")
    def test_readiness_rejects_missing_stale_or_wrong_worker_heartbeat(self):
        updater = load_bootstrap_updater()
        with tempfile.TemporaryDirectory() as directory:
            candidate = Path(directory)
            state = {
                "bootstrap-ready-test.json": {"token": "test", "pid": 1,
                    "release": str(candidate), "supervisor_pid": 2, "worker_pid": 3},
                "active-release.json": {"path": str(candidate)},
                "active-bootstrap.json": {"path": str(candidate)},
                "supervisor-ready.json": {"pid": 2, "worker_pid": 3},
                "worker-health.json": {"pid": 3, "cycles": 2, "last_cycle_at": 990, "started_at": 980,
                    "feeds": {name: {"checked_at": datetime.fromtimestamp(990, timezone.utc).isoformat(),
                                     "consecutive_failures": 0}
                              for name in ("notices", "placement_company", "internship_company")}},
                "firestore-heartbeat.json": {"pid": 3, "at": 990},
            }
            process = SimpleNamespace(pid=1, poll=lambda: None)
            with (patch.object(updater, "read_json", side_effect=lambda name: state.get(name, {})),
                  patch.object(updater.time, "time", return_value=1000)):
                self.assertTrue(updater.candidate_is_healthy(process, "test", candidate))
                for marker in ({}, {"pid": 3, "at": 800}, {"pid": 9, "at": 990}):
                    state["firestore-heartbeat.json"] = marker
                    self.assertFalse(updater.candidate_is_healthy(process, "test", candidate))
                state["firestore-heartbeat.json"] = {"pid": 3, "at": 990}
                state["worker-health.json"]["last_cycle_at"] = 600
                self.assertFalse(updater.candidate_is_healthy(process, "test", candidate))
                state["settings.json"] = {"interval": 600}
                self.assertTrue(updater.candidate_is_healthy(process, "test", candidate))

    @unittest.skipUnless(os.name == "posix", "Bootstrap file promotion uses Linux path and permission semantics")
    def test_promotion_persists_restart_confirmation_before_claiming_success(self):
        updater = load_bootstrap_updater()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            installed, candidate, state = (root / name for name in ("installed", "candidate", "state"))
            for folder in (installed, candidate, state):
                folder.mkdir()
            (installed / "run_homelab.py").write_text("# old launcher\n")
            (candidate / "run_homelab.py").write_text("# candidate launcher\n")
            pending = {"version": "v1.1.7", "commit": "a" * 40,
                       "previous_bootstrap_version": "v1.1.6"}
            with (patch.object(updater, "RUNTIME", state),
                  patch.object(updater, "SOURCE_ROOT", installed),
                  patch.object(updater.subprocess, "run")):
                updater.commit_bootstrap_handoff(candidate, pending, str(installed), str(installed))
            marker = json.loads((state / "restart-confirmation.json").read_text())
            status = json.loads((state / "update-status.json").read_text())
            self.assertEqual(status["state"], "awaiting_restart_confirmation")
            self.assertEqual(marker["candidate"], str(candidate))
            self.assertEqual(marker["target"], str(installed / "run_homelab.py"))
            self.assertEqual(marker["previous_bootstrap_version"], "v1.1.6")
            self.assertEqual(marker["deadline"] - marker["requested_at"], 900)

    def test_rollback_records_error_code_and_failed_stage(self):
        updater = load_bootstrap_updater()
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            with patch.object(updater, "RUNTIME", state):
                updater.rollback(state / "candidate", "previous", "installed", "stalled",
                                 {"version": "v1.1.7"}, "CANDIDATE_HEALTH_TIMEOUT")
            status = json.loads((state / "update-status.json").read_text())
            self.assertEqual(status["state"], "rolled_back")
            self.assertEqual(status["error_code"], "CANDIDATE_HEALTH_TIMEOUT")
            self.assertEqual(status["stage"], "candidate_validation")
