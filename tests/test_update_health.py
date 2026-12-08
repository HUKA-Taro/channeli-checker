"""Functional update readiness must not turn routine outages into bad releases."""
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from tests.test_runtime import load_bootstrap, load_bootstrap_updater


class UpdateHealthTests(unittest.TestCase):
    def test_thirty_minute_polling_recovers_first_failed_cycle_before_validation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "runtime_supervisor.py").write_text("# controlled subprocess\n")
            clock = [0]
            process = SimpleNamespace(pid=2, poll=Mock(side_effect=[None, None, None, None, None, 1]), returncode=1)
            health = {**self.health, "cycles": 1}
            health["feeds"]["notices"]["consecutive_failures"] = 1
            health["feeds"]["notices"]["checked_at"] = datetime.fromtimestamp(970, timezone.utc).isoformat()

            def launch(*args, **kwargs):
                self.bootstrap.write_json("worker-health.json", health)
                self.bootstrap.write_json("supervisor-ready.json", {"pid": 2, "worker_pid": 3})
                return process

            observations = iter((901, 1800, 2700, 3600, 3601))

            def wait(_):
                clock[0] = next(observations)
                if clock[0] == 1800:
                    health["cycles"] = 2
                    health["last_cycle_at"] = 1000
                    health["feeds"]["notices"]["checked_at"] = datetime.fromtimestamp(990, timezone.utc).isoformat()
                    health["feeds"]["notices"]["consecutive_failures"] = 0
                    self.bootstrap.write_json("worker-health.json", health)
                if clock[0] == 3600:
                    health["cycles"] = 3
                    health["last_cycle_at"] = 1000
                    health["feeds"]["notices"]["checked_at"] = datetime.fromtimestamp(995, timezone.utc).isoformat()
                    self.bootstrap.write_json("worker-health.json", health)

            with (patch.object(self.bootstrap, "RUNTIME", root),
                  patch.object(self.bootstrap, "allowed_release", return_value=root),
                  patch.object(self.bootstrap.subprocess, "Popen", side_effect=launch),
                  patch.object(self.bootstrap, "stop_process") as stop,
                  patch.object(self.bootstrap, "confirm_installed_restart"),
                  patch.object(self.bootstrap.time, "time", return_value=1000),
                  patch.object(self.bootstrap.time, "monotonic", side_effect=lambda: clock[0]),
                  patch.object(self.bootstrap.STOP, "is_set", return_value=False),
                  patch.object(self.bootstrap.STOP, "wait", side_effect=wait)):
                self.bootstrap.write_json("settings.json", {"interval": 1800,
                    "feeds": {name: name == "notices" for name in self.names}})
                self.bootstrap.write_json("runtime-validation.json", {"candidate": str(root)})
                _, confirmed = self.bootstrap.run_supervisor(root / "key", root)
                self.assertTrue(confirmed)
                self.assertFalse((root / "runtime-validation.json").exists())
                stop.assert_called_once_with(process)

    def test_runtime_validation_needs_more_than_one_frozen_successful_cycle(self):
        for advance in (False, True):
            for paused in (False, True):
                with self.subTest(advance=advance, paused=paused), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    (root / "runtime_supervisor.py").write_text("# subprocess is a controlled fixture\n")
                    clock = [0]
                    health = {**self.health, "cycles": 1}
                    process = SimpleNamespace(pid=2, poll=Mock(side_effect=[None, None, 1]), returncode=1)

                    def launch(*args, **kwargs):
                        self.bootstrap.write_json("supervisor-ready.json", {"pid": 2, "worker_pid": 3})
                        self.bootstrap.write_json("worker-health.json", health)
                        return process

                    def wait(_):
                        clock[0] += 70
                        if advance:
                            health["cycles"] += 1
                            self.bootstrap.write_json("worker-health.json", health)

                    with (patch.object(self.bootstrap, "RUNTIME", root),
                          patch.object(self.bootstrap, "allowed_release", return_value=root),
                          patch.object(self.bootstrap.subprocess, "Popen", side_effect=launch),
                          patch.object(self.bootstrap, "stop_process"),
                          patch.object(self.bootstrap, "confirm_installed_restart"),
                          patch.object(self.bootstrap.time, "time", return_value=1000),
                          patch.object(self.bootstrap.time, "monotonic", side_effect=lambda: clock[0]),
                          patch.object(self.bootstrap.STOP, "is_set", return_value=False),
                          patch.object(self.bootstrap.STOP, "wait", side_effect=wait)):
                        self.bootstrap.write_json("runtime-validation.json", {"candidate": str(root)})
                        if paused:
                            self.bootstrap.write_json("settings.json", {"feeds": {name: False for name in self.names}})
                        _, confirmed = self.bootstrap.run_supervisor(root / "key", root)
                        self.assertEqual(confirmed, advance)
                        self.assertEqual((root / "runtime-validation.json").exists(), not advance)

    def setUp(self):
        self.bootstrap = load_bootstrap()
        self.names = ("notices", "placement_company", "internship_company")
        self.health = {"pid": 3, "cycles": 2, "last_cycle_at": 1000, "started_at": 980, "feeds": {
            name: {"checked_at": datetime.fromtimestamp(990, timezone.utc).isoformat(),
                   "consecutive_failures": 0} for name in self.names}}

    def test_readiness_rejects_failed_stale_missing_and_future_enabled_feeds(self):
        for info in ({}, {"checked_at": "invalid"}, {"checked_at": "1970-01-01T00:00:00Z"},
                     {"checked_at": "2099-01-01T00:00:00Z"},
                     {"checked_at": "1970-01-01T00:16:30Z", "consecutive_failures": 100}):
            with self.subTest(info=info):
                self.health["feeds"]["notices"] = info
                self.assertFalse(self.bootstrap.enabled_feeds_healthy(self.health, {}, now=1000))
                self.assertTrue(self.bootstrap.enabled_feeds_healthy(
                    self.health, {"feeds": {"notices": False}}, now=1000))
        self.assertTrue(self.bootstrap.enabled_feeds_healthy(
            {}, {"feeds": {name: False for name in self.names}}, now=1000))

    def test_readiness_applies_each_enabled_feeds_own_freshness_window(self):
        health = {**self.health, "feeds": {name: dict(value)
                  for name, value in self.health["feeds"].items()}}
        health["started_at"] = 400
        for feed in health["feeds"].values():
            feed["checked_at"] = datetime.fromtimestamp(500, timezone.utc).isoformat()
        config = {"interval": 5, "feeds": {}, "feed_intervals": {"notices": 600}}
        self.assertFalse(self.bootstrap.enabled_feeds_healthy(health, config, now=1000))
        config["feed_intervals"]["placement_company"] = 600
        config["feed_intervals"]["internship_company"] = 600
        self.assertTrue(self.bootstrap.enabled_feeds_healthy(health, config, now=1000))

    def test_heartbeat_freshness_expands_with_configured_heartbeat_cadence(self):
        self.assertEqual(self.bootstrap.heartbeat_freshness_seconds({}), 90)
        self.assertEqual(self.bootstrap.heartbeat_freshness_seconds({
            "cadences": {"heartbeat": 3600},
        }), 10800)

    def test_bootstrap_startup_deadline_reads_feed_intervals_from_sidecar(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(self.bootstrap, "RUNTIME", root):
                self.bootstrap.write_json("settings.json", {"interval": 5, "feeds": {}})
                self.bootstrap.write_json("feed-intervals.json", {
                    "schema_version": 1,
                    "feed_intervals": {"notices": 1800},
                })
                config = self.bootstrap.read_settings_config()
        self.assertEqual(config["feed_intervals"], {"notices": 1800})
        self.assertEqual(self.bootstrap.max_enabled_feed_interval(config), 1800)

    def test_installed_bootstrap_reads_disabled_heartbeat_without_runtime_control_import(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(self.bootstrap, "RUNTIME", root), \
                    patch.dict("sys.modules", {"runtime_control": None}):
                self.bootstrap.write_json("service-config.json", {
                    "modules": {"heartbeat": False},
                })
                self.assertFalse(self.bootstrap._heartbeat_confirmation_required())
                self.bootstrap.write_json("service-config.json", {})
                self.assertTrue(self.bootstrap._heartbeat_confirmation_required())

    def test_fixed_bootstrap_uses_actual_feed_schedule_from_sidecar(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(self.bootstrap, "RUNTIME", root):
                self.bootstrap.write_json("settings.json", {
                    "interval": 60, "feeds": {}, "feed_intervals_sidecar": True,
                })
                self.bootstrap.write_json("feed-intervals.json", {
                    "schema_version": 1, "default_interval": 5,
                    "feed_intervals": {"notices": 1800},
                })
                effective = self.bootstrap.read_settings_config()
        self.assertEqual(effective["interval"], 5)
        self.assertEqual(effective["feed_intervals"]["notices"], 1800)
        self.assertEqual(self.bootstrap.max_enabled_feed_interval(effective), 1800)

    def test_update_timeout_uses_slowest_enabled_feed_and_scheduler_uses_fastest(self):
        config = {
            "interval": 5,
            "feeds": {},
            "feed_intervals": {"notices": 1800, "placement_company": 60,
                               "internship_company": 300},
        }
        self.assertEqual(self.bootstrap.max_enabled_feed_interval(config), 1800)
        self.assertEqual(self.bootstrap.worker_scheduler_interval(config), 60)
        config["feeds"]["notices"] = False
        self.assertEqual(self.bootstrap.max_enabled_feed_interval(config), 300)
        self.assertEqual(self.bootstrap.worker_scheduler_interval(config), 60)

    def test_ordinary_startup_uses_liveness_but_update_requires_working_feeds(self):
        self.health["feeds"] = {}
        with patch.object(self.bootstrap, "read_json", side_effect=lambda name:
                          self.health if name == "worker-health.json" else {}):
            process, status = SimpleNamespace(pid=2), {"pid": 2, "worker_pid": 3}
            self.assertTrue(self.bootstrap.ready_for(process, status)[0])
            self.assertFalse(self.bootstrap.ready_for(process, status, require_feeds=True)[0])

    def test_paused_supervisor_suspends_installed_restart_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "runtime_supervisor.py").write_text("# controlled supervisor\n")
            clock = [0.0]
            waits = [0]
            process = SimpleNamespace(
                pid=2, returncode=1,
                poll=Mock(side_effect=[None, None, None, None, 1]),
            )

            def launch(*_args, **_kwargs):
                self.bootstrap.write_json("supervisor-ready.json", {
                    "pid": 2, "worker_pid": None, "state": "paused",
                })
                return process

            def wait(_seconds):
                index = waits[0]
                waits[0] += 1
                if index < 2:
                    clock[0] += 1200
                elif index == 2:
                    clock[0] += 1
                    self.bootstrap.write_json("supervisor-ready.json", {
                        "pid": 2, "worker_pid": 3, "state": "active",
                    })
                    self.bootstrap.write_json("worker-health.json", {
                        "pid": 3, "cycles": 1, "last_cycle_at": 1000,
                    })
                else:
                    clock[0] += 60
                    self.bootstrap.write_json("worker-health.json", {
                        "pid": 3, "cycles": 2, "last_cycle_at": 1060,
                    })
                return False

            stop = SimpleNamespace(is_set=lambda: False, wait=wait)
            with (patch.object(self.bootstrap, "RUNTIME", root),
                  patch.object(self.bootstrap, "allowed_release", return_value=root),
                  patch.object(self.bootstrap.subprocess, "Popen", side_effect=launch),
                  patch.object(self.bootstrap, "stop_process") as stop_process,
                  patch.object(self.bootstrap, "confirm_installed_restart"),
                  patch.object(self.bootstrap, "STOP", stop),
                  patch.object(self.bootstrap.time, "time", side_effect=lambda: 1000 + clock[0]),
                  patch.object(self.bootstrap.time, "monotonic", side_effect=lambda: clock[0])):
                self.bootstrap.write_json("restart-confirmation.json", {"candidate": str(root)})
                return_code, confirmed = self.bootstrap.run_supervisor(root / "key", root)
            self.assertEqual(return_code, 1)
            self.assertTrue(confirmed)
            self.assertEqual(process.poll.call_count, 5)
            stop_process.assert_called_once_with(process)

    def test_intentional_paused_supervisor_is_ready_only_for_normal_startup(self):
        process = SimpleNamespace(pid=2)
        status = {"pid": 2, "worker_pid": None, "state": "paused"}
        self.assertEqual(self.bootstrap.ready_for(process, status), (True, (2, None)))
        self.assertEqual(self.bootstrap.ready_for(process, status, require_feeds=True), (False, None))

    def test_inherited_successes_cannot_validate_a_new_worker(self):
        self.health["started_at"] = 995
        self.assertFalse(self.bootstrap.enabled_feeds_healthy(self.health, {}, now=1000))
        for feed in self.health["feeds"].values():
            feed["checked_at"] = datetime.fromtimestamp(996, timezone.utc).isoformat()
        self.assertTrue(self.bootstrap.enabled_feeds_healthy(self.health, {}, now=1000))

    def test_pending_validation_survives_bootstrap_process_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "runtime_supervisor.py").write_text("# process is replaced by the test double\n")
            self.bootstrap.write_json = Mock()
            process = SimpleNamespace(pid=2, poll=Mock(side_effect=[None, 1]), returncode=1)
            with (patch.object(self.bootstrap, "RUNTIME", root),
                  patch.object(self.bootstrap, "allowed_release", return_value=root),
                  patch.object(self.bootstrap, "read_json", side_effect=lambda name:
                      {"candidate": str(root)} if name == "runtime-validation.json" else {}),
                  patch.object(self.bootstrap.subprocess, "Popen", return_value=process),
                  patch.object(self.bootstrap, "ready_for", return_value=(False, None)) as ready,
                  patch.object(self.bootstrap, "stop_process"),
                  patch.object(self.bootstrap, "confirm_installed_restart"),
                  patch.object(self.bootstrap.STOP, "is_set", return_value=False),
                  patch.object(self.bootstrap.STOP, "wait")):
                self.bootstrap.run_supervisor(root / "key", root)
                self.assertTrue(ready.call_args.kwargs["require_feeds"])

    def test_candidate_cannot_qualify_while_processing_fails_but_loop_advances(self):
        updater = load_bootstrap_updater()
        with tempfile.TemporaryDirectory() as directory:
            candidate = Path(directory).resolve()
            state = {
                "bootstrap-ready-test.json": {"token": "test", "pid": 1,
                    "release": str(candidate), "supervisor_pid": 2, "worker_pid": 3},
                "active-release.json": {"path": str(candidate)},
                "active-bootstrap.json": {"path": str(candidate)},
                "supervisor-ready.json": {"pid": 2, "worker_pid": 3},
                "worker-health.json": self.health,
                "firestore-heartbeat.json": {"pid": 3, "at": 1000},
            }
            with patch.object(updater, "read_json", side_effect=lambda name: state.get(name, {})), \
                    patch.object(updater.time, "time", return_value=1000):
                process = SimpleNamespace(pid=1, poll=lambda: None)
                self.assertTrue(updater.candidate_is_healthy(process, "test", candidate))
                for info in self.health["feeds"].values():
                    info["consecutive_failures"] = 100
                self.health["cycles"] += 1
                self.assertFalse(updater.candidate_is_healthy(process, "test", candidate))
