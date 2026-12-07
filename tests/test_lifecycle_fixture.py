"""Check the child-process fixture on Windows too, without simulating Linux health."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from tests.lifecycle import qualify
from tests.lifecycle.qualify import FEEDS, Services


class LifecycleFixtureTests(unittest.TestCase):
    def test_candidate_removes_deleted_modules_and_includes_product_packages(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            proposed, origin, installed = (root / name for name in ("proposed", "origin", "installed"))
            for path in (proposed, origin, installed):
                path.mkdir()
            (origin / "obsolete_module.py").write_text("old = True\n")
            qualify.git(origin, "init", "-b", "main")
            qualify.git(origin, "config", "user.name", "Local test")
            qualify.git(origin, "config", "user.email", "test@example.invalid")
            qualify.git(origin, "add", ".")
            qualify.git(origin, "commit", "-m", "Baseline")
            (proposed / "requirements.txt").write_text("")
            (proposed / "run_homelab.py").write_text("# proposed launcher\n")
            (installed / "run_homelab.py").write_text("# installed launcher\n")
            (proposed / "package").mkdir()
            (proposed / "package" / "__init__.py").write_text("value = 1\n")
            case = qualify.ReleaseQualification("test_upgrade_features_recovery_and_installed_restart")
            case.origin, case.installed, case.version = origin, installed, 0
            case.services = SimpleNamespace(latest="")
            with patch.object(qualify, "ROOT", proposed):
                tag = case.candidate()
            files = qualify.git(origin, "ls-tree", "-r", "--name-only", tag).splitlines()
            self.assertNotIn("obsolete_module.py", files)
            self.assertIn("package/__init__.py", files)
            self.assertEqual((origin / "run_homelab.py").read_text(), "# installed launcher\n")

    def test_health_requires_recent_success_and_progress_after_reenabling(self):
        state = {
            "worker-health.json": {"pid": 123, "cycles": 2, "last_cycle_at": 1000,
                                   "feeds": {name: {"checked_at": datetime.fromtimestamp(
                                       990, timezone.utc).isoformat(), "consecutive_failures": 0}
                                             for name in FEEDS}},
            "firestore-heartbeat.json": {"pid": 123, "at": 1000},
            "settings.json": {"interval": 7, "feeds": {}},
        }
        subject = SimpleNamespace(read=lambda name: state[name])
        with patch("tests.lifecycle.qualify.os.kill"), patch("tests.lifecycle.qualify.time.time", return_value=1000):
            self.assertTrue(qualify.ReleaseQualification.healthy(subject))
            self.assertFalse(qualify.ReleaseQualification.healthy(subject, since=995))
            state["worker-health.json"]["feeds"]["notices"]["checked_at"] = datetime.fromtimestamp(
                0, timezone.utc).isoformat()
            self.assertFalse(qualify.ReleaseQualification.healthy(subject))
            state["settings.json"]["feeds"]["notices"] = False
            self.assertTrue(qualify.ReleaseQualification.healthy(subject))

    def test_persistence_assertions_detect_lost_snapshots_and_defaulted_settings(self):
        case = qualify.ReleaseQualification("test_upgrade_features_recovery_and_installed_restart")
        case.snapshot_marker = "distinctive-marker"
        case.persisted_settings = {"interval": 7, "feeds": {"notices": False}}
        state = {"settings.json": case.persisted_settings,
                 "poll-state.json": {"qualification_marker": case.snapshot_marker,
                                     "feeds": {feed: {"records": {"1": {"hash": "saved"}}}
                                               for feed in FEEDS}}}
        case.read = lambda name: state[name]
        case.persisted_feeds = case.snapshot_contents()
        case.assert_persistence()
        state["settings.json"] = {"interval": 5, "feeds": {}}
        with self.assertRaises(AssertionError):
            case.assert_persistence()
        state["settings.json"] = case.persisted_settings
        state["poll-state.json"]["feeds"]["notices"]["records"] = {"different": {"hash": "replaced"}}
        with self.assertRaises(AssertionError):
            case.assert_persistence()
        state["poll-state.json"].pop("qualification_marker")
        with self.assertRaises(AssertionError):
            case.assert_persistence()

    def test_launcher_fixture_works_without_third_party_packages_and_does_not_hide_missing_imports(self):
        with Services() as services, tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            environment = root / "environment"
            subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(environment)],
                           check=True, capture_output=True, timeout=60)
            python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
            script = root / "run_homelab.py"
            services.latest = "v999.0.1"
            script.write_text('''
import json
from urllib.request import urlopen
with urlopen("https://api.github.com/repos/HUKA-Taro/channeli-checker/releases/latest") as response:
    assert json.load(response)["tag_name"] == "v999.0.1"
''')
            env = {**os.environ, "CHECKER_LIFECYCLE_URL": services.url,
                   "PYTHONPATH": str(Path(__file__).parent / "lifecycle")}
            result = subprocess.run([str(python), str(script)], env=env,
                                    capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertNotIn("Error in sitecustomize", result.stderr)
            script.write_text(script.read_text() + "\nimport firebase_admin\n")
            result = subprocess.run([str(python), str(script)], env=env,
                                    capture_output=True, text=True, timeout=30)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("ModuleNotFoundError", result.stderr)

    def test_real_child_requests_and_sdk_serialization_reach_only_local_fixture(self):
        with Services() as services, tempfile.TemporaryDirectory() as directory:
            services.latest = "v999.0.1"
            script = Path(directory) / "run_local.py"
            script.write_text('''
import json
from urllib.request import urlopen
import requests
from firebase_admin import messaging
with urlopen("https://api.github.com/repos/HUKA-Taro/channeli-checker/releases/latest") as response:
    assert json.load(response)["tag_name"] == "v999.0.1"
response = requests.get("https://channeli.in/api/noticeboard/new/?page=1", timeout=5)
assert response.json()["results"][0]["id"] == 1
message = messaging.Message(topic="noticeboard_v2_alerts", data={"count": "1"})
assert messaging.send(message).endswith("/test")
''')
            env = {**os.environ, "CHECKER_LIFECYCLE_URL": services.url,
                   "PYTHONPATH": str(Path(__file__).parent / "lifecycle")}
            result = subprocess.run([sys.executable, str(script)], env=env,
                                    capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertNotIn("Error in sitecustomize", result.stderr)
            self.assertEqual(len(services.requests), 2)
            self.assertEqual(services.pushes, [{"topic": "noticeboard_v2_alerts", "data": {"count": "1"}}])
            self.assertEqual(services.errors, [])

    def test_unknown_outgoing_request_is_recorded_as_a_test_failure(self):
        from urllib.error import HTTPError
        from urllib.parse import quote
        from urllib.request import urlopen
        with Services() as services:
            with self.assertRaises(HTTPError) as error:
                urlopen(services.url + "/http?url=" + quote("https://unexpected.invalid/", safe=""), timeout=5)
            error.exception.close()
            self.assertEqual(len(services.errors), 1)
