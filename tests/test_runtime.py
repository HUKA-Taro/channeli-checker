import importlib.util
import json
import logging
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import sys
import types
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import runtime_control as control
import poller
from run_local import Snapshot
import runtime_supervisor as supervisor

class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.patch = patch.object(control, "RUNTIME", self.root)
        self.patch.start()
    def tearDown(self):
        audit = logging.getLogger("checker.audit")
        for handler in tuple(audit.handlers):
            audit.removeHandler(handler)
            handler.flush()
            handler.close()
        self.patch.stop()
        self.temp.cleanup()
    def test_settings_survive_reload_and_default_all_on(self):
        self.assertTrue(control.enabled("internship_company"))
        control.write_json("settings.json", {"interval": 12, "feeds": {"notices": False}})
        self.assertEqual(control.interval(), 12)
        self.assertFalse(control.enabled("notices"))
        self.assertTrue(control.enabled("placement_company"))
        self.assertEqual(json.loads((self.root / "settings.json").read_text())["interval"], 12)
    def test_disabled_feed_preserves_snapshot_without_network(self):
        control.write_json("settings.json", {"feeds": {"notices": False, "placement_company": False, "internship_company": False}})
        blob = Snapshot()
        previous = {"feeds": {"notices": {"records": {"1": {"hash": "abc"}}}}}
        blob.upload_blob(json.dumps(previous), overwrite=True)
        with patch.object(poller.requests, "get") as request:
            poller.poll_feeds(blob)
        request.assert_not_called()
        self.assertEqual(json.loads(blob.data)["feeds"]["notices"]["records"], previous["feeds"]["notices"]["records"])
    def test_first_internship_poll_baselines_then_change_pushes_only_its_topic(self):
        blob = Snapshot()
        response = types.SimpleNamespace(status_code=200, headers={}, raise_for_status=lambda: None)
        response.json = lambda: [{"companyName": "Example", "selected": "1"}]
        config = {"internship_company": poller.feeds()["internship_company"]}
        with patch.object(poller, "feeds", return_value=config), patch.object(poller.requests, "get", return_value=response), patch.object(poller, "send_push") as push:
            poller.poll_feeds(blob)
            push.assert_not_called()
            response.json = lambda: [{"companyName": "Example", "selected": "2"}]
            poller.poll_feeds(blob)
            self.assertEqual(push.call_args.args[0], poller.INTERNSHIP_TOPIC)
    def test_statistics_persist(self):
        control.metric("notices", "poll_attempts")
        control.metric("notices", "poll_attempts")
        self.assertEqual(control.read_json("statistics.json")["notices"]["poll_attempts"], 2)
    def test_audit_event_writes_structured_details(self):
        control.audit_event("remote_command_completed", request_id="MOCK-REQ-1")
        handler = logging.getLogger("checker.audit").handlers[0]
        handler.flush()
        contents = (self.root / "audit.log").read_text()
        self.assertIn('remote_command_completed {"request_id":"MOCK-REQ-1"}', contents)
    def test_export_log_names_have_date_and_log_extension(self):
        self.assertEqual(
            control._archive_log_name(Path("checker.log.2026-12-03"), "2026-12-04"),
            "checker_2026-12-03.log",
        )
        self.assertEqual(
            control._archive_log_name(Path("audit-supervisor.log"), "2026-12-04"),
            "checker_audit-supervisor_2026-12-04.log",
        )
    def test_same_release_does_not_prepare_or_switch(self):
        release = __import__("io").BytesIO(b'{"tag_name":"v1.1.0"}')
        with patch.object(supervisor, "urlopen", return_value=release), patch.object(supervisor, "git", side_effect=["", "abc"]), patch.object(supervisor, "progress") as progress:
            self.assertIsNone(supervisor.stage_update("abc"))
            self.assertEqual(progress.call_args.args[0], "already_current")
    def test_divergent_release_rejected_before_switch(self):
        release = __import__("io").BytesIO(b'{"tag_name":"v1.1.0"}')
        with patch.object(supervisor, "urlopen", return_value=release), patch.object(supervisor, "git", side_effect=["", "new", "unrelated"]), patch.object(supervisor, "progress"):
            with self.assertRaisesRegex(ValueError, "forward update"):
                supervisor.stage_update("current")

    def test_bootstrap_restores_previous_and_rejects_failed_candidate(self):
        import importlib.util
        fake_fcntl = types.SimpleNamespace()
        with patch.dict(sys.modules, {"fcntl": fake_fcntl}):
            spec = importlib.util.spec_from_file_location("test_bootstrap", Path(__file__).resolve().parents[1] / "run_homelab.py")
            bootstrap = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(bootstrap)
        runtime = self.root / '.local-checker'
        runtime.mkdir()
        candidate = runtime / 'releases' / 'broken'
        with patch.object(bootstrap, 'ROOT', self.root), patch.object(bootstrap, 'RUNTIME', runtime):
            self.assertTrue(bootstrap.restore_previous(
                {'previous': str(self.root)}, candidate, 'test failure'
            ))
            self.assertEqual(bootstrap.read_json('active-release.json')['path'], str(self.root))
            self.assertEqual(bootstrap.read_json('update-status.json')['state'], 'rolled_back')
            self.assertEqual(bootstrap.read_json('rejected-release.json')['path'], str(candidate))
            with self.assertRaises(ValueError):
                bootstrap.allowed_release(self.root.parent / 'outside')

if __name__ == "__main__": unittest.main()
