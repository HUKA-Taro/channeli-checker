"""Console overview must follow active runtime metadata without repeated writes."""
from datetime import datetime
import os
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import checker_status
import runtime_control
from google.api_core.exceptions import PermissionDenied, DeadlineExceeded


class ControlOverviewTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.files = {
            "runtime.json": {"runtime_version": "v1.1.8", "bootstrap_version": "v1.1.8"},
            "worker-starting.json": {"pid": os.getpid(), "started_at": 1796460000},
            "update-status.json": {"state": "complete", "version": "v1.1.8", "at": 1796460300},
        }

    def publish(self, previous=None):
        with patch.object(runtime_control, "read_json", side_effect=lambda name: self.files.get(name, {})):
            return checker_status.publish_control_overview(self.client, previous)

    def test_uses_active_versions_and_native_timestamps(self):
        fields = self.publish()
        self.assertEqual(fields["runtime_version"], "v1.1.8")
        self.assertEqual(fields["bootstrap_version"], "v1.1.8")
        self.assertIsInstance(fields["last_started_at"], datetime)
        self.assertIsInstance(fields["last_update"]["checked_at"], datetime)
        self.client.document.assert_called_with("checker_status/homelab_control")

    def test_no_write_on_unchanged_poll(self):
        fields = self.publish()
        self.client.document.return_value.set.reset_mock()
        self.publish(fields)
        self.client.document.return_value.set.assert_not_called()

    def test_update_and_worker_restart_refresh_overview(self):
        fields = self.publish()
        self.files["worker-starting.json"]["started_at"] += 100
        restarted = self.publish(fields)
        self.assertNotEqual(restarted["last_started_at"], fields["last_started_at"])
        self.files["runtime.json"].update(runtime_version="v1.1.9", bootstrap_version="v1.1.9")
        updated = self.publish(restarted)
        self.assertEqual(updated["runtime_version"], "v1.1.9")

    def test_failed_write_retries_without_crashing_status(self):
        self.client.document.return_value.set.side_effect = OSError("temporary")
        self.assertIsNone(self.publish())
        self.client.document.return_value.set.side_effect = None
        self.assertIsNotNone(self.publish())

    def test_success_replaces_nested_failure_details(self):
        self.files["update-status.json"].update(state="failed", error_code="TEST_FAILURE", reason="test")
        failed = self.publish()
        self.files["update-status.json"] = {"state": "complete", "version": "v1.1.8", "at": 1796460400}
        completed = self.publish(failed)
        self.assertIsNone(completed["last_update"]["error_code"])
        self.assertIsNone(completed["last_update"]["reason"])
        self.assertIn("last_update", self.client.document.return_value.set.call_args.kwargs["merge"])

    def test_missing_runtime_or_worker_metadata_does_not_publish_guesses(self):
        self.files["runtime.json"] = {}
        self.assertIsNone(self.publish())
        self.client.document.assert_not_called()

    def test_invalid_or_previous_worker_metadata_waits_for_current_startup(self):
        for worker in ({}, {"pid": -1, "started_at": 1796460000},
                       {"pid": os.getpid(), "started_at": "invalid"},
                       {"pid": os.getpid(), "started_at": float("nan")}):
            with self.subTest(worker=worker):
                self.files["worker-starting.json"] = worker
                self.assertIsNone(self.publish())
        self.client.document.assert_not_called()

    def test_rpc_errors_preserve_cache_and_retry(self):
        previous = self.publish()
        self.files["worker-starting.json"]["started_at"] += 100
        for error in (PermissionDenied("denied"), DeadlineExceeded("timeout")):
            with self.subTest(error=type(error).__name__):
                self.client.document.return_value.set.side_effect = error
                self.assertEqual(self.publish(previous), previous)
        self.client.document.return_value.set.side_effect = None
        self.assertNotEqual(self.publish(previous), previous)

    def test_overview_failure_does_not_stop_heartbeats_or_command_handling(self):
        clock = [0]
        stop = Mock()
        stop.is_set.side_effect = [False, False, True]
        stop.wait.side_effect = lambda seconds: clock.__setitem__(0, clock[0] + 31)
        mailbox = Mock()
        mailbox.get.return_value.to_dict.return_value = {}
        self.client.document.return_value.set.side_effect = PermissionDenied("denied")
        with (patch.object(checker_status, "mailbox_until_available", return_value=(self.client, mailbox)),
              patch.object(checker_status, "publish_heartbeat", return_value=True) as heartbeat,
              patch.object(checker_status, "respond_to_update") as update,
              patch.object(checker_status, "publish_update_progress"),
              patch.object(checker_status.time, "monotonic", side_effect=lambda: clock[0]),
              patch.object(runtime_control, "read_json", side_effect=lambda name: self.files.get(name, {})),
              patch.object(runtime_control, "write_json")):
            checker_status.respond(None, "checker-status", SimpleNamespace(data=None), stop, ("old", "old"))
        self.assertEqual(heartbeat.call_count, 2)
        self.assertEqual(update.call_count, 2)
        self.assertEqual(mailbox.get.call_count, 2)

    def test_heartbeat_cadence_change_publishes_new_public_expiry_immediately(self):
        clock = [0]
        stop = Mock()
        stop.is_set.side_effect = [False, False, True]
        stop.wait.side_effect = lambda seconds: clock.__setitem__(0, clock[0] + 31)
        heartbeat_config = lambda interval: {
            "modules": {"heartbeat": True, "mailboxes": False,
                        "app_versions": True, "checker_updates": True},
            "cadences": {"heartbeat": interval, "mailboxes": 15,
                         "app_versions": 300, "checker_updates": 3600,
                         "power_mailbox": 60},
        }
        with (
            patch.object(checker_status, "mailbox_until_available", return_value=(self.client, Mock())),
            patch.object(checker_status, "publish_heartbeat", return_value=True) as heartbeat,
            patch.object(runtime_control, "service_config",
                         side_effect=[heartbeat_config(30), heartbeat_config(120)]),
            patch.object(runtime_control, "write_json"),
            patch.object(checker_status.time, "monotonic", side_effect=lambda: clock[0]),
        ):
            checker_status.respond(None, "checker-status", SimpleNamespace(data=None), stop)
        self.assertEqual(heartbeat.call_count, 2)

    def test_actual_sdk_serializes_overview_as_field_merge(self):
        from google.auth.credentials import AnonymousCredentials
        from google.cloud.firestore import Client
        fields = self.publish()
        client = Client(project="offline-validation", credentials=AnonymousCredentials())
        batch = client.batch()
        batch.set(client.document(checker_status.CONTROL_DOC),
                  {**fields, "overview_updated_at": checker_status.SERVER_TIMESTAMP},
                  merge=list(fields) + ["overview_updated_at"])
        write = batch._write_pbs[0]
        self.assertIn("last_update", write.update_mask.field_paths)
        self.assertNotIn("last_update.error_code", write.update_mask.field_paths)
        self.assertEqual(write.update_transforms[0].field_path, "overview_updated_at")
