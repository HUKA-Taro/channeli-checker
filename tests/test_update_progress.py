"""Mailbox updates must preserve request acknowledgements and newer requests."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import checker_status as status
import runtime_control
from google.api_core.exceptions import FailedPrecondition


class UpdateProgressTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.current = {
            "request_id": "request-a", "state": "complete", "action": "update",
            "requested_at": self.now - timedelta(minutes=1),
            "responded_at": self.now - timedelta(seconds=50),
        }
        self.progress = {
            "state": "failed", "error_code": "INSTALLED_STARTUP_FAILED",
            "at": self.now.timestamp(), "request_id": "request-a",
        }
        self.ref = Mock()
        self.client = Mock()
        self.client.write_option.side_effect = lambda **kwargs: kwargs
        self.snapshot = SimpleNamespace(exists=True, update_time=self.now,
                                        to_dict=lambda: dict(self.current))
        self.ref.get.return_value = self.snapshot

    def publish(self):
        with (patch.object(status, "mailbox_ref", return_value=self.ref),
              patch.object(runtime_control, "read_json", return_value=self.progress)):
            status.publish_update_progress(self.client)

    def test_failure_is_mirrored_without_altering_acknowledgement(self):
        self.publish()
        fields = self.ref.update.call_args.args[0]
        self.assertEqual(fields["update_state"], "failed")
        self.assertEqual(fields["error_code"], "INSTALLED_STARTUP_FAILED")
        self.assertIsInstance(fields["update_status"]["at"], datetime)
        self.assertTrue({"action", "request_id", "state", "responded_at"}.isdisjoint(fields))
        self.assertEqual(self.ref.update.call_args.kwargs["option"], {"last_update_time": self.now})

    def test_pending_new_request_is_not_overwritten(self):
        self.current["state"] = "pending"
        self.publish()
        self.ref.update.assert_not_called()

    def test_unrelated_request_is_not_updated(self):
        self.current["request_id"] = "request-b"
        self.publish()
        self.ref.update.assert_not_called()

    def test_older_unlinked_progress_is_not_attached_to_new_request(self):
        self.progress.pop("request_id")
        self.progress["at"] = (self.now - timedelta(minutes=2)).timestamp()
        self.publish()
        self.ref.update.assert_not_called()

    def test_unchanged_progress_does_not_write_again(self):
        self.publish()
        self.current.update(self.ref.update.call_args.args[0])
        self.ref.update.reset_mock()
        self.publish()
        self.ref.update.assert_not_called()

    def test_success_clears_old_error_code(self):
        self.current["error_code"] = "OLD_ERROR"
        self.progress = {"state": "complete", "at": self.now.timestamp()}
        self.publish()
        self.assertIsNone(self.ref.update.call_args.args[0]["error_code"])

    def test_request_race_is_retried_on_next_pass(self):
        self.ref.update.side_effect = FailedPrecondition("newer request")
        self.publish()
        self.ref.update.assert_called_once()

    def test_heartbeat_marker_requires_successful_firestore_commit(self):
        for published in (True, False):
            with self.subTest(published=published):
                stop = Mock()
                stop.is_set.side_effect = [False, True]
                ref = Mock()
                ref.get.return_value.to_dict.return_value = {}
                with (patch.object(status, "mailbox_until_available", return_value=(Mock(), ref)),
                      patch.object(status, "publish_heartbeat", return_value=published),
                      patch.dict(status.os.environ, {"CHECKER_MANAGED": "0"}),
                      patch.object(runtime_control, "write_json") as write):
                    status.respond(None, "checker-status", SimpleNamespace(data=None), stop)
                if published:
                    self.assertEqual(write.call_args.args[0], "firestore-heartbeat.json")
                    self.assertEqual(write.call_args.args[1]["pid"], status.os.getpid())
                else:
                    write.assert_not_called()
