"""Status mailbox behavior for explicit remote Checker update requests."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import checker_status
import runtime_control
from google.api_core.exceptions import FailedPrecondition


class UpdateRequestTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.ref = Mock()
        self.client = Mock()
        self.client.write_option.side_effect = lambda **kwargs: kwargs
        self.snapshot = SimpleNamespace(
            update_time=self.now - timedelta(seconds=1),
            read_time=self.now,
            to_dict=lambda: {
                "request_id": "request-ci",
                "action": "update",
                "state": "pending",
                "requested_at": self.now - timedelta(seconds=10),
            },
        )
        self.ref.get.return_value = self.snapshot

    def respond(self, managed=True):
        with tempfile.TemporaryDirectory() as directory:
            runtime = Path(directory)
            with patch.object(runtime_control, "RUNTIME", runtime):
                runtime_control.write_json("runtime.json", {
                    "runtime_version": "v1.1.11",
                    "runtime_commit": "runtime-commit",
                    "bootstrap_version": "v1.1.10",
                    "bootstrap_commit": "bootstrap-commit",
                })
                runtime_control.write_json("update-status.json", {"state": "already_current"})
                with (
                    patch.object(checker_status, "mailbox_ref", return_value=self.ref),
                    patch.object(runtime_control, "audit_event"),
                    patch.dict(checker_status.os.environ, {"CHECKER_MANAGED": "1" if managed else "0"}),
                ):
                    checker_status.respond_to_update(self.client, "fallback-version", "fallback-commit")
                    fields = self.ref.update.call_args.args[0] if self.ref.update.called else None
                    marker = runtime / "update-request"
                    marker_data = json.loads(marker.read_text()) if marker.exists() else None
                    return fields, marker_data

    def test_new_status_request_clears_stale_reply_fields(self):
        request = checker_status.status_mailbox_request("new-request", "version")

        self.assertEqual(request["request_id"], "new-request")
        self.assertEqual(request["action"], "version")
        self.assertEqual(request["state"], "pending")
        for field in ("started_at", "completed_at", "responded_at", "version", "commit",
                      "bootstrap_version", "bootstrap_commit",
                      "update_status", "update_state", "progress_updated_at", "result",
                      "error", "error_code", "managed", "feeds"):
            with self.subTest(field=field):
                self.assertIsNone(request[field])

    def test_new_status_request_deletes_unrecognized_old_mailbox_fields(self):
        request = checker_status.status_mailbox_request("new-request", "version")
        fields = checker_status.fresh_mailbox_request_fields(request, {
            "request_id": "old-request",
            "legacy_reply_field": "stale",
            "managed": True,
        })
        self.assertIs(fields["legacy_reply_field"], checker_status.DELETE_FIELD)
        self.assertIsNone(fields["managed"])
        self.assertEqual(fields["request_id"], "new-request")

    def test_stale_response_timestamp_does_not_complete_pending_request(self):
        reply = {
            "request_id": "new-request", "state": "pending",
            "responded_at": self.now - timedelta(hours=1),
            "version": "v1.1.11",
        }
        self.assertFalse(checker_status.mailbox_reply_ready(reply, "new-request"))

        reply.update(state="complete", responded_at=self.now, version="v1.2.0")
        self.assertTrue(checker_status.mailbox_reply_ready(reply, "new-request"))
        self.assertFalse(checker_status.mailbox_reply_ready(reply, "different-request"))

    def test_managed_update_request_is_acknowledged_and_queued(self):
        fields, marker = self.respond(managed=True)

        self.assertEqual(marker, {"request_id": "request-ci"})
        self.assertEqual(fields["result"], "update check queued")
        self.assertEqual(fields["version"], "v1.1.11")
        self.assertEqual(fields["bootstrap_version"], "v1.1.10")
        self.assertTrue(fields["managed"])
        self.assertEqual(
            self.ref.update.call_args.kwargs["option"],
            {"last_update_time": self.snapshot.update_time},
        )

    def test_unmanaged_checker_reports_update_unavailable_without_queueing(self):
        fields, marker = self.respond(managed=False)

        self.assertIsNone(marker)
        self.assertIn("restart the service", fields["result"])
        self.assertFalse(fields["managed"])

    def test_old_or_already_answered_requests_are_ignored(self):
        for update in (
            {"requested_at": self.now - timedelta(minutes=2)},
            {"responded_at": self.now},
            {"action": "status"},
        ):
            snapshot = SimpleNamespace(
                update_time=self.now,
                read_time=self.now,
                to_dict=lambda update=update: {
                    "request_id": "request-ci",
                    "action": "update",
                    "requested_at": self.now - timedelta(seconds=10),
                    **update,
                },
            )
            self.ref.get.return_value = snapshot
            with patch.object(checker_status, "mailbox_ref", return_value=self.ref):
                checker_status.respond_to_update(self.client, "v", "c")
            self.ref.update.assert_not_called()

    def test_conflict_with_a_newer_mailbox_request_is_ignored(self):
        with tempfile.TemporaryDirectory() as directory:
            self.ref.update.side_effect = FailedPrecondition("newer request")
            with patch.object(runtime_control, "RUNTIME", Path(directory)), \
                 patch.object(checker_status, "mailbox_ref", return_value=self.ref), \
                 patch.object(runtime_control, "audit_event"), \
                 patch.object(runtime_control, "read_json", side_effect=lambda name: {
                     "runtime.json": {}, "update-status.json": {},
                 }.get(name, {})), \
                 patch.dict(checker_status.os.environ, {"CHECKER_MANAGED": "1"}):
                checker_status.respond_to_update(self.client, "v", "c")
            self.ref.update.assert_called_once()


if __name__ == "__main__":
    unittest.main()
