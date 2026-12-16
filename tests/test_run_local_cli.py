"""One-shot worker CLI checks without Firebase or live feed requests."""

import json
import sys
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import threading
from unittest.mock import patch

import run_local


class RunLocalCheckModeTests(unittest.TestCase):
    def invoke(self, successful_feeds):
        def poll_once(snapshot):
            snapshot.data = json.dumps({
                "feeds": {
                    name: {"records": {"sample": {"hash": "test"}}}
                    for name in successful_feeds
                },
            }).encode("utf-8")

        output = StringIO()
        with (
            patch.object(run_local, "configure_logging"),
            patch.object(run_local, "poll_feeds", side_effect=poll_once),
            patch.object(sys, "argv", ["run_local.py", "--check"]),
            redirect_stdout(output),
        ):
            result = run_local.main()
        return result, output.getvalue()

    def test_history_uses_the_normal_launcher_key_without_an_environment_variable(self):
        runtime = Path("runtime")
        key = Path("firebase-admin.json")
        stop = threading.Event()
        with patch.object(run_local, "RUNTIME_DIR", runtime), \
                patch.object(run_local, "notification_history_client", return_value="client") as create, \
                patch.object(run_local, "configure_notification_history", return_value="outbox") as configure:
            result = run_local.configure_runtime_history(
                key, None, "checker-status", False, stop,
            )
        self.assertEqual(result, "outbox")
        create.assert_called_once_with(key, "checker-status")
        configure.assert_called_once_with(
            "client", runtime / "notification-history-outbox.json", stop,
        )

    def test_history_uses_the_separate_status_key_when_configured(self):
        firebase_key = Path("firebase-fcm.json")
        status_key = Path("firebase-status.json")
        stop = threading.Event()
        with patch.object(run_local, "notification_history_client", return_value="client") as create, \
                patch.object(run_local, "configure_notification_history", return_value="outbox"):
            run_local.configure_runtime_history(
                firebase_key, status_key, "checker-status", False, stop,
            )
        create.assert_called_once_with(status_key, "checker-status")

    def test_without_status_keeps_history_on_the_fcm_admin_key(self):
        firebase_key = Path("firebase-fcm.json")
        status_key = Path("firebase-status.json")
        stop = threading.Event()
        with patch.object(run_local, "notification_history_client", return_value="client") as create, \
                patch.object(run_local, "configure_notification_history", return_value="outbox"):
            run_local.configure_runtime_history(
                firebase_key, status_key, "checker-status", True, stop,
            )
        create.assert_called_once_with(firebase_key, "checker-status")

    def test_check_mode_reports_success_for_all_three_feeds(self):
        result, output = self.invoke({"notices", "placement_company", "internship_company"})

        self.assertEqual(result, 0)
        self.assertIn("notices: OK", output)
        self.assertIn("placement_company: OK", output)
        self.assertIn("internship_company: OK", output)

    def test_check_mode_returns_failure_when_a_feed_has_no_snapshot(self):
        result, output = self.invoke({"notices", "placement_company"})

        self.assertEqual(result, 1)
        self.assertIn("internship_company: FAILED", output)


if __name__ == "__main__":
    unittest.main()
